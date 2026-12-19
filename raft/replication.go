package raft

import "time"

func (n *Node) Propose(command any) (index int, term int, isLeader bool) {
	n.mu.Lock()
	if n.role != Leader || n.stopped {
		term = n.currentTerm
		n.mu.Unlock()
		return -1, term, false
	}

	n.log = append(n.log, LogEntry{
		Term:    n.currentTerm,
		Command: command,
	})
	n.persistLocked()
	index = n.lastLogIndexLocked()
	term = n.currentTerm
	n.lastHeartbeat = time.Now()
	batches := n.makeAppendEntriesMapLocked()
	n.mu.Unlock()

	n.replicateToPeers(batches)
	return index, term, true
}

func (n *Node) makeAppendEntriesMapLocked() map[int]AppendEntriesArgs {
	batches := make(map[int]AppendEntriesArgs, len(n.peers))
	for _, peerID := range n.peers {
		if peerID == n.id {
			continue
		}

		nextIdx := n.nextIndex[peerID]
		if nextIdx < 1 {
			nextIdx = 1
		}
		if nextIdx > len(n.log) {
			nextIdx = len(n.log)
		}

		prevIdx := nextIdx - 1
		var entries []LogEntry
		if nextIdx < len(n.log) {
			entries = make([]LogEntry, len(n.log)-nextIdx)
			copy(entries, n.log[nextIdx:])
		}

		batches[peerID] = AppendEntriesArgs{
			Term:         n.currentTerm,
			LeaderID:     n.id,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  n.log[prevIdx].Term,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}
	}
	return batches
}

func (n *Node) replicateToPeers(batches map[int]AppendEntriesArgs) {
	for peerID, args := range batches {
		go n.sendAppendEntries(peerID, args)
	}
}

func (n *Node) sendAppendEntries(peer int, args AppendEntriesArgs) {
	reply, ok := n.transport.SendAppendEntries(peer, args)
	if !ok {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return
	}

	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.resetElectionTimerLocked()
		return
	}

	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > n.matchIndex[peer] {
			n.matchIndex[peer] = newMatch
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndexLocked()
		return
	}

	// ignore stale rejection if nextIndex already moved
	if n.nextIndex[peer] != args.PrevLogIndex+1 {
		return
	}

	nextIdx := reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		found := -1
		for i := len(n.log) - 1; i >= 1; i-- {
			if n.log[i].Term == reply.ConflictTerm {
				found = i
				break
			}
		}
		if found != -1 {
			nextIdx = found + 1
		}
	}
	if nextIdx < 1 {
		nextIdx = 1
	}
	n.nextIndex[peer] = nextIdx
}

func (n *Node) advanceCommitIndexLocked() {
	majority := len(n.peers)/2 + 1
	for idx := len(n.log) - 1; idx > n.commitIndex; idx-- {
		// only directly commit current-term entries (Figure 8 rule)
		if n.log[idx].Term != n.currentTerm {
			continue
		}
		count := 1 // self
		for _, peerID := range n.peers {
			if peerID != n.id && n.matchIndex[peerID] >= idx {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = idx
			n.applyCond.Broadcast()
			return
		}
	}
}

func (n *Node) applier() {
	defer n.wg.Done()

	for {
		n.mu.Lock()
		for !n.stopped && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}

		var msgs []ApplyMsg
		for n.lastApplied < n.commitIndex {
			n.lastApplied++
			entry := n.log[n.lastApplied]
			msgs = append(msgs, ApplyMsg{
				Index:   n.lastApplied,
				Term:    entry.Term,
				Command: entry.Command,
			})
		}
		ch := n.applyCh
		n.mu.Unlock()

		if ch == nil {
			continue
		}
		for _, msg := range msgs {
			select {
			case ch <- msg:
			case <-n.stopCh:
				return
			}
		}
	}
}
