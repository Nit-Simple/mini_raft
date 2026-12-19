package raft

import "time"

func (n *Node) Start() {
	n.wg.Add(1)
	go n.run()
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.mu.Unlock()
		close(n.stopCh)
	})
	n.wg.Wait()
}

func (n *Node) run() {
	defer n.wg.Done()

	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.tick()
		}
	}
}

func (n *Node) tick() {
	now := time.Now()

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}

	switch n.role {
	case Leader:
		if now.Sub(n.lastHeartbeat) >= n.cfg.HeartbeatInterval {
			n.lastHeartbeat = now
			args := n.makeHeartbeatArgsLocked()
			peers := n.peers
			n.mu.Unlock()
			n.broadcastHeartbeats(args, peers)
			return
		}
	case Follower, Candidate:
		if !now.Before(n.electionDeadline) {
			args, peers := n.beginElectionLocked()
			n.mu.Unlock()
			n.sendRequestVotes(args, peers)
			return
		}
	}

	n.mu.Unlock()
}

func (n *Node) beginElectionLocked() (RequestVoteArgs, []int) {
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = -1
	n.resetElectionTimerLocked()

	args := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndexLocked(),
		LastLogTerm:  n.lastLogTermLocked(),
	}
	return args, n.peers
}

func (n *Node) sendRequestVotes(args RequestVoteArgs, peers []int) {
	majority := len(peers)/2 + 1
	votes := 1 // self vote

	for _, peerID := range peers {
		if peerID == n.id {
			continue
		}

		go func(peer int) {
			reply, ok := n.transport.SendRequestVote(peer, args)
			if !ok {
				return
			}

			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}

			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term)
				n.resetElectionTimerLocked()
				n.mu.Unlock()
				return
			}

			if n.role != Candidate || n.currentTerm != args.Term {
				n.mu.Unlock()
				return
			}

			if !reply.VoteGranted {
				n.mu.Unlock()
				return
			}

			votes++
			if votes >= majority {
				hbArgs, hbPeers := n.becomeLeaderLocked()
				n.mu.Unlock()
				n.broadcastHeartbeats(hbArgs, hbPeers)
				return
			}

			n.mu.Unlock()
		}(peerID)
	}
}

func (n *Node) becomeLeaderLocked() (AppendEntriesArgs, []int) {
	n.role = Leader
	n.leaderID = n.id
	n.lastHeartbeat = time.Now()

	nextIdx := n.lastLogIndexLocked() + 1
	for _, peerID := range n.peers {
		if peerID == n.id {
			continue
		}
		n.nextIndex[peerID] = nextIdx
		n.matchIndex[peerID] = 0
	}

	return n.makeHeartbeatArgsLocked(), n.peers
}

func (n *Node) makeHeartbeatArgsLocked() AppendEntriesArgs {
	prevIdx := n.lastLogIndexLocked()
	return AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  n.log[prevIdx].Term,
		LeaderCommit: n.commitIndex,
	}
}

func (n *Node) broadcastHeartbeats(args AppendEntriesArgs, peers []int) {
	for _, peerID := range peers {
		if peerID == n.id {
			continue
		}

		go func(peer int) {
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
			}
		}(peerID)
	}
}
