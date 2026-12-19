package raft

import "time"

func (n *Node) Start() {
	n.wg.Add(2)
	go n.run()
	go n.applier()
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.applyCond.Broadcast()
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
			batches := n.makeAppendEntriesMapLocked()
			n.mu.Unlock()
			n.replicateToPeers(batches)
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
	n.persistLocked()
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
				batches := n.becomeLeaderLocked()
				n.mu.Unlock()
				n.replicateToPeers(batches)
				return
			}

			n.mu.Unlock()
		}(peerID)
	}
}

func (n *Node) becomeLeaderLocked() map[int]AppendEntriesArgs {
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

	return n.makeAppendEntriesMapLocked()
}
