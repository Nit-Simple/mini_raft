package raft

type Transport interface {
	SendRequestVote(peerID int, args RequestVoteArgs) (RequestVoteReply, bool)
	SendAppendEntries(peerID int, args AppendEntriesArgs) (AppendEntriesReply, bool)
}

func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
		reply.Term = n.currentTerm
	}

	canVote := n.votedFor == -1 || n.votedFor == args.CandidateID
	if canVote && n.isLogUpToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		n.resetElectionTimerLocked()
		n.persistLocked()
		reply.VoteGranted = true
	}

	return reply
}

func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{
		Term:    n.currentTerm,
		Success: false,
	}

	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	} else if n.role == Candidate {
		n.role = Follower
	}

	n.leaderID = args.LeaderID
	n.resetElectionTimerLocked()
	reply.Term = n.currentTerm

	if args.PrevLogIndex >= len(n.log) {
		reply.ConflictTerm = -1
		reply.ConflictIndex = len(n.log)
		return reply
	}

	if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := n.log[args.PrevLogIndex].Term
		idx := args.PrevLogIndex
		for idx > 1 && n.log[idx-1].Term == conflictTerm {
			idx--
		}
		reply.ConflictTerm = conflictTerm
		reply.ConflictIndex = idx
		return reply
	}

	logChanged := false
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(n.log) {
			if n.log[idx].Term != entry.Term {
				n.log = n.log[:idx]
				n.log = append(n.log, args.Entries[i:]...)
				logChanged = true
				break
			}
		} else {
			n.log = append(n.log, args.Entries[i:]...)
			logChanged = true
			break
		}
	}
	if logChanged {
		n.persistLocked()
	}

	lastNewIndex := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > n.commitIndex {
		newCommit := min(args.LeaderCommit, lastNewIndex)
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCond.Broadcast()
		}
	}

	reply.Success = true
	return reply
}
