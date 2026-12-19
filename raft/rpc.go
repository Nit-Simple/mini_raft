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
		reply.VoteGranted = true
	}

	return reply
}

// HandleAppendEntries currently handles heartbeats and term updates only.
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
	reply.Success = true
	return reply
}
