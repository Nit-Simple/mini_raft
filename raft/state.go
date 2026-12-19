package raft

import (
	"math/rand/v2"
	"sync"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry starts at index 1; index 0 is a dummy sentinel {Term: 0}.
type LogEntry struct {
	Term    int
	Command any
}

type ApplyMsg struct {
	Index   int
	Term    int
	Command any
}

type Config struct {
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	TickInterval       time.Duration
	ApplyCh            chan ApplyMsg
	Persister          Persister
}

func DefaultConfig() Config {
	return Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		TickInterval:       10 * time.Millisecond,
	}
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int // -1 if follower log is shorter than PrevLogIndex
	ConflictIndex int
}

type Node struct {
	mu sync.Mutex

	id        int
	peers     []int // includes self
	transport Transport
	persister Persister
	cfg       Config

	currentTerm int
	votedFor    int // -1 = none
	log         []LogEntry

	role             Role
	leaderID         int // -1 = unknown
	commitIndex      int
	lastApplied      int
	electionDeadline time.Time
	lastHeartbeat    time.Time

	nextIndex  map[int]int
	matchIndex map[int]int

	applyCh   chan ApplyMsg
	applyCond *sync.Cond

	stopCh   chan struct{}
	stopOnce sync.Once
	stopped  bool
	wg       sync.WaitGroup
}

func NewNode(id int, peers []int, transport Transport, cfg Config) *Node {
	peersCopy := make([]int, len(peers))
	copy(peersCopy, peers)

	n := &Node{
		id:         id,
		peers:      peersCopy,
		transport:  transport,
		persister:  cfg.Persister,
		cfg:        cfg,
		votedFor:   -1,
		leaderID:   -1,
		role:       Follower,
		log:        []LogEntry{{Term: 0}}, // sentinel
		nextIndex:  make(map[int]int),
		matchIndex: make(map[int]int),
		applyCh:    cfg.ApplyCh,
		stopCh:     make(chan struct{}),
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.restoreState()
	n.resetElectionTimerLocked()
	return n
}

func (n *Node) restoreState() {
	if n.persister == nil {
		return
	}
	state, err := n.persister.Load()
	if err != nil {
		return
	}
	n.currentTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	if len(state.Log) > 0 {
		n.log = state.Log
	}
}

func (n *Node) persistLocked() {
	if n.persister == nil {
		return
	}
	logCopy := make([]LogEntry, len(n.log))
	copy(logCopy, n.log)
	_ = n.persister.Save(PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         logCopy,
	})
}

func (n *Node) CommitIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

func (n *Node) LogSnapshot() []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]LogEntry, len(n.log))
	copy(out, n.log)
	return out
}

func (n *Node) State() (term int, role Role, leaderID int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role, n.leaderID
}

func (n *Node) ID() int {
	return n.id
}

func (n *Node) AppendLocalLog(entries ...LogEntry) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.log = append(n.log, entries...)
}

func (n *Node) becomeFollowerLocked(term int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = -1
		n.leaderID = -1
		n.persistLocked()
	}
	n.role = Follower
}

func (n *Node) lastLogIndexLocked() int {
	return len(n.log) - 1
}

func (n *Node) lastLogTermLocked() int {
	return n.log[len(n.log)-1].Term
}

func (n *Node) isLogUpToDateLocked(candidateLastIndex, candidateLastTerm int) bool {
	myLastTerm := n.lastLogTermLocked()
	if candidateLastTerm != myLastTerm {
		return candidateLastTerm > myLastTerm
	}
	return candidateLastIndex >= n.lastLogIndexLocked()
}

func (n *Node) resetElectionTimerLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	timeout := n.cfg.ElectionTimeoutMin
	if span > 0 {
		timeout += time.Duration(rand.Int64N(int64(span)))
	}
	n.electionDeadline = time.Now().Add(timeout)
}
