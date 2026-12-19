package raft

import (
	"sync"
	"testing"
	"time"
)

type inMemoryCluster struct {
	mu           sync.Mutex
	nodes        map[int]*Node
	disconnected map[int]bool
}

func newInMemoryCluster(n int) *inMemoryCluster {
	c := &inMemoryCluster{
		nodes:        make(map[int]*Node, n),
		disconnected: make(map[int]bool),
	}

	peers := make([]int, n)
	for i := range n {
		peers[i] = i
	}

	cfg := DefaultConfig()
	for _, id := range peers {
		t := &clusterTransport{cluster: c, from: id}
		c.nodes[id] = NewNode(id, peers, t, cfg)
	}
	return c
}

func (c *inMemoryCluster) startAll() {
	for _, node := range c.nodes {
		node.Start()
	}
}

func (c *inMemoryCluster) stopAll() {
	for _, node := range c.nodes {
		node.Stop()
	}
}

func (c *inMemoryCluster) disconnect(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.disconnected[id] = true
}

func (c *inMemoryCluster) reconnect(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.disconnected, id)
}

func (c *inMemoryCluster) canDeliver(from, to int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.disconnected[from] && !c.disconnected[to]
}

func (c *inMemoryCluster) waitForSingleLeader(t *testing.T, timeout time.Duration) (int, int) {
	t.Helper()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		leadersByTerm := make(map[int][]int)
		c.mu.Lock()
		for id, node := range c.nodes {
			if c.disconnected[id] {
				continue
			}
			term, role, _ := node.State()
			if role == Leader {
				leadersByTerm[term] = append(leadersByTerm[term], id)
			}
		}
		c.mu.Unlock()

		for term, leaders := range leadersByTerm {
			if len(leaders) > 1 {
				t.Fatalf("split brain in term %d: multiple leaders %v", term, leaders)
			}
		}

		bestTerm := -1
		bestLeader := -1
		for term, leaders := range leadersByTerm {
			if term > bestTerm {
				bestTerm = term
				bestLeader = leaders[0]
			}
		}
		if bestLeader != -1 {
			return bestLeader, bestTerm
		}
		time.Sleep(15 * time.Millisecond)
	}

	t.Fatalf("timed out after %v waiting for a leader", timeout)
	return -1, -1
}

type clusterTransport struct {
	cluster *inMemoryCluster
	from    int
}

func (t *clusterTransport) SendRequestVote(peerID int, args RequestVoteArgs) (RequestVoteReply, bool) {
	if !t.cluster.canDeliver(t.from, peerID) {
		return RequestVoteReply{}, false
	}
	return t.cluster.nodes[peerID].HandleRequestVote(args), true
}

func (t *clusterTransport) SendAppendEntries(peerID int, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	if !t.cluster.canDeliver(t.from, peerID) {
		return AppendEntriesReply{}, false
	}
	return t.cluster.nodes[peerID].HandleAppendEntries(args), true
}

func TestInitialElection(t *testing.T) {
	c := newInMemoryCluster(5)
	c.startAll()
	defer c.stopAll()

	leaderID, term := c.waitForSingleLeader(t, 2*time.Second)
	if term < 1 {
		t.Fatalf("expected term >= 1, got %d", term)
	}

	time.Sleep(250 * time.Millisecond)

	leaderID2, term2 := c.waitForSingleLeader(t, 1*time.Second)
	if leaderID2 != leaderID || term2 != term {
		t.Fatalf("expected stable leader %d in term %d, got leader %d in term %d", leaderID, term, leaderID2, term2)
	}

	for id, node := range c.nodes {
		nodeTerm, role, seenLeader := node.State()
		if nodeTerm != term {
			t.Errorf("node %d has term %d, expected %d", id, nodeTerm, term)
		}
		if id != leaderID && role != Follower {
			t.Errorf("node %d has role %s, expected Follower", id, role)
		}
		if seenLeader != leaderID {
			t.Errorf("node %d thinks leader is %d, expected %d", id, seenLeader, leaderID)
		}
	}
}

func TestReelectionAfterLeaderDisconnect(t *testing.T) {
	c := newInMemoryCluster(3)
	c.startAll()
	defer c.stopAll()

	oldLeader, oldTerm := c.waitForSingleLeader(t, 2*time.Second)

	c.disconnect(oldLeader)
	newLeader, newTerm := c.waitForSingleLeader(t, 2*time.Second)

	if newLeader == oldLeader {
		t.Fatalf("expected a different leader after disconnecting %d", oldLeader)
	}
	if newTerm <= oldTerm {
		t.Fatalf("expected new term > %d, got %d", oldTerm, newTerm)
	}

	c.reconnect(oldLeader)
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		term, role, seenLeader := c.nodes[oldLeader].State()
		if role == Follower && term >= newTerm && seenLeader == newLeader {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}

	term, role, seenLeader := c.nodes[oldLeader].State()
	t.Fatalf("old leader %d did not downgrade cleanly: term=%d role=%s leader=%d (expected term>=%d Follower leader=%d)",
		oldLeader, term, role, seenLeader, newTerm, newLeader)
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	c := newInMemoryCluster(3)
	c.startAll()
	defer c.stopAll()

	leader, _ := c.waitForSingleLeader(t, 2*time.Second)

	other := (leader + 1) % 3
	c.disconnect(leader)
	c.disconnect(other)

	time.Sleep(500 * time.Millisecond)

	survivor := (leader + 2) % 3
	_, role, _ := c.nodes[survivor].State()
	if role == Leader {
		t.Fatalf("isolated node %d must not become Leader without a quorum", survivor)
	}

	c.reconnect(other)
	c.waitForSingleLeader(t, 2*time.Second)
}

func TestRequestVoteTermAndLogRestriction(t *testing.T) {
	cfg := DefaultConfig()
	n := NewNode(0, []int{0, 1, 2}, nil, cfg)
	n.AppendLocalLog(LogEntry{Term: 2, Command: "a"}, LogEntry{Term: 2, Command: "b"})

	// lower lastLogTerm (1 < 2), even if longer
	r := n.HandleRequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  1,
		LastLogIndex: 5,
		LastLogTerm:  1,
	})
	if r.VoteGranted {
		t.Fatalf("expected vote rejected for candidate with lower lastLogTerm")
	}
	if r.Term != 3 {
		t.Fatalf("expected node to adopt higher term 3, got %d", r.Term)
	}

	// same lastLogTerm, shorter log
	r = n.HandleRequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  1,
		LastLogIndex: 1,
		LastLogTerm:  2,
	})
	if r.VoteGranted {
		t.Fatalf("expected vote rejected for candidate with shorter log in same term")
	}

	r = n.HandleRequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  1,
		LastLogIndex: 2,
		LastLogTerm:  2,
	})
	if !r.VoteGranted {
		t.Fatalf("expected vote granted for candidate 1 with up-to-date log")
	}

	// already voted for 1 in term 3
	r = n.HandleRequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  2,
		LastLogIndex: 10,
		LastLogTerm:  3,
	})
	if r.VoteGranted {
		t.Fatalf("expected vote rejected for candidate 2 in term 3 (already voted for 1)")
	}

	// higher term resets votedFor
	r = n.HandleRequestVote(RequestVoteArgs{
		Term:         4,
		CandidateID:  2,
		LastLogIndex: 1,
		LastLogTerm:  3,
	})
	if !r.VoteGranted || r.Term != 4 {
		t.Fatalf("expected vote granted in new term 4, got %+v", r)
	}

	r = n.HandleRequestVote(RequestVoteArgs{
		Term:         2,
		CandidateID:  1,
		LastLogIndex: 10,
		LastLogTerm:  10,
	})
	if r.VoteGranted || r.Term != 4 {
		t.Fatalf("expected outdated RequestVote rejected with term 4, got %+v", r)
	}
}
