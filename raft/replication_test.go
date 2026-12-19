package raft

import (
	"slices"
	"sync"
	"testing"
	"time"
)

type applyRecorder struct {
	mu   sync.Mutex
	msgs map[int][]ApplyMsg
	stop chan struct{}
	wg   sync.WaitGroup
}

func newClusterWithApply(n int) (*inMemoryCluster, *applyRecorder) {
	c := &inMemoryCluster{
		nodes:        make(map[int]*Node, n),
		disconnected: make(map[int]bool),
	}
	rec := &applyRecorder{
		msgs: make(map[int][]ApplyMsg, n),
		stop: make(chan struct{}),
	}

	peers := make([]int, n)
	for i := range n {
		peers[i] = i
	}

	for _, id := range peers {
		ch := make(chan ApplyMsg, 64)
		cfg := DefaultConfig()
		cfg.ApplyCh = ch
		t := &clusterTransport{cluster: c, from: id}
		c.nodes[id] = NewNode(id, peers, t, cfg)

		rec.wg.Add(1)
		go func(nodeID int, applyCh chan ApplyMsg) {
			defer rec.wg.Done()
			for {
				select {
				case <-rec.stop:
					return
				case msg := <-applyCh:
					rec.mu.Lock()
					rec.msgs[nodeID] = append(rec.msgs[nodeID], msg)
					rec.mu.Unlock()
				}
			}
		}(id, ch)
	}
	return c, rec
}

func (r *applyRecorder) stopAll() {
	close(r.stop)
	r.wg.Wait()
}

func (r *applyRecorder) waitForCommands(t *testing.T, nodeID int, expected []any, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		got := make([]any, len(r.msgs[nodeID]))
		for i, m := range r.msgs[nodeID] {
			got[i] = m.Command
		}
		r.mu.Unlock()

		if len(got) >= len(expected) {
			if !slices.Equal(got[:len(expected)], expected) {
				t.Fatalf("node %d applied %v, want %v", nodeID, got, expected)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	t.Fatalf("timed out waiting for node %d to apply %v (got %v)", nodeID, expected, r.msgs[nodeID])
}

func TestBasicReplicationAndApply(t *testing.T) {
	c, rec := newClusterWithApply(3)
	c.startAll()
	defer func() {
		c.stopAll()
		rec.stopAll()
	}()

	leader, _ := c.waitForSingleLeader(t, 2*time.Second)

	cmds := []any{"set x=1", "set y=2", "set x=3", "del y"}
	for i, cmd := range cmds {
		idx, _, ok := c.nodes[leader].Propose(cmd)
		if !ok {
			t.Fatalf("leader %d rejected propose %v", leader, cmd)
		}
		if idx != i+1 {
			t.Fatalf("expected index %d, got %d", i+1, idx)
		}
	}

	for id := range c.nodes {
		rec.waitForCommands(t, id, cmds, 2*time.Second)
	}
}

func TestProposeOnFollowerRejected(t *testing.T) {
	c, rec := newClusterWithApply(3)
	c.startAll()
	defer func() {
		c.stopAll()
		rec.stopAll()
	}()

	leader, _ := c.waitForSingleLeader(t, 2*time.Second)
	follower := (leader + 1) % 3

	if _, _, ok := c.nodes[follower].Propose("should fail"); ok {
		t.Fatalf("expected follower %d to reject Propose", follower)
	}
}

func TestConflictRepairFastBackup(t *testing.T) {
	cfg := DefaultConfig()
	follower := NewNode(1, []int{0, 1, 2}, nil, cfg)
	// follower log: [0], [1:a], [2:stale1], [2:stale2], [2:stale3]
	follower.AppendLocalLog(
		LogEntry{Term: 1, Command: "a"},
		LogEntry{Term: 2, Command: "stale1"},
		LogEntry{Term: 2, Command: "stale2"},
		LogEntry{Term: 2, Command: "stale3"},
	)

	// leader sends PrevLogIndex=3, PrevLogTerm=3 -> should report ConflictTerm=2, ConflictIndex=2
	reply := follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         3,
		LeaderID:     0,
		PrevLogIndex: 3,
		PrevLogTerm:  3,
	})
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("unexpected conflict reply: %+v", reply)
	}

	// leader backs up to PrevLogIndex=1, sends term 3 entries -> truncates stale suffix
	reply = follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         3,
		LeaderID:     0,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{Term: 3, Command: "new1"},
			{Term: 3, Command: "new2"},
		},
		LeaderCommit: 3,
	})
	if !reply.Success {
		t.Fatalf("expected AppendEntries success after backup, got %+v", reply)
	}

	snap := follower.LogSnapshot()
	want := []LogEntry{
		{Term: 0},
		{Term: 1, Command: "a"},
		{Term: 3, Command: "new1"},
		{Term: 3, Command: "new2"},
	}
	if !slices.Equal(snap, want) {
		t.Fatalf("log mismatch: got %+v, want %+v", snap, want)
	}
	if got := follower.CommitIndex(); got != 3 {
		t.Fatalf("expected commitIndex=3, got %d", got)
	}

	// delayed shorter AppendEntries with matching terms must not truncate index 3
	reply = follower.HandleAppendEntries(AppendEntriesArgs{
		Term:         3,
		LeaderID:     0,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      []LogEntry{{Term: 3, Command: "new1"}},
		LeaderCommit: 2,
	})
	if !reply.Success {
		t.Fatalf("expected success on stale matching RPC")
	}
	if got := follower.LogSnapshot(); !slices.Equal(got, want) {
		t.Fatalf("stale RPC truncated valid entries: got %+v", got)
	}
	if got := follower.CommitIndex(); got != 3 {
		t.Fatalf("stale RPC regressed commitIndex to %d", got)
	}
}

func TestReplicationAfterLeaderFailover(t *testing.T) {
	c, rec := newClusterWithApply(3)
	c.startAll()
	defer func() {
		c.stopAll()
		rec.stopAll()
	}()

	oldLeader, _ := c.waitForSingleLeader(t, 2*time.Second)

	if _, _, ok := c.nodes[oldLeader].Propose("c1"); !ok {
		t.Fatalf("failed to propose c1")
	}
	for id := range c.nodes {
		rec.waitForCommands(t, id, []any{"c1"}, 2*time.Second)
	}

	// isolate old leader and append an uncommitted divergent entry to it
	c.disconnect(oldLeader)
	c.nodes[oldLeader].Propose("divergent")

	newLeader, _ := c.waitForSingleLeader(t, 2*time.Second)
	if newLeader == oldLeader {
		t.Fatalf("expected new leader after disconnect")
	}
	if _, _, ok := c.nodes[newLeader].Propose("c2"); !ok {
		t.Fatalf("failed to propose c2 on new leader")
	}

	for id := range c.nodes {
		if id == oldLeader {
			continue
		}
		rec.waitForCommands(t, id, []any{"c1", "c2"}, 2*time.Second)
	}

	c.reconnect(oldLeader)
	rec.waitForCommands(t, oldLeader, []any{"c1", "c2"}, 2*time.Second)
}

func TestNoDirectCommitOfOldTermEntry(t *testing.T) {
	cfg := DefaultConfig()
	leader := NewNode(0, []int{0, 1, 2}, nil, cfg)
	leader.mu.Lock()
	leader.role = Leader
	leader.currentTerm = 2
	// index 1 is from old term 1, replicated on a majority (self + peer 1)
	leader.log = append(leader.log, LogEntry{Term: 1, Command: "old"})
	leader.matchIndex[1] = 1
	leader.matchIndex[2] = 0
	leader.advanceCommitIndexLocked()
	if leader.commitIndex != 0 {
		leader.mu.Unlock()
		t.Fatalf("must not directly commit old-term entry, commitIndex=%d", leader.commitIndex)
	}

	// once a current-term entry reaches a majority, both commit indirectly
	leader.log = append(leader.log, LogEntry{Term: 2, Command: "cur"})
	leader.matchIndex[1] = 2
	leader.advanceCommitIndexLocked()
	got := leader.commitIndex
	leader.mu.Unlock()

	if got != 2 {
		t.Fatalf("expected commitIndex=2 after current-term majority, got %d", got)
	}
}
