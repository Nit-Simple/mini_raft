package raft

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestFilePersisterRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node0.json")
	fp := NewFilePersister(path)

	initial, err := fp.Load()
	if err != nil {
		t.Fatalf("unexpected load error: %v", err)
	}
	if initial.CurrentTerm != 0 || initial.VotedFor != -1 || len(initial.Log) != 1 {
		t.Fatalf("unexpected default state: %+v", initial)
	}

	want := PersistentState{
		CurrentTerm: 4,
		VotedFor:    2,
		Log: []LogEntry{
			{Term: 0},
			{Term: 1, Command: "a"},
			{Term: 4, Command: "b"},
		},
	}
	if err := fp.Save(want); err != nil {
		t.Fatalf("save failed: %v", err)
	}

	got, err := fp.Load()
	if err != nil {
		t.Fatalf("load after save failed: %v", err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor != want.VotedFor || !slices.Equal(got.Log, want.Log) {
		t.Fatalf("state mismatch: got %+v, want %+v", got, want)
	}
}

func TestNodeCrashRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node0.json")
	fp := NewFilePersister(path)
	cfg := DefaultConfig()
	cfg.Persister = fp

	n1 := NewNode(0, []int{0, 1, 2}, nil, cfg)

	rv := n1.HandleRequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  1,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if !rv.VoteGranted {
		t.Fatalf("expected vote granted before crash")
	}

	ae := n1.HandleAppendEntries(AppendEntriesArgs{
		Term:         3,
		LeaderID:     1,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []LogEntry{
			{Term: 3, Command: "x=10"},
			{Term: 3, Command: "y=20"},
		},
	})
	if !ae.Success {
		t.Fatalf("expected AppendEntries success before crash")
	}

	// simulate crash and restart from disk
	n2 := NewNode(0, []int{0, 1, 2}, nil, cfg)
	term, role, _ := n2.State()
	if term != 3 || role != Follower {
		t.Fatalf("unexpected recovered state: term=%d role=%s", term, role)
	}

	wantLog := []LogEntry{
		{Term: 0},
		{Term: 3, Command: "x=10"},
		{Term: 3, Command: "y=20"},
	}
	if got := n2.LogSnapshot(); !slices.Equal(got, wantLog) {
		t.Fatalf("recovered log mismatch: got %+v, want %+v", got, wantLog)
	}

	// must not vote for a different candidate in term 3 after restart
	rvAfter := n2.HandleRequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  2,
		LastLogIndex: 2,
		LastLogTerm:  3,
	})
	if rvAfter.VoteGranted {
		t.Fatalf("node double-voted in term 3 after restart")
	}
}
