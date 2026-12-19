package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

type PersistentState struct {
	CurrentTerm int        `json:"current_term"`
	VotedFor    int        `json:"voted_for"`
	Log         []LogEntry `json:"log"`
}

type Persister interface {
	Save(state PersistentState) error
	Load() (PersistentState, error)
}

type MemoryPersister struct {
	mu    sync.Mutex
	saved bool
	state PersistentState
}

func (m *MemoryPersister) Save(state PersistentState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	logCopy := make([]LogEntry, len(state.Log))
	copy(logCopy, state.Log)
	m.state = PersistentState{
		CurrentTerm: state.CurrentTerm,
		VotedFor:    state.VotedFor,
		Log:         logCopy,
	}
	m.saved = true
	return nil
}

func (m *MemoryPersister) Load() (PersistentState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.saved {
		return PersistentState{VotedFor: -1, Log: []LogEntry{{Term: 0}}}, nil
	}
	logCopy := make([]LogEntry, len(m.state.Log))
	copy(logCopy, m.state.Log)
	return PersistentState{
		CurrentTerm: m.state.CurrentTerm,
		VotedFor:    m.state.VotedFor,
		Log:         logCopy,
	}, nil
}

type FilePersister struct {
	mu   sync.Mutex
	path string
}

func NewFilePersister(path string) *FilePersister {
	return &FilePersister{path: path}
}

func (f *FilePersister) Save(state PersistentState) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(f.path), 0o755); err != nil {
		return err
	}

	data, err := json.Marshal(state)
	if err != nil {
		return err
	}

	tmp := f.path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, f.path)
}

func (f *FilePersister) Load() (PersistentState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	data, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return PersistentState{VotedFor: -1, Log: []LogEntry{{Term: 0}}}, nil
	}
	if err != nil {
		return PersistentState{}, err
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return PersistentState{}, err
	}
	if len(state.Log) == 0 {
		state.Log = []LogEntry{{Term: 0}}
	}
	return state, nil
}
