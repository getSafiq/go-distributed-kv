package store

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

const (
	opPut    = "put"
	opDelete = "delete"
)

type command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// FSM implements raft.FSM for an in-memory key-value state machine with snapshots.
type FSM struct {
	mu   sync.RWMutex
	data map[string]string
}

// NewFSM initializes an empty KV state machine.
func NewFSM() *FSM {
	return &FSM{
		data: make(map[string]string),
	}
}

// Get reads a key from the local state machine.
func (f *FSM) Get(key string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.data[key]
	return v, ok
}

// Len returns the number of stored keys.
func (f *FSM) Len() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.data)
}

// Apply applies a committed Raft log entry to the key-value map.
func (f *FSM) Apply(logEntry *raft.Log) any {
	var cmd command
	if err := json.Unmarshal(logEntry.Data, &cmd); err != nil {
		return fmt.Errorf("unmarshal raft command: %w", err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Op {
	case opPut:
		f.data[cmd.Key] = cmd.Value
		return nil
	case opDelete:
		delete(f.data, cmd.Key)
		return nil
	default:
		return fmt.Errorf("unknown command op %q", cmd.Op)
	}
}

// Snapshot returns a point-in-time copy of the state machine for Raft log compaction.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	clone := make(map[string]string, len(f.data))
	for k, v := range f.data {
		clone[k] = v
	}
	return &fsmSnapshot{state: clone}, nil
}

// Restore replaces the state machine contents with a persisted snapshot.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	var restored map[string]string
	if err := json.NewDecoder(rc).Decode(&restored); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	if restored == nil {
		restored = make(map[string]string)
	}

	f.mu.Lock()
	f.data = restored
	f.mu.Unlock()
	return nil
}

type fsmSnapshot struct {
	state map[string]string
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		b, err := json.Marshal(s.state)
		if err != nil {
			return err
		}
		if _, err := sink.Write(b); err != nil {
			return err
		}
		return sink.Close()
	}()
	if err != nil {
		_ = sink.Cancel()
	}
	return err
}

func (s *fsmSnapshot) Release() {}
