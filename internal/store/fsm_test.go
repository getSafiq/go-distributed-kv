package store

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"
)

type memSink struct {
	bytes.Buffer
	id string
}

func (m *memSink) ID() string    { return m.id }
func (m *memSink) Cancel() error { return nil }
func (m *memSink) Close() error  { return nil }

func TestFSMApplySnapshotRestore(t *testing.T) {
	fsm := NewFSM()

	putCmd, _ := json.Marshal(command{Op: opPut, Key: "lang", Value: "go"})
	if res := fsm.Apply(&raft.Log{Data: putCmd}); res != nil {
		t.Fatalf("Apply put: %v", res)
	}
	if v, ok := fsm.Get("lang"); !ok || v != "go" {
		t.Fatalf("expected lang=go, got %q (%v)", v, ok)
	}

	snap, err := fsm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sink := &memSink{id: "snap-1"}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	snap.Release()

	// Restore into a fresh FSM
	fsm2 := NewFSM()
	if err := fsm2.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if v, ok := fsm2.Get("lang"); !ok || v != "go" {
		t.Fatalf("restored FSM missing lang=go, got %q (%v)", v, ok)
	}

	delCmd, _ := json.Marshal(command{Op: opDelete, Key: "lang"})
	if res := fsm2.Apply(&raft.Log{Data: delCmd}); res != nil {
		t.Fatalf("Apply delete: %v", res)
	}
	if _, ok := fsm2.Get("lang"); ok {
		t.Fatalf("expected key to be deleted")
	}
}
