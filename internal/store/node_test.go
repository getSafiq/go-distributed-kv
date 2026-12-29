package store

import (
	"testing"
	"time"
)

func TestSingleNodeClusterAndSnapshot(t *testing.T) {
	n, err := NewNode(NodeConfig{
		NodeID:    "node-1",
		RaftAddr:  "127.0.0.1:0",
		DataDir:   t.TempDir(),
		Bootstrap: true,
		LogLevel:  "ERROR",
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Shutdown() }()

	if _, err := n.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("WaitForLeader: %v", err)
	}

	if err := n.Put("alpha", "1"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if v, ok := n.Get("alpha"); !ok || v != "1" {
		t.Fatalf("expected alpha=1, got %q (%v)", v, ok)
	}
	if err := n.Snapshot(); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := n.Delete("alpha"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok := n.Get("alpha"); ok {
		t.Fatalf("expected alpha deleted")
	}
}

func TestThreeNodeReplication(t *testing.T) {
	n1, err := NewNode(NodeConfig{
		NodeID:    "node-1",
		RaftAddr:  "127.0.0.1:0",
		Bootstrap: true,
		InMemory:  true,
		LogLevel:  "ERROR",
	})
	if err != nil {
		t.Fatalf("NewNode n1: %v", err)
	}
	defer func() { _ = n1.Shutdown() }()

	if _, err := n1.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("n1 WaitForLeader: %v", err)
	}

	n2, err := NewNode(NodeConfig{
		NodeID:   "node-2",
		RaftAddr: "127.0.0.1:0",
		InMemory: true,
		LogLevel: "ERROR",
	})
	if err != nil {
		t.Fatalf("NewNode n2: %v", err)
	}
	defer func() { _ = n2.Shutdown() }()

	n3, err := NewNode(NodeConfig{
		NodeID:   "node-3",
		RaftAddr: "127.0.0.1:0",
		InMemory: true,
		LogLevel: "ERROR",
	})
	if err != nil {
		t.Fatalf("NewNode n3: %v", err)
	}
	defer func() { _ = n3.Shutdown() }()

	if err := n1.Join("node-2", n2.RaftAddr()); err != nil {
		t.Fatalf("Join n2: %v", err)
	}
	if err := n1.Join("node-3", n3.RaftAddr()); err != nil {
		t.Fatalf("Join n3: %v", err)
	}

	if err := n1.Put("cluster", "replicated"); err != nil {
		t.Fatalf("Put on leader: %v", err)
	}

	// Verify follower replication
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		v2, ok2 := n2.Get("cluster")
		v3, ok3 := n3.Get("cluster")
		if ok2 && ok3 && v2 == "replicated" && v3 == "replicated" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("followers did not replicate key 'cluster' in time")
}
