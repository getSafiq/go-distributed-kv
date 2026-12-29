package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// ErrNotLeader is returned when a write or cluster mutation hits a non-leader node.
var ErrNotLeader = errors.New("node is not the Raft leader")

// NodeConfig configures a Raft-backed KV node.
type NodeConfig struct {
	NodeID       string
	RaftAddr     string
	DataDir      string
	Bootstrap    bool
	InMemory     bool
	ApplyTimeout time.Duration
	LogLevel     string
}

// NodeStatus summarizes the node's Raft consensus state.
type NodeStatus struct {
	NodeID       string
	State        string
	LeaderAddr   string
	LastIndex    uint64
	AppliedIndex uint64
	KeyCount     int
}

// Node wraps a HashiCorp Raft consensus instance and KV FSM.
type Node struct {
	id           string
	raft         *raft.Raft
	fsm          *FSM
	transport    *raft.NetworkTransport
	boltStore    *raftboltdb.BoltStore
	applyTimeout time.Duration
}

// NewNode starts a Raft node using either persistent BoltDB+FileSnapshot storage or in-memory storage.
func NewNode(cfg NodeConfig) (*Node, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("node_id is required")
	}
	if cfg.RaftAddr == "" {
		return nil, errors.New("raft_addr is required")
	}
	if cfg.ApplyTimeout <= 0 {
		cfg.ApplyTimeout = 5 * time.Second
	}

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.NodeID)
	raftCfg.Logger = hclog.New(&hclog.LoggerOptions{
		Name:  "raft-" + cfg.NodeID,
		Level: hclog.LevelFromString(cfg.LogLevel),
	})

	bindAddr := cfg.RaftAddr
	addr, err := net.ResolveTCPAddr("tcp", bindAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve raft addr: %w", err)
	}
	if addr.Port == 0 {
		lis, err := net.Listen("tcp", bindAddr)
		if err != nil {
			return nil, fmt.Errorf("allocate ephemeral raft port: %w", err)
		}
		bindAddr = lis.Addr().String()
		_ = lis.Close()
		addr, err = net.ResolveTCPAddr("tcp", bindAddr)
		if err != nil {
			return nil, fmt.Errorf("resolve allocated raft addr: %w", err)
		}
	}
	transport, err := raft.NewTCPTransport(bindAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("create raft tcp transport: %w", err)
	}

	var (
		logStore    raft.LogStore
		stableStore raft.StableStore
		snapStore   raft.SnapshotStore
		boltStore   *raftboltdb.BoltStore
	)

	if cfg.InMemory {
		mem := raft.NewInmemStore()
		logStore = mem
		stableStore = mem
		snapStore = raft.NewInmemSnapshotStore()
	} else {
		if cfg.DataDir == "" {
			_ = transport.Close()
			return nil, errors.New("data_dir is required when in_memory is false")
		}
		if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
			_ = transport.Close()
			return nil, fmt.Errorf("create data_dir: %w", err)
		}
		boltStore, err = raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
		if err != nil {
			_ = transport.Close()
			return nil, fmt.Errorf("open bolt store: %w", err)
		}
		logStore = boltStore
		stableStore = boltStore
		snapStore, err = raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
		if err != nil {
			_ = boltStore.Close()
			_ = transport.Close()
			return nil, fmt.Errorf("create file snapshot store: %w", err)
		}
	}

	fsm := NewFSM()
	r, err := raft.NewRaft(raftCfg, fsm, logStore, stableStore, snapStore, transport)
	if err != nil {
		if boltStore != nil {
			_ = boltStore.Close()
		}
		_ = transport.Close()
		return nil, fmt.Errorf("start raft: %w", err)
	}

	if cfg.Bootstrap {
		hasState, err := raft.HasExistingState(logStore, stableStore, snapStore)
		if err != nil {
			_ = r.Shutdown().Error()
			return nil, fmt.Errorf("check existing raft state: %w", err)
		}
		if !hasState {
			configuration := raft.Configuration{
				Servers: []raft.Server{
					{
						ID:      raftCfg.LocalID,
						Address: transport.LocalAddr(),
					},
				},
			}
			if err := r.BootstrapCluster(configuration).Error(); err != nil {
				_ = r.Shutdown().Error()
				return nil, fmt.Errorf("bootstrap cluster: %w", err)
			}
		}
	}

	return &Node{
		id:           cfg.NodeID,
		raft:         r,
		fsm:          fsm,
		transport:    transport,
		boltStore:    boltStore,
		applyTimeout: cfg.ApplyTimeout,
	}, nil
}

// RaftAddr returns the bound TCP address of the Raft transport.
func (n *Node) RaftAddr() string {
	return string(n.transport.LocalAddr())
}

// Get reads a key from the local FSM.
func (n *Node) Get(key string) (string, bool) {
	return n.fsm.Get(key)
}

// Put replicates a key-value write through Raft consensus.
func (n *Node) Put(key, value string) error {
	if key == "" {
		return errors.New("key must not be empty")
	}
	return n.apply(command{Op: opPut, Key: key, Value: value})
}

// Delete replicates a key deletion through Raft consensus.
func (n *Node) Delete(key string) error {
	if key == "" {
		return errors.New("key must not be empty")
	}
	return n.apply(command{Op: opDelete, Key: key})
}

func (n *Node) apply(cmd command) error {
	if n.raft.State() != raft.Leader {
		return fmt.Errorf("%w (leader: %s)", ErrNotLeader, n.LeaderAddr())
	}
	b, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	fut := n.raft.Apply(b, n.applyTimeout)
	if err := fut.Error(); err != nil {
		return err
	}
	if respErr, ok := fut.Response().(error); ok && respErr != nil {
		return respErr
	}
	return nil
}

// Join adds a peer node as a voting member of the Raft cluster.
func (n *Node) Join(nodeID, raftAddr string) error {
	if n.raft.State() != raft.Leader {
		return fmt.Errorf("%w (leader: %s)", ErrNotLeader, n.LeaderAddr())
	}
	cfgFuture := n.raft.GetConfiguration()
	if err := cfgFuture.Error(); err != nil {
		return fmt.Errorf("get raft configuration: %w", err)
	}
	for _, srv := range cfgFuture.Configuration().Servers {
		if srv.ID == raft.ServerID(nodeID) && srv.Address == raft.ServerAddress(raftAddr) {
			return nil
		}
	}
	return n.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(raftAddr), 0, n.applyTimeout).Error()
}

// Snapshot triggers an immediate Raft snapshot for log compaction.
func (n *Node) Snapshot() error {
	return n.raft.Snapshot().Error()
}

// LeaderAddr returns the current leader's Raft address (empty if none elected yet).
func (n *Node) LeaderAddr() string {
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

// WaitForLeader blocks until a leader is elected or timeout expires.
func (n *Node) WaitForLeader(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if addr := n.LeaderAddr(); addr != "" {
			return addr, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return "", errors.New("timed out waiting for Raft leader election")
}

// Status returns the node's current consensus and key-count telemetry.
func (n *Node) Status() NodeStatus {
	return NodeStatus{
		NodeID:       n.id,
		State:        n.raft.State().String(),
		LeaderAddr:   n.LeaderAddr(),
		LastIndex:    n.raft.LastIndex(),
		AppliedIndex: n.raft.AppliedIndex(),
		KeyCount:     n.fsm.Len(),
	}
}

// Shutdown cleanly stops Raft, the TCP transport, and BoltDB.
func (n *Node) Shutdown() error {
	err := n.raft.Shutdown().Error()
	_ = n.transport.Close()
	if n.boltStore != nil {
		_ = n.boltStore.Close()
	}
	return err
}
