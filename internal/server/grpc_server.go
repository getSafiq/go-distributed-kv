package server

import (
	"context"
	"errors"
	"log/slog"

	"github.com/getSafiq/go-distributed-kv/internal/rpc"
	"github.com/getSafiq/go-distributed-kv/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCServer exposes a Raft KV Node over gRPC.
type GRPCServer struct {
	node   *store.Node
	logger *slog.Logger
}

// NewGRPCServer constructs a GRPCServer backed by node.
func NewGRPCServer(node *store.Node, logger *slog.Logger) *GRPCServer {
	if logger == nil {
		logger = slog.Default()
	}
	return &GRPCServer{node: node, logger: logger}
}

func (s *GRPCServer) Get(_ context.Context, req *rpc.GetRequest) (*rpc.GetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	val, ok := s.node.Get(req.Key)
	return &rpc.GetResponse{Key: req.Key, Value: val, Found: ok}, nil
}

func (s *GRPCServer) Put(_ context.Context, req *rpc.PutRequest) (*rpc.PutResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	if err := s.node.Put(req.Key, req.Value); err != nil {
		return nil, mapError(err)
	}
	s.logger.Debug("put key", "key", req.Key)
	return &rpc.PutResponse{OK: true}, nil
}

func (s *GRPCServer) Delete(_ context.Context, req *rpc.DeleteRequest) (*rpc.DeleteResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	if err := s.node.Delete(req.Key); err != nil {
		return nil, mapError(err)
	}
	s.logger.Debug("delete key", "key", req.Key)
	return &rpc.DeleteResponse{OK: true}, nil
}

func (s *GRPCServer) Join(_ context.Context, req *rpc.JoinRequest) (*rpc.JoinResponse, error) {
	if req.NodeID == "" || req.RaftAddr == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and raft_addr are required")
	}
	if err := s.node.Join(req.NodeID, req.RaftAddr); err != nil {
		return nil, mapError(err)
	}
	s.logger.Info("peer joined cluster", "node_id", req.NodeID, "raft_addr", req.RaftAddr)
	return &rpc.JoinResponse{Joined: true}, nil
}

func (s *GRPCServer) Status(_ context.Context, _ *rpc.StatusRequest) (*rpc.StatusResponse, error) {
	st := s.node.Status()
	return &rpc.StatusResponse{
		NodeID:       st.NodeID,
		State:        st.State,
		LeaderAddr:   st.LeaderAddr,
		LastIndex:    st.LastIndex,
		AppliedIndex: st.AppliedIndex,
		KeyCount:     st.KeyCount,
	}, nil
}

func (s *GRPCServer) Snapshot(_ context.Context, _ *rpc.SnapshotRequest) (*rpc.SnapshotResponse, error) {
	if err := s.node.Snapshot(); err != nil {
		return nil, status.Errorf(codes.Internal, "snapshot failed: %v", err)
	}
	return &rpc.SnapshotResponse{OK: true}, nil
}

func mapError(err error) error {
	if errors.Is(err, store.ErrNotLeader) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
