package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/getSafiq/go-distributed-kv/internal/rpc"
	"github.com/getSafiq/go-distributed-kv/internal/server"
	"github.com/getSafiq/go-distributed-kv/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	nodeID := flag.String("id", envOr("KV_NODE_ID", "node-1"), "Unique Raft node ID")
	raftAddr := flag.String("raft-addr", envOr("KV_RAFT_ADDR", "127.0.0.1:7000"), "Raft TCP bind address")
	grpcAddr := flag.String("grpc-addr", envOr("KV_GRPC_ADDR", "127.0.0.1:50051"), "gRPC listen address")
	dataDir := flag.String("data-dir", envOr("KV_DATA_DIR", "./data/node-1"), "Directory for Raft BoltDB and snapshots")
	bootstrap := flag.Bool("bootstrap", os.Getenv("KV_BOOTSTRAP") == "true", "Bootstrap a new single-node cluster")
	joinAddr := flag.String("join", os.Getenv("KV_JOIN_ADDR"), "Leader gRPC address to join an existing cluster")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	node, err := store.NewNode(store.NodeConfig{
		NodeID:    *nodeID,
		RaftAddr:  *raftAddr,
		DataDir:   *dataDir,
		Bootstrap: *bootstrap,
		LogLevel:  "WARN",
	})
	if err != nil {
		logger.Error("failed to start raft node", "error", err)
		os.Exit(1)
	}
	defer func() { _ = node.Shutdown() }()

	if *joinAddr != "" && !*bootstrap {
		if err := joinCluster(*joinAddr, *nodeID, *raftAddr); err != nil {
			logger.Error("failed to join cluster", "leader_grpc", *joinAddr, "error", err)
			os.Exit(1)
		}
		logger.Info("joined existing cluster", "leader_grpc", *joinAddr)
	}

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		logger.Error("failed to listen on grpc addr", "addr", *grpcAddr, "error", err)
		os.Exit(1)
	}

	grpcSrv := grpc.NewServer()
	rpc.RegisterKVServiceServer(grpcSrv, server.NewGRPCServer(node, logger))

	go func() {
		logger.Info("kvnode listening", "node_id", *nodeID, "grpc_addr", *grpcAddr, "raft_addr", *raftAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			logger.Error("grpc server exited", "error", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutting down kvnode", "signal", sig.String())
	grpcSrv.GracefulStop()
}

func joinCluster(leaderGRPC, nodeID, raftAddr string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(leaderGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := rpc.NewKVClient(conn)
	_, err = client.Join(ctx, &rpc.JoinRequest{NodeID: nodeID, RaftAddr: raftAddr})
	return err
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
