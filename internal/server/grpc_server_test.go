package server

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/getSafiq/go-distributed-kv/internal/rpc"
	"github.com/getSafiq/go-distributed-kv/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestGRPCServerEndToEnd(t *testing.T) {
	node, err := store.NewNode(store.NodeConfig{
		NodeID:    "grpc-node-1",
		RaftAddr:  "127.0.0.1:0",
		Bootstrap: true,
		InMemory:  true,
		LogLevel:  "ERROR",
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Shutdown() }()

	if _, err := node.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("WaitForLeader: %v", err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	rpc.RegisterKVServiceServer(grpcSrv, NewGRPCServer(node, slog.New(slog.NewTextHandler(io.Discard, nil))))
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.GracefulStop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer conn.Close()

	client := rpc.NewKVClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.Put(ctx, &rpc.PutRequest{Key: "service", Value: "kv"}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	getResp, err := client.Get(ctx, &rpc.GetRequest{Key: "service"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !getResp.Found || getResp.Value != "kv" {
		t.Fatalf("unexpected GetResponse: %+v", getResp)
	}

	st, err := client.Status(ctx, &rpc.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.NodeID != "grpc-node-1" || st.KeyCount != 1 {
		t.Fatalf("unexpected StatusResponse: %+v", st)
	}

	if _, err := client.Delete(ctx, &rpc.DeleteRequest{Key: "service"}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	getResp, err = client.Get(ctx, &rpc.GetRequest{Key: "service"})
	if err != nil {
		t.Fatalf("Get after delete: %v", err)
	}
	if getResp.Found {
		t.Fatalf("expected key to be absent after delete")
	}
}
