package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/getSafiq/go-distributed-kv/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", envOr("KV_GRPC_ADDR", "127.0.0.1:50051"), "Target kvnode gRPC address")
	timeout := flag.Duration("timeout", 5*time.Second, "RPC timeout")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fatalf("dial %s: %v", *addr, err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	client := rpc.NewKVClient(conn)

	switch args[0] {
	case "get":
		if len(args) != 2 {
			fatalf("usage: kvctl get <key>")
		}
		resp, err := client.Get(ctx, &rpc.GetRequest{Key: args[1]})
		if err != nil {
			fatalf("get failed: %v", err)
		}
		if !resp.Found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(resp.Value)

	case "put":
		if len(args) != 3 {
			fatalf("usage: kvctl put <key> <value>")
		}
		if _, err := client.Put(ctx, &rpc.PutRequest{Key: args[1], Value: args[2]}); err != nil {
			fatalf("put failed: %v", err)
		}
		fmt.Println("OK")

	case "delete":
		if len(args) != 2 {
			fatalf("usage: kvctl delete <key>")
		}
		if _, err := client.Delete(ctx, &rpc.DeleteRequest{Key: args[1]}); err != nil {
			fatalf("delete failed: %v", err)
		}
		fmt.Println("OK")

	case "join":
		if len(args) != 3 {
			fatalf("usage: kvctl join <node-id> <raft-addr>")
		}
		if _, err := client.Join(ctx, &rpc.JoinRequest{NodeID: args[1], RaftAddr: args[2]}); err != nil {
			fatalf("join failed: %v", err)
		}
		fmt.Println("JOINED")

	case "status":
		resp, err := client.Status(ctx, &rpc.StatusRequest{})
		if err != nil {
			fatalf("status failed: %v", err)
		}
		b, _ := json.MarshalIndent(resp, "", "  ")
		fmt.Println(string(b))

	case "snapshot":
		if _, err := client.Snapshot(ctx, &rpc.SnapshotRequest{}); err != nil {
			fatalf("snapshot failed: %v", err)
		}
		fmt.Println("SNAPSHOT_OK")

	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: kvctl [--addr host:port] <get|put|delete|join|status|snapshot> [args...]")
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(1)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
