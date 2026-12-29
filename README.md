# go-distributed-kv

[![CI](https://github.com/getSafiq/go-distributed-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/getSafiq/go-distributed-kv/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.24+-00ADD8?logo=go&logoColor=white)](https://go.dev/)

A fault-tolerant, Raft-based distributed key-value store written in Go with a **gRPC API**, persistent **BoltDB** log storage, **log compaction snapshots**, automatic **leader election**, and a companion **`kvctl` CLI client**.

## Why / Benefits

- **Strong consistency via Raft consensus**: All mutations (`Put`, `Delete`) are replicated through [HashiCorp Raft](https://github.com/hashicorp/raft) before acknowledging, surviving minority node failures without split-brain.
- **Durable & compactable storage**: Raft logs and stable state persist in BoltDB while periodic or on-demand snapshots compact history for fast node recovery.
- **Clean gRPC contract & CLI**: Interact programmatically over gRPC (`kv.v1.KVService`) or manage keys and cluster membership interactively with `kvctl`.
- **Single-command 3-node cluster**: Spin up a full 3-node Raft cluster locally with `docker compose up`.

## Use Cases

1. **Service Configuration & Feature Flags**: Replicate dynamic configuration across environments with strong consistency.
2. **Distributed Coordination Primitives**: Build leader registries, cluster metadata catalogs, or small state stores without external coordination stacks.
3. **Distributed Systems Learning & Prototyping**: Study real Raft FSM design, snapshotting, peer joining, and gRPC service architecture in clean Go.

## Who It's For

- Backend and infrastructure engineers designing fault-tolerant Go services.
- Teams needing an embeddable, lightweight replicated KV store.
- Engineers exploring consensus algorithms and gRPC service implementation in Go.

## Features

- **Raft Consensus Engine**: Leader election, log replication, dynamic voter membership (`Join`), and leader-hint errors on follower writes.
- **Finite State Machine (FSM) & Snapshots**: Thread-safe KV state machine implementing `Apply`, `Snapshot`, and `Restore`.
- **gRPC API (`kv.v1.KVService`)**: `Get`, `Put`, `Delete`, `Join`, `Status`, and `Snapshot` RPCs (canonical schema in `proto/kv.proto`).
- **`kvctl` CLI**: Inspect cluster status, read/write/delete keys, join peers, and trigger manual snapshots.

## Architecture

```mermaid
flowchart TB
    CLI([kvctl / gRPC Client]) -->|gRPC :50051| N1[kvnode 1 - Leader]
    N1 <-->|Raft AppendEntries / Snapshots :7000| N2[kvnode 2 - Follower]
    N1 <-->|Raft AppendEntries / Snapshots :7000| N3[kvnode 3 - Follower]
    N1 --> FSM1[(BoltDB + KV FSM)]
    N2 --> FSM2[(BoltDB + KV FSM)]
    N3 --> FSM3[(BoltDB + KV FSM)]
```

## Tech Stack

- **Language**: Go 1.24+
- **Consensus**: `github.com/hashicorp/raft`
- **Persistence**: `github.com/hashicorp/raft-boltdb/v2`
- **RPC**: `google.golang.org/grpc`

## Quick Start

### Local (Single Node)

```bash
git clone https://github.com/getSafiq/go-distributed-kv.git
cd go-distributed-kv

# Start a bootstrapped leader node
go run ./cmd/kvnode --id node-1 --raft-addr 127.0.0.1:7001 --grpc-addr 127.0.0.1:50051 --data-dir ./data/node1 --bootstrap

# In another terminal, use kvctl
go run ./cmd/kvctl --addr 127.0.0.1:50051 put greeting "hello raft"
go run ./cmd/kvctl --addr 127.0.0.1:50051 get greeting
go run ./cmd/kvctl --addr 127.0.0.1:50051 status
go run ./cmd/kvctl --addr 127.0.0.1:50051 snapshot
```

### Docker Compose (3-Node Cluster)

```bash
docker compose up --build -d
go run ./cmd/kvctl --addr 127.0.0.1:50051 put env production
# Read replicated key from follower node2:
go run ./cmd/kvctl --addr 127.0.0.1:50052 get env
```

## CLI Reference (`kvctl`)

```bash
kvctl --addr <host:port> put <key> <value>
kvctl --addr <host:port> get <key>
kvctl --addr <host:port> delete <key>
kvctl --addr <host:port> join <node-id> <raft-addr>
kvctl --addr <host:port> status
kvctl --addr <host:port> snapshot
```

## Configuration

| Environment Variable | Flag | Default | Description |
| --- | --- | --- | --- |
| `KV_NODE_ID` | `--id` | `node-1` | Unique Raft server ID |
| `KV_RAFT_ADDR` | `--raft-addr` | `127.0.0.1:7000` | Raft peer TCP bind/advertise address |
| `KV_GRPC_ADDR` | `--grpc-addr` | `127.0.0.1:50051` | gRPC client listen address |
| `KV_DATA_DIR` | `--data-dir` | `./data/node-1` | Directory for BoltDB logs and snapshots |
| `KV_BOOTSTRAP` | `--bootstrap` | `false` | Bootstrap a new cluster (leader node only) |
| `KV_JOIN_ADDR` | `--join` | `""` | Leader gRPC address to join automatically |

## Testing

```bash
go test -race -v -cover ./...
```

Includes unit tests for FSM snapshotting/restoration, an in-process 3-node Raft replication test, and an end-to-end gRPC client-server test.

## Project Structure

```text
.
├── cmd/
│   ├── kvnode/main.go         # Raft + gRPC node daemon
│   └── kvctl/main.go          # gRPC CLI client
├── internal/
│   ├── rpc/                   # gRPC service descriptors, client, JSON codec
│   ├── server/                # gRPC server implementation + e2e tests
│   └── store/                 # Raft FSM, BoltDB node wrapper + cluster tests
├── proto/kv.proto             # Canonical protobuf schema
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

## Roadmap

- [ ] Transparent leader forwarding for writes sent to follower nodes
- [ ] Linearizable reads (`VerifyLeader`) toggle on `Get`
- [ ] Key TTL / lease expiration replicated through the Raft log
- [ ] Mutual TLS (mTLS) for gRPC and Raft peer transport

## Contributing

Contributions are warmly welcomed! Check out [CONTRIBUTING.md](CONTRIBUTING.md) and browse open [`good first issue`](https://github.com/getSafiq/go-distributed-kv/labels/good%20first%20issue) items to get started.

## License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.

## Author

**MD. Safiqul Islam Sumon**
- GitHub: [@getSafiq](https://github.com/getSafiq)
- LinkedIn: [linkedin.com/in/safiqul-islam-sumon](https://www.linkedin.com/in/safiqul-islam-sumon/)
