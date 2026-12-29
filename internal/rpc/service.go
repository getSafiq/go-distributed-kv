package rpc

import (
	"context"

	"google.golang.org/grpc"
)

type GetRequest struct {
	Key string `json:"key"`
}

type GetResponse struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Found bool   `json:"found"`
}

type PutRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type PutResponse struct {
	OK bool `json:"ok"`
}

type DeleteRequest struct {
	Key string `json:"key"`
}

type DeleteResponse struct {
	OK bool `json:"ok"`
}

type JoinRequest struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr"`
}

type JoinResponse struct {
	Joined bool `json:"joined"`
}

type StatusRequest struct{}

type StatusResponse struct {
	NodeID       string `json:"node_id"`
	State        string `json:"state"`
	LeaderAddr   string `json:"leader_addr"`
	LastIndex    uint64 `json:"last_index"`
	AppliedIndex uint64 `json:"applied_index"`
	KeyCount     int    `json:"key_count"`
}

type SnapshotRequest struct{}

type SnapshotResponse struct {
	OK bool `json:"ok"`
}

// KVServiceServer defines the gRPC server interface for kv.v1.KVService.
type KVServiceServer interface {
	Get(context.Context, *GetRequest) (*GetResponse, error)
	Put(context.Context, *PutRequest) (*PutResponse, error)
	Delete(context.Context, *DeleteRequest) (*DeleteResponse, error)
	Join(context.Context, *JoinRequest) (*JoinResponse, error)
	Status(context.Context, *StatusRequest) (*StatusResponse, error)
	Snapshot(context.Context, *SnapshotRequest) (*SnapshotResponse, error)
}

// RegisterKVServiceServer registers srv on the provided gRPC server.
func RegisterKVServiceServer(s grpc.ServiceRegistrar, srv KVServiceServer) {
	s.RegisterService(&kvServiceDesc, srv)
}

func makeHandler[Req any, Resp any](
	method string,
	fn func(KVServiceServer, context.Context, *Req) (*Resp, error),
) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: method,
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(Req)
			if err := dec(in); err != nil {
				return nil, err
			}
			impl := srv.(KVServiceServer)
			if interceptor == nil {
				return fn(impl, ctx, in)
			}
			info := &grpc.UnaryServerInfo{
				Server:     srv,
				FullMethod: "/kv.v1.KVService/" + method,
			}
			handler := func(ctx context.Context, req any) (any, error) {
				return fn(impl, ctx, req.(*Req))
			}
			return interceptor(ctx, in, info, handler)
		},
	}
}

var kvServiceDesc = grpc.ServiceDesc{
	ServiceName: "kv.v1.KVService",
	HandlerType: (*KVServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		makeHandler("Get", KVServiceServer.Get),
		makeHandler("Put", KVServiceServer.Put),
		makeHandler("Delete", KVServiceServer.Delete),
		makeHandler("Join", KVServiceServer.Join),
		makeHandler("Status", KVServiceServer.Status),
		makeHandler("Snapshot", KVServiceServer.Snapshot),
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "proto/kv.proto",
}

// KVClient is a typed gRPC client for kv.v1.KVService.
type KVClient struct {
	cc grpc.ClientConnInterface
}

// NewKVClient constructs a KVClient bound to cc.
func NewKVClient(cc grpc.ClientConnInterface) *KVClient {
	return &KVClient{cc: cc}
}

func (c *KVClient) invoke(ctx context.Context, method string, in, out any, opts ...grpc.CallOption) error {
	allOpts := append([]grpc.CallOption{grpc.CallContentSubtype(CodecName)}, opts...)
	return c.cc.Invoke(ctx, "/kv.v1.KVService/"+method, in, out, allOpts...)
}

func (c *KVClient) Get(ctx context.Context, in *GetRequest, opts ...grpc.CallOption) (*GetResponse, error) {
	out := new(GetResponse)
	return out, c.invoke(ctx, "Get", in, out, opts...)
}

func (c *KVClient) Put(ctx context.Context, in *PutRequest, opts ...grpc.CallOption) (*PutResponse, error) {
	out := new(PutResponse)
	return out, c.invoke(ctx, "Put", in, out, opts...)
}

func (c *KVClient) Delete(ctx context.Context, in *DeleteRequest, opts ...grpc.CallOption) (*DeleteResponse, error) {
	out := new(DeleteResponse)
	return out, c.invoke(ctx, "Delete", in, out, opts...)
}

func (c *KVClient) Join(ctx context.Context, in *JoinRequest, opts ...grpc.CallOption) (*JoinResponse, error) {
	out := new(JoinResponse)
	return out, c.invoke(ctx, "Join", in, out, opts...)
}

func (c *KVClient) Status(ctx context.Context, in *StatusRequest, opts ...grpc.CallOption) (*StatusResponse, error) {
	out := new(StatusResponse)
	return out, c.invoke(ctx, "Status", in, out, opts...)
}

func (c *KVClient) Snapshot(ctx context.Context, in *SnapshotRequest, opts ...grpc.CallOption) (*SnapshotResponse, error) {
	out := new(SnapshotResponse)
	return out, c.invoke(ctx, "Snapshot", in, out, opts...)
}
