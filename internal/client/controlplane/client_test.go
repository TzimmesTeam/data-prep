package controlplane

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	pb "github.com/TzimmesTeam/data-prep/internal/snapshotv1"
)

type stubServer struct {
	pb.UnimplementedSnapshotServiceServer
	calls atomic.Int32
}

func (s *stubServer) NotifyPrepared(ctx context.Context, r *pb.NotifyPreparedRequest) (*pb.NotifyPreparedResponse, error) {
	n := s.calls.Add(1)
	if _, ok := ctx.Deadline(); !ok {
		return nil, status.Error(codes.InvalidArgument, "missing deadline")
	}
	if !proto.Equal(r, &pb.NotifyPreparedRequest{SnapshotId: "abc", PreparedUri: "s3://bucket/key", SourceVersionId: "v1", SourceEtag: "tag", ReportDttm: "2026-01-02", EmptySnapshot: true}) {
		return nil, status.Error(codes.InvalidArgument, "bad request")
	}
	switch n {
	case 1:
		return nil, status.Error(codes.Unavailable, "busy")
	case 2:
		return &pb.NotifyPreparedResponse{RunId: "run"}, nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "conflict")
	}
}

func TestNotifyOverGRPC(t *testing.T) {
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	stub := &stubServer{}
	pb.RegisterSnapshotServiceServer(s, stub)
	go func() { _ = s.Serve(l) }()
	defer s.Stop()
	c, err := New(Config{GRPCAddress: l.Addr().String(), Timeout: 3 * time.Second, MaxAttempts: 3, RetryDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	in := &models.Callback{SnapshotID: "abc", PreparedURI: "s3://bucket/key", SourceVersionID: "v1", SourceETag: "tag", ReportDate: "2026-01-02", Empty: true}
	if notifyErr := c.Notify(t.Context(), in); notifyErr != nil {
		t.Fatal(notifyErr)
	}
	if conflict := c.Notify(t.Context(), in); status.Code(conflict) != codes.FailedPrecondition || stub.calls.Load() != 3 {
		t.Fatalf("unexpected retries: calls=%d, err=%v", stub.calls.Load(), conflict)
	}
}
