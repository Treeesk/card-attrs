package server

import (
	"errors"
	"io"
	"maps"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/card-attrs/core/internal/snapshot"
	pb "example.com/card-attrs/proto/core/v1"
)

type input struct {
	grpc.ServerStream
	chunks []*pb.BootstrapChunk
	err    error
	result *pb.BootstrapResponse
}

func (in *input) Recv() (*pb.BootstrapChunk, error) {
	if len(in.chunks) == 0 {
		return nil, in.err
	}
	chunk := in.chunks[0]
	in.chunks = in.chunks[1:]
	return chunk, nil
}

func (in *input) SendAndClose(r *pb.BootstrapResponse) error {
	in.result = r
	return nil
}

func catalog() *pb.InitRequest {
	return &pb.InitRequest{Keys: []*pb.Key{
		{Name: "weight_kg", Type: pb.KeyType_KEY_TYPE_FLOAT, Encoding: pb.Encoding_ENCODING_NUM},
	}}
}

func initialized(t *testing.T) *Server {
	t.Helper()
	s := New(snapshot.Disk{Dir: t.TempDir(), Partitions: 8, Keep: 2})
	req := catalog()
	if _, err := s.Init(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	req.Keys[0].Name = "changed"
	if _, err := s.Init(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("changed catalog: %v", err)
	}
	return s
}

func TestBootstrapPublishesOnlyCompleteStream(t *testing.T) {
	s := initialized(t)
	ctx := t.Context()
	first := &pb.BootstrapChunk{Rows: []*pb.Row{{Article: 42, Version: 1}, {Article: 77, Version: 5}}}
	stream := &input{chunks: []*pb.BootstrapChunk{first}, err: io.ErrUnexpectedEOF}
	if err := s.Bootstrap(stream); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("interrupted bootstrap: %v", err)
	}
	if st, err := s.Stats(ctx, nil); err != nil || st.Ready || st.ViewSwapsTotal != 0 {
		t.Fatalf("published incomplete stream: %v, %v", st, err)
	}
	second := &pb.BootstrapChunk{Rows: []*pb.Row{
		{Article: 77, Version: 5, Deleted: true},
		{Article: 42, Version: 3, Deleted: true},
		{Article: 42, Version: 2},
	}}
	stream = &input{chunks: []*pb.BootstrapChunk{first, second}, err: io.EOF}
	if err := s.Bootstrap(stream); err != nil {
		t.Fatal(err)
	}
	r := stream.result
	if r.Rows != 1 || r.Applied != 3 || !slices.Equal(r.Rejected, []uint32{2, 4}) {
		t.Fatalf("bootstrap: %v", r)
	}
	state, err := s.State(ctx, &pb.StateRequest{Article: 77})
	if err != nil || !state.Found || state.Version != 5 {
		t.Fatalf("duplicate deleted a live article: %v, %v", state, err)
	}
	out, err := s.Lookup(ctx, &pb.LookupRequest{Articles: []int64{77, 42}, Keys: []uint32{0}})
	if err != nil || !slices.Equal(out.NotFound, []uint32{1}) {
		t.Fatalf("stale update restored a deleted article: %v, %v", out, err)
	}
}

func TestOffsetsAndSnapshotMetadata(t *testing.T) {
	ctx := t.Context()
	s := initialized(t)
	if err := s.Bootstrap(&input{err: io.EOF}); err != nil {
		t.Fatal(err)
	}
	for _, partial := range []map[int32]int64{{0: 0, 1: 0}, {1: 23, 2: 7}} {
		if _, err := s.Apply(ctx, &pb.ApplyRequest{Offsets: partial}); err != nil {
			t.Fatal(err)
		}
		clear(partial)
	}
	// Отказ от неподдерживаемой строки не должен сдвинуть позицию.
	_, err := s.Apply(ctx, &pb.ApplyRequest{Rows: []*pb.Row{{Article: 42}}, Offsets: map[int32]int64{2: 8}})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("unexpected Apply result: %v", err)
	}
	want := map[int32]int64{0: 0, 1: 23, 2: 7}
	const now = 1768473668123
	wr, err := s.WriteSnapshot(ctx, &pb.WriteSnapshotRequest{NowUnixMs: now})
	if err != nil || wr.Rebased || wr.Version != 1 || !maps.Equal(wr.Offsets, want) {
		t.Fatalf("snapshot: %v, %v", wr, err)
	}
	clear(wr.Offsets)
	st, err := s.Stats(ctx, nil)
	if err != nil || st.ViewSwapsTotal != 3 || st.SnapshotUnixMs != now || !maps.Equal(st.Offsets, want) {
		t.Fatalf("stats: %v, %v", st, err)
	}
	clear(st.Offsets)
	in, err := s.Init(ctx, catalog())
	if err != nil || !in.Loaded || in.SnapshotVersion != 1 || in.SnapshotUnixMs != now || !maps.Equal(in.Offsets, want) {
		t.Fatalf("repeat init: %v, %v", in, err)
	}
	fresh := New(s.disk)
	if _, err := fresh.Init(ctx, catalog()); err != nil {
		t.Fatal(err)
	}
	snap, err := fresh.LoadSnapshot(ctx, nil)
	if err != nil || snap.Result != pb.LoadResult_LOAD_RESULT_OK || !maps.Equal(snap.Offsets, want) {
		t.Fatalf("restore offsets: %v, %v", snap, err)
	}
	clear(snap.Offsets)
	st, err = fresh.Stats(ctx, nil)
	if err != nil || !st.Ready || !maps.Equal(st.Offsets, want) || st.SnapshotUnixMs != now/1000*1000 {
		t.Fatalf("restored stats: %v, %v", st, err)
	}
}

func TestConcurrentOffsetPublication(t *testing.T) {
	s := initialized(t)
	if err := s.Bootstrap(&input{err: io.EOF}); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	done := make(chan error, 1)
	go func() {
		for i := int64(1); i <= 500; i++ {
			_, err := s.Apply(ctx, &pb.ApplyRequest{Offsets: map[int32]int64{0: i, 1: i}})
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for range 500 {
		st, err := s.Stats(ctx, nil)
		if err != nil || st.Offsets[0] != st.Offsets[1] || uint64(st.Offsets[0])+1 != st.ViewSwapsTotal {
			t.Fatalf("inconsistent view: %v, %v", st, err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st, err := s.Stats(ctx, nil)
	if err != nil || st.Offsets[0] != 500 || st.ViewSwapsTotal != 501 {
		t.Fatalf("lost update: %v, %v", st, err)
	}
}
