// Package server связывает протокол ядра с неизменяемым колоночным хранилищем.
package server

import (
	"context"
	"errors"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/card-attrs/core/internal/query"
	"example.com/card-attrs/core/internal/snapshot"
	"example.com/card-attrs/core/internal/store"
	pb "example.com/card-attrs/proto/core/v1"
)

// После публикации все поля view, включая карту offsets, доступны только для чтения.
type view struct {
	keys            []*pb.Key
	hash            string
	base            *store.Base
	offsets         map[int32]int64
	swaps           uint64
	snapshotVersion int64
	snapshotMS      int64
}

type Server struct {
	pb.UnimplementedCoreServer
	disk    snapshot.Disk
	writer  sync.Mutex
	current atomic.Pointer[view]
}

func New(disk snapshot.Disk) *Server {
	return &Server{disk: disk}
}

func (s *Server) Init(_ context.Context, req *pb.InitRequest) (*pb.InitResponse, error) {
	s.writer.Lock()
	defer s.writer.Unlock()

	v := s.current.Load()
	if v == nil {
		hash, err := schemaHash(req.GetKeys())
		if err != nil {
			return nil, err
		}
		v = &view{keys: proto.CloneOf(req).Keys, hash: hash}
		s.current.Store(v)
	} else if !sameCatalog(v.keys, req.GetKeys()) {
		return nil, status.Error(codes.FailedPrecondition, "catalog already initialized with different keys")
	}
	return &pb.InitResponse{
		SchemaHash: v.hash, Loaded: v.base != nil, Offsets: maps.Clone(v.offsets),
		SnapshotVersion: v.snapshotVersion, SnapshotUnixMs: v.snapshotMS,
	}, nil
}

func (s *Server) ready() (*view, error) {
	v := s.current.Load()
	if v == nil || v.base == nil {
		return nil, status.Error(codes.FailedPrecondition, "dataset not loaded")
	}
	return v, nil
}

func (s *Server) LoadSnapshot(context.Context, *pb.LoadSnapshotRequest) (*pb.LoadSnapshotResponse, error) {
	s.writer.Lock()
	defer s.writer.Unlock()
	v := s.current.Load()
	if v == nil {
		return nil, status.Error(codes.FailedPrecondition, "catalog not initialized")
	}
	if v.base != nil {
		return nil, status.Error(codes.FailedPrecondition, "dataset already loaded")
	}
	base, resp := s.disk.Load(v.keys, v.hash)
	if base == nil {
		return resp, nil
	}
	next := *v
	next.base, next.offsets, next.swaps = base, maps.Clone(resp.Offsets), 1
	next.snapshotVersion, next.snapshotMS = resp.Version, resp.CreatedUnixMs
	if !s.current.CompareAndSwap(v, &next) {
		return nil, status.Error(codes.FailedPrecondition, "dataset already loaded")
	}
	return resp, nil
}

func (s *Server) Bootstrap(stream grpc.ClientStreamingServer[pb.BootstrapChunk, pb.BootstrapResponse]) error {
	start := time.Now()
	v := s.current.Load()
	if v == nil {
		return status.Error(codes.FailedPrecondition, "catalog not initialized")
	}
	if v.base != nil {
		return status.Error(codes.FailedPrecondition, "dataset already loaded")
	}
	rows := make(map[int64]*pb.Row)
	resp := &pb.BootstrapResponse{}
	var pos uint32
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		for _, row := range chunk.Rows {
			if row == nil {
				return status.Errorf(codes.InvalidArgument, "missing row at position %d", pos)
			}
			if prev := rows[row.Article]; prev == nil || row.Version > prev.Version {
				rows[row.Article] = row
				resp.Applied++
			} else {
				resp.Rejected = append(resp.Rejected, pos)
			}
			pos++
		}
	}
	base, err := store.New(v.keys, rows)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	// Два одновременных потока не должны перезаписать результат друг друга.
	// До первой публикации другие писатели не могут получить готовую базу.
	next := *v
	next.base, next.offsets, next.swaps = base, make(map[int32]int64), 1
	if !s.current.CompareAndSwap(v, &next) {
		return status.Error(codes.FailedPrecondition, "dataset already loaded")
	}
	resp.Rows = base.Live()
	resp.DurationUs = time.Since(start).Microseconds()
	return stream.SendAndClose(resp)
}

func (s *Server) Lookup(_ context.Context, req *pb.LookupRequest) (*pb.LookupResponse, error) {
	v, err := s.ready()
	if err != nil {
		return nil, err
	}
	return query.Lookup(v.base, v.keys, req)
}

func (s *Server) State(_ context.Context, req *pb.StateRequest) (*pb.StateResponse, error) {
	v, err := s.ready()
	if err != nil {
		return nil, err
	}
	return query.State(v.base, req.GetArticle()), nil
}

func (s *Server) Apply(_ context.Context, req *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	s.writer.Lock()
	defer s.writer.Unlock()
	v, err := s.ready()
	if err != nil {
		return nil, err
	}
	if len(req.GetRows()) != 0 {
		return nil, status.Error(codes.Unimplemented, "applying event rows requires stage 3")
	}
	next := *v
	next.offsets = maps.Clone(v.offsets)
	maps.Copy(next.offsets, req.GetOffsets())
	next.swaps++
	s.current.Store(&next)
	return &pb.ApplyResponse{Rows: v.base.Live()}, nil
}

func (s *Server) WriteSnapshot(_ context.Context, req *pb.WriteSnapshotRequest) (*pb.WriteSnapshotResponse, error) {
	s.writer.Lock()
	defer s.writer.Unlock()
	start := time.Now()
	v, err := s.ready()
	if err != nil {
		return nil, err
	}
	version, err := s.disk.Write(v.base, v.hash, v.offsets, req.GetNowUnixMs())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "write snapshot: %v", err)
	}
	next := *v
	next.snapshotVersion, next.snapshotMS = version, req.GetNowUnixMs()
	s.current.Store(&next)
	return &pb.WriteSnapshotResponse{
		Version: version, Rows: v.base.Live(), Files: uint32(s.disk.Partitions),
		Offsets: maps.Clone(v.offsets), DatasetRows: v.base.Live(),
		DurationUs: time.Since(start).Microseconds(),
	}, nil
}

func (s *Server) Stats(context.Context, *pb.StatsRequest) (*pb.StatsResponse, error) {
	v := s.current.Load()
	if v == nil || v.base == nil {
		return &pb.StatsResponse{}, nil
	}
	return &pb.StatsResponse{
		Ready: true, DatasetRows: v.base.Live(), BaseRows: int64(v.base.Len()),
		ColumnBytes: v.base.ColumnBytes(), ViewSwapsTotal: v.swaps, Offsets: maps.Clone(v.offsets),
		SnapshotVersion: v.snapshotVersion, SnapshotUnixMs: v.snapshotMS,
	}, nil
}
