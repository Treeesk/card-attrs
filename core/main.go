package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"example.com/card-attrs/core/internal/server"
	"example.com/card-attrs/core/internal/snapshot"
	pb "example.com/card-attrs/proto/core/v1"
)

func main() {
	var level slog.Level
	if err := level.UnmarshalText([]byte(os.Getenv("LOG_LEVEL"))); err != nil {
		level = slog.LevelInfo
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				a.Key = "ts"
			}
			return a
		},
	})))
	if err := run(); err != nil {
		slog.Error("core failed", "event", "core_failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	disk, err := diskConfig()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", env("CORE_LISTEN", ":9090"))
	if err != nil {
		return err
	}
	// Тот же предел для потоковых чанков и батчей, что у клиента coregrpc.
	const maxMsgBytes = 64 << 20
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(maxMsgBytes), grpc.MaxSendMsgSize(maxMsgBytes))
	pb.RegisterCoreServer(srv, server.New(disk))
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	slog.Info("core listening", "event", "core_started", "addr", listener.Addr().String())
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Оставляем запас до принудительной остановки контейнера через 12 секунд.
		stopped := make(chan struct{})
		go func() {
			srv.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
			return <-done
		case <-time.After(11 * time.Second):
			return fmt.Errorf("shutdown timeout")
		}
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func diskConfig() (snapshot.Disk, error) {
	partitions, err := strconv.Atoi(env("PARTITIONS", "16"))
	if err != nil || partitions <= 0 || partitions > 1000 {
		return snapshot.Disk{}, fmt.Errorf("PARTITIONS must be between 1 and 1000")
	}
	keep, err := strconv.Atoi(env("SNAPSHOT_KEEP", "3"))
	if err != nil || keep <= 0 {
		return snapshot.Disk{}, fmt.Errorf("SNAPSHOT_KEEP must be positive")
	}
	return snapshot.Disk{
		Dir:        env("SNAPSHOT_DIR", "/data/snapshots"),
		Partitions: partitions, Keep: keep,
	}, nil
}
