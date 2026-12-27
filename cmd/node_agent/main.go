package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/redis/go-redis/v9"
	"github.com/swe-ayush/nimbusfs/internal/store"
	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"github.com/swe-ayush/nimbusfs/services"
	"google.golang.org/grpc"
)

const initialDiskGB = 2.0

// loadNodeID returns the ID saved in dir. On the first start there is none, so
// it takes the next number from Redis and saves it.
func loadNodeID(ctx context.Context, dir, redisAddr string) (string, error) {
	path := filepath.Join(dir, "node_id")
	saved, err := os.ReadFile(path)
	if err == nil {
		if id := strings.TrimSpace(string(saved)); id != "" {
			return id, nil
		}
		return "", fmt.Errorf("%s is empty", path)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	// INCR is atomic, so no two nodes get the same number.
	num, err := rdb.Incr(ctx, "nimbusfs:global:node_counter").Result()
	if err != nil {
		return "", fmt.Errorf("get node number from Redis: %w", err)
	}
	id := fmt.Sprintf("node_%02d", num)
	return id, os.WriteFile(path, []byte(id+"\n"), 0o644)
}

func main() {
	ctx := context.Background()
	log.Println("Starting NimbusFS storage node...")

	// Bound first, so a second agent stops here instead of touching the first
	// one's storage.
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Unable to bind gRPC to :50051: %v", err)
	}

	dir := services.DefaultStorageDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatalf("Failed to create storage directory: %v", err)
	}
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	nodeID, err := loadNodeID(ctx, dir, redisAddr)
	if err != nil {
		log.Fatalf("Failed to get a node ID: %v", err)
	}

	st, err := store.OpenSQLite(ctx, filepath.Join(dir, "nimbusfs.db"))
	if err != nil {
		log.Fatalf("Failed to open the volume database: %v", err)
	}
	defer st.Close()

	engine, err := services.OpenLocalStorageManager(ctx, "vg_nimbus_global", nodeID, dir, st)
	if err != nil {
		log.Fatalf("Failed to load the volume group: %v", err)
	}
	if len(engine.VG.PhysicalDisks) == 0 {
		if err := engine.ExtendVolumeGroup(filepath.Join(dir, nodeID+".img"), initialDiskGB); err != nil {
			log.Fatalf("Failed to create the first disk: %v", err)
		}
	}
	total, free := engine.GetCapacity()
	log.Printf("[%s] Loaded %d disks and %d volumes | Total: %.2f GB | Free: %.2f GB",
		nodeID, len(engine.VG.PhysicalDisks), len(engine.VG.LogicalVolumes), total, free)

	grpcServer := grpc.NewServer()
	pb.RegisterStorageServiceServer(grpcServer, engine)

	go func() {
		log.Printf("[%s] Listening on gRPC port :50051", nodeID)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("gRPC server failed: %v", err)
		}
	}()

	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, syscall.SIGINT, syscall.SIGTERM)
	<-stopChan

	log.Printf("[%s] Shutting down...", nodeID)
	grpcServer.GracefulStop()
}
