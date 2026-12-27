package services

import (
	"context"
	"fmt"
	"log"
	"math"
	"sync"
	"time"

	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// The pool grows once free space is at or below this share of the total.
	lowSpacePercent = 20.0
	defaultStepGB   = 2.0
)

type ClusterOrchestrator struct {
	storageClient pb.StorageServiceClient
	// ExpansionStepGB is the unit the pool grows by.
	ExpansionStepGB float64
	// expandMu makes "check capacity, then expand" one step, so the monitor and
	// concurrent requests don't each add disks for the same shortage.
	expandMu sync.Mutex
}

func NewOrchestrator(client pb.StorageServiceClient) *ClusterOrchestrator {
	return &ClusterOrchestrator{
		storageClient:   client,
		ExpansionStepGB: defaultStepGB,
	}
}

// Background job to monitor storage pool metrics
func (o *ClusterOrchestrator) StartCapacityMonitor(ctx context.Context, checkInterval time.Duration) {
	ticker := time.NewTicker(checkInterval)
	log.Println("[ORCHESTRATOR] Background capacity pool monitor successfully started...")

	go func() {
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				o.checkPoolCapacity(ctx)
			}
		}
	}()
}

func (o *ClusterOrchestrator) checkPoolCapacity(ctx context.Context) {
	o.expandMu.Lock()
	defer o.expandMu.Unlock()

	stats, err := o.storageClient.GetStats(ctx, &pb.GetsStatsRequest{})
	if err != nil {
		log.Printf("[ORCHESTRATOR ERROR] Failed to fetch pool metrics: %v", err)
		return
	}

	// Bootstrap edge case: if the global pool returns zero capacity, kickstart it with an initial slice
	if stats.TotalSpaceGb == 0 {
		log.Printf("[ORCHESTRATOR] Pool reports 0 GB capacity. Initializing first expansion track...")
		o.logExpansionError(o.expandPool(ctx, o.ExpansionStepGB))
		return
	}

	freePercent := (stats.FreeSpaceGb / stats.TotalSpaceGb) * 100
	log.Printf("[POOL UPDATE] Node: %s | Total: %.2f GB | Free: %.2f GB (%.2f%% free)",
		stats.NodeId, stats.TotalSpaceGb, stats.FreeSpaceGb, freePercent)

	if freePercent <= lowSpacePercent {
		log.Printf("[🚨 THRESHOLD BREACHED] Pool %s running low! Initiating auto-provisioning...", stats.NodeId)
		o.logExpansionError(o.expandPool(ctx, o.ExpansionStepGB))
	}
}

// AllocateVolume creates a logical volume, growing the pool first if the request
// doesn't fit. The monitor alone can't cover that case: a pool can sit above the
// threshold and still be too small for one large request.
func (o *ClusterOrchestrator) AllocateVolume(ctx context.Context, req *pb.CreateLogicalVolumeRequest) (*pb.CreateLogicalVolumeResponse, error) {
	// A loop, because another request can take the new space before we do. It
	// ends when the volume fits, the pool hits its limit, or ctx expires.
	for {
		resp, err := o.storageClient.CreateLogicalVolume(ctx, req)
		if status.Code(err) != codes.ResourceExhausted {
			return resp, err
		}
		if err := o.ensureFree(ctx, req.GetSizeGb()); err != nil {
			return nil, err
		}
	}
}

func (o *ClusterOrchestrator) ListVolumes(ctx context.Context) ([]*pb.LogicalVolume, error) {
	resp, err := o.storageClient.ListLogicalVolumes(ctx, &pb.ListLogicalVolumesRequest{})
	return resp.GetVolumes(), err
}

func (o *ClusterOrchestrator) DeleteVolume(ctx context.Context, id string) error {
	_, err := o.storageClient.DeleteLogicalVolume(ctx, &pb.DeleteLogicalVolumeRequest{VolumeId: id})
	return err
}

// ensureFree expands the pool, in whole steps, until neededGB is free.
func (o *ClusterOrchestrator) ensureFree(ctx context.Context, neededGB float64) error {
	o.expandMu.Lock()
	defer o.expandMu.Unlock()

	stats, err := o.storageClient.GetStats(ctx, &pb.GetsStatsRequest{})
	if err != nil {
		return err
	}
	shortfall := neededGB - stats.GetFreeSpaceGb()
	if shortfall <= 0 {
		return nil // someone else already expanded
	}
	growBy := math.Ceil(shortfall/o.ExpansionStepGB) * o.ExpansionStepGB
	log.Printf("[ON-DEMAND EXPANSION] Request needs %.2f GB, %.2f GB free. Growing pool by %.2f GB", neededGB, stats.GetFreeSpaceGb(), growBy)
	return o.expandPool(ctx, growBy)
}

// expandPool adds one disk to the pool. Callers must hold expandMu.
func (o *ClusterOrchestrator) expandPool(ctx context.Context, sizeGB float64) error {
	resp, err := o.storageClient.CreateVolume(ctx, &pb.CreateVolumeRequest{
		VolumeId: fmt.Sprintf("chunk_auto_%d", time.Now().UnixNano()),
		SizeGb:   sizeGB,
	})
	if err != nil {
		return err
	}
	if !resp.GetSuccess() {
		return status.Error(codes.ResourceExhausted, resp.GetMessage())
	}
	log.Printf("[EXPANSION SUCCESS] Pool scaled up by %.2f GB. Disk: %s", sizeGB, resp.GetPath())
	return nil
}

func (o *ClusterOrchestrator) logExpansionError(err error) {
	if err != nil {
		log.Printf("[EXPANSION FAILED] %v", err)
	}
}
