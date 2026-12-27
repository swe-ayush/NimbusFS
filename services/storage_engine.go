package services

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/swe-ayush/nimbusfs/internal/store"
	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultStorageDir    = "./storage_devices"
	DefaultMaxCapacityGB = 20.0

	bytesPerGB = 1 << 30
	diskExt    = ".img"
)

// toBytes rounds up, so a volume is never smaller than requested.
func toBytes(gb float64) int64 { return int64(math.Ceil(gb * bytesPerGB)) }

func toGB(b int64) float64 { return float64(b) / bytesPerGB }

type LocalStorageManager struct {
	pb.UnimplementedStorageServiceServer
	VG     *VirtualVolumeGroup
	nodeID string
	store  store.Store
	// StorageDir holds the sparse images that stand in for physical disks.
	StorageDir string
	// MaxCapacityGB caps pool growth. Sparse files can promise far more space
	// than the host has, so expansion must stop somewhere.
	MaxCapacityGB float64
}

// validateID keeps IDs safe to use as a single path element.
func validateID(id string) error {
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\:`) {
		return fmt.Errorf("invalid id %q", id)
	}
	return nil
}

// OpenLocalStorageManager rebuilds the volume group from what is on disk: the
// image files in storageDir are its physical volumes, and st lists the logical
// volumes allocated from them. st must belong to this node alone.
func OpenLocalStorageManager(ctx context.Context, vgName, nodeID, storageDir string, st store.Store) (*LocalStorageManager, error) {
	m := &LocalStorageManager{
		VG: &VirtualVolumeGroup{
			Name:           vgName,
			PhysicalDisks:  make(map[string]PhysicalVolume),
			LogicalVolumes: make(map[string]*VirtualLogicalVolume),
		},
		nodeID:        nodeID,
		store:         st,
		StorageDir:    storageDir,
		MaxCapacityGB: DefaultMaxCapacityGB,
	}

	images, err := filepath.Glob(filepath.Join(storageDir, "*"+diskExt))
	if err != nil {
		return nil, fmt.Errorf("scan %s for disks: %w", storageDir, err)
	}
	for _, path := range images {
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("inspect disk %s: %w", path, err)
		}
		m.addDisk(path, info.Size())
	}

	volumes, err := st.ListVolumes(ctx)
	if err != nil {
		return nil, fmt.Errorf("load volumes: %w", err)
	}
	for _, v := range volumes {
		m.VG.LogicalVolumes[v.VolumeID] = &VirtualLogicalVolume{
			ID: v.VolumeID, Name: v.Name, SizeBytes: v.SizeBytes, Path: v.DevicePath,
		}
		m.VG.AllocatedBytes += v.SizeBytes
	}

	if m.VG.AllocatedBytes > m.VG.TotalBytes {
		return nil, fmt.Errorf("volumes need %.2f GB but the disks in %s only hold %.2f GB: is an image file missing?",
			toGB(m.VG.AllocatedBytes), storageDir, toGB(m.VG.TotalBytes))
	}
	return m, nil
}

func (m *LocalStorageManager) addDisk(path string, sizeBytes int64) {
	id := filepath.Base(path)
	m.VG.PhysicalDisks[id] = PhysicalVolume{ID: id, FilePath: path, SizeBytes: sizeBytes}
	m.VG.TotalBytes += sizeBytes
}

func (m *LocalStorageManager) CreateVolume(ctx context.Context, req *pb.CreateVolumeRequest) (*pb.CreateVolumeResponse, error) {
	chunkID := req.GetVolumeId()
	sizeGB := req.GetSizeGb()
	chunkPath := filepath.Join(m.StorageDir, chunkID+diskExt)
	err := validateID(chunkID)
	if err == nil {
		err = m.ExtendVolumeGroup(chunkPath, sizeGB)
	}
	if err != nil {
		return &pb.CreateVolumeResponse{
			Success: false,
			Message: fmt.Sprintf("could not add disk %s: %v", chunkID, err),
		}, nil
	}

	return &pb.CreateVolumeResponse{
		Success: true,
		Message: fmt.Sprintf("Capacity Expansion Successful by volume : %s for %.2f GB", chunkID, sizeGB),
		Path:    chunkPath,
	}, nil
}

func (m *LocalStorageManager) GetStats(ctx context.Context, req *pb.GetsStatsRequest) (*pb.GetsStatsResponse, error) {
	total, free := m.GetCapacity()
	return &pb.GetsStatsResponse{
		NodeId:       m.nodeID,
		TotalSpaceGb: total,
		FreeSpaceGb:  free,
	}, nil
}

func (m *LocalStorageManager) ExtendVolumeGroup(diskPath string, sizeGB float64) error {
	m.VG.mu.Lock()
	defer m.VG.mu.Unlock()

	// Written as !(x > 0) so NaN is rejected too.
	if !(sizeGB > 0) {
		return fmt.Errorf("disk size must be positive, got %.2f GB", sizeGB)
	}
	if total := toGB(m.VG.TotalBytes); total+sizeGB > m.MaxCapacityGB {
		return fmt.Errorf("adding %.2f GB would exceed the pool limit of %.2f GB (currently %.2f GB)",
			sizeGB, m.MaxCapacityGB, total)
	}
	id := filepath.Base(diskPath)
	if _, exists := m.VG.PhysicalDisks[id]; exists {
		return fmt.Errorf("disk %s is already in the pool", id)
	}

	if err := os.MkdirAll(filepath.Dir(diskPath), 0o755); err != nil {
		return fmt.Errorf("failed to create storage directory: %w", err)
	}
	// O_EXCL: never overwrite an image that is already there.
	file, err := os.OpenFile(diskPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("failed to create mock disk %s: %w", diskPath, err)
	}
	sizeBytes := toBytes(sizeGB)
	if err := errors.Join(file.Truncate(sizeBytes), file.Close()); err != nil {
		// Left behind, it would be counted as a disk on the next start.
		os.Remove(diskPath)
		return fmt.Errorf("failed to allocate sparse space via truncate: %w", err)
	}

	m.addDisk(diskPath, sizeBytes)
	return nil
}

// CreateLogicalVolume reports failures as gRPC status codes, so callers can tell
// a full pool (ResourceExhausted, worth expanding for) from a bad request.
func (m *LocalStorageManager) CreateLogicalVolume(ctx context.Context, req *pb.CreateLogicalVolumeRequest) (*pb.CreateLogicalVolumeResponse, error) {
	id, name, sizeGB := req.GetVolumeId(), req.GetVolumeName(), req.GetSizeGb()
	if err := validateID(id); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if name == "" {
		name = id
	}
	if !(sizeGB > 0) {
		return nil, status.Errorf(codes.InvalidArgument, "size must be positive, got %.2f GB", sizeGB)
	}

	m.VG.mu.Lock()
	defer m.VG.mu.Unlock()
	if _, exists := m.VG.LogicalVolumes[id]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "volume %s already exists", id)
	}
	// The first check also keeps absurd sizes from overflowing toBytes.
	freeBytes := m.VG.TotalBytes - m.VG.AllocatedBytes
	if sizeGB > m.MaxCapacityGB || toBytes(sizeGB) > freeBytes {
		return nil, status.Errorf(codes.ResourceExhausted, "pool out of capacity: requested %.2f GB, available %.2f GB", sizeGB, toGB(freeBytes))
	}

	lv := &VirtualLogicalVolume{
		ID:        id,
		Name:      name,
		SizeBytes: toBytes(sizeGB),
		Path:      fmt.Sprintf("./storage_pools/%s/%s", m.VG.Name, id),
	}
	// Saved before it counts in memory, so a volume the client was told about is
	// always on disk. It goes straight to AVAILABLE: there is no device to wait for.
	err := m.store.CreateVolumeIntent(ctx, store.Volume{
		VolumeID:   lv.ID,
		Name:       lv.Name,
		SizeBytes:  lv.SizeBytes,
		NodeID:     m.nodeID,
		State:      store.VolumeAvailable,
		DevicePath: lv.Path,
		CreatedAt:  time.Now(),
	})
	if errors.Is(err, store.ErrConflict) {
		return nil, status.Errorf(codes.AlreadyExists, "a volume named %s already exists", name)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "save volume: %v", err)
	}
	m.VG.LogicalVolumes[id] = lv
	m.VG.AllocatedBytes += lv.SizeBytes

	log.Printf("[NODE] Isolated slice ID: %s (%s) | Size: %.2f GB | Total Node Allocation: %.2f GB",
		id, name, sizeGB, toGB(m.VG.AllocatedBytes))

	return &pb.CreateLogicalVolumeResponse{
		Success: true,
		Message: fmt.Sprintf("Successfully provisioned logical volume %s", name),
		Path:    lv.Path,
	}, nil
}

func (m *LocalStorageManager) ListLogicalVolumes(ctx context.Context, req *pb.ListLogicalVolumesRequest) (*pb.ListLogicalVolumesResponse, error) {
	m.VG.mu.RLock()
	defer m.VG.mu.RUnlock()

	resp := &pb.ListLogicalVolumesResponse{}
	for _, v := range m.VG.LogicalVolumes {
		resp.Volumes = append(resp.Volumes, &pb.LogicalVolume{
			VolumeId: v.ID, VolumeName: v.Name, SizeGb: toGB(v.SizeBytes), Path: v.Path,
		})
	}
	sort.Slice(resp.Volumes, func(i, j int) bool { return resp.Volumes[i].VolumeId < resp.Volumes[j].VolumeId })
	return resp, nil
}

// DeleteLogicalVolume returns the volume's space to the pool. The pool itself
// doesn't shrink.
func (m *LocalStorageManager) DeleteLogicalVolume(ctx context.Context, req *pb.DeleteLogicalVolumeRequest) (*pb.DeleteLogicalVolumeResponse, error) {
	m.VG.mu.Lock()
	defer m.VG.mu.Unlock()

	id := req.GetVolumeId()
	lv, exists := m.VG.LogicalVolumes[id]
	if !exists {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err := m.store.DeleteVolume(ctx, id); err != nil {
		return nil, status.Errorf(codes.Internal, "delete volume: %v", err)
	}
	delete(m.VG.LogicalVolumes, id)
	m.VG.AllocatedBytes -= lv.SizeBytes
	log.Printf("[NODE] Released volume %s | Size: %.2f GB", id, toGB(lv.SizeBytes))
	return &pb.DeleteLogicalVolumeResponse{}, nil
}

// GetCapacity returns the pool's total and free space in GB.
func (m *LocalStorageManager) GetCapacity() (total float64, free float64) {
	m.VG.mu.RLock()
	defer m.VG.mu.RUnlock()
	return toGB(m.VG.TotalBytes), toGB(m.VG.TotalBytes - m.VG.AllocatedBytes)
}
