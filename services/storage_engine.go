package services

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultStorageDir    = "./storage_devices"
	DefaultMaxCapacityGB = 20.0
)

type LocalStorageManager struct{
	pb.UnimplementedStorageServiceServer
	VG *VirtualVolumeGroup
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

func NewLocalStorageManager(name string) *LocalStorageManager{
	return &LocalStorageManager{
		VG : &VirtualVolumeGroup{
			Name: name,
			PhysicalDisks: make(map[string]PhysicalVolume),
			LogicalVolumes: make(map[string]*VirtualLogicalVolume),
		},
		StorageDir: DefaultStorageDir,
		MaxCapacityGB: DefaultMaxCapacityGB,
	}
}

func (m *LocalStorageManager) CreateVolume(ctx context.Context, req *pb.CreateVolumeRequest) (*pb.CreateVolumeResponse, error) {
	chunkID := req.GetVolumeId()
	sizeGB := req.GetSizeGb()
	chunkPath := filepath.Join(m.StorageDir, chunkID+".img")
	err := validateID(chunkID)
	if err == nil {
		err = m.ExtendVolumeGroup(chunkPath, sizeGB)
	}
	if err != nil {
		return &pb.CreateVolumeResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to accomodate chunk:%s in the pool : %v", chunkID, err),
			Path: "",
		}, nil
	}

	return &pb.CreateVolumeResponse{
		Success: true,
		Message: fmt.Sprintf("Capacity Expansion Successful by volume : %s for %.2f GB", chunkID, sizeGB),
		Path: chunkPath,
	}, nil
}

func (m *LocalStorageManager) GetStats(ctx context.Context, req *pb.GetsStatsRequest) (*pb.GetsStatsResponse, error) {
	total, free := m.GetCapacity()
	return &pb.GetsStatsResponse{
		NodeId: m.VG.Name,
		TotalSpaceGb: total,
		FreeSpaceGb: free,
	}, nil
}

func (m *LocalStorageManager) ExtendVolumeGroup(diskPath string, sizeGB float64) error{
	m.VG.mu.Lock()
	defer m.VG.mu.Unlock()

	// Written as !(x > 0) so NaN is rejected too.
	if !(sizeGB > 0) {
		return fmt.Errorf("disk size must be positive, got %.2f GB", sizeGB)
	}
	if m.VG.TotalCapacity+sizeGB > m.MaxCapacityGB {
		return fmt.Errorf("adding %.2f GB would exceed the pool limit of %.2f GB (currently %.2f GB)",
			sizeGB, m.MaxCapacityGB, m.VG.TotalCapacity)
	}
	id := filepath.Base(diskPath)
	if _, exists := m.VG.PhysicalDisks[id]; exists {
		return fmt.Errorf("disk %s is already in the pool", id)
	}

	if err := os.MkdirAll(filepath.Dir(diskPath), 0o755); err != nil {
		return fmt.Errorf("failed to create storage directory: %w", err)
	}
	file, err := os.Create(diskPath)
	if err != nil {
		return fmt.Errorf("failed to create mock disk %s: %w", diskPath, err)
	}

	defer file.Close()
	sizeInBytes := uint64(sizeGB * 1024 * 1024 * 1024)
	err = file.Truncate(int64(sizeInBytes))
	if err != nil {
		return fmt.Errorf("failed to allocate sparse space via truncate: %w", err)
	}

	m.VG.PhysicalDisks[id] = PhysicalVolume{
		ID: id,
		FilePath: diskPath,
		SizeGB: sizeGB,
	}

	m.VG.TotalCapacity += sizeGB

	return nil
}

// CreateLogicalVolume reports failures as gRPC status codes, so callers can tell
// a full pool (ResourceExhausted, worth expanding for) from a bad request.
func (m *LocalStorageManager) CreateLogicalVolume(ctx context.Context, req *pb.CreateLogicalVolumeRequest) (*pb.CreateLogicalVolumeResponse, error){
	if err := validateID(req.GetVolumeId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !(req.GetSizeGb() > 0) {
		return nil, status.Errorf(codes.InvalidArgument, "size must be positive, got %.2f GB", req.GetSizeGb())
	}

	m.VG.mu.Lock()
	defer m.VG.mu.Unlock()
	if _, exists := m.VG.LogicalVolumes[req.GetVolumeId()]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "volume %s already exists", req.GetVolumeId())
	}
	freeSpace := m.VG.TotalCapacity - m.VG.AllocatedSpace
	requestedSizeGB := req.GetSizeGb()
	if requestedSizeGB > freeSpace {
		return nil, status.Errorf(codes.ResourceExhausted, "pool out of capacity: requested %.2f GB, available %.2f GB", requestedSizeGB, freeSpace)
	}

	m.VG.AllocatedSpace += requestedSizeGB
	virtualPath := fmt.Sprintf("./storage_pools/%s/%s", m.VG.Name, req.GetVolumeId())
	if m.VG.LogicalVolumes == nil {
		m.VG.LogicalVolumes = make(map[string]*VirtualLogicalVolume)
	}

	m.VG.LogicalVolumes[req.GetVolumeId()] = &VirtualLogicalVolume{
		ID: req.GetVolumeId(),
		Name: req.GetVolumeName(),
		SizeGB: req.GetSizeGb(),
		Path: virtualPath,
	}

	log.Printf("[NODE] Isolated slice ID: %s (%s) | Size: %.2f GB | Total Node Allocation: %.2f GB", 
		req.GetVolumeId(), req.GetVolumeName(), req.GetSizeGb(), m.VG.AllocatedSpace)

	return &pb.CreateLogicalVolumeResponse{
		Success: true,
		Message: fmt.Sprintf("Successfully provisioned logical volume %s", req.GetVolumeName()),
		Path:    virtualPath,
	}, nil
}

func (m *LocalStorageManager) GetCapacity() (total float64, free float64){
	m.VG.mu.RLock()
	defer m.VG.mu.RUnlock()

	freeSpace := m.VG.TotalCapacity - m.VG.AllocatedSpace
	return m.VG.TotalCapacity, freeSpace
}