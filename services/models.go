package services

import "sync"

type PhysicalVolume struct {
	ID        string
	FilePath  string
	SizeBytes int64
}

type VirtualLogicalVolume struct {
	ID        string
	Name      string
	SizeBytes int64
	Path      string
}

// VirtualVolumeGroup counts in whole bytes, so totals stay exact however many
// volumes come and go. Sizes are converted to GB only at the gRPC boundary.
type VirtualVolumeGroup struct {
	mu             sync.RWMutex
	Name           string
	TotalBytes     int64
	AllocatedBytes int64
	PhysicalDisks  map[string]PhysicalVolume
	LogicalVolumes map[string]*VirtualLogicalVolume
}
