// Package store persists NimbusFS state in tables for nodes, volumes and
// idempotency keys. Each node agent keeps its own database and uses the volume
// table to remember its allocations across restarts. The node and idempotency
// tables are for a future multi-node control plane and aren't used yet.
package store

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrConflict covers unique constraint violations, e.g. duplicate volume name.
	ErrConflict = errors.New("conflict")
)

// NodeState mirrors pb.NodeState, kept as a string so the store doesn't import
// protobuf types.
type NodeState string

const (
	NodeReady       NodeState = "READY"
	NodeDegraded    NodeState = "DEGRADED"
	NodeUnreachable NodeState = "UNREACHABLE"
	NodeDraining    NodeState = "DRAINING"
)

type VolumeState string

const (
	// VolumePending means intent is written but the node hasn't confirmed yet.
	VolumePending   VolumeState = "PENDING"
	VolumeAvailable VolumeState = "AVAILABLE"
	VolumeAttached  VolumeState = "ATTACHED"
	VolumeDeleting  VolumeState = "DELETING"
	VolumeError     VolumeState = "ERROR"
)

type Node struct {
	NodeID         string
	GRPCEndpoint   string
	NBDEndpoint    string
	State          NodeState
	TotalBytes     int64
	AllocatedBytes int64
	FreeBytes      int64
	PVCount        int32
	Driver         string
	LastHeartbeat  time.Time
	LastSequence   int64
	RegisteredAt   time.Time
}

// FreeRatio returns 0 for an empty pool so an uninitialized node never looks
// like the best placement target.
func (n Node) FreeRatio() float64 {
	if n.TotalBytes <= 0 {
		return 0
	}
	return float64(n.FreeBytes) / float64(n.TotalBytes)
}

type Volume struct {
	VolumeID   string
	Name       string
	SizeBytes  int64
	NodeID     string
	State      VolumeState
	DevicePath string
	CreatedAt  time.Time
	AttachedAt *time.Time
}

type Store interface {
	// nodes
	UpsertNode(ctx context.Context, n Node) error
	// RecordHeartbeat returns ErrNotFound if the node was never registered,
	// which tells the agent to re-register.
	RecordHeartbeat(ctx context.Context, nodeID string, total, allocated, free int64, pvCount int32, sequence int64, at time.Time) error
	GetNode(ctx context.Context, nodeID string) (Node, error)
	ListNodes(ctx context.Context) ([]Node, error)
	SetNodeState(ctx context.Context, nodeID string, state NodeState) error

	// volumes

	// CreateVolumeIntent writes a PENDING row before the node is told to create
	// anything, so a crash mid-request leaves a record to reconcile instead of an
	// orphaned block device.
	CreateVolumeIntent(ctx context.Context, v Volume) error
	SetVolumeState(ctx context.Context, volumeID string, state VolumeState, devicePath string) error
	GetVolume(ctx context.Context, volumeID string) (Volume, error)
	GetVolumeByName(ctx context.Context, name string) (Volume, error)
	ListVolumes(ctx context.Context) ([]Volume, error)
	ListVolumesByNode(ctx context.Context, nodeID string) ([]Volume, error)
	DeleteVolume(ctx context.Context, volumeID string) error
	// SumAllocatedByNode counts PENDING rows too. Leaving them out lets two
	// concurrent creates both get scheduled onto a node with room for one.
	SumAllocatedByNode(ctx context.Context) (map[string]int64, error)

	// idempotency

	// GetIdempotentVolume returns the volume a previous request with this key
	// created, or ErrNotFound.
	GetIdempotentVolume(ctx context.Context, key string) (Volume, error)
	PutIdempotencyKey(ctx context.Context, key, volumeID string, at time.Time) error

	Close() error
}
