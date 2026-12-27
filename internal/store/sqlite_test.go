package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func openTest(t *testing.T) *SQLite {
	t.Helper()
	s, err := OpenSQLite(context.Background(), filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestIdempotencyLookup(t *testing.T) {
	s, ctx, now := openTest(t), context.Background(), time.Now()

	if _, err := s.GetIdempotentVolume(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if err := s.CreateVolumeIntent(ctx, Volume{VolumeID: "v1", Name: "db", SizeBytes: 10, NodeID: "n1", State: VolumePending, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIdempotencyKey(ctx, "key", "v1", now); err != nil {
		t.Fatal(err)
	}
	v, err := s.GetIdempotentVolume(ctx, "key")
	if err != nil {
		t.Fatal(err)
	}
	if v.VolumeID != "v1" || v.Name != "db" {
		t.Fatalf("got %+v", v)
	}
}

func TestDuplicateVolumeNameConflicts(t *testing.T) {
	s, ctx := openTest(t), context.Background()
	v := Volume{VolumeID: "v1", Name: "db", NodeID: "n1", State: VolumePending, CreatedAt: time.Now()}
	if err := s.CreateVolumeIntent(ctx, v); err != nil {
		t.Fatal(err)
	}
	v.VolumeID = "v2"
	if err := s.CreateVolumeIntent(ctx, v); !errors.Is(err, ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
}
