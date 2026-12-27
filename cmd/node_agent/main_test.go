package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestSavedNodeIDIsReusedWithoutRedis(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "node_id"), []byte("node_07\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	id, err := loadNodeID(context.Background(), dir, "127.0.0.1:1") // nothing listens here
	if err != nil || id != "node_07" {
		t.Fatalf("got %q, %v; want node_07", id, err)
	}
}
