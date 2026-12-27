package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/swe-ayush/nimbusfs/internal/store"
	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"github.com/swe-ayush/nimbusfs/services"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// 2 MB, exact in binary. Keeps test disks tiny.
const step = 1.0 / 512

func newTestMux(t *testing.T) http.Handler {
	t.Helper()
	dir := t.TempDir()
	st, err := store.OpenSQLite(context.Background(), filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	engine, err := services.OpenLocalStorageManager(context.Background(), "vg", "node", dir, st)
	if err != nil {
		t.Fatal(err)
	}
	engine.MaxCapacityGB = 4 * step

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, engine)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	o := services.NewOrchestrator(pb.NewStorageServiceClient(conn))
	o.ExpansionStepGB = step
	return newMux(o)
}

func TestVolumeAPI(t *testing.T) {
	mux := newTestMux(t)
	const vol = `{"id":"v1","name":"db","size_gb":0.001953125,"device_path":"./storage_pools/vg/v1"}`

	// In order: each step depends on the ones before it.
	for _, tc := range []struct {
		method, path, body string
		status             int
		want               string
	}{
		{"GET", "/api/volumes", "", 200, "[]"},
		{"POST", "/api/volumes", `{"volume_id":"v1","volume_name":"db","size_gb":0.001953125}`, 201, `"id":"v1"`},
		{"GET", "/api/volumes", "", 200, "[" + vol + "]"},
		{"POST", "/api/volumes", `{"volume_id":"v1","volume_name":"x","size_gb":0.001}`, 409, "v1 already exists"},
		{"POST", "/api/volumes", `{"volume_id":"v2","volume_name":"db","size_gb":0.001}`, 409, "named db already exists"},
		{"POST", "/api/volumes", `{"volume_id":"v2","volume_name":"y","size_gb":-1}`, 400, "positive"},
		{"POST", "/api/volumes", `{`, 400, "Invalid"},
		{"POST", "/api/volumes", `{"volume_id":"v2","volume_name":"y","size_gb":1e300}`, 507, "limit"},
		{"PUT", "/api/volumes", "", 405, ""},
		{"DELETE", "/api/volumes/v1", "", 204, ""},
		{"DELETE", "/api/volumes/v1", "", 404, "not found"},
		{"GET", "/api/volumes", "", 200, "[]"},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.want) {
			t.Errorf("%s %s %s = %d %s; want %d containing %q", tc.method, tc.path, tc.body, rec.Code, rec.Body, tc.status, tc.want)
		}
	}
}
