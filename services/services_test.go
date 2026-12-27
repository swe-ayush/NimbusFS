package services

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"

	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// 2 MB, exact in binary. Keeps test disks tiny.
const step = 1.0 / 512

func newEngine(t *testing.T, disks int) *LocalStorageManager {
	t.Helper()
	m := NewLocalStorageManager("vg_test")
	// Nested and missing on purpose: the engine must create it.
	m.StorageDir = filepath.Join(t.TempDir(), "a", "storage_devices")
	m.MaxCapacityGB = 4 * step
	for i := range disks {
		path := filepath.Join(m.StorageDir, string(rune('a'+i))+".img")
		if err := m.ExtendVolumeGroup(path, step); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

// newOrchestrator talks to the engine over real gRPC on an in-memory listener.
func newOrchestrator(t *testing.T, m *LocalStorageManager) *ClusterOrchestrator {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, m)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	o := NewOrchestrator(pb.NewStorageServiceClient(conn))
	o.ExpansionStepGB = step
	return o
}

func lv(id string, size float64) *pb.CreateLogicalVolumeRequest {
	return &pb.CreateLogicalVolumeRequest{VolumeId: id, VolumeName: id, SizeGb: size}
}

func wantCapacity(t *testing.T, m *LocalStorageManager, total, free float64) {
	t.Helper()
	gotTotal, gotFree := m.GetCapacity()
	if gotTotal != total || gotFree != free {
		t.Fatalf("capacity = %v total, %v free; want %v, %v", gotTotal, gotFree, total, free)
	}
}

func TestCreateLogicalVolumeRejections(t *testing.T) {
	m := newEngine(t, 1)
	ctx := context.Background()
	if _, err := m.CreateLogicalVolume(ctx, lv("vol", step/2)); err != nil {
		t.Fatal(err)
	}

	for name, tc := range map[string]struct {
		req  *pb.CreateLogicalVolumeRequest
		want codes.Code
	}{
		"duplicate id":   {lv("vol", step/4), codes.AlreadyExists},
		"negative size":  {lv("neg", -step), codes.InvalidArgument},
		"zero size":      {lv("zero", 0), codes.InvalidArgument},
		"empty id":       {lv("", step/4), codes.InvalidArgument},
		"path traversal": {lv("../x", step/4), codes.InvalidArgument},
		"too large":      {lv("big", step), codes.ResourceExhausted},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := m.CreateLogicalVolume(ctx, tc.req)
			if got := status.Code(err); got != tc.want {
				t.Errorf("code = %v, want %v", got, tc.want)
			}
		})
	}
	// None of the rejections may change the accounting.
	wantCapacity(t, m, step, step/2)
}

func TestExtendVolumeGroupRejections(t *testing.T) {
	m := newEngine(t, 1)
	for name, tc := range map[string]struct {
		disk string
		size float64
	}{
		"duplicate disk": {"a.img", step},
		"negative size":  {"b.img", -step},
		"over the limit": {"c.img", 4 * step},
	} {
		if err := m.ExtendVolumeGroup(filepath.Join(m.StorageDir, tc.disk), tc.size); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	wantCapacity(t, m, step, step)
}

func TestMonitorExpandsAtThreshold(t *testing.T) {
	m := newEngine(t, 1)
	o := newOrchestrator(t, m)
	ctx := context.Background()

	if _, err := o.AllocateVolume(ctx, lv("half", step/2)); err != nil {
		t.Fatal(err)
	}
	o.checkPoolCapacity(ctx) // 50% free
	wantCapacity(t, m, step, step/2)

	if _, err := o.AllocateVolume(ctx, lv("more", step*3/8)); err != nil {
		t.Fatal(err)
	}
	o.checkPoolCapacity(ctx) // 12.5% free
	wantCapacity(t, m, 2*step, step+step/8)
}

func TestMonitorBootstrapsEmptyPool(t *testing.T) {
	m := newEngine(t, 0)
	newOrchestrator(t, m).checkPoolCapacity(context.Background())
	wantCapacity(t, m, step, step)
}

func TestAllocateExpandsOnDemand(t *testing.T) {
	m := newEngine(t, 1)
	o := newOrchestrator(t, m)
	if _, err := o.AllocateVolume(context.Background(), lv("big", 2.5*step)); err != nil {
		t.Fatal(err)
	}
	wantCapacity(t, m, 3*step, step/2)
}

func TestAllocateStopsAtPoolLimit(t *testing.T) {
	m := newEngine(t, 1)
	o := newOrchestrator(t, m)
	_, err := o.AllocateVolume(context.Background(), lv("huge", 100*step))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("err = %v, want ResourceExhausted", err)
	}
	wantCapacity(t, m, step, step)
}

func TestConcurrentAllocationsNeverOvercommit(t *testing.T) {
	m := newEngine(t, 1)
	o := newOrchestrator(t, m)

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() { o.AllocateVolume(context.Background(), lv(string(rune('a'+i)), step/2)) })
	}
	wg.Wait()

	total, free := m.GetCapacity()
	if total > m.MaxCapacityGB || free < 0 {
		t.Fatalf("overcommitted: total %v, free %v", total, free)
	}
	if used := float64(len(m.VG.LogicalVolumes)) * step / 2; used != total-free {
		t.Fatalf("allocated %v but volumes add up to %v", total-free, used)
	}
}
