package services

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/swe-ayush/nimbusfs/internal/store"
	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// 2 MB, exact in binary. Keeps test disks tiny.
const step = 1.0 / 512

// openEngine opens the engine on dir. close releases the database, as a stopped
// agent would.
func openEngine(t *testing.T, dir string) (m *LocalStorageManager, close func()) {
	t.Helper()
	st, err := store.OpenSQLite(context.Background(), filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	// The images go in a missing folder on purpose: the engine must create it.
	m, err = OpenLocalStorageManager(context.Background(), "vg_test", "node_test", filepath.Join(dir, "disks"), st)
	if err != nil {
		t.Fatal(err)
	}
	return m, func() { st.Close() }
}

func newEngine(t *testing.T, disks int) *LocalStorageManager {
	t.Helper()
	m, _ := openEngine(t, t.TempDir())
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

// Regression: requests that fit under the limit used to be refused when another
// request took the freshly added space before their single retry.
func TestConcurrentAllocationsAllSucceedWithinLimit(t *testing.T) {
	m := newEngine(t, 2)
	m.MaxCapacityGB = 20 * step
	o := newOrchestrator(t, m)
	o.ExpansionStepGB = 2 * step

	errs := make([]error, 12) // 12 x 1.5 = 18 of 20 steps
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			_, errs[i] = o.AllocateVolume(context.Background(), lv(string(rune('a'+i)), 1.5*step))
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("request %d: %v", i, err)
		}
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	m, closeStore := openEngine(t, dir)
	if err := m.ExtendVolumeGroup(filepath.Join(m.StorageDir, "a.img"), 2*step); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"keep", "drop"} {
		if _, err := m.CreateLogicalVolume(ctx, lv(id, step/2)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.DeleteLogicalVolume(ctx, &pb.DeleteLogicalVolumeRequest{VolumeId: "drop"}); err != nil {
		t.Fatal(err)
	}
	closeStore()

	m, closeStore = openEngine(t, dir)
	wantCapacity(t, m, 2*step, 1.5*step)
	list, err := m.ListLogicalVolumes(ctx, &pb.ListLogicalVolumesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if v := list.GetVolumes(); len(v) != 1 || v[0].GetVolumeId() != "keep" || v[0].GetSizeGb() != step/2 {
		t.Fatalf("volumes after restart = %v", v)
	}
	if _, err := m.CreateLogicalVolume(ctx, lv("keep", step/2)); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("err = %v, want AlreadyExists", err)
	}
	closeStore()

	// A missing disk must stop startup, not lead to negative free space.
	if err := os.Remove(filepath.Join(m.StorageDir, "a.img")); err != nil {
		t.Fatal(err)
	}
	st, err := store.OpenSQLite(ctx, filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := OpenLocalStorageManager(ctx, "vg_test", "node_test", m.StorageDir, st); err == nil {
		t.Fatal("expected an error with the disk missing")
	}
}

func TestDeleteFreesSpace(t *testing.T) {
	m, ctx := newEngine(t, 1), context.Background()
	for range 3 {
		if _, err := m.CreateLogicalVolume(ctx, lv("vol", step)); err != nil {
			t.Fatal(err)
		}
		if _, err := m.DeleteLogicalVolume(ctx, &pb.DeleteLogicalVolumeRequest{VolumeId: "vol"}); err != nil {
			t.Fatal(err)
		}
	}
	wantCapacity(t, m, step, step)
	_, err := m.DeleteLogicalVolume(ctx, &pb.DeleteLogicalVolumeRequest{VolumeId: "vol"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("err = %v, want NotFound", err)
	}
}
