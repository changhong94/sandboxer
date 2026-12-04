package restore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPreparedDeltaSharingLeaseAndEviction(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cache := filepath.Join(root, "cache")
	parentPath := filepath.Join(root, "parent")
	os.WriteFile(parentPath, bytes.Repeat([]byte{7}, 4096), 0400)
	parent, err := os.Open(parentPath)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	p := &privateLocalPlan{files: []*os.File{parent}, extents: [][4]uint64{{0, 4096, 0, 0}}, missing: [][2]uint64{{4096, 4096}}}
	s := &deltaTestSource{}
	q, closeA, err := prepareDeltaPlan(ctx, root, cache, "snapshot:key:size", s, 8192, 8192, p, true)
	if err != nil {
		t.Fatal(err)
	}
	defer closeA()
	if len(q.missing) != 0 || q.files[0] != parent || len(q.extents) != 2 {
		t.Fatal("lost parent or incomplete mapping")
	}
	// Reuse must not read the source at all, even when it now fails authentication.
	s.fail = true
	q2, closeB, err := prepareDeltaPlan(ctx, root, cache, "snapshot:key:size", s, 8192, 8192, p, false)
	if err != nil || len(q2.missing) != 0 {
		t.Fatalf("reuse: %v", err)
	}
	a, _ := q.files[1].Stat()
	b, _ := q2.files[1].Stat()
	if !os.SameFile(a, b) {
		t.Fatal("duplicate delta inode")
	}
	var stat unix.Stat_t
	unix.Fstat(int(q.files[1].Fd()), &stat)
	if stat.Blocks*512 > 4096 {
		t.Fatal("materialized parent bytes")
	}
	// Private writes cannot change the shared delta or another instance.
	m, err := unix.Mmap(int(q.files[1].Fd()), 4096, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	m[0] = 99
	buf := make([]byte, 1)
	q2.files[1].ReadAt(buf, 4096)
	if buf[0] != 1 {
		t.Fatal("CoW isolation")
	}
	unix.Munmap(m)
	// A third identity may not evict a leased entry to fit a smaller budget.
	s.fail = false
	miss, release, err := prepareDeltaPlan(ctx, root, cache, "other:key:size", s, 8192, 4096, p, true)
	release()
	if err != nil || len(miss.missing) == 0 {
		t.Fatalf("evicted active material: %v", err)
	}
	closeB()
	closeA()
	q3, closeC, err := prepareDeltaPlan(ctx, root, cache, "other:key:size", s, 8192, 4096, p, true)
	if err != nil {
		t.Fatal(err)
	}
	defer closeC()
	if len(q3.missing) != 0 {
		t.Fatal("released material not reclaimable")
	}
	miss, release, err = prepareDeltaPlan(ctx, root, cache, "snapshot:key:size", s, 8192, 4096, p, false)
	release()
	if err != nil || len(miss.missing) == 0 {
		t.Fatal("evicted identity unexpectedly hit")
	}
}

func TestPreparedDeltaAuthenticationFailureNotPublished(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "cache")
	path := filepath.Join(root, "parent")
	os.WriteFile(path, make([]byte, 4096), 0400)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p := &privateLocalPlan{files: []*os.File{f}, extents: [][4]uint64{{0, 4096, 0, 0}}, missing: [][2]uint64{{4096, 4096}}}
	_, release, err := prepareDeltaPlan(context.Background(), root, cache, "failed:key:size", &deltaTestSource{fail: true}, 8192, 8192, p, true)
	release()
	if err == nil {
		t.Fatal("ignored authentication error")
	}
	files, _ := filepath.Glob(filepath.Join(cache, "*.ram"))
	if len(files) != 0 {
		t.Fatal("published unauthenticated bytes")
	}
}

func TestPreparedDeltaOrdersInterleavedExtents(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "parent")
	if err := os.WriteFile(path, make([]byte, 4096), 0400); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p := &privateLocalPlan{files: []*os.File{f}, extents: [][4]uint64{{4096, 4096, 0, 0}}, missing: [][2]uint64{{0, 4096}}}
	q, release, err := prepareDeltaPlan(context.Background(), root, filepath.Join(root, "cache"), "ordered:key:size", &deltaTestSource{}, 8192, 8192, p, true)
	defer release()
	if err != nil {
		t.Fatal(err)
	}
	if len(q.extents) != 2 || q.extents[0][0] != 0 || q.extents[1][0] != 4096 {
		t.Fatalf("invalid wire order: %v", q.extents)
	}
}
