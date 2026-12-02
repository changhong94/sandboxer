package restore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
	"golang.org/x/sys/unix"
)

type templateTestSource struct{ fail bool }

func (s templateTestSource) RunAt(off, limit uint64) (sparse.Run, error) {
	if s.fail {
		return nil, errors.New("source read failure")
	}
	return templateTestRun{off, off + limit}, nil
}

type templateTestRun struct{ begin, end uint64 }

func (r templateTestRun) Offset() uint64       { return r.begin }
func (r templateTestRun) End() uint64          { return r.end }
func (r templateTestRun) Kind() sparse.RunKind { return sparse.Data }
func (r templateTestRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	for i := range b {
		b[i] = byte((r.begin + off + uint64(i)) % 251)
	}
	return len(b), nil
}
func templateTestDirs(t *testing.T) (string, string) {
	t.Helper()
	root, err := os.MkdirTemp("/dev/shm", "kuasar-template-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	dir := filepath.Join(root, "run")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return root, dir
}
func TestTemplateMemoryCoWAndReuse(t *testing.T) {
	root, dir := templateTestDirs(t)
	ok, err := prepareTemplateMemory(context.Background(), root, dir, "authenticated-A", templateTestSource{}, 8192)
	if err != nil || !ok {
		t.Fatalf("prepare=%v %v", ok, err)
	}
	p := filepath.Join(dir, "memory-ranges")
	before, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	fd, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	mapped, err := unix.Mmap(int(fd.Fd()), 0, 8192, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	mapped[0] = 255
	unix.Munmap(mapped)
	after, _ := os.ReadFile(p)
	if !bytes.Equal(before, after) {
		t.Fatal("private write changed shared template")
	}
	other := filepath.Join(root, "other")
	os.Mkdir(other, 0700)
	ok, err = prepareTemplateMemory(context.Background(), root, other, "authenticated-A", templateTestSource{fail: true}, 8192)
	if err != nil || !ok {
		t.Fatalf("cached restore unexpectedly read source: %v", err)
	}
	same, _ := os.ReadFile(filepath.Join(other, "memory-ranges"))
	if !bytes.Equal(before, same) {
		t.Fatal("cache contents changed")
	}
}
func TestTemplateMemoryFailureDoesNotPublish(t *testing.T) {
	root, dir := templateTestDirs(t)
	if _, err := prepareTemplateMemory(context.Background(), root, dir, "failed", templateTestSource{fail: true}, 8192); err == nil {
		t.Fatal("failure accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "memory-ranges")); !os.IsNotExist(err) {
		t.Fatal("failed image published")
	}
	ok, err := prepareTemplateMemory(context.Background(), root, dir, "zero", uffd.ZeroSource{}, 8192)
	if err != nil || !ok {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "memory-ranges"))
	if !bytes.Equal(b, make([]byte, 8192)) {
		t.Fatal("zero hole changed")
	}
}

func TestTemplateMemoryBudgetDoesNotEvictPinnedVM(t *testing.T) {
	root, a := templateTestDirs(t)
	b := filepath.Join(root, "b")
	os.Mkdir(b, 0700)
	ok, err := prepareTemplateMemoryBudget(context.Background(), root, a, "A", templateTestSource{}, 8192, 8192)
	if err != nil || !ok {
		t.Fatal(err)
	}
	ok, err = prepareTemplateMemoryBudget(context.Background(), root, b, "B", templateTestSource{}, 8192, 8192)
	if err != nil || ok {
		t.Fatalf("pinned cache exceeded budget: %t %v", ok, err)
	}
	if err := os.Remove(filepath.Join(a, "memory-ranges")); err != nil {
		t.Fatal(err)
	}
	ok, err = prepareTemplateMemoryBudget(context.Background(), root, b, "B", templateTestSource{}, 8192, 8192)
	if err != nil || !ok {
		t.Fatalf("idle cache not reclaimable: %t %v", ok, err)
	}
}

func TestTemplatePreparationDoesNotChurnBoundedCache(t *testing.T) {
	root, a := templateTestDirs(t)
	b := filepath.Join(root, "b")
	if err := os.Mkdir(b, 0700); err != nil {
		t.Fatal(err)
	}
	ok, err := prepareTemplateMemoryBudget(context.Background(), root, a, "A", templateTestSource{}, 8192, 8192)
	if err != nil || !ok {
		t.Fatalf("first admission: %t %v", ok, err)
	}
	if err := os.Remove(filepath.Join(a, "memory-ranges")); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), templatePreparationOnly{}, true)
	ok, err = prepareTemplateMemoryBudget(ctx, root, b, "B", templateTestSource{}, 8192, 8192)
	if err != nil || ok {
		t.Fatalf("background preparation evicted existing entry: %t %v", ok, err)
	}
	// A still exists: a cache hit must succeed even with an unreadable source.
	ok, err = prepareTemplateMemoryBudget(ctx, root, a, "A", templateTestSource{fail: true}, 8192, 8192)
	if err != nil || !ok {
		t.Fatalf("existing entry lost: %t %v", ok, err)
	}
	if err := os.Remove(filepath.Join(a, "memory-ranges")); err != nil {
		t.Fatal(err)
	}
	// Demand restores may replace an unleased entry within the same budget.
	ok, err = prepareTemplateMemoryBudget(context.Background(), root, b, "B", templateTestSource{}, 8192, 8192)
	if err != nil || !ok {
		t.Fatalf("demand admission disabled: %t %v", ok, err)
	}
}

func TestTemplatePreparationDoesNotWaitBehindDemandBuilder(t *testing.T) {
	root, state := templateTestDirs(t)
	cache := filepath.Join(root, "template-memory-cache-v1")
	if err := os.Mkdir(cache, 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(cache, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		ok, err := prepareTemplateMemoryBudget(context.WithValue(ctx, templatePreparationOnly{}, true), root, state, "A", templateTestSource{fail: true}, 8192, 8192)
		if ok {
			err = errors.New("background builder acquired locked cache")
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("optional preparation waited behind a demand builder")
	}
	if _, err := os.Stat(filepath.Join(state, "memory-ranges")); !os.IsNotExist(err) {
		t.Fatal("skipped cache published a RAM mapping", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	ok, err := prepareTemplateMemoryBudget(context.Background(), root, state, "A", templateTestSource{}, 8192, 8192)
	if err != nil || !ok {
		t.Fatalf("demand build after release: %t %v", ok, err)
	}
}

func TestTemplateMemoryRejectsEagerFallbackConfigurations(t *testing.T) {
	for _, raw := range []string{`{"memory":{"size":8192,"hugepages":true}}`, `{"memory":{"size":8192,"shared":true}}`, `{"memory":{"size":8192,"zones":[{}]}}`} {
		if templateCoWConfig([]byte(raw)) {
			t.Fatalf("unsupported CoW config accepted: %s", raw)
		}
	}
	if !templateCoWConfig([]byte(`{"memory":{"size":8192}}`)) {
		t.Fatal("plain private RAM rejected")
	}
}

func TestTemplateBuildAdmissionCancellationAndBackground(t *testing.T) {
	leave, ok, err := acquireTemplateBuildTurn(context.Background(), false)
	if err != nil || !ok {
		t.Fatalf("first owner: %t %v", ok, err)
	}
	defer func() {
		if leave != nil {
			leave()
		}
	}()
	if release, entered, err := acquireTemplateBuildTurn(context.Background(), true); err != nil || entered || release != nil {
		t.Fatalf("background must not queue: %t %v", entered, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		release, entered, err := acquireTemplateBuildTurn(ctx, false)
		if entered {
			release()
			err = errors.New("canceled waiter took occupied turn")
		}
		done <- err
	}()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation=%v", err)
	}
	// Canceling a waiter must not release another builder's ownership.
	if release, entered, err := acquireTemplateBuildTurn(context.Background(), true); err != nil || entered || release != nil {
		t.Fatalf("waiter released owner: %t %v", entered, err)
	}
	leave()
	leave = nil
	next, entered, err := acquireTemplateBuildTurn(context.Background(), false)
	if err != nil || !entered {
		t.Fatalf("turn leaked: %t %v", entered, err)
	}
	next()
}

func TestTemplateLookupNeverReadsMissingSource(t *testing.T) {
	root, state := templateTestDirs(t)
	ctx := context.WithValue(context.Background(), templateLookupOnly{}, true)
	ok, err := prepareTemplateMemoryBudget(ctx, root, state, "missing", templateTestSource{fail: true}, 8192, 8192)
	if err != nil || ok {
		t.Fatalf("lookup built missing material: %t %v", ok, err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "template-memory-cache-v1"))
	if err != nil || len(entries) != 1 || entries[0].Name() != "lock" {
		t.Fatalf("lookup wrote material: %v %v", entries, err)
	}
}
func TestTemplateLookupSkipsBusyBuilderAndRetainsCoW(t *testing.T) {
	root, state := templateTestDirs(t)
	ctx := context.WithValue(context.Background(), templateLookupOnly{}, true)
	leave, _, err := acquireTemplateBuildTurn(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := prepareTemplateMemoryBudget(ctx, root, state, "absent", templateTestSource{fail: true}, 8192, 8192)
	leave()
	if err != nil || ok {
		t.Fatalf("lookup waited for builder: %t %v", ok, err)
	}
	if ok, err = prepareTemplateMemoryBudget(context.Background(), root, state, "present", templateTestSource{}, 8192, 8192); err != nil || !ok {
		t.Fatal(err)
	}
	other := filepath.Join(root, "other")
	if err = os.Mkdir(other, 0700); err != nil {
		t.Fatal(err)
	}
	if ok, err = prepareTemplateMemoryBudget(ctx, root, other, "present", templateTestSource{fail: true}, 8192, 8192); err != nil || !ok {
		t.Fatalf("lookup failed to pin hot material: %t %v", ok, err)
	}
	fresh := filepath.Join(root, "fresh")
	if err = os.Mkdir(fresh, 0700); err != nil {
		t.Fatal(err)
	}
	if ok, err = prepareTemplateMemoryBudget(context.Background(), root, fresh, "new", templateTestSource{}, 8192, 8192); err != nil || ok {
		t.Fatalf("evicted pinned lookup: %t %v", ok, err)
	}
}
