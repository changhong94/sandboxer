package restore

import (
	"context"
	"path/filepath"
	"testing"
)

type parentPolicySource struct{ templateTestSource }

func (s parentPolicySource) Size() uint64 { return 8192 }
func (s parentPolicySource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	r, e := s.RunAt(off, uint64(len(b)))
	if e != nil {
		return 0, e
	}
	return r.ReadAt(ctx, b, 0)
}
func (s parentPolicySource) Close() error { return nil }
func TestTemplateParentDemandPreparationAndBudget(t *testing.T) {
	root, _ := templateTestDirs(t)
	t.Setenv("KUASAR_TEMPLATE_MEMORY_CACHE_DIR", filepath.Join(t.TempDir(), "cache"))
	t.Setenv("KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES", "8192")
	opts := Options{RuntimeRoot: root}
	first, err := prepareMemoryParentOnDemand(context.Background(), opts, "parent-A", parentPolicySource{}, 8192)
	if err != nil || first == nil {
		t.Fatal(first, err)
	}
	// A live parent lease cannot be stolen to admit another parent.
	blocked, err := prepareMemoryParentOnDemand(context.Background(), opts, "parent-B", parentPolicySource{}, 8192)
	if err != nil || blocked != nil {
		t.Fatal("stole parent lease", blocked, err)
	}
	first.Close()
	reused, err := prepareMemoryParentOnDemand(context.Background(), opts, "parent-A", parentPolicySource{templateTestSource{fail: true}}, 8192)
	if err != nil || reused == nil {
		t.Fatal("read source on cache hit", err)
	}
	reused.Close()
	next, err := prepareMemoryParentOnDemand(context.Background(), opts, "parent-B", parentPolicySource{}, 8192)
	if err != nil || next == nil {
		t.Fatal(next, err)
	}
	next.Close()
}
