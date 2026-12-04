package restore

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestTemplatePolicyLFUThenFIFO(t *testing.T) {
	root, _ := templateTestDirs(t)
	disk := filepath.Join(t.TempDir(), "cache")
	t.Setenv("KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES", "16384")
	serial := 0
	use := func(id string) {
		t.Helper()
		serial++
		dir := filepath.Join(root, fmt.Sprint(serial))
		os.Mkdir(dir, 0700)
		ok, release, err := prepareTemplateMemoryLease(context.Background(), root, dir, id, templateTestSource{}, 8192, 1, disk)
		release()
		if err != nil || !ok {
			t.Fatal(id, ok, err)
		}
	}
	exists := func(id string) bool {
		_, err := os.Stat(filepath.Join(disk, fmt.Sprintf("%x.ram", sha256.Sum256([]byte(id)))))
		return err == nil
	}
	use("A")
	use("B")
	use("A")
	use("C")
	if !exists("A") || exists("B") || !exists("C") {
		t.Fatal("LFU did not preserve frequent A")
	}
	use("C")
	use("D") // A and C each have two uses; A joined first.
	if exists("A") || !exists("C") || !exists("D") {
		t.Fatal("FIFO tie-break failed")
	}
}
func TestTemplatePolicyBudgetValidation(t *testing.T) {
	for _, v := range []string{"-1", "abc", "18446744073709551616"} {
		t.Setenv("KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES", v)
		if _, err := configuredTemplateBudget(1); err == nil {
			t.Fatal(v)
		}
	}
	t.Setenv("KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES", "0")
	r, d := templateTestDirs(t)
	ok, release, err := prepareTemplateMemoryLease(context.Background(), r, d, "X", templateTestSource{}, 8192, 1, "")
	release()
	if ok || err != nil {
		t.Fatal(ok, err)
	}
}
func TestTemplatePolicyDemandMissPrepares(t *testing.T) {
	r, d := templateTestDirs(t)
	t.Setenv("KUASAR_TEMPLATE_CACHE_DEMAND_PREPARE", "1")
	ctx := context.WithValue(context.Background(), templateLookupOnly{}, true)
	ok, err := prepareTemplateMemoryBudget(ctx, r, d, "demand", templateTestSource{}, 8192, 8192)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
}
