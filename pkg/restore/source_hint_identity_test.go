package restore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSourceHintIdentity(t *testing.T) {
	good := `{"version":1,"snapshot_ref":"manifest://same","ranges":[[4096,8192]]}`
	if r, err := readSourcePrefillHint(strings.NewReader(good), "manifest://same"); err != nil || len(r) != 1 || r[0] != [2]uint64{4096, 8192} {
		t.Fatalf("matching hint: %v %v", r, err)
	}
	for _, c := range []struct{ raw, ref string }{
		{good, "manifest://different"}, {good, ""},
		{`[[4096,8192]]`, "manifest://same"},
		{strings.Replace(good, `"version":1`, `"version":2`, 1), "manifest://same"},
		{good + ` {}`, "manifest://same"},
		{strings.Replace(good, `"ranges"`, `"unknown"`, 1), "manifest://same"},
	} {
		if _, err := readSourcePrefillHint(strings.NewReader(c.raw), c.ref); err == nil {
			t.Fatalf("accepted invalid hint %q", c.raw)
		}
	}
}

func TestSourceHintMismatchSkipsBeforeRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hint.json")
	if err := os.WriteFile(path, []byte(`{"version":1,"snapshot_ref":"manifest://old","ranges":[[0,4096]]}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUASAR_SOURCE_PREFILL_HINT", path)
	skipped := false
	// nil stream would fail if mismatched source data were accessed.
	err := prefillSnapshotSource(context.Background(), nil, func(format string, args ...any) {
		skipped = strings.Contains(format, "snapshot_identity_mismatch")
	}, "manifest://new")
	if err != nil || !skipped {
		t.Fatalf("mismatch not skipped: %v %v", skipped, err)
	}
}
