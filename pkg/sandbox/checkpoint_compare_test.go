package sandbox

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func TestComparisonManifestWithoutCache(t *testing.T) {
	ctx := context.Background()
	ref := "manifest://" + strings.Repeat("a", 64)
	for _, parents := range [][]string{nil, {"manifest://" + strings.Repeat("b", 64)}} {
		cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: ref, FromRefs: parents})
		if err != nil {
			t.Fatal(err)
		}
		payload := bytes.Repeat([]byte{0x73}, 4096)
		source, err := snapshotfile.BuildSource(sparse.Dense(bytes.NewReader(payload), 4096), []byte("{}"), []byte("{}"), cfg)
		if err != nil {
			t.Fatal(err)
		}
		body := make([]byte, source.Size())
		if _, err = source.ReadAt(ctx, body, 0); err != nil {
			t.Fatal(err)
		}
		f := &lifecycleManifestFetcher{body: body}
		opts := RunOptions{Fetcher: f, MemoryBinding: &MemorySourceBinding{SnapshotRef: ref}}
		stream, err := comparisonMemory(ctx, opts, []string{ref}, 4096)
		if err != nil {
			t.Fatal(err)
		}
		if len(parents) > 0 {
			if stream != nil {
				stream.Close()
				t.Fatal("incomplete baseline accepted")
			}
			continue
		}
		if stream == nil {
			t.Fatal("cache miss lost valid Manifest baseline")
		}
		got := make([]byte, 4096)
		if _, err = stream.ReadAt(ctx, got, 0); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("baseline contents changed")
		}
		if err = stream.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestComparisonSelectionDoesNotHideAuthenticationError(t *testing.T) {
	denied := errors.New("authentication failed")
	calls := 0
	_, _, err := selectComparisonBaseline([]string{"child", "template"}, func(ref string) (fetch.Stream, error) {
		calls++
		if ref != "template" {
			t.Fatal("did not start with oldest baseline")
		}
		return nil, denied
	})
	if !errors.Is(err, denied) || calls != 1 {
		t.Fatal("authentication error fell back to another ancestor", err, calls)
	}
}
