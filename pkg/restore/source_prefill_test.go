package restore

import (
	"context"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"testing"
)

func TestSourcePrefillSkipsLocalArtifact(t *testing.T) {
	t.Setenv("KUASAR_SOURCE_PREFILL_HINT", "/nonexistent/source-prefill-hint")
	t.Setenv("KUASAR_SOURCE_PREFILL_MODE", "decoded")
	// Even an unreadable hint must not introduce work or errors in local mode.
	if err := prefillSnapshotSource(context.Background(), &artifact.OpenedFile{}, func(string, ...any) { t.Fatal("local prefill must be silent") }); err != nil {
		t.Fatal(err)
	}
}

func TestSourcePrefillOverlapPropagatesFailure(t *testing.T) {
	t.Setenv("KUASAR_SOURCE_PREFILL_HINT", "/nonexistent/source-prefill-hint")
	for _, mode := range []string{"kvm", "guest"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("KUASAR_SOURCE_PREFILL_OVERLAP", mode)
			task, err := startSourcePrefillTask(context.Background(), nil, func(string, ...any) {})
			if err != nil {
				t.Fatal(err)
			}
			defer task.stop()
			if task.wait(context.Background()) == nil {
				t.Fatal("failed preparation must block Ready")
			}
		})
	}
}
