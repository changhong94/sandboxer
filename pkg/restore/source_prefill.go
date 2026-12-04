package restore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"io"
	"os"
	"time"
)

// Opt-in source-only experiment. Hints must be selected for the same snapshot
// by the deployment manager. Invalid hints never modify restored contents.
func prefillSnapshotSource(ctx context.Context, s fetch.Stream, logf func(string, ...any), snapshotRef ...string) error {
	path := os.Getenv("KUASAR_SOURCE_PREFILL_HINT")
	if path == "" {
		return nil
	}
	// Local artifacts deliberately do not use Source Prefill.
	if _, ok := s.(*artifact.OpenedFile); ok {
		return nil
	}
	started := time.Now()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	expected := ""
	if len(snapshotRef) == 1 {
		expected = snapshotRef[0]
	}
	ranges, err := readSourcePrefillHint(f, expected)
	if errors.Is(err, errSourceHintIdentity) {
		logf("source prefill skipped reason=snapshot_identity_mismatch snapshot_ref=%s", expected)
		return nil // An unrelated optional profile never changes restore correctness.
	}
	if err != nil {
		return err
	}
	logf("source prefill identity verified snapshot_ref=%s", expected)

	n, err := fetch.PrefillSource(ctx, s, ranges, 32<<20)
	logf("source prefill mode=cipher bytes=%d ranges=%d duration_ns=%d error=%v", n, len(ranges), time.Since(started).Nanoseconds(), err)
	return err
}

type sourcePrefillTask struct {
	done   chan struct{}
	cancel context.CancelFunc
	err    error
	mode   string
}

func startSourcePrefillTask(ctx context.Context, s fetch.Stream, logf func(string, ...any), snapshotRef ...string) (*sourcePrefillTask, error) {
	mode := os.Getenv("KUASAR_SOURCE_PREFILL_OVERLAP")
	if mode == "" || mode == "serial" {
		return nil, prefillSnapshotSource(ctx, s, logf, snapshotRef...)
	}
	if mode != "kvm" && mode != "guest" {
		return nil, fmt.Errorf("invalid source prefill overlap %q", mode)
	}
	ctx, cancel := context.WithCancel(ctx)
	t := &sourcePrefillTask{done: make(chan struct{}), cancel: cancel, mode: mode}
	go func() { t.err = prefillSnapshotSource(ctx, s, logf, snapshotRef...); close(t.done) }()
	return t, nil
}
func (t *sourcePrefillTask) wait(ctx context.Context) error {
	if t == nil {
		return nil
	}
	select {
	case <-t.done:
		return t.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (t *sourcePrefillTask) stop() {
	if t != nil {
		t.cancel()
		<-t.done
	}
}

// Source offsets are specific to one immutable snapshot. Reusing hints after
// replacing a guest/template silently warms unrelated bytes. The preparation
// manager must generate this document for the captured snapshot before use;
// it must not treat a language/image name as an identity or run an interpreter.
// No configured hint preserves the on-demand path. A configured stale/unbound
// hint is not applied. Benchmarks must require an identity-verified profile
// rather than silently accepting the resulting on-demand fallback.
var errSourceHintIdentity = errors.New("source prefill snapshot identity mismatch")

func readSourcePrefillHint(r io.Reader, expected string) ([][2]uint64, error) {
	var doc struct {
		Version     int         `json:"version"`
		SnapshotRef string      `json:"snapshot_ref"`
		Ranges      [][2]uint64 `json:"ranges"`
	}
	dec := json.NewDecoder(io.LimitReader(r, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("source prefill requires a snapshot-bound hint: %w", err)
	}
	if doc.Version != 1 {
		return nil, fmt.Errorf("unsupported source prefill hint version")
	}
	if expected == "" || doc.SnapshotRef != expected {
		return nil, errSourceHintIdentity
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("source prefill hint has trailing data")
	}
	return doc.Ranges, nil
}
