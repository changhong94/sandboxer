package restore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCandidateRuntimeRechecksVersionAndAuthorization(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "runtime.bundle")
	digest := strings.Repeat("a", 64)
	writeRestoreRuntime(t, path, digest)
	configured, required := "file://"+path, "file://runtime.bundle@digest:"+digest
	p := &PreparedSources{shared: &sharedCandidate{}}
	if got, err := p.prepareCandidateRuntime(ctx, configured, required); err != nil || got != path {
		t.Fatal(got, err)
	}
	if !p.shared.runtimeBinding.matches(configured, required) {
		t.Fatal("binding was not prepared")
	}
	p.taken = true
	p.sharedAccessOwned = true
	if got, err := p.slotRuntimeBinding(ctx, configured, required); err != nil || got != path {
		t.Fatal(got, err)
	}
	if err := os.WriteFile(path, []byte("invalid runtime"), 0600); err != nil {
		t.Fatal(err)
	}
	if p.shared.runtimeBinding.matches(configured, required) {
		t.Fatal("changed file reused")
	}
	if _, err := p.slotRuntimeBinding(ctx, configured, required); err == nil {
		t.Fatal("changed runtime accepted")
	}
	p.shared.runtimeBinding.version, _ = stageVersion(path) // A forged cache must not bypass unauthorized fallback.
	p.sharedAccessOwned = false
	if _, err := p.slotRuntimeBinding(ctx, configured, required); err == nil {
		t.Fatal("unauthorized cache reused")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.slotRuntimeBinding(cancelled, configured, required); err == nil {
		t.Fatal("cancel ignored")
	}
}

func TestCandidateRuntimeFallbackIsNotPinned(t *testing.T) {
	dir := t.TempDir()
	digest := strings.Repeat("b", 64)
	fallback := filepath.Join(dir, "expected.bundle")
	writeRestoreRuntime(t, fallback, digest)
	primary := filepath.Join(dir, "primary.bundle")
	configured, required := "file://"+primary, "file://expected.bundle@digest:"+digest
	p := &PreparedSources{shared: &sharedCandidate{}}
	if got, err := p.prepareCandidateRuntime(context.Background(), configured, required); err != nil || got != fallback {
		t.Fatal(got, err)
	}
	if p.shared.runtimeBinding.cacheable {
		t.Fatal("fallback was cached")
	}
	writeRestoreRuntime(t, primary, digest)
	p.taken = true
	p.sharedAccessOwned = true
	if got, err := p.slotRuntimeBinding(context.Background(), configured, required); err != nil || got != primary {
		t.Fatal("new primary not selected", got, err)
	}
}
