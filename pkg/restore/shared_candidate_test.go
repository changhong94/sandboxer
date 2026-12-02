package restore

import (
	"context"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSharedCandidateIdentitySeparatesKeyPolicyAndFileVersion(t *testing.T) {
	dir := t.TempDir()
	s := filepath.Join(dir, "s")
	e := filepath.Join(dir, "e")
	for _, p := range []string{s, e} {
		if err := os.WriteFile(p, []byte("a"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	opts := Options{SnapshotPath: s, SnapshotRef: "source", SandboxRefHint: "file://" + e}
	a, err := sharedCandidateIdentity(opts, [32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	b, err := sharedCandidateIdentity(opts, [32]byte{2})
	if err != nil || a == b {
		t.Fatal("key scope reused", err)
	}
	changed := opts
	changed.LocalRequired = true
	b, err = sharedCandidateIdentity(changed, [32]byte{1})
	if err != nil || a == b {
		t.Fatal("policy scope reused", err)
	}
	st, err := os.Stat(e)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(e, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Chtimes(e, st.ModTime(), st.ModTime()); err != nil {
		t.Fatal(err)
	}
	b, err = sharedCandidateIdentity(opts, [32]byte{1})
	if err != nil || a == b {
		t.Fatal("mutated candidate reused", err)
	}
}

func TestSharedCandidateIdentityIncludesAllDependencyVersions(t *testing.T) {
	dir := t.TempDir()
	s, e, d := filepath.Join(dir, "s"), filepath.Join(dir, "e"), filepath.Join(dir, "disk")
	for _, p := range []string{s, e, d} {
		if err := os.WriteFile(p, []byte("a"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	stamp, err := stageVersion(d)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{SnapshotPath: s, SnapshotRef: "source", SandboxRefHint: "file://" + e, CandidateVersions: map[string]StageFileVersion{d: stamp}}
	before, err := sharedCandidateIdentity(opts, [32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(d, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = sharedCandidateIdentity(opts, [32]byte{1}); err == nil {
		t.Fatal("stale dependency stamp accepted")
	}
	stamp, err = stageVersion(d)
	if err != nil {
		t.Fatal(err)
	}
	opts.CandidateVersions[d] = stamp
	after, err := sharedCandidateIdentity(opts, [32]byte{1})
	if err != nil || before == after {
		t.Fatal("new dependency reused old candidate")
	}
}

func TestMixedCandidateGeometryKeepsOrdinaryPrivateWriterPath(t *testing.T) {
	a := &PreparedSources{shared: &sharedCandidate{blueprint: &candidateBlueprint{sizes: []int64{4096}}}}
	b := &PreparedSources{shared: &sharedCandidate{blueprint: &candidateBlueprint{sizes: []int64{8192}}}}
	if err := PrepareSlotBlanks(context.Background(), sandbox.RuntimeSpec{}, []*PreparedSources{a, b}); err != nil {
		t.Fatal(err)
	}
	if a.blankSlot != nil || b.blankSlot != nil {
		t.Fatal("mixed shapes silently coerced")
	}
}

func TestSharedCandidateReferencesPreserveUnsupportedCarrierPath(t *testing.T) {
	for _, hint := range []string{"", "manifest://abc", "file:///bundle@manifest:" + strings.Repeat("a", 64), "file:///plain"} {
		o := Options{SnapshotPath: "/snapshot", SnapshotRef: "file:///snapshot@digest:" + strings.Repeat("a", 64), SandboxRefHint: hint}
		if sharedCandidateReferences(o) {
			t.Fatalf("unsupported carrier selected sharing: %s", hint)
		}
	}
	o := Options{SnapshotPath: "/snapshot", SnapshotRef: "file:///snapshot@digest:" + strings.Repeat("a", 64), SandboxRefHint: "file:///sandbox@digest:" + strings.Repeat("b", 64)}
	if !sharedCandidateReferences(o) {
		t.Fatal("local digest-bound sources excluded")
	}
}
