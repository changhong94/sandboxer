package restore

import (
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
	"testing"
)

func TestSharedShapeClaimRequiresExactAuthorizedState(t *testing.T) {
	// Deliberately unparseable bytes ensure no fallback can pass accidentally.
	c, s := []byte("config-capability"), []byte("state-capability")
	p := &PreparedSources{taken: true, sharedAccessOwned: true, shared: &sharedCandidate{}, snapshot: &snapshotfile.Root{ConfigJSON: c, StateJSON: s, ArchiveBase: 8192}}
	want := preparedShape{Capacity: 8192, Private: true}
	p.shared.shape.resolve(shapeParameters{2, 8192, 8192, true}, func() (preparedShape, error) { return want, nil })
	opts := Options{PreparedSources: p, PrivateRAMFork: true}
	if got, err := resolvePreparedShape(c, s, 2, 8192, 8192, opts); err != nil || got != want {
		t.Fatal(got, err)
	}
	for _, test := range []struct {
		name   string
		mutate func()
	}{
		{"not taken", func() { p.taken = false }},
		{"closed", func() { p.closed = true }},
		{"not authorized", func() { p.sharedAccessOwned = false }},
	} {
		t.Run(test.name, func(t *testing.T) {
			p.taken = true
			p.closed = false
			p.sharedAccessOwned = true
			test.mutate()
			if _, err := resolvePreparedShape(c, s, 2, 8192, 8192, opts); err == nil {
				t.Fatal("unauthorized reuse")
			}
		})
	}
	p.taken = true
	p.closed = false
	p.sharedAccessOwned = true
	if _, err := resolvePreparedShape([]byte("changed"), s, 2, 8192, 8192, opts); err == nil {
		t.Fatal("changed config reused")
	}
	if _, err := resolvePreparedShape(c, []byte("changed"), 2, 8192, 8192, opts); err == nil {
		t.Fatal("changed state reused")
	}
	if _, err := resolvePreparedShape(c, s, 1, 8192, 8192, opts); err == nil {
		t.Fatal("changed topology reused")
	}
}
