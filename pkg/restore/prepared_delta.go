package restore

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
)

// deltaOnlySource exposes only nonlocal ranges of the authenticated final view.
// Parent data is deliberately a hole here: it stays in its existing shared file.
type deltaOnlySource struct {
	source uffd.SnapshotReader
	ranges [][2]uint64
	size   uint64
}

func (s deltaOnlySource) RunAt(off, limit uint64) (sparse.Run, error) {
	if off >= s.size || limit == 0 {
		return nil, fmt.Errorf("invalid delta range")
	}
	end := off + min(limit, s.size-off)
	for _, e := range s.ranges {
		if off >= e[0]+e[1] {
			continue
		}
		if off < e[0] {
			return (uffd.ZeroSource{}).RunAt(off, min(end, e[0])-off)
		}
		return s.source.RunAt(off, min(end, e[0]+e[1])-off)
	}
	return (uffd.ZeroSource{}).RunAt(off, end-off)
}

// prepareDeltaPlan uses the same bounded disk cache and leases as parent RAM.
// identity must include the immutable snapshot reference, key fingerprint and
// capacity. Only an explicit preparation call may read and publish delta bytes;
// a claim performs lookup only and falls back unchanged on a miss.
func prepareDeltaPlan(ctx context.Context, root, diskRoot, identity string, source uffd.SnapshotReader, size, budget uint64, p *privateLocalPlan, prepare bool) (*privateLocalPlan, func(), error) {
	noop := func() {}
	if p == nil || len(p.missing) == 0 || len(p.files) >= 64 || diskRoot == "" || identity == "" {
		return p, noop, nil
	}
	var end uint64
	for _, e := range p.missing {
		if e[0] < end || e[0]%4096 != 0 || e[1] == 0 || e[1]%4096 != 0 || e[0] > size || e[1] > size-e[0] {
			return nil, noop, fmt.Errorf("invalid prepared delta layout")
		}
		end = e[0] + e[1]
	}
	// Bind the cache to the exact selected final-view ranges as well as source.
	key := fmt.Sprintf("delta-v1:%s:%x", identity, sha256.Sum256([]byte(fmt.Sprint(p.missing))))
	stage, err := os.MkdirTemp(root, "delta-lease-")
	if err != nil {
		return nil, noop, err
	}
	defer os.RemoveAll(stage)
	if !prepare {
		ctx = context.WithValue(ctx, templateLookupOnly{}, true)
	}
	ok, release, err := prepareTemplateMemoryLease(ctx, root, stage, key, deltaOnlySource{source, p.missing, size}, size, budget, diskRoot)
	if err != nil || !ok {
		release()
		return p, noop, err
	}
	f, err := os.Open(filepath.Join(stage, "memory-ranges"))
	if err != nil {
		release()
		return nil, noop, err
	}
	q := *p
	q.files = append(append([]*os.File(nil), p.files...), f)
	q.extents = append([][4]uint64(nil), p.extents...)
	for _, e := range p.missing {
		q.extents = append(q.extents, [4]uint64{e[0], e[1], e[0], uint64(len(p.files))})
	}
	sort.Slice(q.extents, func(i, j int) bool { return q.extents[i][0] < q.extents[j][0] })
	q.missing = nil
	return &q, func() { f.Close(); release() }, nil
}
