package restore

import (
	"context"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"os"
)

// On an authenticated parent-cache miss, synchronously prepare the shared
// parent, not a full RAM copy of this child snapshot. Admission is budgeted and
// live leases are never stolen. Insufficient budget retains the original pager.
func prepareMemoryParentOnDemand(ctx context.Context, opts Options, identity string, source fetch.Stream, capacity uint64) (fetch.Stream, error) {
	dir, err := os.MkdirTemp(opts.RuntimeRoot, ".template-parent-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	ok, release, err := prepareTemplateMemoryLease(ctx, opts.RuntimeRoot, dir, identity, source, capacity, templateMemoryBudget, os.Getenv("KUASAR_TEMPLATE_MEMORY_CACHE_DIR"))
	defer release()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	cached, err := cachedComparisonMemory(ctx, opts.RuntimeRoot, os.Getenv("KUASAR_TEMPLATE_MEMORY_CACHE_DIR"), identity, capacity)
	if err != nil {
		return nil, err
	}
	if cached == nil {
		return nil, fmt.Errorf("prepared parent lease missing")
	}
	return cached, nil
}
