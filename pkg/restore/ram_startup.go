package restore

import (
	"context"
	"sync"
)

// Demand paging must not multiply the original shared-controller RAM builder
// working set. A permit covers initialization through guest restore ACK only;
// it does not reserve a running-sandbox slot. Cached CoW restores need none.
func acquireRAMStartup(ctx context.Context) (func(), error) {
	release, _, err := acquireTemplateBuildTurn(ctx, false)
	if err != nil {
		return func() {}, err
	}
	return sync.OnceFunc(release), nil
}
