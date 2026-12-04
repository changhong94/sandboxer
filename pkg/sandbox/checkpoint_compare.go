package sandbox

import (
	"context"
	"errors"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// Open only an existing ancestor through authenticated storage. A complete
// baseline can be local or chunked; its reader is streamed if no cache exists.
func comparisonMemory(ctx context.Context, opts RunOptions, refs []string, size uint64) (fetch.Stream, error) {
	if len(refs) != 1 || opts.MemoryBinding == nil {
		return nil, nil
	}
	ref, err := manifest.ParseRef(refs[0])
	if err != nil {
		return nil, err
	}
	var opened fetch.Stream
	switch ref.Scheme {
	case manifest.RefSchemeFile:
		if ref.Digest == "" {
			return nil, nil
		}
		path, resolveErr := opts.RefLocations.ResolveFile(ref, opts.MemoryBinding.RelativeDir)
		if resolveErr != nil {
			return nil, resolveErr
		}
		opened, err = artifact.OpenFileWithLocations(ctx, path, ref, opts.ManifestCfg, opts.CustomerKeyFn, opts.Fetcher, opts.RefLocations, opts.LocalCodec, opts.LocalRequired)
	case manifest.RefSchemeManifest:
		lookup := memoryBundleLookup(opts)
		if lookup.err != nil {
			return nil, lookup.err
		}
		reader := opts.Fetcher
		if lookup.fetcher != nil {
			reader = lookup.fetcher
		}
		opened, _, err = OpenManifestStream(ctx, ref.Path, reader)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	root, err := snapshotfile.Open(ctx, opened)
	if err != nil {
		return nil, err
	}
	cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	if len(cfg.FromRefs) != 0 || root.Memory.Size() != size {
		return nil, root.Close()
	}
	if opts.MemoryBinding.ComparisonMemory != nil {
		cached, cacheErr := opts.MemoryBinding.ComparisonMemory(ctx, refs[0], size)
		if cacheErr != nil {
			return nil, errors.Join(cacheErr, root.Close())
		}
		if cached != nil {
			if closeErr := root.Close(); closeErr != nil {
				return nil, errors.Join(closeErr, cached.Close())
			}
			return cached, nil
		}
	}
	// The bounded section owns the authenticated source; the caller keeps it
	// alive through comparison and publication, and then closes it exactly once.
	return root.Memory, nil
}

// imageBaselineComparison selects the oldest available complete authenticated
// template already in this sandbox's ancestry. Cache misses use the authenticated streaming reader; errors must never silently weaken authentication.
func imageBaselineComparison(ctx context.Context, opts RunOptions, size uint64) (string, fetch.Stream, error) {
	if opts.MemoryBinding == nil {
		return "", nil, nil
	}
	refs := prependRef(opts.MemoryBinding.SnapshotRef, opts.MemoryBinding.FromRefs)
	return selectComparisonBaseline(refs, func(ref string) (fetch.Stream, error) {
		return comparisonMemory(ctx, opts, []string{ref}, size)
	})
}

func selectComparisonBaseline(refs []string, open func(string) (fetch.Stream, error)) (string, fetch.Stream, error) {
	for i := len(refs) - 1; i >= 0; i-- {
		stream, err := open(refs[i])
		if err != nil {
			return "", nil, err
		}
		if stream != nil {
			return refs[i], stream, nil
		}
	}
	return "", nil, nil
}
