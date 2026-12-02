package restore

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

type sharedCandidate struct {
	runtimeOnce    sync.Once
	runtimeBinding *candidateRuntimeBinding
	runtimeErr     error
	done           chan struct{}
	source         *PreparedSources
	owner          *artifact.ProcessStorage
	err            error
	refs           int
	blueprintOnce  sync.Once
	blueprint      *candidateBlueprint
	blueprintErr   error
	portableOnce   sync.Once
	portable       *config.FrozenPortable
	portableErr    error
	shape          candidateShape
}

var candidateCache = struct {
	sync.Mutex
	entries map[[32]byte]*sharedCandidate
}{entries: make(map[[32]byte]*sharedCandidate)}

// Sharing is scoped by credentials, policy, resolution and immutable versions.
// Every final claim still checks the complete staged source list and its key.
func sharedCandidateIdentity(opts Options, key [32]byte) ([32]byte, error) {
	files := map[string]StageFileVersion{}
	for path, want := range opts.CandidateVersions {
		got, err := stageVersion(path)
		if err != nil {
			return [32]byte{}, err
		}
		if got != want {
			return [32]byte{}, errors.New("catalog source version changed before sharing")
		}
		files[path] = got
	}
	paths := []string{opts.SnapshotPath}
	ref, err := manifest.ParseRef(opts.SandboxRefHint)
	if err != nil {
		return [32]byte{}, err
	}
	p, err := opts.RefLocations.ResolveFile(ref, filepath.Dir(opts.SnapshotPath))
	if err != nil {
		return [32]byte{}, err
	}
	paths = append(paths, p)
	for _, p := range paths {
		v, e := stageVersion(p)
		if e != nil {
			return [32]byte{}, e
		}
		files[p] = v
	}
	raw, err := json.Marshal(struct {
		Ref, Hint       string
		Files           any
		Locations       any
		Policy          any
		Required, Codec bool
		Key             [32]byte
	}{opts.SnapshotRef, opts.SandboxRefHint, files, opts.RefLocations, opts.ManifestCfg, opts.LocalRequired, opts.LocalCodec != nil, sha256.Sum256(key[:])})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// Bundle and remote manifest streams retain the existing opener/ownership path.
// Rebinding parsed tarstream metadata is valid only for digest-bound local
// tarstream capabilities; the ordinary opener still authenticates all content.
func sharedCandidateReferences(opts Options) bool {
	for _, raw := range []string{opts.SnapshotRef, opts.SandboxRefHint} {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" || ref.DigestScheme == "manifest" {
			return false
		}
	}
	return opts.SnapshotPath != "" && opts.SnapshotManifestKey == ""
}

func prepareSharedSources(ctx context.Context, opts Options, networkMAC ...string) (*PreparedSources, error) {
	key, err := opts.CustomerKeyFn()
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	id, err := sharedCandidateIdentity(opts, key)
	if err != nil {
		return nil, err
	}
	candidateCache.Lock()
	e := candidateCache.entries[id]
	if e == nil {
		e = &sharedCandidate{done: make(chan struct{})}
		candidateCache.entries[id] = e
		captured := key
		go func() {
			defer close(e.done)
			// Own the storage client independently of whichever slot created the entry.
			e.owner, e.err = artifact.NewProcessStorageWithLocalAccess(opts.ManifestCfg, func() ([32]byte, error) { return captured, nil }, opts.LocalCodec, opts.LocalRequired)
			if e.err != nil {
				return
			}
			baseOpts := opts
			baseOpts.storage = e.owner
			baseOpts.Fetcher = e.owner.Fetcher()
			baseOpts.CustomerKeyFn = e.owner.CustomerKeyFunc()
			e.source, e.err = prepareSourcesDirect(context.WithoutCancel(ctx), baseOpts)
			if e.err == nil {
				<-e.source.done
				e.err = e.source.err
			}
		}()
	}
	e.refs++
	candidateCache.Unlock()
	release := sync.OnceFunc(func() {
		candidateCache.Lock()
		e.refs--
		last := e.refs == 0
		if last {
			delete(candidateCache.entries, id)
		}
		candidateCache.Unlock()
		if last {
			<-e.done
			if e.source != nil {
				e.source.Close()
			}
			if e.owner != nil {
				e.owner.Close()
			}
		}
	})
	child, cancel := context.WithCancel(ctx)
	p := &PreparedSources{key: key, cancel: cancel, done: make(chan struct{}), shared: e, sharedRelease: release}
	p.opts = opts
	p.opts.CustomerKeyFn = func() ([32]byte, error) { return p.key, nil }
	if len(networkMAC) == 1 {
		p.networkMAC = networkMAC[0]
	}
	go func() {
		defer close(p.done)
		select {
		case <-child.Done():
			p.err = child.Err()
			return
		case <-e.done:
		}
		if e.err != nil {
			p.err = e.err
			return
		}
		b := e.source
		p.storage = e.owner.Borrow()
		p.opts.storage = p.storage
		root, source := *b.root, *b.sandbox
		root.opts = p.opts.withBundleFetcher(root.opts.Fetcher)
		source.opts = p.opts.withBundleFetcher(source.opts.Fetcher)
		p.root, p.snapshot, p.memory, p.sandbox, p.image = &root, b.snapshot, b.memory, &source, b.image
		// The immutable candidate owns the captured state. A slot stores only
		// its assigned MAC; materialize the selected private state at claim.
		// Keeping a full rewrite for every slot/candidate multiplies RAM by N*S.

	}()
	return p, nil
}

type sharedImageView struct{ diffstore.BlockReader }

func (sharedImageView) Close() error { return nil }
func (p *preparedImage) borrow(ctx context.Context, ref, relativeDir string) (diffstore.BlockReader, bool, error) {
	if p == nil || p.ref != ref || p.relativeDir != relativeDir {
		return nil, false, nil
	}
	select {
	case <-ctx.Done():
		return nil, true, ctx.Err()
	case <-p.done:
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.consumed {
		return nil, true, errors.New("shared image closed")
	}
	if p.err != nil {
		return nil, true, p.err
	}
	if p.reader == nil {
		return nil, true, fmt.Errorf("shared image reader missing")
	}
	return sharedImageView{p.reader}, true, nil
}
