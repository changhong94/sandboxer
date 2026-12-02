package restore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"path/filepath"
	"reflect"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
)

// candidateBlueprint is shared per authenticated candidate. It contains no
// slot identity, writable file, customer-specific mutation or VM state.
type candidateBlueprint struct {
	config       *config.SandboxConfig
	graph        []config.RootConfig
	sizes        []int64
	dependencies *artifact.CandidateCurrentDependencies
}

func (p *PreparedSources) prepareBlueprint(ctx context.Context, cfg *config.SandboxConfig, portable *config.PortableSandboxConfig) error {
	if p.shared == nil {
		return errors.New("late binding requires shared candidate")
	}
	e := p.shared
	e.blueprintOnce.Do(func() {
		if err := validateCandidateNetwork(p.snapshot.ConfigJSON, p.snapshot.StateJSON, p.networkMAC); err != nil {
			e.blueprintErr = err
			return
		}
		raw, err := json.Marshal(cfg)
		if err != nil {
			e.blueprintErr = err
			return
		}
		var clone config.SandboxConfig
		if err = json.Unmarshal(raw, &clone); err != nil {
			e.blueprintErr = err
			return
		}
		opts := p.sandbox.opts
		opts.borrowedDiskSource = p.sandbox
		opts.stagedImage = p.image
		opts.ArtifactRelativeDir = p.sandbox.RelativeDir
		if err = preflightRestoreDiskGraphUncached(ctx, &clone, opts, p.sandbox.RelativeDir, p.key); err != nil {
			e.blueprintErr = err
			return
		}
		b := &candidateBlueprint{config: &clone, graph: diskGraph(&clone)}
		for i, root := range b.graph {
			if i > 0 && clone.Boot.Disks[i-1].Unbound() {
				b.sizes = append(b.sizes, 0)
				continue
			}
			top, chain := root.Base, root.BaseFromRefs
			if root.Overlay != nil {
				top, chain = root.Overlay.Base, root.Overlay.BaseFromRefs
			}
			reader, err := openLayeredDiskBase(ctx, append([]string{top}, chain...), func(ctx context.Context, ref string) (fetch.Stream, error) { return openDiskRefStream(ctx, ref, opts) })
			if err != nil {
				e.blueprintErr = err
				return
			}
			b.sizes = append(b.sizes, reader.Size())
			if err = reader.Close(); err != nil {
				e.blueprintErr = err
				return
			}
		}
		{
			bases, err := portable.Checkpointed(p.sandbox.PortableRef)
			if err != nil {
				e.blueprintErr = err
				return
			}
			b.dependencies, err = p.storage.PrepareCandidateCurrentDependencies(ctx, bases, p.opts.RefLocations, p.sandbox.RelativeDir)
			if err != nil {
				e.blueprintErr = err
				return
			}
		}
		e.blueprint = b
	})
	if e.blueprintErr != nil {
		return e.blueprintErr
	}
	if !reflect.DeepEqual(diskGraph(cfg), e.blueprint.graph) {
		return errors.New("shared candidate graph differs from validated blueprint")
	}
	return nil
}

type slotBlanks struct {
	mu                sync.Mutex
	refs              int
	claimed           bool
	slotID, directory string
	plan              *sandbox.CheckpointDiskPlan
	sizes             []int64
	blanks            map[string]*diffstore.BlankCheckpoint
}

// PrepareSlotBlanks is called once after all candidate checks, before pool Ready.
// Matching disk shapes share one reservation per slot. A heterogeneous catalog
// retains shared immutable metadata but creates private writers at claim.
func PrepareSlotBlanks(ctx context.Context, spec sandbox.RuntimeSpec, sources []*PreparedSources) (retErr error) {
	if len(sources) == 0 {
		return errors.New("empty late-binding catalog")
	}
	for _, source := range sources {
		if source.shared == nil {
			return nil
		} // mixed carriers keep ordinary private writer construction
	}
	first := sources[0]
	if first.shared == nil || first.shared.blueprint == nil {
		return errors.New("candidate blueprint unavailable")
	}
	blueprint := first.shared.blueprint
	for _, p := range sources {
		if p.shared == nil || p.shared.blueprint == nil || !reflect.DeepEqual(p.shared.blueprint.sizes, blueprint.sizes) {
			return nil // Mixed geometries use normal per-claim private writer construction.
		}
		for i, r := range p.shared.blueprint.graph {
			if r.Single() != blueprint.graph[i].Single() {
				return nil // No shape is coerced to fit a preallocated writer.
			}
		}
		if err := p.CheckStageFiles(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	owner, err := diffstore.LockDirectory(filepath.Join(sandbox.DefaultBaseDir(spec.BaseRoot, spec.PathID), "checkpoint"))
	if err != nil {
		return err
	}
	defer owner.Close()
	raw, err := json.Marshal(blueprint.config)
	if err != nil {
		return err
	}
	var cfg config.SandboxConfig
	if err = json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	plan, err := sandbox.PrepareCheckpointDiskPlan(&cfg, nil, owner.Directory, nil)
	if err != nil {
		return err
	}
	s := &slotBlanks{refs: len(sources), slotID: spec.PathID, directory: owner.Directory, plan: plan, sizes: append([]int64(nil), blueprint.sizes...), blanks: map[string]*diffstore.BlankCheckpoint{}}
	defer func() {
		if retErr != nil {
			for _, b := range s.blanks {
				retErr = errors.Join(retErr, b.Close())
			}
		}
	}()
	for i, d := range plan.Disks {
		if d.Path == "" {
			continue
		}
		b, err := diffstore.PrepareBlankCheckpoint(d.Path, s.sizes[i])
		if err != nil {
			return err
		}
		s.blanks[d.Path] = b
	}
	if err = syncStageDir(owner.Directory); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	for _, p := range sources {
		p.blankSlot = s
	}
	return nil
}

func (s *slotBlanks) release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refs--
	if s.refs != 0 {
		return nil
	}
	var err error
	for _, b := range s.blanks {
		err = errors.Join(err, b.Close())
	}
	return err
}

func (p *PreparedSources) bindSlotBlanks(cfg *config.SandboxConfig, bases *config.PortableSandboxConfig, opts *Options) (bool, error) {
	if p == nil || p.blankSlot == nil {
		return false, nil
	}
	if !p.taken || p.closed || !p.sharedAccessOwned {
		return false, errors.New("blank binding requires authorized fresh source access")
	}
	if err := p.CheckStageFiles(); err != nil {
		return false, err
	}
	if !reflect.DeepEqual(diskGraph(cfg), p.shared.blueprint.graph) {
		return false, errors.New("blank binding graph changed")
	}
	s := p.blankSlot
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimed {
		return false, errors.New("blank slot already claimed")
	}
	if opts.PathID != s.slotID || opts.checkpointOwner == nil || opts.checkpointOwner.Directory != s.directory {
		return false, errors.New("blank slot owner mismatch")
	}
	if err := opts.checkpointOwner.Validate(); err != nil {
		return false, err
	}
	for _, blank := range s.blanks {
		blank.StartVerification()
	}
	var ids []string
	for _, d := range s.plan.Disks {
		ids = append(ids, d.DiffID)
	}
	plan, err := sandbox.PrepareCheckpointDiskPlan(cfg, bases, s.directory, ids)
	if err != nil {
		return false, err
	}
	for i, d := range plan.Disks {
		if d.Path != s.plan.Disks[i].Path {
			return false, fmt.Errorf("blank private path changed")
		}
	}
	opts.checkpointPlan = plan
	opts.blankWriters = s.blanks
	s.claimed = true
	return true, nil
}

// Blank files are unbound and cannot be opened as a valid persisted instance.
// Recovery may retire the stopped slot using its existing durable owner record.

// Attach proofs only after ordinary key/version checks and private-owner binding.
func (p *PreparedSources) boundCurrentDependencies(opts *Options) (*artifact.PreparedCurrentDependencies, error) {
	if p == nil || p.shared == nil || p.shared.blueprint == nil || p.shared.blueprint.dependencies == nil {
		return nil, nil
	}
	if !p.taken || p.closed || !p.sharedAccessOwned || p.blankSlot == nil {
		return nil, errors.New("dependency proof requires authorized bound claim")
	}
	if err := p.CheckStageFiles(); err != nil {
		return nil, err
	}
	s := p.blankSlot
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.claimed || opts.PathID != s.slotID || opts.checkpointOwner == nil || opts.checkpointOwner.Directory != s.directory {
		return nil, errors.New("dependency proof slot owner mismatch")
	}
	return p.storage.BindCurrentDependencies(p.shared.blueprint.dependencies, opts.checkpointOwner)
}
