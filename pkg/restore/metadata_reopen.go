package restore

// takeMetadata keeps the same authenticated metadata and durable plan as take,
// but replaces source-access objects. No snapshot/sandbox metadata is reparsed.
func (p *PreparedSources) takeMetadata(opts Options) (bool, error) {
	ok, err := p.claimPlan(opts)
	if err != nil || !ok {
		return ok, err
	}
	snapshot, err := p.snapshot.ReopenMetadata()
	if err != nil {
		return false, err
	}
	sandbox, err := p.sandbox.Root.ReopenMetadata()
	if err != nil {
		snapshot.Close()
		return false, err
	}
	if err = p.CheckStageFiles(); err != nil {
		snapshot.Close()
		sandbox.Close()
		return false, err
	}
	oldSnapshot, oldSandbox := p.snapshot, p.sandbox.Root
	// Keep the old owners until private disk-plan cleanup has joined. This avoids
	// releasing a borrowed source while an independent prepared backend uses it.
	if p.shared == nil {
		p.metadataCleanup = func() { oldSnapshot.Close(); oldSandbox.Close() }
	}
	root, source := *p.root, *p.sandbox
	root.stream = snapshot.FullStream
	root.opts = opts.withBundleFetcher(root.opts.Fetcher)
	source.Root = sandbox
	source.opts = opts.withBundleFetcher(source.opts.Fetcher)
	p.root, p.snapshot, p.sandbox = &root, snapshot, &source
	p.sharedAccessOwned = true
	p.keepSourceReaders = false

	return true, nil
}

// ReleaseCachedAccess runs after all staging and durability work has joined.
// H backends borrow the sandbox payload, so their original owner is retained.
// Without H neither payload owner is needed until the fresh access is rebound.
func (p *PreparedSources) ReleaseCachedAccess() error {
	if p.shared != nil {
		return nil
	}
	<-p.done
	if p.err != nil {
		return p.err
	}
	if err := p.WaitSlotDurable(); err != nil {
		return err
	}
	if err := p.snapshot.DetachMetadataAccess(); err != nil {
		return err
	}
	if p.slotPlan == nil {
		return p.sandbox.Root.DetachMetadataAccess()
	}
	return nil
}
