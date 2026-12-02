package snapshotfile

import (
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
)

// ReopenMetadata retains all parsed ZIP/JSON/dirty-map metadata and attaches
// fresh access objects. Only the underlying version-checking opener is trusted.
// Metadata byte slices remain immutable; ownership of each stream is separate.
func (r *Root) ReopenMetadata() (*Root, error) {
	if r == nil || r.owner == nil {
		return nil, fmt.Errorf("missing snapshot metadata")
	}
	opener, ok := r.owner.stream.(interface{ ReopenMetadata() (fetch.Stream, error) })
	if !ok {
		return nil, fmt.Errorf("snapshot carrier cannot reopen metadata")
	}
	stream, err := opener.ReopenMetadata()
	if err != nil {
		return nil, err
	}
	if stream.Size() != r.FullStream.Size() {
		stream.Close()
		return nil, fmt.Errorf("snapshot size changed")
	}
	owner := &streamOwner{stream: stream}
	return &Root{FullStream: &sectionStream{owner: owner, size: stream.Size()}, Memory: &sectionStream{owner: owner, size: r.ArchiveBase}, ConfigJSON: r.ConfigJSON, StateJSON: r.StateJSON, SnapshotConfig: r.SnapshotConfig, MemoryDirty: r.MemoryDirty, ArchiveBase: r.ArchiveBase, owner: owner}, nil
}

// DetachMetadataAccess requires exclusive ownership and no live payload borrower.
func (f *Root) DetachMetadataAccess() error {
	d, ok := f.owner.stream.(interface{ DetachMetadataAccess() error })
	if !ok {
		return fmt.Errorf("metadata detach unsupported")
	}
	return d.DetachMetadataAccess()
}
