package sandboxfile

import (
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
)

// ReopenMetadata preserves validated portable/ZIP metadata without re-reading
// it. The underlying opener enforces identity of the immutable carrier version.
func (r *Root) ReopenMetadata() (*Root, error) {
	if r == nil || r.owner == nil {
		return nil, fmt.Errorf("missing sandbox metadata")
	}
	opener, ok := r.owner.stream.(interface{ ReopenMetadata() (fetch.Stream, error) })
	if !ok {
		return nil, fmt.Errorf("sandbox carrier cannot reopen metadata")
	}
	stream, err := opener.ReopenMetadata()
	if err != nil {
		return nil, err
	}
	if stream.Size() != r.FullStream.Size() {
		stream.Close()
		return nil, fmt.Errorf("sandbox size changed")
	}
	owner := &streamOwner{stream: stream}
	return &Root{FullStream: &sectionStream{owner: owner, size: stream.Size()}, Payload: &payloadStream{sectionStream: &sectionStream{owner: owner, size: r.ArchiveBase}, imageConfig: r.ImageConfig}, ImageConfig: r.ImageConfig, RuntimeConfig: r.RuntimeConfig, Portable: r.Portable, ArchiveBase: r.ArchiveBase, Checkpoint: r.Checkpoint, owner: owner}, nil
}

// DetachMetadataAccess requires exclusive ownership and no live payload borrower.
func (f *Root) DetachMetadataAccess() error {
	d, ok := f.owner.stream.(interface{ DetachMetadataAccess() error })
	if !ok {
		return fmt.Errorf("metadata detach unsupported")
	}
	return d.DetachMetadataAccess()
}
