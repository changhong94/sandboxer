package artifact

import (
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
)

// ReopenMetadata only accepts the already admitted local tarstream capability.
// Bundle source selection must not be reconstructed from an unscoped path.
func (f *OpenedFile) ReopenMetadata() (fetch.Stream, error) {
	if f.format != FileFormatTarstream {
		return nil, fmt.Errorf("metadata reopen: bundle unsupported")
	}
	r, ok := f.Stream.(interface{ ReopenMetadata() (fetch.Stream, error) })
	if !ok {
		return nil, fmt.Errorf("metadata reopen: unsupported stream")
	}
	stream, err := r.ReopenMetadata()
	if err != nil {
		return nil, err
	}
	return &OpenedFile{Stream: stream, format: f.format, resolvedPath: f.resolvedPath, digestScheme: f.digestScheme, digest: f.digest}, nil
}

// DetachMetadataAccess requires exclusive ownership and no live payload borrower.
func (f *OpenedFile) DetachMetadataAccess() error {
	d, ok := f.Stream.(interface{ DetachMetadataAccess() error })
	if !ok {
		return fmt.Errorf("metadata detach unsupported")
	}
	return d.DetachMetadataAccess()
}
