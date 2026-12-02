package diffstore

import (
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/versioned"
	"os"
	"path/filepath"
	"sync"
)

// BlankCheckpoint owns one unbound private layer, not an authenticated source.
type BlankCheckpoint struct {
	mu    sync.Mutex
	blank *versioned.ReservedBlank
	fresh *freshDiffInit
	size  int64
}

func PrepareBlankCheckpoint(path string, size int64) (*BlankCheckpoint, error) {
	if err := validateDiffLogicalSize(size); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return nil, fmt.Errorf("blank target must not exist")
	}
	claim, cp, err := acquireFreshDiffClaim(path)
	if err != nil {
		return nil, err
	}
	fresh := &freshDiffInit{finalPath: path, claim: claim, claimPath: cp}
	fail := func(err error) (*BlankCheckpoint, error) { return nil, errors.Join(err, fresh.abort()) }
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.blank")
	if err != nil {
		return fail(err)
	}
	fresh.tmpPath = f.Name()
	if err = errors.Join(f.Close(), os.Remove(f.Name())); err != nil {
		return fail(err)
	}
	blank, err := versioned.ReserveBlank(fresh.tmpPath, path+".lock", size)
	if err != nil {
		return fail(err)
	}
	if err = syncDirectory(filepath.Dir(path)); err != nil {
		blank.Close()
		return fail(err)
	}
	return &BlankCheckpoint{blank: blank, fresh: fresh, size: size}, nil
}
func (b *BlankCheckpoint) bind(path string, init DiffInit, o diskOptions) (*freshDiffInit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fresh == nil {
		return nil, os.ErrClosed
	}
	if path != b.fresh.finalPath || init.Template != nil || init.Existing || init.CreateSize != b.size || o.checkpoint == nil {
		return nil, fmt.Errorf("blank binding scope or geometry mismatch")
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return nil, fmt.Errorf("blank binding target exists")
	}
	s, err := b.blank.BindVerifying(checkpointStoreOptions(o, b.size, path))
	if err != nil {
		return nil, err
	}
	f := b.fresh
	f.diff = wrapCheckpointDiff(s, path)
	b.fresh = nil
	return f, nil
}
func (b *BlankCheckpoint) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fresh == nil {
		return nil
	}
	err := b.blank.Close()
	// The reservation has already removed its unbound inode.
	b.fresh.tmpPath = ""
	err = errors.Join(err, b.fresh.abort())
	b.fresh = nil
	return err
}

// StartVerification is called only after claim authorization and private owner
// validation; the reserved layer remains unusable until bind and publication.
func (b *BlankCheckpoint) StartVerification() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fresh != nil {
		b.blank.StartVerification()
	}
}
