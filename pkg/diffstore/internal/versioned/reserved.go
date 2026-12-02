package versioned

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/directio"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/presence"
	"golang.org/x/sys/unix"
)

// ReservedBlank has no valid DIFF header, key or immutable base. It cannot be
// opened as a disk. Only geometry-independent metadata is durable before bind.
type ReservedBlank struct {
	mu               sync.Mutex
	file, lock       *os.File
	path, lockPath   string
	size             int64
	version          unix.Stat_t
	digest           [32]byte
	consumed         bool
	verificationDone chan struct{}
	verificationErr  error
}

func ReserveBlank(path, lockPath string, size int64) (_ *ReservedBlank, err error) {
	if err = validateInfo(Info{DiffID: "blank", LogicalSize: size}); err != nil {
		return nil, err
	}
	lock, err := openLock(lockPath)
	if err != nil {
		return nil, err
	}
	if err = ofd(lock, unix.F_WRLCK, ownerByte, false); err != nil {
		lock.Close()
		return nil, err
	}
	f, err := openData(path, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL)
	if err != nil {
		lock.Close()
		return nil, err
	}
	r := &ReservedBlank{file: f, lock: lock, path: path, lockPath: lockPath, size: size}
	defer func() {
		if err != nil {
			r.Close()
		}
	}()
	if err = f.Truncate(slotAreaPage * PageSize); err != nil {
		return nil, err
	}
	if err = directio.Reserve(int(f.Fd()), 0, (logImagesPage+minRedoPages)*PageSize); err != nil {
		return nil, err
	}
	if err = directio.Reserve(int(f.Fd()), int64(presenceAreaPage)*PageSize, int64(presence.Pages(size))*PageSize); err != nil {
		return nil, err
	}
	b, _ := encodeJSON("KDCONT4", control{Next: 1, Epoch: 1})
	if err = writeFull(f, b, 1); err != nil {
		return nil, err
	}
	if err = writeInitialPresence(f, nil, size); err != nil {
		return nil, err
	}
	if err = f.Sync(); err != nil {
		return nil, err
	}
	if err = unix.Fstat(int(f.Fd()), &r.version); err != nil {
		return nil, err
	}
	if r.digest, err = blankMetadataDigest(f, size); err != nil {
		return nil, err
	}
	return r, nil
}

// The source-independent blank has no authentication key yet. Validate the
// complete initially meaningful metadata, even on coarse-timestamp filesystems.
// Unreferenced redo/data space is not live state and is never exposed as data.
func blankMetadataDigest(f *os.File, size int64) ([32]byte, error) {
	h := sha256.New()
	buf := make([]byte, 32<<10)
	for _, part := range [][2]int64{{0, 3 * PageSize}, {int64(presenceAreaPage) * PageSize, int64(presence.Pages(size)) * PageSize}} {
		if _, err := io.CopyBuffer(h, io.NewSectionReader(f, part[0], part[1]), buf); err != nil {
			return [32]byte{}, err
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// StartVerification overlaps the per-claim complete metadata digest with other
// restore preparation. BindPending still joins it and repeats identity checks;
// no header, writable disk or VM is published before verification succeeds.
func (r *ReservedBlank) StartVerification() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.verificationDone != nil || r.file == nil || r.consumed {
		return
	}
	r.verificationDone = make(chan struct{})
	file, size := r.file, r.size
	go func() {
		digest, err := blankMetadataDigest(file, size)
		if err == nil && digest != r.digest {
			err = fmt.Errorf("reserved blank metadata changed")
		}
		r.verificationErr = err
		close(r.verificationDone)
	}()
}

// BindPending transfers the still-empty file and its owner lock exactly once.
// Fresh-diff publication must still join initialization, sync and directory sync.
func (r *ReservedBlank) BindPending(o Options) (*Store, error) {
	return r.bindPending(o, false)
}

// BindVerifying overlaps an already-started verification with frontend construction.
// No header write, data access, or publication is allowed before initialization
// joins verification. The transferred store owns this join, including on Close.
func (r *ReservedBlank) BindVerifying(o Options) (*Store, error) {
	return r.bindPending(o, true)
}

func (r *ReservedBlank) bindPending(o Options, async bool) (*Store, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	verified := r.verificationDone != nil
	if verified && !async {
		<-r.verificationDone
		if r.verificationErr != nil {
			return nil, r.verificationErr
		}
	}
	if r.consumed || r.file == nil {
		return nil, os.ErrClosed
	}
	if o.LogicalSize != r.size || o.LockPath != r.lockPath {
		return nil, fmt.Errorf("reserved geometry or ownership differs")
	}
	if o.RequireEncryption && o.Key == nil {
		return nil, ErrEncryptionRequired
	}
	h, xc, err := createHeader(o)
	if err != nil {
		return nil, err
	}
	defer clear(h)
	var now, named unix.Stat_t
	if err = unix.Fstat(int(r.file.Fd()), &now); err != nil {
		return nil, err
	}
	if err = unix.Lstat(r.path, &named); err != nil {
		return nil, err
	}
	if now.Dev != r.version.Dev || now.Ino != r.version.Ino || now.Size != r.version.Size || now.Mtim != r.version.Mtim || now.Ctim != r.version.Ctim || named.Dev != now.Dev || named.Ino != now.Ino {
		return nil, fmt.Errorf("reserved blank identity changed")
	}
	owned, err := r.lock.Stat()
	if err != nil {
		return nil, err
	}
	current, err := os.Lstat(r.lockPath)
	if err != nil {
		return nil, err
	}
	if !current.Mode().IsRegular() || !os.SameFile(owned, current) {
		return nil, fmt.Errorf("reserved lock identity changed")
	}
	if !verified {
		digest, err := blankMetadataDigest(r.file, r.size)
		if err != nil {
			return nil, err
		}
		if digest != r.digest {
			return nil, fmt.Errorf("reserved blank metadata changed")
		}
	}

	info, _, _ := parseHeader(h, nil, true)
	s := &Store{file: r.file, lock: r.lock, lockPath: r.lockPath, compactRedo: true, redoReservedPages: minRedoPages, info: info, cipher: xc, ctrl: control{Next: 1, Epoch: 1}, cache: newCache(cachePages), initDone: make(chan struct{})}
	r.file, r.lock, r.consumed = nil, nil, true
	header := append([]byte(nil), h...)
	go func() {
		var err error
		if verified && async {
			<-r.verificationDone
			err = r.verificationErr
		}
		if err == nil {
			err = s.hook("initialize-bind")
		}
		if err == nil {
			err = writeFull(s.file, header, 0)
		}
		clear(header)
		s.mu.Lock()
		s.initErr = err
		if err != nil {
			s.fail(err)
		} else {
			s.startGC()
		}
		close(s.initDone)
		s.mu.Unlock()
	}()
	return s, nil
}

func (r *ReservedBlank) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var verificationErr error
	if r.verificationDone != nil {
		<-r.verificationDone
		verificationErr = r.verificationErr
	}
	if r.consumed || r.file == nil {
		return verificationErr
	}
	owned, err := r.file.Stat()
	named, e := os.Lstat(r.path)
	if e == nil && err == nil && os.SameFile(owned, named) {
		err = errors.Join(err, os.Remove(r.path))
	} else if !os.IsNotExist(e) {
		err = errors.Join(err, e, fmt.Errorf("reserved blank replaced; not removing replacement"))
	}
	err = errors.Join(err, r.file.Close(), r.lock.Close())
	r.file, r.lock = nil, nil
	return err
}
