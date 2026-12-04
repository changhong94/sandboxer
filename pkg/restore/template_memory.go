package restore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
	"golang.org/x/sys/unix"
)

const templateMemoryBudget = uint64(1 << 30)

// Background catalog warming cannot cycle an oversubscribed working set through
// the bounded cache. Demand restore retains ordinary eviction and lease rules.
type templatePreparationOnly struct{}

// A prepared catalog already attempted admission within its fixed RAM budget.
// A missing representation must use the ordinary authenticated private pager,
// rather than evicting another candidate and fully expanding RAM on each claim.
type templateLookupOnly struct{}

// The shared controller has one configured RAM representation cache. Queue
// demand builders locally before the cross-process flock: retrying LOCK_NB on
// timers lets later goroutines repeatedly overtake an older demand. This is
// only admission; the existing file lock and active-backing leases stay intact.
var templateBuildTurn = make(chan struct{}, 1)

func acquireTemplateBuildTurn(ctx context.Context, background bool) (func(), bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if background {
		select {
		case templateBuildTurn <- struct{}{}:
			return func() { <-templateBuildTurn }, true, nil
		default:
			return nil, false, nil
		}
	}
	select {
	case templateBuildTurn <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-templateBuildTurn
			return nil, false, err
		}
		return func() { <-templateBuildTurn }, true, nil
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// prepareTemplateMemory creates an expendable, root-private sparse representation
// of an authenticated snapshot. The durable source remains authoritative. CH
// maps this file MAP_PRIVATE; requests never copy an existing cached RAM image.
// A lease protects disk-backed caches; tmpfs compatibility uses hard links.
func prepareTemplateMemory(ctx context.Context, root, stateDir, identity string, source uffd.SnapshotReader, size uint64) (bool, error) {
	return prepareTemplateMemoryBudget(ctx, root, stateDir, identity, source, size, templateMemoryBudget)
}

func prepareTemplateMemoryBudget(ctx context.Context, root, stateDir, identity string, source uffd.SnapshotReader, size, budget uint64) (bool, error) {
	ok, release, err := prepareTemplateMemoryLease(ctx, root, stateDir, identity, source, size, budget, "")
	defer release()
	return ok, err
}

func prepareTemplateMemoryLease(ctx context.Context, root, stateDir, identity string, source uffd.SnapshotReader, size, budget uint64, diskRoot string) (bool, func(), error) {
	release := func() {}
	var err error
	budget, err = configuredTemplateBudget(budget)
	if err != nil {
		return false, release, err
	}
	if budget == 0 {
		return false, release, nil
	}
	ok, err := prepareTemplateMemoryStorage(ctx, root, stateDir, identity, source, size, budget, diskRoot, &release)
	return ok, release, err
}

func prepareTemplateMemoryStorage(ctx context.Context, root, stateDir, identity string, source uffd.SnapshotReader, size, budget uint64, diskRoot string, release *func()) (bool, error) {
	if size == 0 || size%4096 != 0 || size > uint64(^uint64(0)>>1) {
		return false, fmt.Errorf("invalid template memory size")
	}
	dir := filepath.Join(root, "template-memory-cache-v1")
	disk := diskRoot != ""
	if disk {
		if !filepath.IsAbs(diskRoot) || filepath.Clean(diskRoot) != diskRoot || diskRoot == "/" {
			return false, fmt.Errorf("invalid disk template cache root")
		}
		dir = diskRoot
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return false, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return false, err
	}
	var directoryStat unix.Stat_t
	if err := unix.Lstat(dir, &directoryStat); err != nil {
		return false, err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 || directoryStat.Uid != uint32(os.Geteuid()) {
		return false, fmt.Errorf("template memory cache must be a private directory")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return false, err
	}
	if !disk && fs.Type != unix.TMPFS_MAGIC {
		return false, fmt.Errorf("template memory cache requires tmpfs")
	}
	if disk && (fs.Type == unix.TMPFS_MAGIC || fs.Type == unix.RAMFS_MAGIC) {
		return false, fmt.Errorf("disk template cache requires a disk-backed filesystem")
	}
	link := func(path string) (bool, error) {
		if !disk {
			return true, os.Link(path, filepath.Join(stateDir, "memory-ranges"))
		}
		f, err := os.Open(path)
		if err != nil {
			return false, err
		}
		if err = unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
			f.Close()
			return false, err
		}
		if err = os.Symlink(path, filepath.Join(stateDir, "memory-ranges")); err != nil {
			f.Close()
			return false, err
		}
		*release = func() { _ = f.Close() }
		return true, nil
	}
	lookup, _ := ctx.Value(templateLookupOnly{}).(bool)
	if os.Getenv("KUASAR_TEMPLATE_CACHE_DEMAND_PREPARE") == "1" {
		lookup = false
	}
	started := time.Now()
	var queued, fileWait, scan, copyTime, syncTime time.Duration
	result := "fallback"
	defer func() {
		if os.Getenv("KUASAR_POOL_TRACE") == "1" {
			log.Printf("[template RAM timing] lookup=%t result=%s queue=%s lock=%s scan=%s copy=%s sync=%s total=%s", lookup, result, queued, fileWait, scan, copyTime, syncTime, time.Since(started))
		}
	}()
	background, _ := ctx.Value(templatePreparationOnly{}).(bool)
	leaveTurn, entered, err := func() (func(), bool, error) {
		if lookup {
			return func() {}, true, ctx.Err()
		}
		return acquireTemplateBuildTurn(ctx, background)
	}()
	queued = time.Since(started)
	if err != nil || !entered {
		return false, err
	}
	defer leaveTurn()
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return false, err
	}
	defer lock.Close()
	lockStarted := time.Now()
	mode := unix.LOCK_EX
	if lookup {
		mode = unix.LOCK_SH
	}
	for {
		err = unix.Flock(int(lock.Fd()), mode|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return false, err
		}
		// A catalog slot must not wait behind demand RAM expansion merely to
		// populate an optional representation. Its authenticated source and
		// private plan remain valid without this cache entry. Foreground
		// restores still wait/cancel normally and never bypass a live lease.
		if lookup || background {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	defer unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	fileWait = time.Since(lockStarted)
	sum := sha256.Sum256([]byte(identity))
	path := filepath.Join(dir, hex.EncodeToString(sum[:])+".ram")
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0400 || uint64(info.Size()) != size {
			return false, fmt.Errorf("invalid cached template memory")
		}
		result = "hit"
		if err := touchTemplateUsage(path, !background); err != nil {
			return false, err
		}
		return link(path)
	} else if !os.IsNotExist(err) {
		return false, err
	}
	if lookup {
		return false, nil
	}
	scanStarted := time.Now()
	var dataBytes uint64
	for off := uint64(0); off < size; {
		run, err := source.RunAt(off, size-off)
		if err != nil {
			return false, err
		}
		if run.Offset() != off || run.End() <= off || run.End() > size {
			return false, fmt.Errorf("invalid template memory run")
		}
		if run.Kind() == sparse.Data {
			dataBytes += run.End() - off
		}
		off = run.End()
	}
	if dataBytes > budget {
		return false, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	type cached struct {
		path     string
		bytes    uint64
		modified time.Time
		usage    templateUsage
		links    uint64
	}
	var files []cached
	var used uint64
	for _, e := range entries {
		// A killed cache builder cannot hold flock; under this lock these are
		// abandoned files, never an active publication.
		if len(e.Name()) >= 10 && e.Name()[:10] == ".building-" {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return false, err
			}
			continue
		}
		if filepath.Ext(e.Name()) != ".ram" {
			continue
		}
		i, err := e.Info()
		if err != nil {
			return false, err
		}
		var stat unix.Stat_t
		if err := unix.Lstat(filepath.Join(dir, e.Name()), &stat); err != nil {
			return false, err
		}
		n := uint64(stat.Blocks) * 512
		used += n
		usage, err := readTemplateUsage(filepath.Join(dir, e.Name()), i.ModTime())
		if err != nil {
			return false, err
		}
		files = append(files, cached{path: filepath.Join(dir, e.Name()), bytes: n, modified: i.ModTime(), links: uint64(stat.Nlink), usage: usage})
	}
	if background, _ := ctx.Value(templatePreparationOnly{}).(bool); background && used+dataBytes > budget {
		return false, nil
	}
	// LFU, then FIFO among equally used entries. Active leases remain ineligible.
	sort.Slice(files, func(i, j int) bool {
		if files[i].usage.Uses != files[j].usage.Uses {
			return files[i].usage.Uses < files[j].usage.Uses
		}
		if files[i].usage.Added != files[j].usage.Added {
			return files[i].usage.Added < files[j].usage.Added
		}
		return files[i].path < files[j].path
	})
	for _, f := range files {
		if used+dataBytes <= budget {
			break
		}
		if f.links != 1 {
			continue
		} // Never evict an active VM's pinned backing.
		var lease *os.File
		if disk {
			lease, err = os.Open(f.path)
			if err != nil {
				return false, err
			}
			err = unix.Flock(int(lease.Fd()), unix.LOCK_EX|unix.LOCK_NB)
			if errors.Is(err, unix.EWOULDBLOCK) {
				lease.Close()
				continue
			}
			if err != nil {
				lease.Close()
				return false, err
			}
		}
		err = os.Remove(f.path)
		if lease != nil {
			lease.Close()
		}
		if err != nil {
			return false, err
		}
		_ = os.Remove(f.path + ".usage")
		used -= f.bytes
	}
	if used+dataBytes > budget {
		return false, nil
	}
	scan = time.Since(scanStarted)
	copyStarted := time.Now()
	file, err := os.CreateTemp(dir, ".building-")
	if err != nil {
		return false, err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	defer file.Close()
	if err := file.Truncate(int64(size)); err != nil {
		return false, err
	}
	buffer := make([]byte, 128<<10)
	for off := uint64(0); off < size; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		run, err := source.RunAt(off, size-off)
		if err != nil {
			return false, err
		}
		end := run.End()
		if run.Offset() != off || end <= off || end > size {
			return false, fmt.Errorf("invalid template memory run")
		}
		if run.Kind() == sparse.Data {
			for at := off; at < end; {
				n := min(uint64(len(buffer)), end-at)
				b := buffer[:n]
				count, err := run.ReadAt(ctx, b, at-run.Offset())
				if err != nil {
					return false, err
				}
				if count != len(b) {
					return false, io.ErrUnexpectedEOF
				}
				if _, err := file.WriteAt(b, int64(at)); err != nil {
					return false, err
				}
				at += n
			}
		}
		off = end
	}
	// Filesystem allocation may round sparse extents beyond their payload.
	var allocated unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &allocated); err != nil {
		return false, err
	}
	if uint64(allocated.Blocks)*512 > budget-used {
		return false, nil
	}
	copyTime = time.Since(copyStarted)
	syncStarted := time.Now()
	if err := file.Chmod(0400); err != nil {
		return false, err
	}
	if disk {
		if err := file.Sync(); err != nil {
			return false, err
		}
	}
	if err := file.Close(); err != nil {
		return false, err
	}
	// A disk cache can outlive a reboot: sync the completed inode before rename,
	// then its parent directory. Never reuse a partially-written publication.
	if err := os.Rename(temporary, path); err != nil {
		return false, err
	}
	if disk {
		if err := syncStageDir(dir); err != nil {
			return false, err
		}
	}
	syncTime = time.Since(syncStarted)
	result = "built"
	if err := touchTemplateUsage(path, !background); err != nil {
		return false, err
	}
	return link(path)
}
