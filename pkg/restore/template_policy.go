package restore

import (
	"encoding/binary"
	"fmt"
	"golang.org/x/sys/unix"
	"io"
	"os"
	"strconv"
	"time"
)

// This is a node-local fallback policy. A separate template-management service
// should ultimately control admission, accounting and eviction across workers.
// Never count guest private RAM as free, or evict backing leased by a live VM.
// Charge the full allocated cache backing, not just currently resident pages:
// kernel reclaim must not permit an unbounded set to fault back into memory.
func configuredTemplateBudget(fallback uint64) (uint64, error) {
	s, ok := os.LookupEnv("KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES")
	if !ok {
		return fallback, nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES")
	}
	return n, nil
}

type templateUsage struct {
	Added int64
	Uses  uint64
}

// Usage is disposable policy metadata, not an authentication receipt. The cache
// directory lock protects unlink/admission, this lock serializes shared hits.
func touchTemplateUsage(path string, countUse bool) error {
	f, err := os.OpenFile(path+".usage", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		return err
	}
	var b [16]byte
	n, err := f.ReadAt(b[:], 0)
	if err != nil && err != io.EOF {
		return err
	}
	if n != len(b) {
		binary.LittleEndian.PutUint64(b[:8], uint64(time.Now().UnixNano()))
	}
	count := binary.LittleEndian.Uint64(b[8:])
	if countUse && count != ^uint64(0) {
		count++
	}
	binary.LittleEndian.PutUint64(b[8:], count)
	_, err = f.WriteAt(b[:], 0)
	return err
}
func readTemplateUsage(path string, fallback time.Time) (templateUsage, error) {
	f, err := os.Open(path + ".usage")
	if os.IsNotExist(err) {
		return templateUsage{Added: fallback.UnixNano()}, nil
	}
	if err != nil {
		return templateUsage{}, err
	}
	defer f.Close()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_SH); err != nil {
		return templateUsage{}, err
	}
	b, err := io.ReadAll(io.LimitReader(f, 17))
	if err != nil {
		return templateUsage{}, err
	}
	if len(b) != 16 {
		return templateUsage{}, fmt.Errorf("invalid template usage record")
	}
	return templateUsage{Added: int64(binary.LittleEndian.Uint64(b[:8])), Uses: binary.LittleEndian.Uint64(b[8:])}, nil
}
