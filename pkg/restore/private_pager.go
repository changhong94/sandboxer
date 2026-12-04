package restore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
)

// A private host endpoint serves the already authenticated Snapshot S layer
// graph. CH copies faulted pages into private RAM; this owner never maps guest
// RAM and cannot mutate a page after installation. Shutdown joins all readers
// before the snapshot streams are released.
func startPrivatePager(parent context.Context, dir string, source uffd.SnapshotReader, size uint64) (func(), error) {
	local, err := planPrivateLocal(source, size)
	if err != nil {
		return nil, err
	}
	return startPrivatePagerPlan(parent, dir, source, size, local)
}

func startPrivatePagerPlan(parent context.Context, dir string, source uffd.SnapshotReader, size uint64, local *privateLocalPlan) (func(), error) {
	if path := os.Getenv("KUASAR_DUMP_MISSING"); path != "" && local != nil {
		data, err := json.Marshal(local.missing)
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(parent)
	path := filepath.Join(dir, "memory.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		cancel()
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		listener.Close()
		cancel()
		return nil, err
	}
	if os.Getenv("CH_FORK_TIMING") != "" {
		var mapped, missing uint64
		var files int
		if local != nil {
			files = len(local.files)
			for _, e := range local.extents {
				mapped += e[1]
			}
			for _, e := range local.missing {
				missing += e[1]
			}
		}
		log.Printf("[private RAM plan] local=%t files=%d mapped_bytes=%d missing_bytes=%d inline=%t", local != nil, files, mapped, missing, local.inlineDelta())
	}
	descriptorFields := map[string]any{"socket": path, "logical_bytes": size, "read_window_bytes": 64 << 10, "chunk_window": true, "native_handler": local == nil && os.Getenv("KUASAR_PRIVATE_NATIVE_UFFD") != "0", "local_file_plan": local != nil, "initialize_delta": local.inlineDelta() && os.Getenv("KUASAR_PRIVATE_INLINE_DELTA") != "0"}
	// Preserve the default descriptor and small-delta path. Only the opt-in
	// mixed protocol requires a matching VMM.
	if os.Getenv("KUASAR_PRIVATE_HYBRID_DELTA") == "1" && local != nil && !local.inlineDelta() {
		descriptorFields["initialize_small_delta"] = true
	}
	if os.Getenv("KUASAR_RESIDENCY_HINT") != "" && local != nil {
		selected, err := recordedPrivateDelta(local.missing)
		if err != nil {
			listener.Close()
			cancel()
			return nil, err
		}
		descriptorFields["initialize_delta"] = false
		delete(descriptorFields, "initialize_small_delta")
		descriptorFields["recorded_delta"] = selected
		if os.Getenv("KUASAR_ASYNC_RESIDENCY") == "1" {
			descriptorFields["prefetch_recorded"] = true
		}
	}
	descriptor, err := json.Marshal(descriptorFields)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "memory-ranges.manifest.json"), descriptor, 0600)
	}
	if err != nil {
		listener.Close()
		cancel()
		return nil, err
	}
	var wg sync.WaitGroup
	stopListener := context.AfterFunc(ctx, func() { listener.Close() })
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer conn.Close()
				stop := context.AfterFunc(ctx, func() { conn.Close() })
				defer stop()
				_ = servePrivatePagesWithPlan(ctx, conn, source, size, local)
			}()
		}
	}()
	return func() { cancel(); listener.Close(); wg.Wait(); stopListener() }, nil
}
func servePrivatePages(ctx context.Context, conn net.Conn, source uffd.SnapshotReader, size uint64) error {
	return servePrivatePagesWithPlan(ctx, conn, source, size, nil)
}
func servePrivatePagesWithPlan(ctx context.Context, conn net.Conn, source uffd.SnapshotReader, size uint64, local *privateLocalPlan) error {
	var zeros [][2]uint64
	if local != nil {
		zeros = local.zeros
	} else {
		for off := uint64(0); off < size; {
			if err := ctx.Err(); err != nil {
				return err
			}
			run, err := source.RunAt(off, size-off)
			if err != nil {
				return err
			}
			if run == nil || run.Offset() != off || run.End() <= off || run.End() > size {
				return fmt.Errorf("invalid private page layout")
			}
			if run.Kind() == sparse.Zero || run.Kind() == sparse.Hole {
				if len(zeros) > 0 && zeros[len(zeros)-1][0]+zeros[len(zeros)-1][1] == off {
					zeros[len(zeros)-1][1] += run.End() - off
				} else {
					zeros = append(zeros, [2]uint64{off, run.End() - off})
				}
			}
			off = run.End()
		}
	}
	if len(zeros) > 1<<20 {
		return fmt.Errorf("too many zero ranges")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	hello := make([]byte, 16+16*len(zeros))
	binary.LittleEndian.PutUint64(hello[:8], size)
	binary.LittleEndian.PutUint64(hello[8:16], uint64(len(zeros)))
	for i, e := range zeros {
		binary.LittleEndian.PutUint64(hello[16+16*i:], e[0])
		binary.LittleEndian.PutUint64(hello[24+16*i:], e[1])
	}
	if _, err := io.Copy(conn, bytes.NewReader(hello)); err != nil {
		return err
	}
	if local != nil {
		if err := local.send(conn); err != nil {
			return err
		}
	}
	var data []byte
	var timing *log.Logger
	if path := os.Getenv("KUASAR_PAGE_COST_FILE"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		timing = log.New(f, "", 0)
	}
	for {
		var header [16]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return err
		}
		off, n := binary.LittleEndian.Uint64(header[:8]), binary.LittleEndian.Uint64(header[8:])
		if off == ^uint64(0) {
			if local != nil {
				return fmt.Errorf("native private pager requires an unmapped source")
			}
			return serveNativePrivateUFFD(ctx, conn, source, size, n)
		}
		if n == 0 && off == 2 && local != nil && os.Getenv("KUASAR_RESIDENCY_HINT") != "" {
			selected, err := recordedPrivateDelta(local.missing)
			if err != nil {
				return err
			}
			stats, err := writePrivateDelta(ctx, conn, source, selected)
			log.Printf("PRIVATE_DELTA_RECORDED bytes=%d ranges=%d ok=%t", stats.bytes, len(selected), err == nil)
			if err != nil {
				return err
			}
			continue
		}
		if n == 0 && off == 1 && local != nil && os.Getenv("KUASAR_PRIVATE_HYBRID_DELTA") == "1" {
			selected := smallPrivateDelta(local.missing)
			started := time.Now()
			stats, err := writePrivateDelta(ctx, conn, source, selected)
			log.Printf("PRIVATE_DELTA_HYBRID bytes=%d ranges=%d reads=%d batches=%d resolve_ns=%d read_ns=%d write_ns=%d elapsed_ns=%d ok=%t", stats.bytes, len(selected), stats.reads, stats.batches, stats.resolve.Nanoseconds(), stats.read.Nanoseconds(), stats.write.Nanoseconds(), time.Since(started).Nanoseconds(), err == nil)
			if err != nil {
				return err
			}
			continue
		}
		if n == 0 && off == 0 && local.inlineDelta() {
			started := time.Now()
			stats, err := writePrivateDelta(ctx, conn, source, local.missing)
			log.Printf("PRIVATE_DELTA_INLINE socket=%s bytes=%d reads=%d batches=%d resolve_ns=%d read_ns=%d write_ns=%d elapsed_ns=%d ok=%t", conn.LocalAddr(), stats.bytes, stats.reads, stats.batches, stats.resolve.Nanoseconds(), stats.read.Nanoseconds(), stats.write.Nanoseconds(), time.Since(started).Nanoseconds(), err == nil)
			if err != nil {
				return err
			}
			continue
		}
		window := n&(uint64(1)<<63) != 0
		chunkWindow := n&(uint64(1)<<62) != 0
		n &^= uint64(3) << 62
		if chunkWindow && !window {
			return fmt.Errorf("chunk window requires framed reply")
		}
		if window && n > 64<<10 {
			return fmt.Errorf("private page window too large")
		}
		if n == 0 || n > 2<<20 || off%4096 != 0 || n%4096 != 0 || off > size || n > size-off {
			return fmt.Errorf("invalid private page request")
		}
		var received, readStarted, readDone time.Time
		if timing != nil {
			received = time.Now()
		}
		requiredOffset := off
		var resolved sparse.Run
		if chunkWindow {
			var err error
			resolved, off, n, err = privateChunkWindow(source, off, n, size)
			if err != nil {
				return err
			}
		}
		if uint64(cap(data)) < n {
			data = make([]byte, n)
		} else {
			data = data[:n]
		}
		if timing != nil {
			readStarted = time.Now()
		}
		err := readResolvedPrivateRange(ctx, source, resolved, data, off)
		if err != nil && window && n > 4096 {
			// Speculative neighbors must not turn a readable required page
			// into a fatal VM fault. Never send a partially filled buffer.
			off = requiredOffset
			n = 4096
			data = data[:n]
			err = readPrivatePageRange(ctx, source, data, off)
		}
		if err != nil {
			return err
		}
		if timing != nil {
			readDone = time.Now()
		}
		// Send the authenticated window and its framing in one writev on a
		// Unix socket. Separate header writes otherwise wake the fault thread
		// before any page bytes are available, forcing another round trip.
		var replyHeader [16]byte
		replyHeaderLen := 0
		if chunkWindow {
			binary.LittleEndian.PutUint64(replyHeader[:8], off)
			replyHeaderLen = 8
		}
		if window {
			binary.LittleEndian.PutUint64(replyHeader[replyHeaderLen:replyHeaderLen+8], n)
			replyHeaderLen += 8
		}
		buffers := net.Buffers{replyHeader[:replyHeaderLen], data}
		if _, err := buffers.WriteTo(conn); err != nil {
			return err
		}
		if timing != nil {
			end := time.Now()
			timing.Printf("PAGER_COST ns=%d pid=%d socket=%s requested=%d offset=%d bytes=%d received_ns=%d read_started_ns=%d read_done_ns=%d end_ns=%d", end.UnixNano(), os.Getpid(), conn.LocalAddr(), requiredOffset, off, n, received.UnixNano(), readStarted.UnixNano(), readDone.UnixNano(), end.UnixNano())
		}
	}
}

// Use the root-visible resolved capability directly, as native UFFD does.
// Re-resolving its coordinates loses the coalesced chunk boundary and can
// reread/decode the same physical chunk through multiple smaller Runs.
func readResolvedPrivateRange(ctx context.Context, source uffd.SnapshotReader, resolved sparse.Run, data []byte, off uint64) error {
	if resolved == nil {
		return readPrivatePageRange(ctx, source, data, off)
	}
	if off < resolved.Offset() || off > resolved.End() || uint64(len(data)) > resolved.End()-off {
		return fmt.Errorf("private range outside resolved window")
	}
	n, err := resolved.ReadAt(ctx, data, off-resolved.Offset())
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// Read a final, immutable snapshot view. A failed attempt exposes no bytes.
func readPrivatePageRange(ctx context.Context, source uffd.SnapshotReader, data []byte, off uint64) error {
	n := uint64(len(data))
	for cursor := uint64(0); cursor < n; {
		run, err := source.RunAt(off+cursor, n-cursor)
		if err != nil {
			return err
		}
		if run == nil || run.Offset() != off+cursor || run.End() <= run.Offset() || run.End() > off+n {
			return fmt.Errorf("invalid private source run")
		}
		count := run.End() - run.Offset()
		read, err := run.ReadAt(ctx, data[cursor:cursor+count], 0)
		if err != nil {
			return err
		}
		if uint64(read) != count {
			return io.ErrUnexpectedEOF
		}
		cursor += count
	}
	return nil
}

// Expand only through the root-visible ChunkRun resolver. Never expose bytes
// hidden by an upper data/zero layer. Ordinary runs keep the 64 KiB protocol.
func privateChunkWindow(source uffd.SnapshotReader, off, count, size uint64) (sparse.Run, uint64, uint64, error) {
	resolver, ok := source.(interface {
		ResolveChunkWindow(fetch.ChunkRun, uint64) (fetch.ChunkRun, error)
	})
	if !ok {
		return nil, off, count, nil
	}
	anchor, err := source.RunAt(off, count)
	if err != nil {
		return nil, 0, 0, err
	}
	chunk, ok := anchor.(fetch.ChunkRun)
	if !ok {
		return nil, off, count, nil
	}
	window, err := resolver.ResolveChunkWindow(chunk, 1<<20)
	if err != nil {
		return nil, 0, 0, err
	}
	if window == nil || window.Offset() > off || window.End() < off+4096 || window.End() > size || window.End()-window.Offset() > 1<<20 {
		return nil, 0, 0, fmt.Errorf("invalid root-visible chunk window")
	}
	start := (window.Offset() + 4095) &^ uint64(4095)
	end := window.End() &^ uint64(4095)
	if start > off || end < off+4096 {
		return nil, off, count, nil
	}
	return window, start, end - start, nil
}

// Experimental selection based only on authenticated range geometry, not workload.
func smallPrivateDelta(missing [][2]uint64) [][2]uint64 {
	var out [][2]uint64
	var total uint64
	for _, e := range missing {
		if e[0]%4096 == 0 && e[1] > 0 && e[1]%4096 == 0 && e[1] <= 64<<10 && e[1] <= (8<<20)-total {
			out = append(out, e)
			total += e[1]
		}
	}
	return out
}

func recordedPrivateDelta(missing [][2]uint64) ([][2]uint64, error) {
	f, err := os.Open(os.Getenv("KUASAR_RESIDENCY_HINT"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var hint struct {
		Present [][2]uint64 `json:"present_ranges"`
	}
	if err = json.NewDecoder(io.LimitReader(f, 16<<20)).Decode(&hint); err != nil {
		return nil, err
	}
	var end uint64
	for _, e := range hint.Present {
		if e[0] < end || e[0]%4096 != 0 || e[1] == 0 || e[1]%4096 != 0 || e[0]+e[1] < e[0] {
			return nil, fmt.Errorf("invalid resident hint")
		}
		end = e[0] + e[1]
	}
	out := make([][2]uint64, 0)
	var total uint64
	for _, m := range missing {
		for _, h := range hint.Present {
			lo, hi := max(m[0], h[0]), min(m[0]+m[1], h[0]+h[1])
			if hi > lo {
				n := hi - lo
				if n > (64<<20)-total {
					return nil, fmt.Errorf("resident hint exceeds experiment budget")
				}
				out = append(out, [2]uint64{lo, n})
				total += n
			}
		}
	}
	return out, nil
}
