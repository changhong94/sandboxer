package guestlink

import (
	"encoding/binary"
	"golang.org/x/sys/unix"
	"os"
	"strconv"
)

// Diagnostic only, scoped to the controller's existing threads. No host PMU
// settings or scheduling policy are changed. Failures are reported, not fatal.
func ackPerfCounters() func() map[string]uint64 {
	type counter struct {
		fd   int
		name string
	}
	var counters []counter
	failed := uint64(0)
	entries, _ := os.ReadDir("/proc/self/task")
	for _, e := range entries {
		tid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		for _, item := range []struct {
			name   string
			config uint64
		}{{"cycles", unix.PERF_COUNT_HW_CPU_CYCLES}, {"instructions", unix.PERF_COUNT_HW_INSTRUCTIONS}, {"ref_cycles", unix.PERF_COUNT_HW_REF_CPU_CYCLES}} {
			attr := unix.PerfEventAttr{Type: unix.PERF_TYPE_HARDWARE, Size: unix.PERF_ATTR_SIZE_VER0, Config: item.config, Read_format: unix.PERF_FORMAT_TOTAL_TIME_ENABLED | unix.PERF_FORMAT_TOTAL_TIME_RUNNING}
			fd, err := unix.PerfEventOpen(&attr, tid, -1, -1, unix.PERF_FLAG_FD_CLOEXEC)
			if err != nil {
				failed++
				continue
			}
			counters = append(counters, counter{fd, item.name})
		}
	}
	return func() map[string]uint64 {
		out := map[string]uint64{"open_failures": failed, "thread_count": uint64(len(entries))}
		for _, c := range counters {
			var buf [24]byte
			n, err := unix.Read(c.fd, buf[:])
			unix.Close(c.fd)
			if err != nil || n != 24 {
				out["read_failures"]++
				continue
			}
			count := binary.LittleEndian.Uint64(buf[0:8])
			enabled := binary.LittleEndian.Uint64(buf[8:16])
			running := binary.LittleEndian.Uint64(buf[16:24])
			if running > 0 && enabled > running {
				count = uint64(float64(count) * float64(enabled) / float64(running))
			}
			out[c.name] += count
		}
		return out
	}
}
