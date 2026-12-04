package guestlink

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime/metrics"
	"runtime/pprof"
	"time"
)

// Explicitly opt-in diagnostic profiling; never enabled for formal timings.
func profileRestoreACK(kind string) func() {
	dir := os.Getenv("KUASAR_ACK_CPU_PROFILE_DIR")
	if dir == "" || kind != "fork_restore" {
		return func() {}
	}
	f, e := os.OpenFile(filepath.Join(dir, fmt.Sprintf("ack-%d-%d.pprof", os.Getpid(), time.Now().UnixNano())), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		log.Printf("ACK profile open: %v", e)
		return func() {}
	}
	if e = pprof.StartCPUProfile(f); e != nil {
		f.Close()
		log.Printf("ACK profile start: %v", e)
		return func() {}
	}
	names := []string{"/cpu/classes/gc/total:cpu-seconds", "/gc/heap/allocs:bytes", "/gc/cycles/total:gc-cycles", "/memory/classes/heap/objects:bytes"}
	read := func() map[string]float64 {
		samples := make([]metrics.Sample, len(names))
		for i, n := range names {
			samples[i].Name = n
		}
		metrics.Read(samples)
		values := map[string]float64{}
		for _, s := range samples {
			switch s.Value.Kind() {
			case metrics.KindUint64:
				values[s.Name] = float64(s.Value.Uint64())
			case metrics.KindFloat64:
				values[s.Name] = s.Value.Float64()
			}
		}
		return values
	}
	perf := func() map[string]uint64 { return nil }
	if os.Getenv("KUASAR_ACK_HARDWARE_COUNTERS") == "1" {
		perf = ackPerfCounters()
	}
	before := read()
	start := time.Now()
	cpu := connectionProcessCPU()
	return func() {
		end := time.Now()
		afterCPU := connectionProcessCPU()
		after := read()
		for n, v := range before {
			after[n] -= v
		}
		payload, _ := json.Marshal(map[string]any{"file": f.Name(), "pid": os.Getpid(), "start_ns": start.UnixNano(), "end_ns": end.UnixNano(), "wall_ns": end.Sub(start).Nanoseconds(), "cpu_ns": afterCPU - cpu, "runtime_delta": after, "hardware": perf()})
		log.Printf("ACK_PROFILE_END %s", payload)
		pprof.StopCPUProfile()
		f.Close()
	}
}
