package memory

import (
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"sync"
	"time"
)

// A heap profile taken at the end of a run describes what was live at the
// end, which for a pipeline is nothing much; the figure an operator sees is
// the peak, and what held memory at the peak is what a profile has to show.
//
// StartPeakProfile samples the runtime every few milliseconds and, each time
// the in-use heap reaches a new high, writes the heap profile to path, so the
// file left behind is the profile taken nearest the peak. The write happens
// on the sampler's goroutine, not the run's, and the cost is one ReadMemStats
// per sample (a brief stop of the world, measured in tens of microseconds).
//
// The caller runs stop when the run ends; it writes a last line to stderr
// with the peak in-use and system figures, in the units the comparison tables
// use. The harness reads it from the process's stderr beside the RSS that
// /usr/bin/time reports.
//
//	ARTIO_MEMPROFILE=/path/heap.prof artio-etl run pipeline.json
//	ARTIO_MEMPROFILE_GC=1   collect before each profile: the live heap at the peak, timing perturbed
//	go tool pprof -sample_index=inuse_space -top artio-etl /path/heap.prof
func StartPeakProfile(path string) (stop func()) {
	if path == "" {
		return func() {}
	}
	// ARTIO_MEMPROFILE_GC=1 collects before writing a profile at a new high of
	// the heap in use; ARTIO_MEMPROFILE_GC=live collects on every sample, at a
	// tenth of the rate, and profiles the new highs of the live heap instead:
	// what the run holds, not what it has not yet collected.
	mode := os.Getenv("ARTIO_MEMPROFILE_GC")
	forceGC := mode != ""
	liveMode := mode == "live"
	// ARTIO_MEMTRACE: a line per sample, "ms heapAlloc heapInuse nextGC numGC"
	// in bytes, for reading the heap's course against the run's phases.
	var trace *os.File
	if tp := os.Getenv("ARTIO_MEMTRACE"); tp != "" {
		trace, _ = os.Create(tp) // #nosec G304 G703 -- the path comes from the operator's flags, environment or configuration; the path comes from the operator's flags or environment; the run id is generated internally
	}
	t0 := time.Now()
	done := make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	var peakInuse, peakSys, lastWritten uint64
	sample := func() {
		if liveMode {
			runtime.GC()
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		mu.Lock()
		defer mu.Unlock()
		if liveMode {
			// After a collection the heap in use is the live heap.
			ms.HeapInuse = ms.HeapAlloc
		}
		if trace != nil {
			fmt.Fprintf(trace, "%d %d %d %d %d\n", time.Since(t0).Milliseconds(), ms.HeapAlloc, ms.HeapInuse, ms.NextGC, ms.NumGC)
		}
		peakSys = max(peakSys, ms.Sys)
		if ms.HeapInuse <= peakInuse {
			return
		}
		peakInuse = ms.HeapInuse
		// A profile is a few megabytes to write; take one when the heap has
		// grown by a twentieth since the last, and always the first time.
		if lastWritten > 0 && peakInuse < lastWritten+lastWritten/20 {
			return
		}
		f, err := os.Create(path + ".tmp") // #nosec G304 -- the path comes from the operator's flags, environment or configuration
		if err != nil {
			return
		}
		// With ARTIO_MEMPROFILE_GC set the profile is of the live heap at the
		// peak rather than of the last collection's: a forced collection
		// first, which perturbs the run's timing and is for diagnosis only.
		if forceGC && !liveMode {
			runtime.GC()
		}
		if err := pprof.Lookup("heap").WriteTo(f, 0); err == nil {
			_ = f.Close()
			_ = os.Rename(path+".tmp", path)
			lastWritten = peakInuse
		} else {
			_ = f.Close()
		}
	}
	go func() {
		every := 20 * time.Millisecond
		if liveMode {
			every = 100 * time.Millisecond
		}
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				sample()
			}
		}
	}()
	return func() {
		once.Do(func() {
			close(done)
			sample()
			mu.Lock()
			defer mu.Unlock()
			fmt.Fprintf(os.Stderr, "artio-etl: peak heap in use %d MB, runtime sys %d MB, profile %s\n",
				peakInuse>>20, peakSys>>20, path)
			if trace != nil {
				_ = trace.Close()
			}
		})
	}
}
