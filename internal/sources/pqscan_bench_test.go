package sources

import (
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// A scan alone, over a lake the runner's gaps test built. It exists to measure
// the Parquet read path without an operator or a writer in the way:
//
//	ARTIO_PQSCAN_LAKE=/tmp/gaps-pqread/lake ARTIO_PQSCAN_COLS=event_id,region go test ./internal/sources -run PqScan -v -count=1
//
// ARTIO_PQSCAN_REPS runs per measurement (default 5), ARTIO_PQSCAN_CPUPROFILE
// and ARTIO_PQSCAN_MEMPROFILE name profile files, ARTIO_PQSCAN_FILTERS is a
// "|"-separated list of declared filters.
func TestPqScan(t *testing.T) {
	lake := os.Getenv("ARTIO_PQSCAN_LAKE")
	if lake == "" {
		t.Skip("set ARTIO_PQSCAN_LAKE to a lake built by the runner's gaps test")
	}
	types := map[string]string{
		"event_id": "bigint", "cust_id": "bigint", "amount_cents": "bigint", "updated_at": "timestamp",
		"region": "string", "email": "string", "payload": "string", "tags": "array<string>",
		"qty": "bigint", "price": "double", "discount": "double", "created_at": "timestamp",
		"ship_date": "string", "note": "string", "flag": "boolean", "code": "string", "sep": "string",
	}
	var cols []contract.Column
	for _, n := range strings.Split(os.Getenv("ARTIO_PQSCAN_COLS"), ",") {
		if n = strings.TrimSpace(n); n != "" {
			cols = append(cols, contract.Column{Name: n, Type: types[n], Keep: true})
		}
	}
	var filters []string
	if f := os.Getenv("ARTIO_PQSCAN_FILTERS"); f != "" {
		filters = strings.Split(f, "|")
	}
	cats := Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "read"}}
	src := contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.events"}
	reps := 5
	if v := os.Getenv("ARTIO_PQSCAN_REPS"); v != "" {
		reps = 0
		for _, c := range v {
			reps = reps*10 + int(c-'0')
		}
	}
	if p := os.Getenv("ARTIO_PQSCAN_CPUPROFILE"); p != "" {
		f, _ := os.Create(p)
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	for i := 0; i < reps; i++ {
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		start := time.Now()
		s, err := Open(src, cols, nil, cats, ReadOptions{Filters: filters})
		if err != nil {
			t.Fatal(err)
		}
		rows := 0
		var sum int64
		for b, err := range s.Batches {
			if err != nil {
				t.Fatal(err)
			}
			rows += b.NumRows()
			sum += int64(b.NumRows())
		}
		took := time.Since(start)
		runtime.ReadMemStats(&m1)
		var ru syscall.Rusage
		syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
		t.Logf("rep %d rows=%d %v alloc=%dMB gcs=%d gcpause=%v maxrss=%dMB", i, rows, took.Round(time.Millisecond),
			(m1.TotalAlloc-m0.TotalAlloc)>>20, m1.NumGC-m0.NumGC, time.Duration(m1.PauseTotalNs-m0.PauseTotalNs).Round(time.Millisecond), ru.Maxrss>>20)
	}
	if p := os.Getenv("ARTIO_PQSCAN_MEMPROFILE"); p != "" {
		f, _ := os.Create(p)
		pprof.Lookup("allocs").WriteTo(f, 0)
		f.Close()
	}
}
