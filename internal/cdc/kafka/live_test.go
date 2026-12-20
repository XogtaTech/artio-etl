package kafka_test

// Live tests against a Kafka-compatible broker. They skip unless
// ARTIO_CDC_KAFKA_BROKERS names one (host:port):
//
//	docker run -d --name rp -p 19092:19092 docker.redpanda.com/redpandadata/redpanda:latest redpanda start \
//	  --mode dev-container --smp 1 --memory 1G --reserve-memory 0M --overprovisioned --node-id 0 --check=false \
//	  --kafka-addr 0.0.0.0:19092 --advertise-kafka-addr 127.0.0.1:19092 --set redpanda.auto_create_topics_enabled=false
//	ARTIO_CDC_KAFKA_BROKERS=127.0.0.1:19092 go test ./internal/cdc/kafka -run Live -v
//
// ARTIO_CDC_KAFKA_RPK names the container to run `rpk` in, for the test that
// trims a topic's log. ARTIO_CDC_KAFKA_BENCH=1 runs the 1M-record measurement.
// Each test makes its own topic and an Iceberg catalog under t.TempDir().

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	kg "github.com/segmentio/kafka-go"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/cdcserve"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type kenv struct {
	t       *testing.T
	brokers string
	topic   string
	dir     string
	cats    sources.Catalogs
	conns   *contract.Connections
	w       *kg.Writer
}

func newEnv(t *testing.T, name string, partitions int) *kenv {
	t.Helper()
	b := os.Getenv("ARTIO_CDC_KAFKA_BROKERS")
	if b == "" {
		t.Skip("ARTIO_CDC_KAFKA_BROKERS is not set")
	}
	dir := t.TempDir()
	if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
		dir, _ = os.MkdirTemp(d, name)
		t.Cleanup(func() { os.RemoveAll(dir) })
	}
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &kenv{t: t, brokers: b, dir: dir, topic: fmt.Sprintf("%s_%d", name, time.Now().UnixNano()%1_000_000_000),
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"k": {URL: "kafka://" + b, Driver: "kafka"}}}}
	e.createTopic(e.topic, partitions)
	e.w = &kg.Writer{Addr: kg.TCP(b), Topic: e.topic, Balancer: &kg.Hash{}, BatchSize: 2000, BatchTimeout: 2 * time.Millisecond,
		RequiredAcks: kg.RequireOne, Async: false}
	t.Cleanup(func() {
		e.w.Close()
		c := &kg.Client{Addr: kg.TCP(b)}
		_, _ = c.DeleteTopics(context.Background(), &kg.DeleteTopicsRequest{Topics: []string{e.topic}})
	})
	return e
}

func (e *kenv) createTopic(name string, parts int) {
	c := &kg.Client{Addr: kg.TCP(e.brokers)}
	resp, err := c.CreateTopics(context.Background(), &kg.CreateTopicsRequest{
		Topics: []kg.TopicConfig{{Topic: name, NumPartitions: parts, ReplicationFactor: 1}}})
	if err != nil {
		e.t.Fatal(err)
	}
	if err := resp.Errors[name]; err != nil {
		e.t.Fatalf("create topic: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
}

func (e *kenv) produce(msgs []kg.Message) {
	e.t.Helper()
	for i := 0; i < len(msgs); i += 5000 {
		j := min(i+5000, len(msgs))
		if err := e.w.WriteMessages(context.Background(), msgs[i:j]...); err != nil {
			e.t.Fatalf("produce: %v", err)
		}
	}
}

// --- workload -----------------------------------------------------------------

type gen struct {
	rng     *rand.Rand
	live    []int64
	pos     map[int64]int
	deleted []int64
	nextID  int64
	final   map[int64]string // id -> "CUSTOMER|amount", as the target should hold it
	ver     map[int64]int64
	wrapped bool
}

func newGen(seed int64) *gen {
	return &gen{rng: rand.New(rand.NewSource(seed)), pos: map[int64]int{}, nextID: 1, final: map[int64]string{}, ver: map[int64]int64{}}
}

const wrapperJSON = `{"type":"struct","fields":[` +
	`{"type":"struct","fields":[{"type":"int64","optional":false,"field":"id"},{"type":"string","optional":true,"field":"customer"},{"type":"int64","optional":true,"field":"amount"}],"optional":true,"name":"shop.public.orders.Value","field":"before"},` +
	`{"type":"struct","fields":[{"type":"int64","optional":false,"field":"id"},{"type":"string","optional":true,"field":"customer"},{"type":"int64","optional":true,"field":"amount"}],"optional":true,"name":"shop.public.orders.Value","field":"after"},` +
	`{"type":"struct","fields":[{"type":"string","field":"version"},{"type":"string","field":"connector"},{"type":"string","field":"name"},{"type":"int64","field":"ts_ms"},{"type":"int64","field":"lsn"}],"field":"source"},` +
	`{"type":"string","field":"op"},{"type":"int64","field":"ts_ms"}],"optional":false,"name":"shop.public.orders.Envelope"}`

func (g *gen) addLive(id int64) {
	g.pos[id] = len(g.live)
	g.live = append(g.live, id)
}

func (g *gen) removeLive(id int64) {
	i := g.pos[id]
	last := g.live[len(g.live)-1]
	g.live[i] = last
	g.pos[last] = i
	g.live = g.live[:len(g.live)-1]
	delete(g.pos, id)
}

func (g *gen) record(op string, id int64, withAfter, withBefore bool, now int64) kg.Message {
	img := func(on bool) string {
		if !on {
			return "null"
		}
		v := g.ver[id]
		return fmt.Sprintf(`{"id":%d,"customer":"c%dv%d","amount":%d}`, id, id, v, v)
	}
	before := "null"
	if withBefore {
		before = fmt.Sprintf(`{"id":%d}`, id)
	}
	env := fmt.Sprintf(`{"before":%s,"after":%s,"source":{"version":"2.5.0","connector":"postgresql","name":"shop","ts_ms":%d,"lsn":%d},"op":%q,"ts_ms":%d}`,
		before, img(withAfter), now, id, op, now)
	if g.wrapped {
		env = `{"schema":` + wrapperJSON + `,"payload":` + env + `}`
	}
	return kg.Message{Key: []byte(fmt.Sprintf(`{"id":%d}`, id)), Value: []byte(env)}
}

// next makes one change: snapshot reads while snap > 0, then a mix of
// updates, deletes, inserts and re-inserts of deleted keys.
func (g *gen) next(snap *int, now int64) []kg.Message {
	if *snap > 0 {
		*snap--
		id := g.nextID
		g.nextID++
		g.ver[id] = 0
		g.addLive(id)
		g.final[id] = fmt.Sprintf("C%dV0|0", id)
		return []kg.Message{g.record("r", id, true, false, now)}
	}
	r := g.rng.Intn(100)
	switch {
	case r < 50 && len(g.live) > 0:
		id := g.live[g.rng.Intn(len(g.live))]
		g.ver[id]++
		g.final[id] = fmt.Sprintf("C%dV%d|%d", id, g.ver[id], g.ver[id])
		return []kg.Message{g.record("u", id, true, false, now)}
	case r < 70 && len(g.live) > 0:
		id := g.live[g.rng.Intn(len(g.live))]
		g.removeLive(id)
		g.deleted = append(g.deleted, id)
		delete(g.final, id)
		del := g.record("d", id, false, true, now)
		out := []kg.Message{del}
		if g.rng.Intn(10) < 3 {
			out = append(out, kg.Message{Key: del.Key}) // Debezium's tombstone
		}
		return out
	default:
		var id int64
		if len(g.deleted) > 0 && g.rng.Intn(10) < 3 {
			id = g.deleted[len(g.deleted)-1]
			g.deleted = g.deleted[:len(g.deleted)-1]
		} else {
			id = g.nextID
			g.nextID++
		}
		g.ver[id]++
		g.addLive(id)
		g.final[id] = fmt.Sprintf("C%dV%d|%d", id, g.ver[id], g.ver[id])
		return []kg.Message{g.record("c", id, true, false, now)}
	}
}

func (g *gen) batch(n, snap int) []kg.Message {
	now := time.Now().UnixMilli()
	var out []kg.Message
	s := snap
	for len(out) < n {
		out = append(out, g.next(&s, now)...)
	}
	return out
}

// --- document, serve, compare ---------------------------------------------------

func (e *kenv) doc(format string, mutate func(*contract.Source)) *contract.Document {
	src := contract.Source{Kind: "cdc", Connection: "k", Driver: "kafka", Topic: e.topic, Format: format}
	if mutate != nil {
		mutate(&src)
	}
	d := &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "kafka_" + e.topic,
		Blocks: []contract.Block{{Name: "src", Source: src, Columns: []contract.Column{
			{Name: "id", Type: "bigint", Keep: true},
			{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
			{Name: "amount", Type: "bigint", Keep: true},
		}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + e.topic, Load: contract.Load{
			Mode: "cdc", Keys: []string{"id"}, OperationColumn: "_cdc_op", SequenceColumn: "_cdc_seq",
			Operations: &contract.Operations{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}, DeleteMode: "hard"}}},
	}}
	if err := d.Validate(); err != nil {
		e.t.Fatalf("validate: %v", err)
	}
	return d
}

type served struct {
	cancel context.CancelFunc
	done   chan error
	addr   string
}

func freeAddr() string {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	defer l.Close()
	return l.Addr().String()
}

func (e *kenv) serve(doc *contract.Document, tune func(*cdcserve.CDCOptions)) *served {
	e.t.Helper()
	addr := freeAddr()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	opts := cdcserve.CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		Batch: cdc.BatchOptions{MaxRows: 10_000, MaxWait: 200 * time.Millisecond}, Listen: addr, Ready: ready}
	if tune != nil {
		tune(&opts)
	}
	s := &served{cancel: cancel, done: make(chan error, 1), addr: addr}
	go func() { s.done <- cdcserve.Serve(ctx, doc, opts) }()
	select {
	case <-ready:
	case err := <-s.done:
		e.t.Fatalf("serve ended before it was ready: %v", err)
	case <-time.After(2 * time.Minute):
		e.t.Fatal("serve not ready")
	}
	e.t.Cleanup(cancel)
	return s
}

func (s *served) stop() error {
	s.cancel()
	select {
	case err := <-s.done:
		return err
	case <-time.After(60 * time.Second):
		return fmt.Errorf("serve did not stop")
	}
}

func metrics(addr string) (cdcserve.BlockReport, bool) {
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		return cdcserve.BlockReport{}, false
	}
	defer resp.Body.Close()
	var r cdcserve.Report
	if json.NewDecoder(resp.Body).Decode(&r) != nil || len(r.Blocks) == 0 {
		return cdcserve.BlockReport{}, false
	}
	return r.Blocks[0], true
}

func eventually(t *testing.T, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (e *kenv) lake() (map[int64]string, error) {
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.topic},
		[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "customer", Type: "string"}, {Name: "amount", Type: "bigint"}}, nil, e.cats)
	if err != nil {
		return nil, err
	}
	out := map[int64]string{}
	id, c, a := f.Index("id"), f.Index("customer"), f.Index("amount")
	for r := 0; r < f.NumRows(); r++ {
		k := f.At(r, id).I
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("key %d is in the target twice", k)
		}
		cs := "<null>"
		if v := f.At(r, c); !v.Null {
			cs = v.S
		}
		out[k] = fmt.Sprintf("%s|%d", cs, f.At(r, a).I)
	}
	return out, nil
}

func diff(want, got map[int64]string) string {
	var out []string
	for k, v := range want {
		if w, ok := got[k]; !ok {
			out = append(out, fmt.Sprintf("%d missing (want %s)", k, v))
		} else if w != v {
			out = append(out, fmt.Sprintf("%d want %s got %s", k, v, w))
		}
		if len(out) > 5 {
			break
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok && len(out) < 9 {
			out = append(out, fmt.Sprintf("%d extra (%s)", k, v))
		}
	}
	if len(out) == 0 {
		return ""
	}
	return fmt.Sprintf("%d want vs %d got rows: %v", len(want), len(got), out)
}

func (e *kenv) waitEqual(want map[int64]string, timeout time.Duration) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		l, err := e.lake()
		if err != nil {
			last = err.Error()
		} else if last = diff(want, l); last == "" {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("the target never equalled the producer's final state: %s", last)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func (e *kenv) status() cdcserve.BlockStatus {
	st, err := cdcserve.CDCStatus(context.Background(), e.doc("debezium", nil), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) == 0 {
		e.t.Fatalf("status: %v", err)
	}
	return st[0]
}

// --- tests ----------------------------------------------------------------------

// 200k Debezium changes over 3 partitions, snapshot reads first, are served
// into Iceberg and the target equals the producer's final state.
func TestLiveDebeziumEqualsTheProducersFinalState(t *testing.T) {
	e := newEnv(t, "dbz", 3)
	g := newGen(1)
	e.produce(g.batch(200_000, 20_000))
	t.Logf("produced; expecting %d live rows", len(g.final))
	s := e.serve(e.doc("debezium", nil), nil)
	e.waitEqual(g.final, 3*time.Minute)
	eventually(t, 30*time.Second, "caught up", func() bool { r, _ := metrics(s.addr); return r.CaughtUp })
	r, _ := metrics(s.addr)
	if !strings.HasPrefix(r.Offset, "kafka:[") || r.Lag != 0 {
		t.Errorf("offset %q lag %d", r.Offset, r.Lag)
	}
	t.Logf("%d changes in %d batches; offset %s", r.Changes, r.Batches, r.Offset)
	// `cdc status` reads the vector from the table.
	st := e.status()
	var vec []struct{ Partition, Last int64 }
	if err := json.Unmarshal([]byte(strings.TrimPrefix(st.Offset, "kafka:")), &vec); err != nil || len(vec) != 3 {
		t.Errorf("status offset %q: %v", st.Offset, err)
	}
	t.Logf("cdc status offset: %s", st.Offset)
	// Records arriving while it runs, with the schema wrapper this time.
	g.wrapped = true
	e.produce(g.batch(5_000, 0))
	e.waitEqual(g.final, time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// The connector alone: stop and restart from the last batch's end any number
// of times and every record is delivered exactly once per partition, in order.
func TestLiveConnectorResumeHasNoGapAndNoDuplicate(t *testing.T) {
	e := newEnv(t, "resume", 3)
	g := newGen(2)
	msgs := g.batch(30_000, 5_000)
	e.produce(msgs)
	doc := e.doc("debezium", nil)
	b := doc.Pipeline.Blocks[0]
	d, _ := cdc.Lookup("kafka")
	cfg := cdcserve.CDCConfig("src", b.Source, e.conns.Connections["k"])
	cfg.Keys, cfg.Batch = []string{"id"}, cdc.BatchOptions{MaxRows: 777, MaxWait: 50 * time.Millisecond}
	cfg.Declared = map[string]string{"id": "bigint", "customer": "string", "amount": "bigint"}

	// Tombstones are not changes: count what was produced that is.
	want := 0
	for _, m := range msgs {
		if m.Value != nil {
			want++
		}
	}
	seen := map[int32][]int64{}
	var from cdc.Offset
	total := 0
	for round := 0; round < 6; round++ {
		c, err := d.Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if from == nil {
			_, from, err = c.Snapshot(context.Background(), b.Source.CDCTable())
			if err != nil {
				t.Fatal(err)
			}
		} else if err := c.Resumable(context.Background(), from); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		n := 0
		for batch, err := range c.Stream(ctx, from) {
			if err != nil {
				t.Fatal(err)
			}
			for _, ch := range batch.Changes {
				p := ch.Source.Position.(interface{ Partitions() []int32 })
				part := p.Partitions()[0]
				seen[part] = append(seen[part], ch.Source.Position.(cdc.Sequenced).Sequence())
			}
			from = batch.End
			total += len(batch.Changes)
			if n++; (n == 7 && round < 5) || total >= want {
				break // a crash after a few batches, or everything is in
			}
		}
		cancel()
		c.Close()
	}
	if total != want {
		t.Errorf("delivered %d changes, produced %d", total, want)
	}
	for part, offs := range seen {
		for i := 1; i < len(offs); i++ {
			if offs[i] <= offs[i-1] {
				t.Fatalf("partition %d: offset %d delivered after %d (duplicate or reorder)", part, offs[i], offs[i-1])
			}
		}
	}
	t.Logf("%d changes over %d partitions across 6 restarts, no duplicate, none missing; end %s", total, len(seen), cdc.Format(from))
}

func buildBinary(t *testing.T) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "artio-etl")
	if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
		out = filepath.Join(d, "artio-etl-kafka")
	}
	if b, err := exec.Command("go", "build", "-o", out, "github.com/xogtatech/artio-etl/cmd/artio-etl").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, b)
	}
	t.Cleanup(func() { os.Remove(out) })
	return out
}

type syncBuf struct {
	mu sync.Mutex
	b  []byte
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.b = append(b.b, p...)
	b.mu.Unlock()
	return len(p), nil
}
func (b *syncBuf) String() string { b.mu.Lock(); defer b.mu.Unlock(); return string(b.b) }

type files struct{ doc, conns, cats, addr string }

func (e *kenv) writeFiles(doc *contract.Document) files {
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: freeAddr()}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(e.conns)
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

func startBinary(t *testing.T, bin string, f files) (*exec.Cmd, *syncBuf) {
	cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr, "--batch-interval", "100ms") // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	out := &syncBuf{}
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return cmd, out
}

// kill -9 in the middle of a stream while the producer keeps writing, then a
// restart: the target equals the producer's final state.
func TestLiveKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newEnv(t, "kill9", 3)
	g := newGen(3)
	e.produce(g.batch(60_000, 10_000))
	bin := buildBinary(t)
	f := e.writeFiles(e.doc("debezium", nil))
	cmd, _ := startBinary(t, bin, f)
	var mu sync.Mutex
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // the producer keeps going
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			mu.Lock()
			m := g.batch(500, 0)
			mu.Unlock()
			e.produce(m)
			time.Sleep(20 * time.Millisecond)
		}
	}()
	eventually(t, 3*time.Minute, "some batches committed", func() bool { r, ok := metrics(f.addr); return ok && r.Batches >= 3 })
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_, _ = cmd.Process.Wait()
	t.Logf("killed -9; the table's offset: %s", e.status().Offset)
	time.Sleep(2 * time.Second)
	cmd, logs := startBinary(t, bin, f)
	eventually(t, 2*time.Minute, "restarted and streaming", func() bool { r, ok := metrics(f.addr); return ok && r.State == "streaming" })
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	mu.Lock()
	want := g.final
	mu.Unlock()
	e.waitEqual(want, 2*time.Minute)
	if !strings.Contains(logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", logs.String())
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	_, _ = cmd.Process.Wait()
	// `cdc status` through the CLI prints the vector.
	out, err := exec.Command(bin, "cdc", "status", f.doc, "--catalogs-file", f.cats).CombinedOutput() // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	if err != nil || !strings.Contains(string(out), `kafka:[{\"partition\":0,\"last\":`) {
		t.Errorf("cdc status: %v\n%s", err, out)
	}
	t.Logf("cdc status:\n%s", out)
}

// A plain JSON topic is an append-only stream of inserts.
func TestLiveJSONAppendOnly(t *testing.T) {
	e := newEnv(t, "plain", 3)
	want := map[int64]string{}
	var msgs []kg.Message
	for i := int64(1); i <= 20_000; i++ {
		msgs = append(msgs, kg.Message{Key: []byte(strconv.FormatInt(i, 10)),
			Value: []byte(fmt.Sprintf(`{"id":%d,"customer":"u%d","amount":%d,"extra":true}`, i, i, i*3))})
		want[i] = fmt.Sprintf("U%d|%d", i, i*3)
	}
	e.produce(msgs)
	s := e.serve(e.doc("json", nil), nil)
	e.waitEqual(want, time.Minute)
	// More arrive while it runs.
	msgs = nil
	for i := int64(20_001); i <= 21_000; i++ {
		msgs = append(msgs, kg.Message{Key: []byte(strconv.FormatInt(i, 10)), Value: []byte(fmt.Sprintf(`{"id":%d,"customer":"u%d","amount":%d}`, i, i, i*3))})
		want[i] = fmt.Sprintf("U%d|%d", i, i*3)
	}
	e.produce(msgs)
	e.waitEqual(want, time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A start position the log no longer holds is refused with the retention
// explanation, never silently skipped.
func TestLiveRetentionExpiredStartIsRefused(t *testing.T) {
	rpk := os.Getenv("ARTIO_CDC_KAFKA_RPK")
	if rpk == "" {
		t.Skip("ARTIO_CDC_KAFKA_RPK (the broker's container) is not set")
	}
	e := newEnv(t, "ret", 1)
	g := newGen(4)
	e.produce(g.batch(3_000, 1_000))
	s := e.serve(e.doc("debezium", nil), nil)
	e.waitEqual(g.final, time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	committed := e.status().Offset
	e.produce(g.batch(3_000, 0))
	out, err := exec.Command("docker", "exec", rpk, "rpk", "-X", "brokers=127.0.0.1:"+e.brokers[strings.LastIndex(e.brokers, ":")+1:],
		"topic", "trim-prefix", e.topic, "--offset", "5000", "--no-confirm").CombinedOutput()
	if err != nil {
		t.Fatalf("trim: %v\n%s", err, out)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	opts := cdcserve.CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats, Ctx: ctx}, Log: nil}
	serr := cdcserve.Serve(ctx, e.doc("debezium", nil), opts)
	if cdc.CodeOf(serr) != cdc.ErrPositionUnavailable || !strings.Contains(serr.Error(), "retention") {
		t.Fatalf("committed %s; serve returned %v", committed, serr)
	}
	t.Logf("refused: %v", serr)
	// With snapshot when-needed it restarts from startAt instead.
	doc := e.doc("debezium", func(s *contract.Source) { s.Snapshot = "when-needed" })
	s2 := e.serve(doc, nil)
	eventually(t, time.Minute, "caught up", func() bool { r, _ := metrics(s2.addr); return r.CaughtUp && r.Batches > 0 })
	_ = s2.stop()
}

// A record that cannot be decoded stops the stream naming its partition and
// offset; under skip it is counted and passed.
func TestLiveBadRecord(t *testing.T) {
	e := newEnv(t, "bad", 1)
	g := newGen(5)
	msgs := g.batch(100, 100)
	msgs = append(msgs, kg.Message{Key: []byte(`{"id":1}`), Value: []byte("{not json")})
	msgs = append(msgs, g.batch(50, 0)...)
	e.produce(msgs)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	serr := cdcserve.Serve(ctx, e.doc("debezium", nil), cdcserve.CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats, Ctx: ctx}})
	if cdc.CodeOf(serr) != cdc.ErrBadRecord || !strings.Contains(serr.Error(), "partition 0 offset 100") {
		t.Fatalf("serve returned %v", serr)
	}
	t.Logf("refused: %v", serr)
	doc := e.doc("debezium", func(s *contract.Source) { s.OnBadRecord = "skip" })
	s := e.serve(doc, nil)
	e.waitEqual(g.final, time.Minute)
	_ = s.stop()
}

// A field that appears in the records is added to the target.
func TestLiveNewColumnReachesTheTarget(t *testing.T) {
	e := newEnv(t, "newcol", 1)
	g := newGen(6)
	e.produce(g.batch(1_000, 1_000))
	s := e.serve(e.doc("debezium", nil), nil)
	e.waitEqual(g.final, time.Minute)
	e.produce([]kg.Message{{Key: []byte(`{"id":9999}`), Value: []byte(`{"before":null,"after":{"id":9999,"customer":"zed","amount":5,"region":"emea"},"source":{"ts_ms":1},"op":"c"}`)}})
	eventually(t, time.Minute, "the new column in the target", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.topic},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "region", Type: "string"}}, nil, e.cats)
		if err != nil {
			return false
		}
		for r := 0; r < f.NumRows(); r++ {
			if f.At(r, f.Index("id")).I == 9999 {
				return f.At(r, f.Index("region")).S == "emea"
			}
		}
		return false
	})
	_ = s.stop()
}

// ARTIO_CDC_KAFKA_BENCH=1: 1M Debezium records over 3 partitions produced
// while the real binary runs; throughput, produce-to-commit latency, peak RSS.
func TestLiveBenchThroughputAndLatency(t *testing.T) {
	if os.Getenv("ARTIO_CDC_KAFKA_BENCH") != "1" {
		t.Skip("ARTIO_CDC_KAFKA_BENCH is not 1")
	}
	for _, wrapped := range []bool{false, true} {
		n := 1_000_000
		if wrapped {
			n = 200_000
		}
		t.Run(fmt.Sprintf("wrapped=%v", wrapped), func(t *testing.T) {
			e := newEnv(t, "bench", 3)
			bin := buildBinary(t)
			f := e.writeFiles(e.doc("debezium", nil))
			cmd, _ := startBinary(t, bin, f)
			var peak int
			var pmu sync.Mutex
			stopRSS := make(chan struct{})
			go func() {
				for {
					select {
					case <-stopRSS:
						return
					case <-time.After(100 * time.Millisecond):
						out, _ := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(cmd.Process.Pid)).Output()
						v, _ := strconv.Atoi(strings.TrimSpace(string(out)))
						pmu.Lock()
						peak = max(peak, v)
						pmu.Unlock()
					}
				}
			}()
			eventually(t, 3*time.Minute, "streaming", func() bool { r, ok := metrics(f.addr); return ok && r.State == "streaming" })
			g := newGen(7)
			g.wrapped = wrapped
			t0 := time.Now()
			snap := 100_000
			produced, changes := 0, 0
			for produced < n {
				chunk := g.batch(10_000, snap)
				snap = 0
				e.produce(chunk)
				produced += len(chunk)
				for _, m := range chunk {
					if m.Value != nil {
						changes++
					}
				}
			}
			wrote := time.Since(t0)
			var rep cdcserve.BlockReport
			eventually(t, 20*time.Minute, "the stream to drain", func() bool {
				rep, _ = metrics(f.addr)
				return rep.Changes >= int64(changes) && rep.CaughtUp
			})
			drained := time.Since(t0)
			e.waitEqual(g.final, 5*time.Minute)
			close(stopRSS)
			_ = cmd.Process.Signal(syscall.SIGTERM)
			_ = cmd.Wait()
			pmu.Lock()
			t.Logf("wrapped=%v | %d records produced in %s, in the target %s after the first: %.0f records/s end to end (%.0f/s produced); %d batches; latency p50 %dms p99 %dms; peak RSS %d MB; target equals producer",
				wrapped, produced, wrote.Round(time.Millisecond), drained.Round(time.Millisecond), float64(produced)/drained.Seconds(),
				float64(produced)/wrote.Seconds(), rep.Batches, rep.LatencyP50Ms, rep.LatencyP99Ms, peak/1024)
			pmu.Unlock()
		})
	}
}
