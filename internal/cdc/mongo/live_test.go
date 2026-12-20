package mongo_test

// Live change-data-capture tests against a real MongoDB. They need a replica
// set (change streams require one; a single node is enough) and skip unless
// ARTIO_CDC_MONGO_URL names it:
//
//	docker run -d --name cdc-mongo -p 127.0.0.1:37017:27017 mongo:7 mongod --replSet rs0 --bind_ip_all --oplogSize 990
//	docker exec cdc-mongo mongosh --quiet --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"127.0.0.1:27017"}]})'
//	ARTIO_CDC_MONGO_URL='mongodb://127.0.0.1:37017/?directConnection=true' go test ./internal/cdc/mongo -run Live -v
//
// ARTIO_CDC_MONGO_ROLL=1 adds the oplog-window test, which writes about a
// gigabyte to roll a 990 MB oplog over; ARTIO_CDC_BENCH=1 adds the throughput
// run. Each test uses its own database and drops it.
//
// They drive the engine the way an operator does: Serve over a cdc document,
// an Iceberg catalog on local disk, and equality of the target with the source
// on the declared columns.

import (
	"context"
	"encoding/json"
	"fmt"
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

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/xogtatech/artio-etl/internal/cdc"
	mgo "github.com/xogtatech/artio-etl/internal/cdc/mongo"
	"github.com/xogtatech/artio-etl/internal/cdcserve"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type live struct {
	t     *testing.T
	url   string
	cl    *mongo.Client
	db    string
	coll  string
	col   *mongo.Collection
	dir   string
	cats  sources.Catalogs
	conns *contract.Connections
	props map[string]string
}

func newLive(t *testing.T, coll string) *live {
	t.Helper()
	url := os.Getenv("ARTIO_CDC_MONGO_URL")
	if url == "" {
		t.Skip("ARTIO_CDC_MONGO_URL is not set")
	}
	cl, err := mongo.Connect(options.Client().ApplyURI(url))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
		dir, _ = os.MkdirTemp(d, coll)
	}
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &live{t: t, url: url, cl: cl, db: "artio_cdc_" + coll, coll: coll, dir: dir,
		cats: sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}}}
	e.col = cl.Database(e.db).Collection(coll)
	e.setConns(nil)
	_ = cl.Database(e.db).Drop(context.Background())
	t.Cleanup(func() {
		_ = cl.Database(e.db).Drop(context.Background())
		_ = cl.Disconnect(context.Background())
		if os.Getenv("ARTIO_CDC_SCRATCH") != "" {
			os.RemoveAll(dir)
		}
	})
	return e
}

func (e *live) setConns(props map[string]string) {
	e.props = props
	e.conns = &contract.Connections{Connections: map[string]contract.Connection{"mg": {URL: e.url, Driver: "mongodb", Properties: props}}}
}

func (e *live) table() string  { return e.db + "." + e.coll }
func (e *live) target() string { return "cdc." + e.coll }

// insert makes n documents {_id: 1..n, customer: "cust<i>", amount: i*10}.
func (e *live) insert(n int) {
	e.t.Helper()
	for lo := 1; lo <= n; lo += 10_000 {
		hi := min(lo+9_999, n)
		docs := make([]any, 0, hi-lo+1)
		for i := lo; i <= hi; i++ {
			docs = append(docs, bson.D{{Key: "_id", Value: int64(i)}, {Key: "customer", Value: "cust" + strconv.Itoa(i)}, {Key: "amount", Value: int64(i) * 10}})
		}
		if _, err := e.col.InsertMany(context.Background(), docs); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *live) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "live_" + e.coll,
		Blocks: []contract.Block{{
			Name:   "src",
			Source: contract.Source{Kind: "cdc", Connection: "mg", Driver: "mongodb", Table: e.table()},
			Columns: []contract.Column{
				{Name: "_id", Alias: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: e.target(), Load: load}},
	}}
}

func replaceLoad(strategy string) contract.Load {
	return contract.Load{Mode: "cdc", Keys: []string{"id"}, Strategy: strategy, OperationColumn: "_cdc_op", SequenceColumn: "_cdc_seq",
		Operations: &contract.Operations{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}, DeleteMode: "hard"}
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

func (e *live) serve(doc *contract.Document, tune func(*cdcserve.CDCOptions)) *served {
	e.t.Helper()
	addr := freeAddr()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	opts := cdcserve.CDCOptions{
		Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		Batch:   cdc.BatchOptions{MaxRows: 10_000, MaxWait: 200 * time.Millisecond},
		Listen:  addr, Ready: ready,
	}
	if tune != nil {
		tune(&opts)
	}
	s := &served{cancel: cancel, done: make(chan error, 1), addr: addr}
	go func() { s.done <- cdcserve.Serve(ctx, doc, opts) }()
	select {
	case <-ready:
	case err := <-s.done:
		e.t.Fatalf("serve ended before it was ready: %v", err)
	case <-time.After(5 * time.Minute):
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

func metricsAt(addr string) (cdcserve.BlockReport, bool) {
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

func (s *served) report(t *testing.T) cdcserve.BlockReport {
	t.Helper()
	r, ok := metricsAt(s.addr)
	if !ok {
		t.Fatal("metrics unavailable")
	}
	return r
}

// src is the collection as the target should hold it.
func (e *live) src() map[int64]string {
	cur, err := e.col.Find(context.Background(), bson.D{})
	if err != nil {
		e.t.Fatal(err)
	}
	defer cur.Close(context.Background())
	out := map[int64]string{}
	for cur.Next(context.Background()) {
		var d struct {
			ID       int64   `bson:"_id"`
			Customer *string `bson:"customer"`
			Amount   int64   `bson:"amount"`
		}
		if err := cur.Decode(&d); err != nil {
			e.t.Fatal(err)
		}
		c := "<null>"
		if d.Customer != nil {
			c = strings.ToUpper(*d.Customer)
		}
		out[d.ID] = fmt.Sprintf("%s|%d", c, d.Amount)
	}
	return out
}

func (e *live) lake() (map[int64]string, error) {
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: e.target()},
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

func diff(a, b map[int64]string) string {
	var out []string
	for k, v := range a {
		if w, ok := b[k]; !ok {
			out = append(out, fmt.Sprintf("%d only in source (%s)", k, v))
		} else if w != v {
			out = append(out, fmt.Sprintf("%d source %s target %s", k, v, w))
		}
		if len(out) > 5 {
			break
		}
	}
	for k, v := range b {
		if _, ok := a[k]; !ok && len(out) <= 8 {
			out = append(out, fmt.Sprintf("%d only in target (%s)", k, v))
		}
	}
	return fmt.Sprintf("%d vs %d rows: %v", len(a), len(b), out)
}

func (e *live) waitEqual(timeout time.Duration) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		l, err := e.lake()
		if err != nil {
			last = err.Error()
		} else if s := e.src(); len(s) == len(l) && diff(s, l) == fmt.Sprintf("%d vs %d rows: []", len(s), len(l)) {
			return
		} else {
			last = diff(s, l)
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("target never equalled the source: %s", last)
		}
		time.Sleep(300 * time.Millisecond)
	}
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

// writer runs inserts, updates and deletes until stopped.
func (e *live) writer(stop <-chan struct{}, wg *sync.WaitGroup, pause time.Duration) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			lo := 1 + i*7%190_000
			if _, err := e.col.InsertOne(ctx, bson.D{{Key: "_id", Value: 1_000_000 + i}, {Key: "customer", Value: fmt.Sprintf("new%d", i)}, {Key: "amount", Value: i}}); err != nil {
				return
			}
			if _, err := e.col.UpdateMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: lo}, {Key: "$lte", Value: lo + 20}}}},
				bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: 1}}}, {Key: "$set", Value: bson.D{{Key: "customer", Value: "upd"}}}}); err != nil {
				return
			}
			if _, err := e.col.DeleteOne(ctx, bson.D{{Key: "_id", Value: 100_000 + i}}); err != nil {
				return
			}
			time.Sleep(pause)
		}
	}()
}

// A 200k-document collection is snapshotted while it is being written to, and
// the writes that follow arrive: the target equals the source on the declared
// columns, with no document missing or doubled.
func TestLiveSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newLive(t, "snap")
	e.insert(200_000)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writer(stop, &wg, 5*time.Millisecond)
	time.Sleep(300 * time.Millisecond)

	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	_, _ = e.col.InsertOne(context.Background(), bson.D{{Key: "_id", Value: int64(2_000_000)}, {Key: "customer", Value: "last"}, {Key: "amount", Value: int64(1)}})
	e.waitEqual(2 * time.Minute)
	eventually(t, 30*time.Second, "caught up", func() bool { r := s.report(t); return r.CaughtUp && r.State == "streaming" })
	r := s.report(t)
	t.Logf("snapshot rows %d, streamed %d changes in %d batches, event lag %dms, p50 %dms p99 %dms, offset %s",
		r.SnapshotRows, r.Changes, r.Batches, r.EventLagMs, r.LatencyP50Ms, r.LatencyP99Ms, r.Offset)
	if r.SnapshotRows < 200_000 {
		t.Errorf("snapshot rows = %d", r.SnapshotRows)
	}
	if !strings.HasPrefix(r.Offset, "mongodb:") {
		t.Errorf("offset %q", r.Offset)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A multi-document transaction lands in one batch and one commit: a reader of
// the target sees the collection before it or after it, never a part.
func TestLiveATransactionLandsAtomicallyInOneBatch(t *testing.T) {
	e := newLive(t, "tx")
	e.insert(100)
	s := e.serve(e.doc(replaceLoad("")), func(o *cdcserve.CDCOptions) {
		o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond}
	})
	e.waitEqual(30 * time.Second)
	before := s.report(t)

	var mu sync.Mutex
	seen := map[int]bool{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if l, err := e.lake(); err == nil {
				mu.Lock()
				seen[len(l)] = true
				mu.Unlock()
			}
		}
	}()

	sess, err := e.cl.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(context.Background())
	_, err = sess.WithTransaction(context.Background(), func(ctx context.Context) (any, error) {
		for i := 0; i < 5; i++ {
			docs := make([]any, 200)
			for j := range docs {
				docs[j] = bson.D{{Key: "_id", Value: int64(1000 + i*200 + j)}, {Key: "customer", Value: "tx"}, {Key: "amount", Value: int64(1)}}
			}
			if _, err := e.col.InsertMany(ctx, docs); err != nil {
				return nil, err
			}
		}
		_, err := e.col.UpdateMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: 1000}}}}, bson.D{{Key: "$set", Value: bson.D{{Key: "amount", Value: 2}}}})
		return nil, err
	})
	if err != nil {
		t.Fatal(err)
	}
	e.waitEqual(30 * time.Second)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	after := s.report(t)
	if after.Batches-before.Batches != 1 || after.Transactions-before.Transactions != 1 {
		t.Errorf("the transaction took %d batches (%d transactions), want 1", after.Batches-before.Batches, after.Transactions-before.Transactions)
	}
	if after.Changes-before.Changes != 2000 {
		t.Errorf("changes = %d, want 1000 inserts + 1000 updates", after.Changes-before.Changes)
	}
	mu.Lock()
	defer mu.Unlock()
	for n := range seen {
		if n != 100 && n != 1100 {
			t.Errorf("a reader saw %d rows: part of the transaction", n)
		}
	}
	t.Logf("a reader of the target saw only %v rows while it landed", seen)
	_ = s.stop()
}

// Pre- and post-images give a delete its whole old row; without them a delete
// carries the _id and nothing else. A key other than _id is refused without
// them, and a required post-image on a collection that keeps none is refused.
func TestLiveImagesGiveTheBeforeRowAndRefusalsAreClear(t *testing.T) {
	e := newLive(t, "images")
	ctx := context.Background()
	declared := map[string]string{"_id": "bigint", "customer": "string", "amount": "bigint"}
	open := func(keys []string, fullDocument string) (cdc.Connector, error) {
		d, _ := cdc.Lookup("mongodb")
		opts := cdc.Options{}
		if fullDocument != "" {
			opts[cdc.OptFullDocument] = fullDocument
		}
		return d.Open(cdc.Config{Block: "b", Table: e.table(), Keys: keys, Declared: declared, Batch: cdc.BatchOptions{MaxRows: 1, MaxWait: 20 * time.Millisecond},
			Connection: contract.Connection{URL: e.url}, Options: opts})
	}
	oneDelete := func(fullDocument string) cdc.Change {
		c, err := open([]string{"_id"}, fullDocument)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Schema(ctx, e.table()); err != nil {
			t.Fatal(err)
		}
		_, _ = e.col.InsertOne(ctx, bson.D{{Key: "_id", Value: int64(5)}, {Key: "customer", Value: "x"}, {Key: "amount", Value: int64(50)}})
		sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		head, _ := c.Head(sctx)
		go func() {
			time.Sleep(500 * time.Millisecond)
			_, _ = e.col.DeleteOne(ctx, bson.D{{Key: "_id", Value: int64(5)}})
		}()
		for b, err := range c.Stream(sctx, head) {
			if err != nil {
				t.Fatal(err)
			}
			for _, ch := range b.Changes {
				if ch.Op == cdc.Delete {
					return ch
				}
			}
		}
		t.Fatal("no delete arrived")
		return cdc.Change{}
	}
	_, _ = e.col.InsertOne(ctx, bson.D{{Key: "_id", Value: int64(1)}, {Key: "customer", Value: "seed"}, {Key: "amount", Value: int64(1)}})

	// No images: the delete's old row has its _id and nothing else.
	d := oneDelete("")
	if d.Key[0].I != 5 || !d.Before[1].Null || !d.Before[2].Null {
		t.Errorf("without images the old row should be the key only: %+v", d.Before)
	}
	// A non-_id key cannot be matched on a delete without images.
	c, _ := open([]string{"customer"}, "")
	if _, err := c.Schema(ctx, e.table()); cdc.CodeOf(err) != cdc.ErrKeyUnavailable {
		t.Errorf("key customer without images: %v", err)
	} else {
		t.Logf("refused: %v", err)
	}
	c.Close()
	// An unknown fullDocument policy is refused when the connector opens.
	if _, err := open([]string{"_id"}, "sometimes"); cdc.CodeOf(err) != cdc.ErrOptionInvalid {
		t.Errorf("fullDocument sometimes: %v", err)
	}
	// Required post-images, on a collection that does not keep them.
	c, _ = open([]string{"_id"}, "required")
	if _, err := c.Schema(ctx, e.table()); cdc.CodeOf(err) != cdc.ErrImagesRequired {
		t.Errorf("required without images: %v", err)
	} else {
		t.Logf("refused: %v", err)
	}
	c.Close()

	// Images on: the delete has the whole old row, and a non-_id key is allowed.
	if err := e.cl.Database(e.db).RunCommand(ctx, bson.D{{Key: "collMod", Value: e.coll}, {Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}}}).Err(); err != nil {
		t.Fatal(err)
	}
	for _, props := range []string{"", "whenAvailable", "required"} {
		d = oneDelete(props)
		if d.Before[2].Null || d.Before[2].S != "x" || d.Before[1].I != 50 { // columns: _id, amount, customer
			t.Errorf("with images (%v) the old row should be whole: %+v", props, d.Before)
		}
	}
	c, _ = open([]string{"customer"}, "")
	if _, err := c.Schema(ctx, e.table()); err != nil {
		t.Errorf("key customer with images: %v", err)
	}
	c.Close()
}

// The contract's fullDocument reaches the driver: "required" on a collection
// that keeps no pre- and post-images stops the run with the typed refusal,
// where before the field was validated and then ignored.
func TestLiveFullDocumentFromTheDocumentReachesTheDriver(t *testing.T) {
	e := newLive(t, "fulldoc")
	e.insert(5)
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Source.FullDocument = "required"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err := cdcserve.Serve(ctx, doc, cdcserve.CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrImagesRequired {
		t.Fatalf("Serve = %v, want the images-required refusal", err)
	}
}

// Dropping the collection stops the stream with a typed error, after the
// changes that preceded it have been committed.
func TestLiveDropCollectionStopsWithATypedError(t *testing.T) {
	e := newLive(t, "drop")
	e.insert(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	_, _ = e.col.InsertOne(context.Background(), bson.D{{Key: "_id", Value: int64(51)}, {Key: "customer", Value: "last"}, {Key: "amount", Value: int64(1)}})
	want := e.src()
	if err := e.col.Drop(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrCollectionDropped {
			t.Fatalf("stopped with %v, want the typed code", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("dropping the collection did not stop the stream")
	}
	l, err := e.lake()
	if err != nil || diff(want, l) != fmt.Sprintf("%d vs %d rows: []", len(want), len(l)) {
		t.Errorf("the target should keep what preceded the drop: %v %v", err, diff(want, l))
	}
}

// A field of the wrong BSON type stops the stream with an error naming the _id.
func TestLiveTypeMismatchStopsNamingTheID(t *testing.T) {
	e := newLive(t, "mismatch")
	e.insert(10)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	_, _ = e.col.InsertOne(context.Background(), bson.D{{Key: "_id", Value: int64(77)}, {Key: "customer", Value: "x"}, {Key: "amount", Value: "lots"}})
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrTypeMismatch || !strings.Contains(err.Error(), "_id 77") {
			t.Fatalf("%v", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("a mismatched type did not stop the stream")
	}
}

// The target's committed offset is a resume token, restart resumes from it,
// and a stopped-and-restarted stream catches the writes made in between.
func TestLiveRestartResumesAndStatusReportsTheOffset(t *testing.T) {
	e := newLive(t, "resume")
	e.insert(1000)
	s := e.serve(e.doc(replaceLoad("")), nil)
	_, _ = e.col.UpdateMany(context.Background(), bson.D{{Key: "_id", Value: bson.D{{Key: "$lte", Value: 10}}}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: 1}}}})
	e.waitEqual(30 * time.Second)
	eventually(t, 20*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	st, err := cdcserve.CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) != 1 || !strings.HasPrefix(st[0].Offset, "mongodb:") {
		t.Fatalf("cdc status: %+v %v", st, err)
	}
	t.Logf("cdc status: offset %s, snapshot %s, rows %s", st[0].Offset, st[0].Snapshot, st[0].Rows)
	off, err := cdc.ParseOffset(st[0].Offset)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := off.(mgo.Pos); !ok || !off.(mgo.Pos).HasToken() {
		t.Errorf("the committed offset is not a resume token: %v", off)
	}

	_, _ = e.col.DeleteMany(context.Background(), bson.D{{Key: "_id", Value: bson.D{{Key: "$gt", Value: 900}}}})
	_, _ = e.col.InsertOne(context.Background(), bson.D{{Key: "_id", Value: int64(5000)}, {Key: "customer", Value: "after"}, {Key: "amount", Value: int64(1)}})
	s = e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	_ = s.stop()

	// A replay from the committed offset re-applies and stops.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err = cdcserve.Serve(ctx, e.doc(replaceLoad("")), cdcserve.CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		From: st[0].Offset, ExitWhenCaughtUp: true, Batch: cdc.BatchOptions{MaxWait: 100 * time.Millisecond}})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	e.waitEqual(10 * time.Second)
}

// A position older than the oplog is refused with CDC_POSITION_UNAVAILABLE.
// It needs the oplog rolled over, which on a 990 MB oplog means writing about
// a gigabyte (and deleting it again), so it runs only when asked for.
func TestLiveAPositionOlderThanTheOplogIsRefused(t *testing.T) {
	if os.Getenv("ARTIO_CDC_MONGO_ROLL") != "1" {
		t.Skip("ARTIO_CDC_MONGO_ROLL is not 1")
	}
	e := newLive(t, "oplog")
	e.insert(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	_, _ = e.col.InsertOne(context.Background(), bson.D{{Key: "_id", Value: int64(101)}, {Key: "customer", Value: "x"}, {Key: "amount", Value: int64(1)}})
	e.waitEqual(30 * time.Second)
	eventually(t, 20*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	_ = s.stop()
	st, err := cdcserve.CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil {
		t.Fatal(err)
	}
	committed := st[0].Offset

	// Still inside the window: resumable.
	d, _ := cdc.Lookup("mongodb")
	c, _ := d.Open(cdc.Config{Table: e.table(), Keys: []string{"_id"}, Declared: map[string]string{"_id": "bigint"}, Connection: contract.Connection{URL: e.url}})
	defer c.Close()
	off, _ := cdc.ParseOffset(committed)
	if err := c.Resumable(context.Background(), off); err != nil {
		t.Fatalf("inside the window: %v", err)
	}

	// Roll the oplog: ~1.1 GB of incompressible documents in another collection.
	filler := e.cl.Database(e.db).Collection("filler")
	blob := make([]byte, 15<<20)
	for i := range blob {
		blob[i] = byte(i*131 + i>>8)
	}
	oldest := func() bson.Timestamp {
		raw, err := e.cl.Database("local").Collection("oplog.rs").FindOne(context.Background(), bson.D{},
			options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}})).Raw()
		if err != nil {
			t.Fatal(err)
		}
		tt, ii, _ := raw.Lookup("ts").TimestampOK()
		return bson.Timestamp{T: tt, I: ii}
	}
	pos0 := off.(mgo.Pos)
	for i := 0; i < 600; i++ {
		blob[i%len(blob)] ^= 0xff
		if _, err := filler.InsertOne(context.Background(), bson.D{{Key: "n", Value: i}, {Key: "blob", Value: bson.Binary{Data: blob}}}); err != nil {
			t.Fatal(err)
		}
		_, _ = filler.DeleteMany(context.Background(), bson.D{{Key: "n", Value: bson.D{{Key: "$lt", Value: i - 3}}}})
		if i%5 == 4 {
			if now := oldest(); now.T > pos0.T {
				t.Logf("oplog rolled past the position after %d writes of 15 MB", i+1)
				break
			}
		}
	}
	_ = filler.Drop(context.Background())
	_ = e.cl.Database(e.db).RunCommand(context.Background(), bson.D{{Key: "fsync", Value: 1}}).Err()
	var pos mgo.Pos = off.(mgo.Pos)
	if mgoOldest := oldest(); mgoOldest.T <= pos.T {
		t.Skipf("the oplog did not roll past the position (oldest %v, position %d.%d)", mgoOldest, pos.T, pos.I)
	}
	err = c.Resumable(context.Background(), off)
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("Resumable: %v", err)
	}
	t.Logf("refused: %v", err)
	// And so does a restart of the engine from the table's own offset.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err = cdcserve.Serve(ctx, e.doc(replaceLoad("")), cdcserve.CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("restart: %v", err)
	}
}

// --- the real binary: kill -9 -----------------------------------------------

var (
	buildOnce sync.Once
	builtBin  string
)

func buildBinary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		out := filepath.Join(os.TempDir(), fmt.Sprintf("artio-etl-mongo-test-%d", os.Getpid()))
		if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
			out = filepath.Join(d, "artio-etl-mongo-test")
		}
		cmd := exec.Command("go", "build", "-o", out, "github.com/xogtatech/artio-etl/cmd/artio-etl")
		if b, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build: %v\n%s", err, b)
		}
		builtBin = out
	})
	return builtBin
}

type lockedBuf struct {
	mu sync.Mutex
	b  []byte
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.b = append(b.b, p...)
	return len(p), nil
}
func (b *lockedBuf) String() string { b.mu.Lock(); defer b.mu.Unlock(); return string(b.b) }

type fileSet struct{ doc, conns, cats, addr string }

func (e *live) writeFiles(doc *contract.Document) fileSet {
	f := fileSet{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: freeAddr()}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"mg": map[string]any{"url": e.url, "driver": "mongodb", "properties": e.props}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// The process is killed with SIGKILL in the middle of a stream, while writes
// continue, and started again: the target ends identical to the source.
func TestLiveKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newLive(t, "kill")
	e.insert(20_000)
	bin := buildBinary(t)
	f := e.writeFiles(e.doc(replaceLoad("")))
	start := func() (*exec.Cmd, *lockedBuf) {
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr, "--batch-interval", "100ms") // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		out := &lockedBuf{}
		cmd.Stderr = out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, out
	}
	cmd, _ := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 3*time.Minute, "streaming", func() bool { r, ok := metricsAt(f.addr); return ok && r.State == "streaming" })

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = e.col.InsertOne(ctx, bson.D{{Key: "_id", Value: 100_000 + i}, {Key: "customer", Value: fmt.Sprintf("k%d", i)}, {Key: "amount", Value: i}})
			_, _ = e.col.UpdateOne(ctx, bson.D{{Key: "_id", Value: 1 + i%20_000}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: 1}}}})
			if i%3 == 0 {
				_, _ = e.col.DeleteOne(ctx, bson.D{{Key: "_id", Value: 100_000 + i - 30}})
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	eventually(t, 60*time.Second, "some batches committed", func() bool { r, _ := metricsAt(f.addr); return r.Batches >= 5 })
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_, _ = cmd.Process.Wait()
	st, _ := cdcserve.CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	t.Logf("killed -9; the table's offset: %s", st[0].Offset)
	time.Sleep(2 * time.Second) // writes continue while nothing is running

	var logs *lockedBuf
	cmd, logs = start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 2*time.Minute, "restarted and streaming", func() bool { r, ok := metricsAt(f.addr); return ok && r.State == "streaming" })
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(2 * time.Minute)
	if !strings.Contains(logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", logs.String())
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	_, _ = cmd.Process.Wait()
}
