package mongo

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// snapshotBatchRows is how many documents one snapshot frame holds.
const snapshotBatchRows = 8192

// MongoDB error codes this driver gives a meaning to.
const (
	codeUnauthorized         = 13
	codeAuthFailed           = 18
	codeCappedPositionLost   = 136
	codeSnapshotTooOld       = 239
	codeSnapshotUnavailable  = 246
	codeChangeStreamHistLost = 286
	codeChangeStreamFatal    = 280
	// firstSnapshotWire is the wire version of MongoDB 5.0, the first to take
	// a snapshot read concern outside a transaction.
	firstSnapshotWire = 13
)

type conn struct {
	cfg  cdc.Config
	log  *slog.Logger
	uri  string
	db   string
	coll string

	mu     sync.Mutex
	client *mongo.Client

	proj   *projector
	schema *cdc.Schema
	// images says the collection has changeStreamPreAndPostImages enabled.
	images bool
	// full and before are the change stream's fullDocument options.
	full       options.FullDocument
	before     options.FullDocument
	needBefore bool
	// fullDoc is the fullDocument option: updateLookup, whenAvailable or required.
	fullDoc string

	caught    atomic.Value // Pos: the stream's post-batch resume token when it last had nothing pending
	closeOnce sync.Once
}

func open(cfg cdc.Config) (cdc.Connector, error) {
	db, coll, ok := strings.Cut(cfg.Table, ".")
	if !ok || db == "" || coll == "" {
		return nil, cdc.Errorf("MISSING_TABLE", "a mongodb cdc source names its collection as database.collection, not %q", cfg.Table)
	}
	uri := strings.TrimPrefix(strings.TrimSpace(cfg.Connection.URL), "jdbc:")
	if !strings.HasPrefix(uri, "mongodb://") && !strings.HasPrefix(uri, "mongodb+srv://") {
		return nil, cdc.Errorf(cdc.ErrUnsupportedConnection, "a mongodb cdc source needs a mongodb:// or mongodb+srv:// connection URL")
	}
	policy, err := cfg.Options.Oneof(DriverName, cdc.OptFullDocument, "updateLookup", "updateLookup", "whenAvailable", "required")
	if err != nil {
		return nil, err
	}
	proj, err := newProjector(cfg.Declared, cfg.Keys)
	if err != nil {
		return nil, err
	}
	if !cfg.StartAfter.IsZero() {
		// A cluster time counts seconds since 1970 in 32 unsigned bits; a
		// replay time outside that would wrap to an unrelated position.
		if s := cfg.StartAfter.Unix(); s < 0 || s > math.MaxUint32 {
			return nil, cdc.Errorf(cdc.ErrBadOffset, "a mongodb cdc source cannot start at %s: a cluster time is seconds from 1970-01-01 to 2106-02-07 UTC", cfg.StartAfter.UTC().Format(time.RFC3339))
		}
	}
	cfg.Batch = cfg.Batch.Defaults()
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = 250 * time.Millisecond
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 30 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &conn{cfg: cfg, log: cfg.Log.With("collection", cfg.Table), uri: uri, db: db, coll: coll, proj: proj, fullDoc: policy}, nil
}

// failure turns a driver error into one that never carries the URL: it holds a
// password.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	return fmt.Errorf("%s: %s", what, scrub(err.Error()))
}

func scrub(s string) string {
	for _, p := range []string{"mongodb://", "mongodb+srv://"} {
		if i := strings.Index(s, p); i >= 0 {
			return s[:i] + "(connection string withheld)"
		}
	}
	return s
}

// code is the server error code inside err, or 0.
func code(err error) int {
	var ce mongo.CommandError
	if errors.As(err, &ce) {
		return int(ce.Code)
	}
	var we mongo.WriteException
	if errors.As(err, &we) && we.WriteConcernError != nil {
		return we.WriteConcernError.Code
	}
	return 0
}

// classify gives a server error the typed form a retry cannot cure, and
// leaves what a retry can cure as it is.
func classify(what string, err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	switch code(err) {
	case codeChangeStreamHistLost, codeChangeStreamFatal, codeCappedPositionLost:
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"the oplog no longer holds the position the stream needs (%s); it rolled past it. Read the collection again with snapshot when-needed", scrub(err.Error()))
	case codeUnauthorized, codeAuthFailed:
		return cdc.Errorf("CONNECTION_UNAVAILABLE", "%s: the server refused the credentials or the role (needs read and changeStream on the collection): %s", what, scrub(err.Error()))
	}
	return failure(what, err)
}

func (c *conn) connect(ctx context.Context) (*mongo.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.client != nil {
		return c.client, nil
	}
	opts := options.Client().ApplyURI(c.uri).SetAppName("artio-etl-cdc").SetServerSelectionTimeout(15 * time.Second)
	if u, err := url.Parse(c.uri); err == nil && (u.User == nil || u.User.Username() == "") {
		p := c.cfg.Connection.Properties
		if user := p["user"]; user != "" {
			src := u.Query().Get("authSource")
			if src == "" {
				src = "admin"
			}
			opts.SetAuth(options.Credential{Username: user, Password: p["password"], AuthSource: src})
		}
	}
	cl, err := mongo.Connect(opts)
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("mongodb", err))
	}
	// Connect is lazy; fail now, with a message, rather than at first use.
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := cl.Ping(pctx, nil); err != nil {
		_ = cl.Disconnect(context.Background())
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("mongodb", err))
	}
	c.client = cl
	return cl, nil
}

type helloInfo struct {
	rs      bool
	wire    int32
	cluster bson.Timestamp
}

func (c *conn) hello(ctx context.Context) (helloInfo, error) {
	cl, err := c.connect(ctx)
	if err != nil {
		return helloInfo{}, err
	}
	var raw bson.Raw
	if raw, err = cl.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Raw(); err != nil {
		return helloInfo{}, classify("hello", err)
	}
	h := helloInfo{}
	_, h.rs = raw.Lookup("setName").StringValueOK()
	if m, ok := raw.Lookup("msg").StringValueOK(); ok && m == "isdbgrid" {
		h.rs = true
	}
	w, _ := raw.Lookup("maxWireVersion").AsInt64OK()
	h.wire = int32(min(max(w, 0), math.MaxInt32)) // #nosec G115 -- clamped to [0, MaxInt32] in the same expression; a wire version is a small count (25 for MongoDB 8.0)
	if t, i, ok := raw.Lookup("$clusterTime", "clusterTime").TimestampOK(); ok {
		h.cluster = bson.Timestamp{T: t, I: i}
	} else if t, i, ok := raw.Lookup("operationTime").TimestampOK(); ok {
		h.cluster = bson.Timestamp{T: t, I: i}
	}
	if h.cluster.T == 0 {
		return h, cdc.Errorf(cdc.ErrNotReplicaSet, "the server reports no cluster time: change streams need a replica set (single-node is fine: rs.initiate())")
	}
	return h, nil
}

// next is the first cluster time after ts.
func next(ts bson.Timestamp) bson.Timestamp {
	if ts.I == math.MaxUint32 {
		return bson.Timestamp{T: ts.T + 1}
	}
	return bson.Timestamp{T: ts.T, I: ts.I + 1}
}

func prev(ts bson.Timestamp) bson.Timestamp {
	if ts.I == 0 {
		return bson.Timestamp{T: ts.T - 1, I: math.MaxUint32}
	}
	return bson.Timestamp{T: ts.T, I: ts.I - 1}
}

// Schema implements cdc.Connector. A collection has no schema; the block's
// declared columns are it.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if c.schema != nil {
		return c.schema, nil
	}
	h, err := c.hello(ctx)
	if err != nil {
		return nil, err
	}
	if !h.rs {
		return nil, cdc.Errorf(cdc.ErrNotReplicaSet, "change streams need a replica set or a sharded cluster; start this server with --replSet and run rs.initiate() (a single node is enough)")
	}
	cl, _ := c.connect(ctx)
	specs, err := cl.Database(c.db).ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: c.coll}})
	if err != nil {
		return nil, classify("listing collections", err)
	}
	if len(specs) == 0 {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "collection %s does not exist", c.cfg.Table)
	}
	if specs[0].Type != "collection" {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "%s is a %s, not a collection; a change stream on it is not supported here", c.cfg.Table, specs[0].Type)
	}
	if v, ok := specs[0].Options.Lookup("changeStreamPreAndPostImages", "enabled").BooleanOK(); ok {
		c.images = v
	}

	c.full, c.before = options.UpdateLookup, ""
	switch c.fullDoc {
	case "updateLookup":
		if c.images {
			c.before = options.WhenAvailable
		}
	case "whenAvailable":
		if c.images {
			c.full, c.before = options.WhenAvailable, options.WhenAvailable
		} else {
			c.log.Warn("fullDocument whenAvailable asked for, but the collection has no changeStreamPreAndPostImages; using updateLookup")
		}
	case "required":
		if !c.images {
			return nil, cdc.Errorf(cdc.ErrImagesRequired,
				"fullDocument is required, which needs pre- and post-images, and %s does not keep them. Enable them with: "+
					`db.getSiblingDB(%q).runCommand({collMod: %q, changeStreamPreAndPostImages: {enabled: true}})`, c.cfg.Table, c.db, c.coll)
		}
		c.full, c.before = options.Required, options.Required
	}

	keys := c.cfg.Keys
	if len(keys) == 0 {
		keys = []string{"_id"}
	}
	for _, k := range keys {
		if k != "_id" {
			c.needBefore = true
		}
	}
	if c.needBefore && !c.images {
		return nil, cdc.Errorf(cdc.ErrKeyUnavailable,
			"the merge key %v is not _id, and a delete event carries only _id; without the old document a delete cannot be matched to its row. "+
				"Merge on _id, or enable changeStreamPreAndPostImages on %s: "+
				`db.getSiblingDB(%q).runCommand({collMod: %q, changeStreamPreAndPostImages: {enabled: true}})`, keys, c.cfg.Table, c.db, c.coll)
	}
	types := map[string]string{}
	for _, f := range c.proj.fields {
		types[f.Name] = c.cfg.Declared[f.Name]
		if types[f.Name] == "" {
			types[f.Name] = "string"
		}
	}
	s := &cdc.Schema{Table: c.cfg.Table, Version: 1, Fields: c.proj.fields, Types: types, Key: keys,
		Identity: "default", IdentityColumns: []string{"_id"}}
	if c.images {
		s.Identity, s.IdentityColumns = "full", names(c.proj.fields)
	}
	c.schema = s
	return s, nil
}

func names(fs []frame.Field) []string {
	out := make([]string, len(fs))
	for i, f := range fs {
		out[i] = f.Name
	}
	return out
}

// Snapshot implements cdc.Connector.
//
// The collection is read in a session with readConcern "snapshot": every
// document comes from one point in time, whatever is written during the copy,
// and the server tells the session which cluster time that is (atClusterTime).
// The offset returned is exactly that time, and Stream opens its change stream
// at the very next increment (startAtOperationTime), so a write is either in
// the copy (committed at or before that time) or in the stream (after it),
// never both and never neither. Writes that land while the copy runs are
// applied on top by the stream, and applying a change for an _id is
// idempotent, so even the events that overlap the copy's duration only
// restate the final state.
//
// A server older than 5.0 cannot take a snapshot read outside a transaction.
// There the cluster time is read first, the collection is read with majority
// concern, and the stream starts at that earlier time: the stream then
// repeats changes the copy already contains, harmlessly, because each is the
// whole new state of one _id. The one thing that relaxes is that the copy is
// not a single instant, so a reader of the target mid-snapshot may see
// documents from slightly different times; the end state is exact.
//
// A snapshot read is held by the server for as long as the cursor is open, up
// to its snapshot lifetime (5 minutes by default). A copy that outlasts it
// fails with CDC_SNAPSHOT_TOO_OLD rather than continuing on a mixed view.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if _, err := c.Schema(ctx, table); err != nil {
		return nil, nil, err
	}
	h, err := c.hello(ctx)
	if err != nil {
		return nil, nil, err
	}
	cl, _ := c.connect(ctx)
	proj := bson.D{}
	for _, r := range c.proj.roots {
		proj = append(proj, bson.E{Key: r, Value: 1})
	}
	find := options.Find().SetBatchSize(snapshotBatchRows).SetProjection(proj)

	var (
		sess  *mongo.Session
		rctx  = ctx
		coll  = cl.Database(c.db).Collection(c.coll)
		start Pos
	)
	if h.wire >= firstSnapshotWire {
		sess, err = cl.StartSession(options.Session().SetSnapshot(true))
		if err != nil {
			return nil, nil, classify("starting the snapshot session", err)
		}
		rctx = mongo.NewSessionContext(ctx, sess)
	} else {
		coll = cl.Database(c.db).Collection(c.coll, options.Collection().SetReadConcern(readconcern.Majority()))
		start = AtTime(prev(h.cluster))
		c.log.Warn("the server predates snapshot reads (5.0); copying at majority concern and replaying from before the copy", "from", start.String())
	}
	cur, err := coll.Find(rctx, bson.D{}, find)
	if err != nil {
		if sess != nil {
			sess.EndSession(context.Background())
		}
		return nil, nil, classify("reading the collection", err)
	}
	if sess != nil {
		ts := sess.SnapshotTime()
		if ts.T == 0 {
			cur.Close(context.Background())
			sess.EndSession(context.Background())
			return nil, nil, cdc.Errorf(cdc.ErrProtocol, "the server did not say at which cluster time the snapshot was read")
		}
		start = AtTime(ts)
	}

	schema := c.schema
	stream := func(yield func(*frame.Frame, error) bool) {
		defer func() {
			cur.Close(context.Background())
			if sess != nil {
				sess.EndSession(context.Background())
			}
		}()
		batch := frame.NewSized(schema.Fields, snapshotBatchRows)
		meter := c.cfg.NewRowMeter()
		var row []frame.Value
		for cur.Next(rctx) {
			var err error
			if row, err = c.proj.row(cur.Current, row); err != nil {
				yield(nil, err)
				return
			}
			full, err := meter.Add(row)
			if err != nil {
				yield(nil, err)
				return
			}
			if err := batch.Append(row); err != nil {
				yield(nil, err)
				return
			}
			if full || batch.NumRows() >= snapshotBatchRows {
				if !yield(batch, nil) {
					return
				}
				batch = frame.NewSized(schema.Fields, snapshotBatchRows)
			}
		}
		if err := cur.Err(); err != nil {
			switch code(err) {
			case codeSnapshotTooOld, codeSnapshotUnavailable:
				yield(nil, cdc.Errorf(cdc.ErrSnapshotTooOld,
					"the copy outlasted the server's snapshot history (%s); raise minSnapshotHistoryWindowInSeconds or copy a smaller collection", scrub(err.Error())))
			default:
				yield(nil, classify("reading the collection", err))
			}
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, start, nil
}

// watchOptions builds the change stream's options for a start position.
func (c *conn) watchOptions(start Pos, haveStart bool, startTime *bson.Timestamp) *options.ChangeStreamOptionsBuilder {
	o := options.ChangeStream().SetFullDocument(c.full).SetMaxAwaitTime(250 * time.Millisecond).SetBatchSize(2000)
	if c.before != "" {
		o.SetFullDocumentBeforeChange(c.before)
	}
	switch {
	case haveStart && start.HasToken():
		o.SetResumeAfter(start.Token())
	case haveStart:
		ts := next(start.ClusterTime())
		o.SetStartAtOperationTime(&ts)
	case startTime != nil:
		o.SetStartAtOperationTime(startTime)
	}
	return o
}

// Resumable implements cdc.Connector: the oplog must still reach back to the
// position, which is checked against its oldest entry and then by asking the
// server to open the stream there.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	p, ok := from.(Pos)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a mongodb offset", cdc.Format(from))
	}
	if _, err := c.Schema(ctx, c.cfg.Table); err != nil {
		return err
	}
	cl, _ := c.connect(ctx)
	var first bson.Raw
	res := cl.Database("local").Collection("oplog.rs").FindOne(ctx, bson.D{},
		options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}}).SetProjection(bson.D{{Key: "ts", Value: 1}}))
	if raw, err := res.Raw(); err == nil {
		first = raw
	}
	if t, i, ok := first.Lookup("ts").TimestampOK(); ok {
		oldest := bson.Timestamp{T: t, I: i}
		need := p.ClusterTime()
		if !p.HasToken() {
			need = next(need)
		}
		if (Pos{T: oldest.T, I: oldest.I}).Compare(Pos{T: need.T, I: need.I}) > 0 {
			return cdc.Errorf(cdc.ErrPositionUnavailable,
				"%s is older than the oplog's oldest entry (%d.%d): the log from it has been recycled. Read the collection again with snapshot when-needed, or enlarge the oplog (replSetResizeOplog)",
				cdc.Format(p), t, i)
		}
	}
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cs, err := cl.Database(c.db).Collection(c.coll).Watch(pctx, mongo.Pipeline{}, c.watchOptions(p, true, nil))
	if err != nil {
		return classify("opening the change stream", err)
	}
	defer cs.Close(context.Background())
	cs.TryNext(pctx)
	if err := cs.Err(); err != nil && pctx.Err() == nil {
		return classify("opening the change stream", err)
	}
	return nil
}

// Head implements cdc.Connector: the cluster's current time.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	h, err := c.hello(ctx)
	if err != nil {
		return nil, err
	}
	return AtTime(h.cluster), nil
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset {
	if p, ok := c.caught.Load().(Pos); ok {
		return p
	}
	return nil
}

// Distance implements cdc.Connector. For a change stream the distance is not
// bytes: the oplog has no byte positions a client can read, so it is the
// seconds of oplog between the two cluster times.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(Pos)
	b, ok2 := to.(Pos)
	if !ok1 || !ok2 || b.T <= a.T {
		return 0
	}
	return int64(b.T - a.T)
}

// Ack implements cdc.Connector. A change stream holds nothing on the server
// that a consumer's progress releases: the oplog is a capped collection that
// recycles on its own schedule, so there is nothing to advance.
func (c *conn) Ack(ctx context.Context, o cdc.Offset) error {
	if _, ok := o.(Pos); !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a mongodb offset", cdc.Format(o))
	}
	return nil
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.client != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = c.client.Disconnect(ctx)
		}
	})
	return nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		if _, err := c.Schema(ctx, c.cfg.Table); err != nil {
			if ctx.Err() == nil {
				yield(cdc.ChangeBatch{}, err)
			}
			return
		}
		var cur Pos
		have := from != nil
		if have {
			p, ok := from.(Pos)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a mongodb offset", cdc.Format(from)))
				return
			}
			cur = p
		}
		var startTime *bson.Timestamp
		if !have {
			// The source's own position: now, or the time a replay asked for.
			if !c.cfg.StartAfter.IsZero() {
				startTime = &bson.Timestamp{T: uint32(c.cfg.StartAfter.Unix())} // #nosec G115 -- open refuses a StartAfter outside a cluster time's 32-bit seconds (1970 to 2106)
			} else {
				h, err := c.hello(ctx)
				if err != nil {
					if ctx.Err() == nil {
						yield(cdc.ChangeBatch{}, err)
					}
					return
				}
				ts := next(h.cluster)
				startTime = &ts
			}
			// Remember where it began so a reconnect resumes from there and
			// not from a later "now".
			cur, have = AtTime(prev(*startTime)), true
		}
		backoff := c.cfg.RetryMin
		for ctx.Err() == nil {
			progressed, err := c.session(ctx, &cur, startTime, yield)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				return // the consumer stopped
			}
			if cdc.IsFatal(err) {
				yield(cdc.ChangeBatch{}, err)
				return
			}
			if progressed {
				backoff = c.cfg.RetryMin
			}
			c.log.Warn("change stream lost; reconnecting", "error", err.Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			startTime = nil
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

// session runs one change stream until it fails or the consumer stops. cur is
// the position after the last transaction handed to the batcher: where a
// reconnection resumes, and what a replayed transaction is checked against.
// Whatever the batcher holds is delivered before an error is returned, so the
// position the next session resumes from is never ahead of what was handed over.
func (c *conn) session(ctx context.Context, cur *Pos, startTime *bson.Timestamp, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	cl, err := c.connect(ctx)
	if err != nil {
		return false, err
	}
	cs, err := cl.Database(c.db).Collection(c.coll).Watch(ctx, mongo.Pipeline{}, c.watchOptions(*cur, true, startTime))
	if err != nil {
		if ctx.Err() != nil {
			return false, nil
		}
		return false, classify("opening the change stream", err)
	}
	defer cs.Close(context.Background())

	dec := newDecoder(c.cfg.Table, c.proj, c.schema, c.before != "", c.needBefore)
	dec.mem = c.cfg.Memory
	batcher := cdc.NewBatcher(c.cfg.Batch)
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		return yield(b, nil)
	}
	stopped := false
	add := func(tx cdc.Tx) {
		if stopped || cur.Covers(tx.End) {
			return // a transaction the stream sent again after a reconnect
		}
		*cur = tx.End.(Pos)
		if !c.cfg.StartAfter.IsZero() && tx.CommitTime.Before(c.cfg.StartAfter) {
			return
		}
		for _, b := range batcher.Add(tx, c.schema, time.Now()) {
			if !deliver(b) {
				stopped = true
				return
			}
		}
	}
	finish := func(cause error) (bool, error) {
		if stopped {
			return progressed, nil
		}
		if b, ok := batcher.Flush(); ok && !deliver(b) {
			return progressed, nil
		}
		return progressed, cause
	}

	for {
		if ctx.Err() != nil {
			return progressed, nil
		}
		if cs.TryNext(ctx) {
			txs, ferr := dec.feed(cs.Current)
			for _, tx := range txs {
				add(tx)
			}
			if stopped {
				return progressed, nil
			}
			if ferr != nil {
				return finish(ferr)
			}
		} else {
			if cerr := cs.Err(); cerr != nil {
				if ctx.Err() != nil {
					return progressed, nil
				}
				return finish(classify("change stream", cerr))
			}
			held, herr := dec.flush()
			if herr != nil {
				return finish(herr)
			}
			for _, tx := range held {
				add(tx)
			}
			if stopped {
				return progressed, nil
			}
			if _, held := batcher.Deadline(); !held && !dec.pending() {
				if p, perr := FromToken(cs.ResumeToken()); perr == nil {
					c.caught.Store(p)
				}
			}
		}
		if b, due := batcher.Due(time.Now()); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
	}
}
