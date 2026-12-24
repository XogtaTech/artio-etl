// Package kafka is the Kafka connector of the change-data-capture core: a
// topic read as a log of changes, in Debezium's JSON envelope or as plain JSON
// objects, merged into an Iceberg table with the offsets committed in the same
// snapshot.
//
// # Ordering guarantee
//
// Kafka orders records per partition and nothing across partitions, and its
// records do not carry the source database's transaction boundaries, so this
// connector's guarantee is weaker than a database's and is stated plainly:
//
//   - Records of one partition are delivered in offset order, and a batch ends
//     on a record boundary: a batch may hold part of what the source database
//     committed as one transaction, because the topic does not carry the
//     transaction's boundaries. Debezium's transaction metadata topic is not
//     read.
//   - Reads are read-committed (fetch.go): the records of a Kafka transaction
//     that was aborted are never delivered, and an open Kafka transaction
//     holds back everything after it on its partition until it ends. That is
//     the producer's transaction, not the source database's.
//   - Records of different partitions are delivered in no defined order
//     relative to each other.
//   - The target is therefore exactly the source's state per key, as of a
//     record boundary, when every key's changes are in one partition. That
//     holds when the producer keys records by primary key, which Debezium does
//     (the record key is the row's key), and it is the only configuration this
//     connector promises a correct merge for. A producer that spreads one key
//     over partitions (a null key, round-robin) can have a later change of a key
//     overtaken by an earlier one in another partition, and the target keeps
//     whichever was applied last. The connector cannot detect that.
//   - Changing a topic's partition count re-hashes keys onto other partitions
//     and has the same effect for the changes around the change; the connector
//     notices the new partitions and starts them at their earliest offset.
//
// The offset of record is the per-partition vector in the Iceberg snapshot
// (Vec). No consumer group takes part: partitions are assigned manually, so
// there are no rebalances and no second reader to fight with. When the block
// names a `consumerGroup` it is used as a consumer group id the connector
// reports its progress to after each commit, for lag dashboards and kafka
// tooling only: that commit is best effort, never read back, and not the
// source of truth.
//
// A topic has no snapshot phase: it is its own history. Snapshot returns the
// offset to start from, which is the target's committed offset when it has
// one and otherwise startAt (earliest, latest or a timestamp).
package kafka

import (
	"context"
	"crypto/tls"

	"errors"
	"fmt"
	"github.com/xogtatech/artio-etl/internal/tlsmin"
	"iter"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	kg "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
)

func init() { cdc.Register(driver{}) }

type driver struct{}

func (driver) Name() string { return Driver }

func (driver) ParseOffset(payload string) (cdc.Offset, error) { return ParseVec(payload) }

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

const (
	fetchMaxBytes = 4 << 20
	fetchMaxWait  = 100 * time.Millisecond
	itemBuffer    = 4096
)

type conn struct {
	cfg     cdc.Config
	opt     options
	log     *slog.Logger
	brokers []string
	dialer  *kg.Dialer
	client  *kg.Client
	newTr   func() *kg.Transport // a transport of its own per partition reader
	dec     *decoder

	mu      sync.Mutex
	yielded Vec // what the consumer has been handed, including the starting offset
	started bool
	acked   Vec
	caught  Vec
	pending bool // the stream holds changes it has not yet handed over

	closed    chan struct{}
	closeOnce sync.Once
	group     *groupCommitter
}

// brokersOf reads the connection's URL: kafka://host:9092,host2:9092 for a
// plaintext cluster and kafkas:// for TLS. A user and password in the URL (or
// the connection's user and password properties) select SASL/PLAIN.
func brokersOf(c contract.Connection) (brokers []string, mech sasl.Mechanism, useTLS bool, err error) {
	raw := strings.TrimSpace(c.URL)
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return nil, nil, false, cdc.Errorf("CONNECTION_UNAVAILABLE", "a kafka connection's url is kafka://host:9092[,host2:9092] (kafkas:// for TLS)")
	}
	switch strings.ToLower(scheme) {
	case "kafka", "plaintext":
	case "kafkas", "ssl", "tls":
		useTLS = true
	default:
		return nil, nil, false, cdc.Errorf("CONNECTION_UNAVAILABLE", "%q is not a kafka url scheme; it is kafka:// or kafkas://", scheme)
	}
	if i := strings.IndexAny(rest, "/?"); i >= 0 {
		rest = rest[:i]
	}
	// username, as a kafka delivery reads it (the connections file's kafka
	// properties). user is read only from an entry that states no driver,
	// since a driver "kafka" entry's properties are a closed list.
	user, pass := c.Properties["username"], c.Properties["password"]
	if user == "" && strings.TrimSpace(c.Driver) == "" {
		user = c.Properties["user"]
	}
	if i := strings.LastIndex(rest, "@"); i >= 0 {
		cred := rest[:i]
		rest = rest[i+1:]
		u, p, _ := strings.Cut(cred, ":")
		if u != "" {
			user = u
		}
		if p != "" {
			pass = p
		}
	}
	for _, h := range strings.Split(rest, ",") {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(h); err != nil {
			h = net.JoinHostPort(h, "9092")
		}
		brokers = append(brokers, h)
	}
	if len(brokers) == 0 {
		return nil, nil, false, cdc.Errorf("CONNECTION_UNAVAILABLE", "the kafka connection names no broker")
	}
	if user != "" {
		mech = plain.Mechanism{Username: user, Password: pass}
	}
	return brokers, mech, useTLS, nil
}

func open(cfg cdc.Config) (cdc.Connector, error) {
	opt, err := parseOptions(cfg.Options)
	if err != nil {
		return nil, err
	}
	brokers, mech, useTLS, err := brokersOf(cfg.Connection)
	if err != nil {
		return nil, err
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
	log := cfg.Log.With("topic", opt.Topic)
	dec, err := newDecoder(opt.Topic, opt, cfg.Keys, cfg.Declared, log)
	if err != nil {
		return nil, err
	}
	d := &kg.Dialer{Timeout: 10 * time.Second, SASLMechanism: mech, ClientID: "artio-etl"}
	newTr := func() *kg.Transport {
		tr := &kg.Transport{SASL: mech, DialTimeout: 10 * time.Second, ClientID: "artio-etl"}
		if useTLS {
			tr.TLS = &tls.Config{MinVersion: tlsmin.Version()}
		}
		return tr
	}
	tr := newTr()
	if useTLS {
		d.TLS = &tls.Config{MinVersion: tlsmin.Version()}
	}
	c := &conn{
		cfg: cfg, opt: opt, log: log, brokers: brokers, dialer: d, dec: dec, closed: make(chan struct{}), newTr: newTr,
		client: &kg.Client{Addr: kg.TCP(brokers...), Timeout: 15 * time.Second, Transport: tr},
	}
	if opt.ConsumerGroup != "" {
		c.group = newGroupCommitter(c, opt.ConsumerGroup)
	}
	return c, nil
}

// failure turns a client error into one that cannot carry a credential.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	return fmt.Errorf("%s: %v", what, err)
}

// topicInfo is the partitions of the topic and the log's first and last offset
// of each.
type topicInfo struct {
	parts       []int32
	first, last map[int32]int64
}

func (c *conn) info(ctx context.Context) (topicInfo, error) {
	md, err := c.client.Metadata(ctx, &kg.MetadataRequest{Topics: []string{c.opt.Topic}})
	if err != nil {
		return topicInfo{}, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("kafka metadata", err))
	}
	var ti topicInfo
	found := false
	for _, t := range md.Topics {
		if t.Name != c.opt.Topic {
			continue
		}
		if errors.Is(t.Error, kg.UnknownTopicOrPartition) {
			return topicInfo{}, cdc.Errorf(cdc.ErrTopicNotFound, "topic %q does not exist on %s", c.opt.Topic, c.brokers[0])
		}
		if t.Error != nil {
			return topicInfo{}, failure("kafka metadata", t.Error)
		}
		found = true
		for _, p := range t.Partitions {
			ti.parts = append(ti.parts, int32(p.ID)) // #nosec G115 -- a Kafka partition id is an INT32 in the metadata response; kafka-go widens it to int
		}
	}
	if !found || len(ti.parts) == 0 {
		return topicInfo{}, cdc.Errorf(cdc.ErrTopicNotFound, "topic %q has no partitions on %s", c.opt.Topic, c.brokers[0])
	}
	sort.Slice(ti.parts, func(i, j int) bool { return ti.parts[i] < ti.parts[j] })
	if err := c.offsets(ctx, &ti, nil, time.Time{}); err != nil {
		return topicInfo{}, err
	}
	return ti, nil
}

// offsets fills first and last for every partition, and, when at is set, the
// first offset whose timestamp is not before it (or the last, when none is).
func (c *conn) offsets(ctx context.Context, ti *topicInfo, byTime map[int32]int64, at time.Time) error {
	var reqs []kg.OffsetRequest
	for _, p := range ti.parts {
		reqs = append(reqs, kg.FirstOffsetOf(int(p)), kg.LastOffsetOf(int(p)))
	}
	// The end of the log is the last stable offset: what a read-committed
	// reader can reach. An open transaction holds it back, and lag is measured
	// to it, not to a high-water mark the reader may not pass yet.
	resp, err := c.client.ListOffsets(ctx, &kg.ListOffsetsRequest{
		Topics: map[string][]kg.OffsetRequest{c.opt.Topic: reqs}, IsolationLevel: kg.ReadCommitted})
	if err != nil {
		return cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("kafka offsets", err))
	}
	ti.first, ti.last = map[int32]int64{}, map[int32]int64{}
	for _, po := range resp.Topics[c.opt.Topic] {
		if po.Error != nil {
			return failure(fmt.Sprintf("kafka offsets of partition %d", po.Partition), po.Error)
		}
		ti.first[int32(po.Partition)], ti.last[int32(po.Partition)] = po.FirstOffset, po.LastOffset // #nosec G115 -- a Kafka partition id is an INT32 in the ListOffsets response; kafka-go widens it to int
	}
	for _, p := range ti.parts {
		if _, ok := ti.first[p]; !ok {
			return fmt.Errorf("kafka offsets: the broker did not report partition %d", p)
		}
	}
	if byTime != nil {
		for _, p := range ti.parts {
			off, err := c.offsetAt(ctx, p, at)
			if err != nil {
				return err
			}
			byTime[p] = off
		}
	}
	return nil
}

func (c *conn) offsetAt(ctx context.Context, p int32, at time.Time) (int64, error) {
	var last error
	for _, b := range c.brokers {
		kc, err := c.dialer.DialLeader(ctx, "tcp", b, c.opt.Topic, int(p))
		if err != nil {
			last = err
			continue
		}
		off, err := kc.ReadOffset(at)
		kc.Close()
		if err != nil {
			return 0, failure(fmt.Sprintf("kafka offset of partition %d at %s", p, at.Format(time.RFC3339)), err)
		}
		return off, nil
	}
	return 0, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("kafka leader", last))
}

// startVec is where a stream with no committed offset begins, per partition.
func (c *conn) startVec(ctx context.Context, ti topicInfo) (Vec, error) {
	m := map[int32]int64{}
	at := c.cfg.StartAfter
	if at.IsZero() && c.opt.Timestamp != "" {
		t, err := time.Parse(time.RFC3339, c.opt.Timestamp)
		if err != nil {
			return Vec{}, cdc.Errorf("INVALID_START_AT", "startAt.timestamp %q is not RFC 3339", c.opt.Timestamp)
		}
		at = t
	}
	if !at.IsZero() {
		byTime := map[int32]int64{}
		if err := c.offsets(ctx, &ti, byTime, at); err != nil {
			return Vec{}, err
		}
		return NewVec(byTime), nil
	}
	latest := c.opt.Position == "latest"
	for _, p := range ti.parts {
		if latest {
			m[p] = ti.last[p]
		} else {
			m[p] = ti.first[p]
		}
	}
	return NewVec(m), nil
}

// check refuses a position the log cannot serve: before a partition's first
// retained offset (retention has deleted what the stream needs), past its end
// (the topic was recreated or truncated), or on a partition that no longer
// exists.
func (c *conn) check(from Vec, ti topicInfo) error {
	have := map[int32]bool{}
	for _, p := range ti.parts {
		have[p] = true
	}
	for _, p := range from.Partitions() {
		next, _ := from.Next(p)
		if !have[p] {
			return cdc.Errorf(cdc.ErrPositionUnavailable,
				"topic %s no longer has partition %d, which the committed offset %s names; partitions cannot be removed from a topic, so it was recreated",
				c.opt.Topic, p, cdc.Format(from))
		}
		if next < ti.first[p] {
			return cdc.Errorf(cdc.ErrPositionUnavailable,
				"partition %d of %s now starts at offset %d and the committed offset is %d: retention (retention.ms / retention.bytes) has deleted "+
					"%d records the stream had not read. Kafka cannot give them back. Read the topic again from a snapshot of the source, "+
					"declare snapshot \"when-needed\" to restart from startAt, or raise the topic's retention above the longest outage you expect",
				p, c.opt.Topic, ti.first[p], next, ti.first[p]-next)
		}
		if next > ti.last[p] {
			return cdc.Errorf(cdc.ErrPositionUnavailable,
				"the committed offset %d of partition %d is past the end of the log (%d): the topic %s was deleted and recreated, or truncated",
				next, p, ti.last[p], c.opt.Topic)
		}
	}
	return nil
}

// Schema implements cdc.Connector. A topic cannot be introspected: the schema
// is the block's declared columns.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.opt.Topic {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads topic %s, not %s", c.opt.Topic, table)
	}
	if _, err := c.info(ctx); err != nil {
		return nil, err
	}
	return c.dec.current(), nil
}

// Snapshot implements cdc.Connector: a topic has no snapshot phase. The nil
// stream says so, and the offset is where Stream starts.
func (c *conn) Snapshot(ctx context.Context, table string) (frameStream, cdc.Offset, error) {
	if table != c.opt.Topic {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads topic %s, not %s", c.opt.Topic, table)
	}
	ti, err := c.info(ctx)
	if err != nil {
		return nil, nil, err
	}
	v, err := c.startVec(ctx, ti)
	if err != nil {
		return nil, nil, err
	}
	return nil, v, nil
}

// Resumable implements cdc.Connector.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	v, ok := asVec(from)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a kafka offset", cdc.Format(from))
	}
	ti, err := c.info(ctx)
	if err != nil {
		return err
	}
	return c.check(v, ti)
}

// Head implements cdc.Connector: the high-water mark of every partition.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	ti, err := c.info(ctx)
	if err != nil {
		return nil, err
	}
	return NewVec(ti.last), nil
}

// Distance implements cdc.Connector. Kafka positions are record counts, not
// bytes: the distance is how many records lie between the two offsets, summed
// over partitions.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := asVec(from)
	b, ok2 := asVec(to)
	if !ok1 || !ok2 {
		return 0
	}
	return distance(a, b)
}

// Ack implements cdc.Connector. The offset of record is in the Iceberg
// snapshot; this only remembers it (so CaughtUp knows what is durable) and, if
// the block names a group, reports it there for observability.
func (c *conn) Ack(ctx context.Context, o cdc.Offset) error {
	v, ok := asVec(o)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a kafka offset", cdc.Format(o))
	}
	c.mu.Lock()
	if m, ok := c.acked.Merge(v).(Vec); ok {
		c.acked = m
	}
	acked := c.acked
	c.mu.Unlock()
	if c.group != nil {
		c.group.offer(acked)
	}
	return nil
}

// CaughtUp implements cdc.Caughter: the position the stream has read to, when
// nothing it read is waiting to be committed. A partition's tail may hold
// records that never become changes (tombstones, skipped bad records,
// transaction markers); without this the committed offset would sit behind the
// high-water mark for ever and the lag would never read zero.
func (c *conn) CaughtUp() cdc.Offset {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending || !c.acked.Covers(c.yielded) {
		return nil
	}
	if len(c.caught.parts) == 0 {
		return nil
	}
	return c.caught
}

// Stats is what the decoder has counted.
func (c *conn) Stats() Stats { return c.dec.Stats() }

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		if c.group != nil {
			c.group.stop()
		}
		if s := c.dec.Summary(); s != "" {
			c.log.Warn("kafka stream summary", "summary", s)
		}
	})
	return nil
}

// item is what a partition's reader hands the merger: one record's change, or
// only progress (the partition's next offset moved without a change), or an
// error.
type item struct {
	part   int32
	next   int64 // the partition's next offset after this item
	change cdc.Change
	has    bool
	err    error
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		var start Vec
		resolved := false
		if from != nil {
			v, ok := asVec(from)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a kafka offset", cdc.Format(from)))
				return
			}
			start, resolved = v, true
		}
		backoff := c.cfg.RetryMin
		for ctx.Err() == nil {
			progressed, err := c.session(ctx, start, resolved, yield)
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
			c.log.Warn("kafka connection lost; reconnecting", "error", err.Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-c.closed:
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			// Resume from what was handed over: what was read and not handed
			// over is read again, which is what keeps a batch from being lost.
			c.mu.Lock()
			start, resolved = c.yielded, c.started
			c.mu.Unlock()
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

var errPartitionsChanged = errors.New("the topic's partitions changed")

// session reads until the consumer stops, an error ends it, or the topic's
// partitions change. progressed says it handed over a batch.
func (c *conn) session(parent context.Context, start Vec, resolved bool, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	ti, err := c.info(ctx)
	if err != nil {
		return false, err
	}
	if !resolved {
		if start, err = c.startVec(ctx, ti); err != nil {
			return false, err
		}
	}
	if err := c.check(start, ti); err != nil {
		return false, err
	}
	// A partition the offset does not name is new to the stream: from its
	// beginning, which is where a partition added by an operator starts.
	pos := start.Map()
	for _, p := range ti.parts {
		if _, ok := pos[p]; !ok {
			pos[p] = ti.first[p]
		}
	}
	c.mu.Lock()
	if !c.started {
		c.started = true
	}
	c.yielded = NewVec(pos)
	if c.yielded.Covers(c.acked) {
		// What we start from is already durable: it is where the target is.
		c.acked = c.yielded
	}
	c.pending = false
	c.mu.Unlock()

	ahead := itemBuffer
	if c.cfg.Memory.Batch > 0 {
		ahead = 64 // a budget counts what is in a batch, not what waits for one
	}
	items := make(chan item, ahead)
	errc := make(chan error, 1)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	for _, p := range ti.parts {
		wg.Add(1)
		go func(p int32, from int64) {
			defer wg.Done()
			if err := c.readPartition(ctx, p, from, items); err != nil && ctx.Err() == nil {
				select {
				case errc <- err:
				default:
				}
			}
		}(p, pos[p])
	}
	// Notice partitions being added: a keyed topic whose partition count grows
	// moves keys, so the stream restarts to include the new ones.
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				cctx, ccancel := context.WithTimeout(ctx, 10*time.Second)
				now, err := c.info(cctx)
				ccancel()
				if err == nil && len(now.parts) != len(ti.parts) {
					select {
					case errc <- errPartitionsChanged:
					default:
					}
					return
				}
			}
		}
	}()

	var (
		cur       []cdc.Change
		bytes     int64
		curSchema *cdc.Schema
		first     time.Time
		last      time.Time
		deadline  <-chan time.Time
	)
	cut := func() bool {
		if len(cur) == 0 {
			return true
		}
		end := NewVec(pos)
		b := cdc.ChangeBatch{Changes: cur, Schema: curSchema, End: end, Txs: len(cur), FirstCommit: first, LastCommit: last}
		cur, bytes, deadline = nil, 0, nil
		c.mu.Lock()
		c.yielded = end
		c.pending = false
		c.mu.Unlock()
		progressed = true
		return yield(b, nil)
	}
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return progressed, nil
		case <-c.closed:
			return progressed, nil
		case err := <-errc:
			// What was read before the failure is committed first, so a
			// restart repeats as little as possible.
			if !cut() {
				return progressed, nil
			}
			return progressed, err
		case <-deadline:
			if !cut() {
				return progressed, nil
			}
		case <-tick.C:
			if len(cur) == 0 && len(items) == 0 {
				v := NewVec(pos)
				c.mu.Lock()
				c.caught = v
				c.mu.Unlock()
			}
		case it := <-items:
			if it.err != nil {
				if !cut() {
					return progressed, nil
				}
				return progressed, it.err
			}
			pos[it.part] = it.next
			if !it.has {
				continue
			}
			ch := it.change
			if curSchema != nil && ch.Schema.Version > curSchema.Version {
				// A batch has one schema, and the new one starts a new batch.
				if !cut() {
					return progressed, nil
				}
				curSchema = nil
			}
			if len(cur) == 0 {
				curSchema = ch.Schema
				first, last = ch.Source.CommitTime, ch.Source.CommitTime
				deadline = time.After(c.cfg.Batch.MaxWait)
				c.mu.Lock()
				c.pending = true
				c.mu.Unlock()
			} else if ch.Schema.Version > curSchema.Version {
				curSchema = ch.Schema
			}
			if t := ch.Source.CommitTime; t.Before(first) {
				first = t
			} else if t.After(last) {
				last = t
			}
			cur = append(cur, ch)
			if c.cfg.Batch.MaxBytes > 0 {
				bytes += cdc.ChangeBytes(&ch)
			}
			if len(cur) >= c.cfg.Batch.MaxRows || (c.cfg.Batch.MaxBytes > 0 && bytes >= c.cfg.Batch.MaxBytes) {
				if !cut() {
					return progressed, nil
				}
			}
		}
	}
}
