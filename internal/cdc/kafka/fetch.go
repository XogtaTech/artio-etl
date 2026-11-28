package kafka

// Reading a partition, read-committed.
//
// The reader does not use kafka-go's Conn.ReadBatch, for two reasons found the
// hard way. First, a Conn asked for read-committed (IsolationLevel) bounds the
// fetch at the last stable offset but then neither drops the records of
// aborted transactions (the fetch response lists them, the Conn reads the list
// and discards it) nor hides the control records that end a transaction: both
// come out as data. Second, when the position is AT the last stable offset
// while the high-water mark is past it (a transaction is open), the broker
// answers with an empty record set; the Conn tests only "high-water mark ==
// position" for an empty answer, so it parses the empty set as a truncated
// one, returns an unexpected-EOF/timeout error and closes its connection, and
// every later read on it fails. That was the fetch timeout that led an earlier
// version of this driver to drop read-committed altogether, and with it the
// only protection against reading aborted data.
//
// So the fetch is made with the protocol messages directly (the same wire
// format, through kafka-go's Transport), and the records are filtered the way
// Kafka's own consumer does it: the response's aborted-transaction list says
// at which offset each aborted producer's transaction began; a transactional
// batch from that producer at or after it is skipped until the producer's
// abort marker; control batches are never delivered. An empty answer is just
// an empty answer.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	kg "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	fetchAPI "github.com/segmentio/kafka-go/protocol/fetch"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

const (
	controlAbort  = 0
	controlCommit = 1
)

// abortFilter is the state read-committed filtering carries across the
// batches of one partition's fetches: the producers whose aborted transaction
// is in progress, up to their abort marker.
type abortFilter struct {
	inAborted map[int64]bool
}

func newAbortFilter() *abortFilter { return &abortFilter{inAborted: map[int64]bool{}} }

// bufRecord is a record copied out of the fetch buffer.
type bufRecord struct {
	offset int64
	time   time.Time
	key    []byte
	val    []byte
}

// readPartition reads one partition from offset from onward, decoding records
// as it goes (so the partitions decode in parallel) and handing them to the
// merger, until ctx ends or a read or decode fails.
func (c *conn) readPartition(ctx context.Context, p int32, from int64, out chan<- item) error {
	tr := c.newTr()
	defer tr.CloseIdleConnections()
	send := func(it item) bool {
		select {
		case out <- it:
			return true
		case <-ctx.Done():
			return false
		}
	}
	next := from
	filter := newAbortFilter()
	for ctx.Err() == nil {
		pr, err := c.fetch(ctx, tr, p, next)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if len(pr.AbortedTransactions) > 1 {
			sort.Slice(pr.AbortedTransactions, func(i, j int) bool {
				return pr.AbortedTransactions[i].FirstOffset < pr.AbortedTransactions[j].FirstOffset
			})
		}
		aborted := pr.AbortedTransactions
		stream, _ := pr.RecordSet.Records.(*protocol.RecordStream)
		if stream == nil {
			continue // nothing to read yet, or nothing stable yet: the long poll already waited
		}
		for _, br := range stream.Records {
			switch b := br.(type) {
			case *protocol.ControlBatch:
				last := int64(-1)
				for {
					rec, rerr := b.ReadControlRecord()
					if rerr != nil {
						break
					}
					last = rec.Offset
					if rec.Type == controlAbort {
						delete(filter.inAborted, b.ProducerID)
					}
				}
				if last >= next {
					next = last + 1
					if !send(item{part: p, next: next}) {
						return nil
					}
				}
			case *protocol.RecordBatch:
				recs, rerr := drain(b)
				if rerr != nil {
					return failure(fmt.Sprintf("kafka read partition %d", p), rerr)
				}
				if len(recs) == 0 {
					continue
				}
				last := recs[len(recs)-1].offset
				// Transactions that began at or before this batch's end and were
				// aborted: their producer's batches are dropped from here to the
				// abort marker.
				for len(aborted) > 0 && aborted[0].FirstOffset <= last {
					filter.inAborted[aborted[0].ProducerID] = true
					aborted = aborted[1:]
				}
				drop := b.Attributes.Transactional() && filter.inAborted[b.ProducerID]
				for _, r := range recs {
					if r.offset < next {
						continue // an earlier part of a batch that began before the fetch offset
					}
					if drop {
						next = r.offset + 1
						continue
					}
					ch, has, derr := c.dec.decode(record{partition: p, offset: r.offset, key: r.key, val: r.val, time: r.time})
					if derr != nil {
						send(item{err: derr})
						return nil
					}
					next = r.offset + 1
					if !send(item{part: p, next: next, change: ch, has: has}) {
						return nil
					}
				}
				if drop && !send(item{part: p, next: next}) {
					return nil
				}
			case *protocol.MessageSet:
				// A pre-0.11 message set has no transactions.
				recs, rerr := drain(b)
				if rerr != nil {
					return failure(fmt.Sprintf("kafka read partition %d", p), rerr)
				}
				for _, r := range recs {
					if r.offset < next {
						continue
					}
					ch, has, derr := c.dec.decode(record{partition: p, offset: r.offset, key: r.key, val: r.val, time: r.time})
					if derr != nil {
						send(item{err: derr})
						return nil
					}
					next = r.offset + 1
					if !send(item{part: p, next: next, change: ch, has: has}) {
						return nil
					}
				}
			}
		}
	}
	return nil
}

// drain copies a batch's records out of the fetch buffer.
func drain(r protocol.RecordReader) ([]bufRecord, error) {
	var out []bufRecord
	for {
		rec, err := r.ReadRecord()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			return out, err
		}
		br := bufRecord{offset: rec.Offset, time: rec.Time}
		if rec.Key != nil {
			if br.key, err = protocol.ReadAll(rec.Key); err != nil {
				return out, err
			}
			_ = rec.Key.Close()
		}
		if rec.Value != nil {
			if br.val, err = protocol.ReadAll(rec.Value); err != nil {
				return out, err
			}
			_ = rec.Value.Close()
		}
		out = append(out, br)
	}
}

// fetch is one read-committed fetch of a partition at an offset.
func (c *conn) fetch(ctx context.Context, tr *kg.Transport, p int32, offset int64) (*fetchAPI.ResponsePartition, error) {
	req := &fetchAPI.Request{
		ReplicaID:      -1,
		MaxWaitTime:    int32(fetchMaxWait / time.Millisecond),
		MinBytes:       1,
		MaxBytes:       fetchMaxBytes,
		IsolationLevel: int8(kg.ReadCommitted),
		SessionID:      -1, SessionEpoch: -1,
		Topics: []fetchAPI.RequestTopic{{Topic: c.opt.Topic, Partitions: []fetchAPI.RequestPartition{{
			Partition: p, CurrentLeaderEpoch: -1, FetchOffset: offset, LogStartOffset: -1, PartitionMaxBytes: fetchMaxBytes,
		}}}},
	}
	msg, err := tr.RoundTrip(ctx, kg.TCP(c.brokers...), req)
	if err != nil {
		return nil, failure(fmt.Sprintf("kafka fetch partition %d", p), err)
	}
	resp, ok := msg.(*fetchAPI.Response)
	if !ok {
		return nil, fmt.Errorf("kafka fetch partition %d: unexpected response %T", p, msg)
	}
	if resp.ErrorCode != 0 {
		return nil, failure(fmt.Sprintf("kafka fetch partition %d", p), kg.Error(resp.ErrorCode))
	}
	for i := range resp.Topics {
		for j := range resp.Topics[i].Partitions {
			pr := &resp.Topics[i].Partitions[j]
			if pr.Partition != p {
				continue
			}
			if pr.ErrorCode != 0 {
				err := kg.Error(pr.ErrorCode)
				if errors.Is(err, kg.OffsetOutOfRange) {
					return nil, cdc.Errorf(cdc.ErrPositionUnavailable,
						"partition %d of %s no longer holds offset %d: retention deleted records the stream had not read, "+
							"or the topic was recreated. Kafka cannot give them back", p, c.opt.Topic, offset)
				}
				return nil, failure(fmt.Sprintf("kafka fetch partition %d", p), err)
			}
			return pr, nil
		}
	}
	return nil, fmt.Errorf("kafka fetch partition %d: the broker's answer did not include it", p)
}
