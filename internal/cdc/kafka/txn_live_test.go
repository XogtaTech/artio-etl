package kafka_test

// A transactional producer for the live tests, built on the protocol messages
// kafka-go ships but its Writer does not use: InitProducerId, AddPartitionsToTxn,
// a hand-encoded v2 record batch carrying the transactional attribute and the
// producer's id, epoch and sequence, and EndTxn. kafka-go's own Writer cannot
// produce transactionally, and the engine's reader is what is under test, so
// the producer is a test fixture and not a dependency.

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
	"testing"
	"time"

	kg "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/addpartitionstotxn"
	"github.com/segmentio/kafka-go/protocol/endtxn"
	"github.com/segmentio/kafka-go/protocol/initproducerid"
	"github.com/segmentio/kafka-go/protocol/rawproduce"
)

type txnProducer struct {
	e     *kenv
	txid  string
	pid   int64
	epoch int16
	seq   map[int32]int32
	open  map[int32]bool // partitions added in the transaction in progress
}

func (e *kenv) newTxnProducer(txid string) *txnProducer {
	e.t.Helper()
	resp, err := kg.DefaultTransport.RoundTrip(context.Background(), kg.TCP(e.brokers),
		&initproducerid.Request{TransactionalID: txid, TransactionTimeoutMs: 120_000})
	if err != nil {
		e.t.Fatalf("init producer id: %v", err)
	}
	r := resp.(*initproducerid.Response)
	if r.ErrorCode != 0 {
		e.t.Fatalf("init producer id: error code %d", r.ErrorCode)
	}
	return &txnProducer{e: e, txid: txid, pid: r.ProducerID, epoch: r.ProducerEpoch, seq: map[int32]int32{}, open: map[int32]bool{}}
}

// send puts the messages into the open transaction, all on one partition.
func (p *txnProducer) send(part int32, msgs ...kg.Message) {
	p.e.t.Helper()
	if !p.open[part] {
		resp, err := kg.DefaultTransport.RoundTrip(context.Background(), kg.TCP(p.e.brokers), &addpartitionstotxn.Request{
			TransactionalID: p.txid, ProducerID: p.pid, ProducerEpoch: p.epoch,
			Topics: []addpartitionstotxn.RequestTopic{{Name: p.e.topic, Partitions: []int32{part}}}})
		if err != nil {
			p.e.t.Fatalf("add partitions to txn: %v", err)
		}
		for _, res := range resp.(*addpartitionstotxn.Response).Results {
			for _, pr := range res.Results {
				if pr.ErrorCode != 0 {
					p.e.t.Fatalf("add partitions to txn: error code %d", pr.ErrorCode)
				}
			}
		}
		p.open[part] = true
	}
	batch := encodeTxnBatch(p.pid, p.epoch, p.seq[part], msgs)
	p.seq[part] += int32(len(msgs))
	resp, err := kg.DefaultTransport.RoundTrip(context.Background(), kg.TCP(p.e.brokers), &rawproduce.Request{
		TransactionalID: p.txid, Acks: -1, Timeout: 30_000,
		Topics: []rawproduce.RequestTopic{{Topic: p.e.topic, Partitions: []rawproduce.RequestPartition{
			{Partition: part, RecordSet: protocol.RawRecordSet{Reader: bytes.NewReader(batch)}}}}}})
	if err != nil {
		p.e.t.Fatalf("transactional produce: %v", err)
	}
	_ = resp
}

// end commits or aborts the open transaction.
func (p *txnProducer) end(commit bool) {
	p.e.t.Helper()
	resp, err := kg.DefaultTransport.RoundTrip(context.Background(), kg.TCP(p.e.brokers),
		&endtxn.Request{TransactionalID: p.txid, ProducerID: p.pid, ProducerEpoch: p.epoch, Committed: commit})
	if err != nil {
		p.e.t.Fatalf("end txn: %v", err)
	}
	if c := resp.(*endtxn.Response).ErrorCode; c != 0 {
		p.e.t.Fatalf("end txn: error code %d", c)
	}
	p.open = map[int32]bool{}
}

// encodeTxnBatch is a magic-2 record batch, uncompressed, transactional.
func encodeTxnBatch(pid int64, epoch int16, baseSeq int32, msgs []kg.Message) []byte {
	var recs bytes.Buffer
	now := time.Now().UnixMilli()
	for i, m := range msgs {
		var r bytes.Buffer
		r.WriteByte(0) // attributes
		putVarint(&r, 0)
		putVarint(&r, int64(i))
		putBytes(&r, m.Key)
		putBytes(&r, m.Value)
		putVarint(&r, 0) // headers
		putVarint(&recs, int64(r.Len()))
		recs.Write(r.Bytes())
	}
	var body bytes.Buffer // from attributes to the end: what the CRC covers
	be := binary.BigEndian
	w16 := func(v int16) { var b [2]byte; be.PutUint16(b[:], uint16(v)); body.Write(b[:]) }
	w32 := func(v int32) { var b [4]byte; be.PutUint32(b[:], uint32(v)); body.Write(b[:]) }
	w64 := func(v int64) { var b [8]byte; be.PutUint64(b[:], uint64(v)); body.Write(b[:]) }
	w16(0x10) // attributes: transactional, no compression
	w32(int32(len(msgs) - 1))
	w64(now)
	w64(now)
	w64(pid)
	w16(epoch)
	w32(baseSeq)
	w32(int32(len(msgs)))
	body.Write(recs.Bytes())

	var batch bytes.Buffer
	var b8 [8]byte
	var b4 [4]byte
	batch.Write(b8[:]) // base offset
	be.PutUint32(b4[:], uint32(4+1+4+body.Len()))
	batch.Write(b4[:]) // batch length: partition leader epoch + magic + crc + body
	be.PutUint32(b4[:], 0xffffffff)
	batch.Write(b4[:]) // partition leader epoch
	batch.WriteByte(2) // magic
	be.PutUint32(b4[:], crc32.Checksum(body.Bytes(), crc32.MakeTable(crc32.Castagnoli)))
	batch.Write(b4[:])
	batch.Write(body.Bytes())

	var out bytes.Buffer
	be.PutUint32(b4[:], uint32(batch.Len()))
	out.Write(b4[:]) // the record set's size prefix
	out.Write(batch.Bytes())
	return out.Bytes()
}

func putVarint(b *bytes.Buffer, v int64) {
	var tmp [binary.MaxVarintLen64]byte
	b.Write(tmp[:binary.PutVarint(tmp[:], v)])
}

func putBytes(b *bytes.Buffer, v []byte) {
	if v == nil {
		putVarint(b, -1)
		return
	}
	putVarint(b, int64(len(v)))
	b.Write(v)
}

// plainMsg is a json-format record for id with customer u<id> and amount id*3.
func plainMsg(id int64, tag string) kg.Message {
	return kg.Message{Key: []byte(strconv.FormatInt(id, 10)),
		Value: []byte(fmt.Sprintf(`{"id":%d,"customer":"%s%d","amount":%d}`, id, tag, id, id*3))}
}

// The reader is read-committed: records of an aborted transaction never reach
// the target, records of a committed one do, and a transaction that is still
// open holds back everything after it on its partition until it ends (Kafka's
// last stable offset), so the target is never ahead of what is decided.
func TestLiveReadCommittedHidesAbortedTransactions(t *testing.T) {
	e := newEnv(t, "txn", 1)
	want := map[int64]string{}
	add := func(id int64, tag string) { want[id] = fmt.Sprintf("%s%d|%d", strings.ToUpper(tag), id, id*3) }

	// Plain records before, so the stream has a start that is not the first transaction.
	var plain []kg.Message
	for id := int64(1); id <= 100; id++ {
		plain = append(plain, plainMsg(id, "p"))
		add(id, "p")
	}
	e.produce(plain)

	pr := e.newTxnProducer("artio-live-" + e.topic)
	// An aborted transaction: new keys and an overwrite of key 1. None may appear.
	pr.send(0, plainMsg(1, "aborted"), plainMsg(1001, "aborted"), plainMsg(1002, "aborted"))
	pr.send(0, plainMsg(1003, "aborted"))
	pr.end(false)
	// A committed one: appears whole.
	pr.send(0, plainMsg(2001, "c"), plainMsg(2002, "c"), plainMsg(2, "c"))
	pr.end(true)
	add(2001, "c")
	add(2002, "c")
	add(2, "c")

	s := e.serve(e.doc("json", nil), nil)
	e.waitEqual(want, time.Minute)

	// An open transaction holds the partition's stable offset: records
	// produced after it, outside any transaction, wait behind it.
	pr.send(0, plainMsg(3001, "open"))
	e.produce([]kg.Message{plainMsg(4001, "after")})
	time.Sleep(2 * time.Second)
	if got, err := e.lake(); err != nil || len(got) != len(want) {
		t.Fatalf("a record behind an open transaction was applied: %d rows, want %d (%v)", len(got), len(want), err)
	}
	// Abort it: the open transaction's record never appears, the one behind it does.
	pr.end(false)
	add(4001, "after")
	e.waitEqual(want, time.Minute)
	// And a second committed transaction after an abort, on the same producer.
	pr.send(0, plainMsg(5001, "c2"))
	pr.end(true)
	add(5001, "c2")
	e.waitEqual(want, time.Minute)

	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	got, _ := e.lake()
	for _, id := range []int64{1001, 1002, 1003, 3001} {
		if v, ok := got[id]; ok {
			t.Errorf("key %d of an aborted transaction reached the target: %s", id, v)
		}
	}
	if got[1] != want[1] {
		t.Errorf("key 1 was overwritten by an aborted transaction: %s", got[1])
	}
}

// One transaction spanning every partition is aborted or committed as a whole,
// and several producers' transactions interleave: each partition's reader
// applies the decision for its own producer.
func TestLiveReadCommittedAcrossPartitionsAndProducers(t *testing.T) {
	e := newEnv(t, "txn3", 3)
	want := map[int64]string{}
	a, b := e.newTxnProducer("artio-a-"+e.topic), e.newTxnProducer("artio-b-"+e.topic)
	for round := int64(0); round < 5; round++ {
		base := round * 1000
		// a and b both have a transaction open on every partition at once.
		for part := int32(0); part < 3; part++ {
			a.send(part, plainMsg(base+int64(part)*10+1, "a"), plainMsg(base+int64(part)*10+2, "a"))
			b.send(part, plainMsg(base+int64(part)*10+5, "b"), plainMsg(base+int64(part)*10+6, "b"))
		}
		a.end(round%2 == 0)
		b.end(round%2 == 1)
		for part := int64(0); part < 3; part++ {
			for _, d := range []struct {
				who  string
				off  int64
				keep bool
			}{{"a", 1, round%2 == 0}, {"a", 2, round%2 == 0}, {"b", 5, round%2 == 1}, {"b", 6, round%2 == 1}} {
				if d.keep {
					id := base + part*10 + d.off
					want[id] = fmt.Sprintf("%s%d|%d", strings.ToUpper(d.who), id, id*3)
				}
			}
		}
	}
	s := e.serve(e.doc("json", nil), nil)
	e.waitEqual(want, time.Minute)
	time.Sleep(time.Second)
	e.waitEqual(want, 10*time.Second)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}
