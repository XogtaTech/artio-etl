package deliver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/tlsmin"
)

// kafkaSink is a Kafka delivery: every message produced inside one
// transaction, committed at the run's commit step and aborted on any
// failure. A consumer reading with isolation.level=read_committed sees a
// delivery whole or not at all.
//
// The transactional id is stable for the pipeline and topic, so a run that
// starts after one that died fences the dead producer, and the transaction
// it left open is aborted by the broker.
type kafkaSink struct {
	cl      *kgo.Client
	topic   string
	key     int // the key column, -1 for none
	keyName string
	txnID   string
	names   []string
	// transport is tls-verified or plaintext, as the connection asked, and
	// transportSetting the setting it was read from.
	transport, transportSetting string

	began bool
	n     int64
	mu    sync.Mutex
	first error // the first produce error
}

// DefaultTransactionTimeout is how long a delivery's transaction may stay
// open on the broker. A delivery that takes longer is aborted by the broker
// and the run fails at commit, with nothing visible; raise it with the
// connection's transaction_timeout, up to the broker's
// transaction.max.timeout.ms (15 minutes by default).
const DefaultTransactionTimeout = 10 * time.Minute

// DefaultDeliveryTimeout bounds how long one message may wait to be taken by
// the cluster; the connection's delivery_timeout changes it.
const DefaultDeliveryTimeout = 2 * time.Minute

// TransactionalID is a kafka delivery's producer transactional id.
func TransactionalID(pipeline, topic string) string {
	return "artio-etl/" + pipeline + "/" + topic
}

func openKafka(ctx context.Context, conn contract.Connection, d *contract.Deliver, run Run) (*kafkaSink, error) {
	if !strings.EqualFold(strings.TrimSpace(conn.Driver), "kafka") {
		return nil, refused("a kafka delivery's connection has driver kafka, not %q", conn.Driver)
	}
	opts, err := kafkaOptions(conn)
	if err != nil {
		return nil, err
	}
	s := &kafkaSink{topic: d.Topic, keyName: d.Key, key: -1, txnID: TransactionalID(run.Pipeline, d.Topic),
		transport: TransportPlaintext, transportSetting: "tls is not true"}
	if useTLS, _ := kafkaTLS(conn.Properties); useTLS {
		s.transport, s.transportSetting = TransportTLS, "tls=true"
	}
	// Artio enforces rules within its own boundary and leaves the policy of
	// systems upstream and downstream to their owners: how the customer's
	// broker is secured is the customer's decision. A run that reveals and
	// delivers over plaintext is therefore not refused; the choice is made
	// visible instead, in a warning and in the run's evidence (transport,
	// carriesRevealed).
	if s.transport == TransportPlaintext {
		warnTransport(run, "kafka topic "+d.Topic, sources.Transport{Mode: s.transport, Setting: s.transportSetting})
	}
	opts = append(opts,
		kgo.TransactionalID(s.txnID),
		kgo.DefaultProduceTopic(d.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// A delivery is one transaction; nothing waits for linger.
		kgo.ProducerLinger(0),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, refused("the kafka connection's options are refused: %v", err)
	}
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := cl.Ping(pctx); err != nil {
		cl.Close()
		return nil, failed("the kafka brokers could not be reached: %v", err)
	}
	if err := topicExists(pctx, cl, d.Topic); err != nil {
		cl.Close()
		return nil, err
	}
	s.cl = cl
	return s, nil
}

// topicExists refuses a topic the cluster does not have, before anything is
// read: a delivery creates no topic, the team that owns the cluster does.
func topicExists(ctx context.Context, cl *kgo.Client, topic string) error {
	req := kmsg.NewPtrMetadataRequest()
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	req.AllowAutoTopicCreation = false
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return failed("reading the topic's metadata failed: %v", err)
	}
	for _, t := range resp.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if t.ErrorCode == kerr.UnknownTopicOrPartition.Code {
			return refused("the topic %s does not exist; a delivery creates no topic", topic)
		}
		if e := kerr.ErrorForCode(t.ErrorCode); e != nil {
			return failed("reading the topic's metadata failed: %v", e)
		}
		return nil
	}
	return refused("the topic %s does not exist; a delivery creates no topic", topic)
}

// The transports a kafka delivery reports. TLS to a broker always verifies
// it, so tls means what a database delivery's tls-verified does; the word
// is the one artio-run reverse records for the same delivery.
const (
	TransportTLS       = "tls"
	TransportPlaintext = sources.TransportPlaintext
)

// kafkaTLS reads a kafka connection's tls setting strictly: absent is
// false; true, false, 1 or 0 in any case; anything else is refused, so a
// mistyped value never turns into a plaintext connection. A tls_ca without
// tls is refused for the same reason. TLS always verifies the brokers'
// certificates and names, against the system roots or tls_ca; there is no
// setting that skips it.
func kafkaTLS(p map[string]string) (bool, error) {
	on := false
	if v, ok := p["tls"]; ok {
		switch strings.ToLower(v) {
		case "true", "1":
			on = true
		case "false", "0":
		default:
			return false, refused("the kafka connection's tls is %q; it is true or false (or 1 or 0)", v)
		}
	}
	if !on && strings.TrimSpace(p["tls_ca"]) != "" {
		return false, refused("the kafka connection names a tls_ca but tls is not true; set tls to true")
	}
	return on, nil
}

func kafkaOptions(conn contract.Connection) ([]kgo.Opt, error) {
	p := conn.Properties
	useTLS, err := kafkaTLS(p)
	if err != nil {
		return nil, err
	}
	var brokers []string
	for _, b := range strings.Split(p["brokers"], ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	if len(brokers) == 0 {
		return nil, refused("a kafka connection lists its brokers in properties.brokers (host:port, comma separated)")
	}
	timeout := DefaultTransactionTimeout
	if v := strings.TrimSpace(p["transaction_timeout"]); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, refused("transaction_timeout %q is not a positive duration", v)
		}
		timeout = d
	}
	// A record the cluster has not taken within the delivery timeout fails
	// the delivery rather than holding the run: a broker that cannot reach
	// its transaction coordinator would otherwise be retried for ever.
	deliveryTimeout := DefaultDeliveryTimeout
	if v := strings.TrimSpace(p["delivery_timeout"]); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, refused("delivery_timeout %q is not a positive duration", v)
		}
		deliveryTimeout = d
	}
	opts := []kgo.Opt{kgo.SeedBrokers(brokers...), kgo.TransactionTimeout(timeout), kgo.RecordDeliveryTimeout(deliveryTimeout)}
	if useTLS {
		// InsecureSkipVerify stays false: franz-go verifies the chain and
		// sets ServerName to the broker's host.
		cfg := &tls.Config{MinVersion: tlsmin.Version()}
		if ca := p["tls_ca"]; strings.TrimSpace(ca) != "" {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM([]byte(ca)) {
				return nil, refused("the kafka connection's tls_ca holds no PEM certificate")
			}
			cfg.RootCAs = pool
		}
		opts = append(opts, kgo.DialTLSConfig(cfg))
	}
	user, pass := p["username"], p["password"]
	switch mech := strings.ToUpper(strings.TrimSpace(p["sasl_mechanism"])); mech {
	case "":
		if user != "" || pass != "" {
			return nil, refused("a kafka connection with a username names its sasl_mechanism (PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512)")
		}
	case "PLAIN":
		opts = append(opts, kgo.SASL(plain.Auth{User: user, Pass: pass}.AsMechanism()))
	case "SCRAM-SHA-256":
		opts = append(opts, kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha256Mechanism()))
	case "SCRAM-SHA-512":
		opts = append(opts, kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha512Mechanism()))
	default:
		return nil, refused("sasl_mechanism %q is not PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512", mech)
	}
	return opts, nil
}

func (s *kafkaSink) prepare(_ context.Context, fields []frame.Field) error {
	s.names = make([]string, len(fields))
	for i, f := range fields {
		s.names[i] = f.Name
		if s.keyName != "" && f.Name == s.keyName {
			s.key = i
		}
	}
	if s.keyName != "" && s.key < 0 {
		return refused("the kafka key %q is not a column of the block", s.keyName)
	}
	if err := s.cl.BeginTransaction(); err != nil {
		return failed("beginning the producer transaction failed: %v", err)
	}
	s.began = true
	return nil
}

func (s *kafkaSink) precheck(fields []frame.Field) error {
	if s.keyName == "" {
		return nil
	}
	for _, f := range fields {
		if f.Name == s.keyName {
			return nil
		}
	}
	return refused("the kafka key %q is not a column of the block", s.keyName)
}

func (s *kafkaSink) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first
}

func (s *kafkaSink) write(ctx context.Context, f *frame.Frame) error {
	for _, row := range f.Rows() {
		value, err := jsonRow(s.names, row)
		if err != nil {
			return failed("rendering a message failed")
		}
		rec := &kgo.Record{Topic: s.topic, Value: value}
		if s.key >= 0 && !row[s.key].Null {
			rec.Key = []byte(row[s.key].String())
		}
		s.cl.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			if err != nil {
				s.mu.Lock()
				if s.first == nil {
					s.first = err
				}
				s.mu.Unlock()
			}
		})
		s.n++
	}
	if err := s.failure(); err != nil {
		return failed("producing failed: %v", err)
	}
	return nil
}

func (s *kafkaSink) finish(ctx context.Context) error {
	if err := s.cl.Flush(ctx); err != nil {
		return failed("flushing the producer failed: %v", err)
	}
	if err := s.failure(); err != nil {
		return failed("producing failed: %v", err)
	}
	return nil
}

func (s *kafkaSink) commit(ctx context.Context) error {
	if !s.began {
		return nil
	}
	if err := s.cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		// The EndTxn request may have reached the coordinator, which then
		// writes the commit markers whatever happens to the answer.
		s.began = false
		return commitUncertain(failed("committing the producer transaction failed: %v", err))
	}
	s.began = false
	return nil
}

// reconcile cannot settle a kafka commit: a topic keeps nothing this
// delivery could look up, and the transaction's state on the coordinator
// is overwritten by the next transaction under the same id. A lost commit
// answer is commit_unknown, and the run is not retried automatically.
func (s *kafkaSink) reconcile(context.Context) outcome { return outcomeUnknown }

func (s *kafkaSink) abort(ctx context.Context) {
	if s.cl == nil {
		return
	}
	if s.began {
		// Records still buffered are dropped; those already sent belong to
		// the transaction the abort marks.
		_ = s.cl.AbortBufferedRecords(ctx)
		// If the abort cannot reach the broker, the broker aborts the
		// transaction when it times out, and the next run under this id
		// fences it first.
		_ = s.cl.EndTransaction(ctx, kgo.TryAbort)
		s.began = false
	}
	s.close()
}

func (s *kafkaSink) close() {
	if s.cl != nil {
		s.cl.Close()
		s.cl = nil
	}
}

func (s *kafkaSink) bytes() int64 { return 0 }
