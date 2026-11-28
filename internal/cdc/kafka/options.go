package kafka

import "github.com/xogtatech/artio-etl/internal/cdc"

// options are the kafka driver's settings, read from cdc.Options with the
// defaults applied: format debezium, onBadRecord fail, onNewColumn add, start
// at the earliest offset.
type options struct {
	Topic         string
	Format        string // debezium or json
	OnBadRecord   string // fail or skip
	OnNewColumn   string // add or ignore
	Position      string // earliest or latest, for a partition with no committed offset
	Timestamp     string // RFC 3339: start at the first record at or after it
	ConsumerGroup string // optional: a group progress is reported to
}

func parseOptions(o cdc.Options) (options, error) {
	var (
		opt options
		err error
	)
	if opt.Topic, err = o.Require(Driver, cdc.OptTopic); err != nil {
		return opt, err
	}
	if opt.Format, err = o.Oneof(Driver, cdc.OptFormat, "debezium", "debezium", "json"); err != nil {
		return opt, err
	}
	if opt.OnBadRecord, err = o.Oneof(Driver, cdc.OptOnBadRecord, "fail", "fail", "skip"); err != nil {
		return opt, err
	}
	if opt.OnNewColumn, err = o.Oneof(Driver, cdc.OptOnNewColumn, "add", "add", "ignore"); err != nil {
		return opt, err
	}
	if opt.Position, err = o.Oneof(Driver, cdc.OptStartPosition, "earliest", "earliest", "latest"); err != nil {
		return opt, err
	}
	opt.Timestamp = o.Get(cdc.OptStartTimestamp)
	opt.ConsumerGroup = o.Get(cdc.OptConsumerGroup)
	return opt, nil
}
