package contract

import (
	"fmt"
	"strings"
	"time"
)

// A kafka cdc source reads a topic as a log of changes. The topic is the
// table of a log with no tables, so a kafka block names `topic` instead of
// `table`; `consumerGroup` is optional and names a group the engine reports
// its progress to, for observability only: the offset of record is in the
// target table.
//
//	{ "kind": "cdc", "connection": "redpanda", "driver": "kafka",
//	  "topic": "shop.public.orders", "format": "debezium",
//	  "startAt": { "position": "earliest" }, "onBadRecord": "fail" }

func kafkaFieldsSet(s Source) bool {
	return s.Topic != "" || s.OnBadRecord != "" || s.ConsumerGroup != "" || (s.Format != "" && s.Kind == "cdc")
}

func (b Block) validateKafka(ptr string) error {
	s := b.Source
	sp := ptr + "/source"
	if s.Topic == "" {
		return errAt("MISSING_TOPIC", sp+"/topic", "a kafka cdc source names its topic")
	}
	if s.Table != "" && s.Table != s.Topic {
		return errAt("INVALID_KAFKA_FIELD", sp+"/table", "a kafka source reads a topic, not a table; name it with topic")
	}
	switch s.Format {
	case "", "debezium", "json":
	default:
		return errAt("INVALID_KAFKA_FORMAT", sp+"/format", "%q is debezium or json", s.Format)
	}
	switch s.OnBadRecord {
	case "", "fail", "skip":
	default:
		return errAt("INVALID_ON_BAD_RECORD", sp+"/onBadRecord", "%q is fail or skip", s.OnBadRecord)
	}
	if a := s.StartAt; a != nil {
		n := 0
		for _, set := range []bool{a.LSN != "", a.Timestamp != "", a.Position != ""} {
			if set {
				n++
			}
		}
		switch {
		case a.LSN != "":
			return errAt("INVALID_START_AT", sp+"/startAt/lsn", "a kafka stream starts at a position (earliest or latest) or a timestamp, not an lsn")
		case n != 1:
			return errAt("INVALID_START_AT", sp+"/startAt", "startAt names a position or a timestamp, one of them")
		case a.Position != "" && a.Position != "earliest" && a.Position != "latest":
			return errAt("INVALID_START_AT", sp+"/startAt/position", "%q is earliest or latest", a.Position)
		}
		if a.Timestamp != "" {
			if _, err := time.Parse(time.RFC3339, a.Timestamp); err != nil {
				return errAt("INVALID_START_AT", sp+"/startAt/timestamp", "%q is not RFC 3339", a.Timestamp)
			}
		}
	}
	for j, c := range b.Columns {
		if strings.HasPrefix(c.Name, "_cdc_") {
			continue
		}
		if c.Type == "" {
			return errAt("MISSING_TYPE", fmt.Sprintf("%s/columns/%d/type", ptr, j),
				"a topic cannot be introspected, so a kafka column declares its type: %q has none", c.Name)
		}
		if t := strings.ToLower(strings.TrimSpace(c.Type)); strings.HasPrefix(t, "array<") || strings.HasPrefix(t, "map<") || strings.HasPrefix(t, "struct<") {
			return errAt("CDC_UNSUPPORTED_TYPE", fmt.Sprintf("%s/columns/%d/type", ptr, j),
				"a kafka column is a scalar; %q declares %s, which is not read from a topic yet", c.Name, c.Type)
		}
	}
	return nil
}

// CDCTable is what the source reads: the topic of a kafka source, otherwise
// the table (schema.table, database.table or database.collection).
func (s Source) CDCTable() string {
	if s.Driver == "kafka" {
		return s.Topic
	}
	return s.Table
}
