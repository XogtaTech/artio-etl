package cdcserve

import (
	"context"
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
)

func TestSourceOptionsCarryTheTypedFields(t *testing.T) {
	o := CDCSourceOptions(contract.Source{Kind: "cdc", Driver: "mysql", ServerID: 77,
		StartAt: &contract.StartAt{GTID: "g", Binlog: "b"}, OnNewColumn: "ignore"})
	for k, want := range map[string]string{cdc.OptServerID: "77", cdc.OptStartGTID: "g", cdc.OptStartBinlog: "b", cdc.OptOnNewColumn: "ignore"} {
		if o[k] != want {
			t.Errorf("%s = %q, want %q", k, o[k], want)
		}
	}
	if len(o) != 4 {
		t.Errorf("only set fields are carried: %v", o)
	}
	k := CDCSourceOptions(contract.Source{Kind: "cdc", Driver: "kafka", Topic: "t", Format: "json", ConsumerGroup: "g"})
	if k[cdc.OptTopic] != "t" || k[cdc.OptFormat] != "json" || k[cdc.OptConsumerGroup] != "g" {
		t.Errorf("kafka options: %v", k)
	}
	if c := CDCConfig("b", contract.Source{Driver: "kafka", Topic: "t"}, contract.Connection{}); c.Table != "t" {
		t.Errorf("a kafka block's table is its topic, got %q", c.Table)
	}
}

func TestUntypedColumnIsRefusedUpFront(t *testing.T) {
	blk := func(driver string, cols ...contract.Column) contract.Block {
		return contract.Block{Name: "b", Source: contract.Source{Kind: "cdc", Driver: driver}, Columns: cols}
	}
	for _, d := range []string{"mongodb", "kafka"} {
		err := checkCDCColumns(blk(d, contract.Column{Name: "_id", Type: "string"}, contract.Column{Name: "x"}))
		if cdc.CodeOf(err) != cdc.ErrColumnTypeRequired {
			t.Errorf("%s: %v", d, err)
		}
	}
	if err := checkCDCColumns(blk("postgres", contract.Column{Name: "x"})); err != nil {
		t.Errorf("a postgres column is introspected: %v", err)
	}
	if err := checkCDCColumns(blk("mongodb", contract.Column{Name: "_cdc_op"}, contract.Column{Name: "a", Type: "int"})); err != nil {
		t.Errorf("%v", err)
	}
}

func TestServeRefusesAnUntypedMongoColumnBeforeOpeningAnything(t *testing.T) {
	doc := &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{Name: "p",
		Blocks: []contract.Block{{Name: "b", Source: contract.Source{Kind: "cdc", Connection: "m", Driver: "mongodb", Table: "db.c"},
			Columns: []contract.Column{{Name: "_id", Type: "bigint", Keep: true}, {Name: "note", Keep: true}}}},
		Targets: []contract.Target{{Block: "b", Format: "iceberg", Catalog: "lake", Table: "t",
			Load: contract.Load{Mode: "cdc", Keys: []string{"_id"}, OperationColumn: "_cdc_op",
				Operations: &contract.Operations{Delete: []string{"D"}}}}}}}
	err := Serve(context.Background(), doc, CDCOptions{})
	if cdc.CodeOf(err) != cdc.ErrColumnTypeRequired {
		t.Fatalf("Serve = %v", err)
	}
}

// Every driver's offset names the unit its Distance counts, which is what the
// metrics print as lagUnit.
func TestEveryOffsetNamesItsLagUnit(t *testing.T) {
	for text, want := range map[string]string{
		"postgres:0/16B3748":                             cdc.LagBytes,
		"mysql:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5": cdc.LagTransactions,
		"mysql:file:mysql-bin.000003:157":                cdc.LagBytes,
		"mongodb:1793754841.54/":                         cdc.LagSeconds,
		`kafka:[{"partition":0,"last":5}]`:               cdc.LagRecords,
		"sqlserver:00000022000000a80003":                 cdc.LagPositions,
	} {
		o, err := cdc.ParseOffset(text)
		if err != nil {
			t.Errorf("%s: %v", text, err)
			continue
		}
		if got := cdc.UnitOf(o); got != want {
			t.Errorf("%s: unit %q, want %q", text, got, want)
		}
	}
}
