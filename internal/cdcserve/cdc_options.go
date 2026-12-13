package cdcserve

import (
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/cdc/changetable"
	"github.com/xogtatech/artio-etl/internal/cdc/oracle"
	"github.com/xogtatech/artio-etl/internal/contract"
)

// CDCSourceOptions fills a driver's cdc.Options from the source's typed contract
// fields. The contract has validated which driver may carry which field, so
// this copies what is set and nothing else; a driver reads the keys it knows.
// It is the only place the contract's field names meet cdc.Options.
func CDCSourceOptions(s contract.Source) cdc.Options {
	o := cdc.Options{}
	set := func(k, v string) {
		if strings.TrimSpace(v) != "" {
			o[k] = v
		}
	}
	if s.ServerID != 0 {
		set(cdc.OptServerID, fmt.Sprint(s.ServerID))
	}
	set(cdc.OptCaptureInstance, s.CaptureInstance)
	set(cdc.OptPollInterval, s.PollInterval)
	set(cdc.OptFullDocument, s.FullDocument)
	set(cdc.OptTopic, s.Topic)
	set(cdc.OptFormat, s.Format)
	set(cdc.OptOnBadRecord, s.OnBadRecord)
	set(cdc.OptOnNewColumn, s.OnNewColumn)
	set(cdc.OptConsumerGroup, s.ConsumerGroup)
	if s.Driver == oracle.DriverName {
		set(oracle.OptPDB, s.PDB)
		set(oracle.OptHeartbeat, s.HeartbeatInterval)
	}
	if s.Driver == changetable.DriverName {
		set(changetable.OptChangeTable, s.ChangeTable)
		set(changetable.OptLayout, s.Layout)
		set(changetable.OptOpColumn, s.OpColumn)
		set(changetable.OptSeqColumn, s.SeqColumn)
		set(changetable.OptTxColumn, s.TxColumn)
		set(changetable.OptOrderColumn, s.OrderColumn)
		set(changetable.OptTsColumn, s.TsColumn)
		set(changetable.OptBeforePrefix, s.BeforePrefix)
		set(changetable.OptBaseTable, s.BaseTable)
		if s.BeforeRow {
			set(changetable.OptBeforeRow, "true")
		}
		if ops := s.Ops; ops != nil {
			set(changetable.OptOpsInsert, changetable.EncodeCodes(ops.Insert))
			set(changetable.OptOpsUpdate, changetable.EncodeCodes(ops.Update))
			set(changetable.OptOpsDelete, changetable.EncodeCodes(ops.Delete))
			set(changetable.OptOpsBefore, changetable.EncodeCodes(ops.UpdateBefore))
		}
	}
	if a := s.StartAt; a != nil {
		set(cdc.OptStartLSN, a.LSN)
		set(cdc.OptStartGTID, a.GTID)
		set(cdc.OptStartBinlog, a.Binlog)
		set(cdc.OptStartPosition, a.Position)
		set(cdc.OptStartTimestamp, a.Timestamp)
	}
	return o
}

// CDCConfig is the cdc.Config a block's connector opens with, minus what the
// run adds (batching, logging, the declared columns).
func CDCConfig(blockName string, s contract.Source, c contract.Connection) cdc.Config {
	return cdc.Config{
		Block: blockName, Connection: c, Table: s.CDCTable(),
		Publication: s.Publication, Slot: s.Slot, Options: CDCSourceOptions(s),
	}
}

// needsTypedColumns are the drivers whose source cannot be introspected, so a
// column the block projects must say its type: nothing else tells the
// connector what to read it as.
var needsTypedColumns = map[string]bool{"mongodb": true, "kafka": true}

// checkCDCColumns refuses, before anything is opened, a column of a block on
// a driver that cannot introspect its source and that declares no type.
func checkCDCColumns(b contract.Block) error {
	if !needsTypedColumns[b.Source.Driver] {
		return nil
	}
	for _, c := range b.Columns {
		if strings.HasPrefix(c.Name, "_cdc_") || c.Type != "" {
			continue
		}
		return cdc.Errorf(cdc.ErrColumnTypeRequired,
			"block %q: column %q has no type. A %s source has no schema to read it from, so every column the block projects declares one, e.g. {\"name\": %q, \"type\": \"string\"}",
			b.Name, c.Name, b.Source.Driver, c.Name)
	}
	return nil
}
