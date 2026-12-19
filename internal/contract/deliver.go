package contract

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Deliver sends a block's rows to a destination outside the lake (contract
// 1.13): a database table, a file, or a Kafka topic, named by a connection in
// the connections file. It is the last step of a reverse pipeline (ADR 0004
// in artio-ingest, "the reverse path"): read protected lake data, reveal it
// under a grant, deliver the clear values on-premises.
//
// A delivery is staged and committed: nothing is visible under the
// destination's final table, file name or topic until every target and
// quality gate of the run has succeeded, and a failed run leaves nothing
// there. The document names the connection, never a host or credential;
// whether a connection may receive clear values is the environment's
// statement (the connection's egress field), not the document's.
type Deliver struct {
	// Connection names an entry in the connections file.
	Connection string `json:"connection"`
	// Kind is database, file or kafka.
	Kind string `json:"kind"`
	// Table is a database delivery's table, [schema.]table. It must exist.
	Table string `json:"table,omitempty"`
	// Mode is append or replace for a database, create or replace for a
	// file, and append (or absent) for kafka.
	Mode string `json:"mode,omitempty"`
	// Path is a file delivery's path, relative to the connection's base. It
	// may carry ${param} placeholders.
	Path string `json:"path,omitempty"`
	// Format is a file delivery's format: csv, fixed-width or parquet.
	Format string `json:"format,omitempty"`
	// Widths are a fixed-width file's column widths in bytes, one for every
	// column of the block.
	Widths map[string]int `json:"widths,omitempty"`
	// Topic is a kafka delivery's topic.
	Topic string `json:"topic,omitempty"`
	// Key is the column whose value keys each kafka message; empty sends
	// messages without a key.
	Key string `json:"key,omitempty"`
}

// The delivery kinds.
const (
	DeliverDatabase = "database"
	DeliverFile     = "file"
	DeliverKafka    = "kafka"
)

// The file formats a delivery writes.
const (
	DeliverCSV        = "csv"
	DeliverFixedWidth = "fixed-width"
	DeliverParquet    = "parquet"
)

// MaxFixedWidth bounds one fixed-width column.
const MaxFixedWidth = 1 << 16

var (
	// A table is one to three plain identifiers: the database folds them as
	// it folds any unquoted name, so the document names the table the way
	// the team that owns it does.
	deliverTable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$#]*(\.[A-Za-z_][A-Za-z0-9_$#]*){0,2}$`)
	// Kafka's own rule for a topic name.
	deliverTopic = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)
)

// IsDelivery reports whether the target delivers rather than writes a table.
func (t Target) IsDelivery() bool { return t.Deliver != nil }

// Label names the target in a result: its table, or for a delivery the
// connection and destination.
func (t Target) Label() string {
	if t.Deliver == nil {
		return t.Table
	}
	return "deliver:" + t.Deliver.Connection + "/" + t.Deliver.Destination()
}

// Destination is the table, path or topic a delivery writes.
func (d *Deliver) Destination() string {
	switch d.Kind {
	case DeliverDatabase:
		return d.Table
	case DeliverFile:
		return d.Path
	case DeliverKafka:
		return d.Topic
	}
	return ""
}

// CheckDeliveryPath refuses a file delivery path that could leave the
// connection's base: absolute, or with a .. element. It is checked on the
// document as written and again once ${param} placeholders are expanded,
// since a parameter's value could carry either.
func CheckDeliveryPath(p string) error {
	switch {
	case strings.TrimSpace(p) == "":
		return fmt.Errorf("a file delivery needs a path")
	case strings.ContainsRune(p, 0):
		return fmt.Errorf("the path holds a NUL byte")
	case strings.Contains(p, `\`):
		return fmt.Errorf("the path holds a backslash; separate directories with /")
	case strings.HasPrefix(p, "/") || (len(p) > 1 && p[1] == ':'):
		return fmt.Errorf("the path is absolute; it is relative to the connection's base")
	case strings.HasSuffix(p, "/"):
		return fmt.Errorf("the path names a directory; it names a file")
	}
	for _, seg := range strings.Split(p, "/") {
		switch seg {
		case "..":
			return fmt.Errorf("the path has a .. element; it may not leave the connection's base")
		case "", ".":
			return fmt.Errorf("the path has an empty or . element")
		}
	}
	return nil
}

func (t Target) validateDeliver(ptr, version string) error {
	d := t.Deliver
	dptr := ptr + "/deliver"
	if versionBefore(version, "1.13") {
		return errAt("UNDECLARED_FEATURE", dptr,
			"a delivery target needs version 1.13; this document declares %s", version)
	}
	// A delivery carries deliver alone. A dead letter would land clear values
	// in the lake, and a table-form field beside deliver is a document that
	// says two things.
	switch {
	case t.Format != "" || t.Catalog != "" || t.Table != "" || t.Path != "":
		return errAt("DELIVER_INVALID", ptr,
			"a delivery target has no format, catalog, table or path of its own; they belong inside deliver")
	case t.Load.Mode != "" || t.Load.Strategy != "" || t.Load.OverwriteFilter != "" || len(t.Load.Keys) > 0:
		return errAt("DELIVER_INVALID", ptr+"/load", "a delivery target has no load; its mode is deliver.mode")
	case t.Quality != nil:
		return errAt("DELIVER_INVALID", ptr+"/quality",
			"a delivery target has no quality gate: its dead letter would land clear values in the lake; gate the block instead")
	case len(t.Guarantees) > 0:
		return errAt("DELIVER_INVALID", ptr+"/guarantees", "guarantees describe a lake table, not a delivery")
	case t.Maintenance != nil:
		return errAt("DELIVER_INVALID", ptr+"/maintenance", "maintenance belongs to a cdc table, not a delivery")
	}
	if strings.TrimSpace(d.Connection) == "" || strings.Contains(d.Connection, "://") {
		return errAt("DELIVER_INVALID", dptr+"/connection",
			"a delivery names its connection from the connections file, never a URL")
	}
	unexpected := func(field string, set bool) error {
		if set {
			return errAt("DELIVER_INVALID", dptr+"/"+field, "a %s delivery has no %s", d.Kind, field)
		}
		return nil
	}
	switch d.Kind {
	case DeliverDatabase:
		for _, e := range []error{
			unexpected("path", d.Path != ""), unexpected("format", d.Format != ""),
			unexpected("widths", d.Widths != nil), unexpected("topic", d.Topic != ""), unexpected("key", d.Key != ""),
		} {
			if e != nil {
				return e
			}
		}
		if !deliverTable.MatchString(d.Table) {
			return errAt("DELIVER_INVALID", dptr+"/table",
				"a database delivery names an existing table as [catalog.][schema.]table in plain identifiers")
		}
		if d.Mode != "append" && d.Mode != "replace" {
			return errAt("DELIVER_INVALID", dptr+"/mode",
				"a database delivery's mode is append or replace (replace deletes the table's rows in the same transaction)")
		}
	case DeliverFile:
		for _, e := range []error{
			unexpected("table", d.Table != ""), unexpected("topic", d.Topic != ""), unexpected("key", d.Key != ""),
		} {
			if e != nil {
				return e
			}
		}
		if err := CheckDeliveryPath(d.Path); err != nil {
			return errAt("DELIVER_INVALID", dptr+"/path", "%v", err)
		}
		switch d.Format {
		case DeliverCSV, DeliverParquet:
			if d.Widths != nil {
				return errAt("DELIVER_INVALID", dptr+"/widths", "widths belong to a fixed-width file")
			}
		case DeliverFixedWidth:
			if len(d.Widths) == 0 {
				return errAt("DELIVER_INVALID", dptr+"/widths",
					"a fixed-width file declares the width of every column of its block")
			}
			names := make([]string, 0, len(d.Widths))
			for n := range d.Widths {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				if w := d.Widths[n]; w < 1 || w > MaxFixedWidth {
					return errAt("DELIVER_INVALID", dptr+"/widths/"+n,
						"a width is between 1 and %d bytes, not %d", MaxFixedWidth, w)
				}
			}
		default:
			return errAt("DELIVER_INVALID", dptr+"/format",
				"a file delivery's format is csv, fixed-width or parquet, not %q", d.Format)
		}
		if d.Mode != "create" && d.Mode != "replace" {
			return errAt("DELIVER_INVALID", dptr+"/mode",
				"a file delivery's mode is create (refused if the file exists) or replace")
		}
	case DeliverKafka:
		for _, e := range []error{
			unexpected("table", d.Table != ""), unexpected("path", d.Path != ""),
			unexpected("format", d.Format != ""), unexpected("widths", d.Widths != nil),
		} {
			if e != nil {
				return e
			}
		}
		if !deliverTopic.MatchString(d.Topic) {
			return errAt("DELIVER_INVALID", dptr+"/topic", "a kafka delivery names its topic ([A-Za-z0-9._-], at most 249)")
		}
		if d.Mode != "" && d.Mode != "append" {
			return errAt("DELIVER_INVALID", dptr+"/mode", "a kafka delivery appends; its mode is append or absent")
		}
	default:
		return errAt("DELIVER_INVALID", dptr+"/kind", "a delivery's kind is database, file or kafka, not %q", d.Kind)
	}
	return nil
}

// validateDeliveryDestinations refuses two deliveries to one destination. Each
// delivery is its own transaction, and two on one table, file or topic would
// race at commit (and two kafka deliveries to one topic would share, and
// fence, one transactional id).
func validateDeliveryDestinations(targets []Target) error {
	seen := map[string]int{}
	for i, t := range targets {
		if t.Deliver == nil {
			continue
		}
		key := t.Deliver.Kind + "\x00" + t.Deliver.Destination()
		if t.Deliver.Kind != DeliverKafka {
			key = t.Deliver.Connection + "\x00" + key
		}
		if j, dup := seen[key]; dup {
			return errAt("DELIVER_INVALID", fmt.Sprintf("/pipeline/targets/%d/deliver", i),
				"target %d already delivers to %s; one destination takes one delivery per run", j, t.Deliver.Destination())
		}
		seen[key] = i
	}
	return nil
}
