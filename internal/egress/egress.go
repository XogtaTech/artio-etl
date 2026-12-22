// Package egress decides where revealed values may go.
//
// A column revealed under contract 1.12 is clear from the read on. Artio
// keeps clear values on premises: a target may receive a revealed column only
// when the environment states the destination is on premises. This is the
// rule artio-run applies to a reverse contract (artio-ingest,
// artio-run/internal/reverse/egress.go), applied here to every target of a
// document artio-etl runs, so a document run directly is held to it too.
//
// Who may say a destination is on premises:
//
//   - The environment, in the destination's entry: a connections-file entry
//     ("egress": "permitted") for a delivery, a catalogs-file entry for a lake
//     table. A document cannot: it is written by the pipeline's author, who is
//     the one asking for the values.
//   - A local directory, a delivery on a "file" connection whose base
//     (basePath, or a literal url) is an absolute path on the run host, is
//     permitted unless stated otherwise: the run is already there. Only a
//     local disk is: a base on a network or FUSE filesystem (NFS, SMB/CIFS,
//     9p, an S3 or other FUSE mount), or one whose filesystem is not
//     recognised as a local disk, reached through a symlink or not, is
//     protected. The base is inspected here, and the directory each file is
//     written in again at delivery (internal/deliver), up to the rename that
//     makes the file visible. A base that does not exist yet is judged by
//     its nearest existing parent's filesystem, where it would be created; a
//     path that cannot be a directory, or whose filesystem cannot be read, is
//     protected.
//   - Anything else is protected until its entry says permitted: a database,
//     an SFTP host, a Kafka cluster, an object store (a cloud scheme such as
//     s3:// or abfss:// is never taken for a local directory, and nor is a
//     network share, \\server\share, //server/share or \\?\UNC\..., on any
//     OS), and a lake table, whether in a catalog or landed under
//     --warehouse. A landed table has no entry, so it never receives a
//     revealed column; a file delivery to a local directory is how clear
//     values reach a file.
//   - protected stated anywhere wins: the run's --egress (or $ARTIO_EGRESS)
//     can only tighten, and an entry saying protected overrides the local
//     directory default.
//
// A protected destination is refused, too, when a revealed column decides
// which rows it receives, how many or in what order, though it receives no
// revealed column (decides.go).
//
// The check runs in validate and in run before the vault is asked for
// anything and before a source is opened. It names every revealed column the
// refused destination would receive, and every position a revealed column
// decides its rows from; no value has been read to appear in it.
package egress

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/localfs"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// Env is the run's egress when --egress is not given. In reverse it can only
// tighten. artio-run reads the same variable.
const Env = "ARTIO_EGRESS"

// The two policies.
const (
	Permitted = "permitted"
	Protected = "protected"
)

// Error codes.
const (
	// CodeRefused is a revealed column bound for a protected destination.
	CodeRefused = "EGRESS_REFUSED"
	// CodeInvalid is an egress setting that is neither protected nor
	// permitted.
	CodeInvalid = "EGRESS_INVALID"
)

// Error is a refusal, with the document pointer of the destination.
type Error struct {
	Code    string
	Pointer string
	Message string
}

func (e *Error) Error() string { return e.Message }

// cloudSchemes are never a local directory. Anything else holding :// is
// not one either.
var cloudSchemes = []string{"s3://", "s3a://", "gs://", "abfs://", "abfss://", "wasb://", "wasbs://", "oss://", "https://", "http://"}

// Decision is the policy one destination is held to and why.
type Decision struct {
	// Pointer is the target (or dead letter) in the document.
	Pointer string `json:"pointer"`
	// Destination describes where the rows go.
	Destination string `json:"destination"`
	Policy      string `json:"policy"`
	Source      string `json:"source"`
	// Columns are the revealed columns the destination would receive.
	Columns []Column `json:"columns"`
	// DecidedBy are the revealed columns that decide which rows it
	// receives, how many or in what order (decides.go).
	DecidedBy []Use `json:"decidedBy,omitempty"`
}

// CheckRunEgress refuses a run egress that is neither protected nor
// permitted (nor empty).
func CheckRunEgress(runEgress string) error {
	switch strings.TrimSpace(runEgress) {
	case "", Protected, Permitted:
		return nil
	}
	return &Error{Code: CodeInvalid, Message: fmt.Sprintf("--egress %q (protected|permitted)", runEgress)}
}

// ForConnection resolves a delivery's policy from its connections-file entry.
// conns may be nil (no connections file), which no entry can then permit.
func ForConnection(conns *contract.Connections, d *contract.Deliver, runEgress string) (policy, source string, err error) {
	if err := CheckRunEgress(runEgress); err != nil {
		return "", "", err
	}
	var conn contract.Connection
	found := false
	if conns != nil {
		conn, found = conns.Connections[d.Connection]
	}
	if found {
		switch conn.Egress {
		case "", Protected, Permitted:
		default:
			return "", "", &Error{Code: CodeInvalid, Message: fmt.Sprintf("connections entry %q: egress %q (protected|permitted)", d.Connection, conn.Egress)}
		}
	}
	switch {
	case strings.TrimSpace(runEgress) == Protected:
		return Protected, "the run's --egress", nil
	case !found:
		return Protected, fmt.Sprintf("the default, as connection %q is not in the connections file", d.Connection), nil
	case conn.Egress == Protected:
		return Protected, fmt.Sprintf("connections entry %q", d.Connection), nil
	case conn.Egress == Permitted:
		return Permitted, fmt.Sprintf("connections entry %q", d.Connection), nil
	}
	if conn.Driver == "file" {
		base := conn.BasePath
		if base == "" {
			base = strings.TrimPrefix(conn.LiteralURL(), "file://")
		}
		if LocalDir(base) {
			return localDefault(base)
		}
		return Protected, fmt.Sprintf("the default, as %q is not a local directory", base), nil
	}
	return Protected, fmt.Sprintf("the default, as connections entry %q does not state it is on premises", d.Connection), nil
}

// ForCatalog resolves a lake table's policy from its catalogs-file entry.
// A catalog is protected unless its entry says permitted: a warehouse on a
// local path is not taken for on premises, because the lake is where
// protected values live.
func ForCatalog(cats sources.Catalogs, name, runEgress string) (policy, source string, err error) {
	if err := CheckRunEgress(runEgress); err != nil {
		return "", "", err
	}
	def, found := cats[name]
	if found {
		switch def.Egress {
		case "", Protected, Permitted:
		default:
			return "", "", &Error{Code: CodeInvalid, Message: fmt.Sprintf("catalogs entry %q: egress %q (protected|permitted)", name, def.Egress)}
		}
	}
	switch {
	case strings.TrimSpace(runEgress) == Protected:
		return Protected, "the run's --egress", nil
	case strings.TrimSpace(name) == "":
		return Protected, "the default, as the table names no catalog", nil
	case !found:
		return Protected, fmt.Sprintf("the default, as catalog %q is not in the catalogs file", name), nil
	case def.Egress == Protected:
		return Protected, fmt.Sprintf("catalogs entry %q", name), nil
	case def.Egress == Permitted:
		return Permitted, fmt.Sprintf("catalogs entry %q", name), nil
	}
	return Protected, fmt.Sprintf("the default, as catalogs entry %q does not state it is on premises", name), nil
}

// forWarehouse is a table landed under --warehouse. No entry describes the
// warehouse, so nothing can state it is on premises.
func forWarehouse(runEgress string) (policy, source string, err error) {
	if err := CheckRunEgress(runEgress); err != nil {
		return "", "", err
	}
	if strings.TrimSpace(runEgress) == Protected {
		return Protected, "the run's --egress", nil
	}
	return Protected, "the default, as a landed table is written to the lake under --warehouse, which no entry states is on premises", nil
}

// localDefault is the default for a file delivery to a local path. Delivery
// checks the filesystem of the directory it writes in; egress checks the
// same thing before the run: the base's filesystem, or, for a base that does
// not exist yet (delivery opens it as it is and refuses it until it does),
// the filesystem of its nearest existing parent, which is where it would be
// created. A base under a network mount is then protected whether or not it
// exists, and the reason says when it does not. A path that cannot be a
// directory (it, or a parent, is a file), or whose filesystem cannot be read,
// is protected, never permitted for want of an answer.
func localDefault(base string) (policy, source string, err error) {
	dir, missing, unreadable := filepath.Clean(base), false, false
	for {
		info, serr := os.Stat(dir)
		if serr == nil {
			if !info.IsDir() {
				return Protected, fmt.Sprintf("the default, as %q is not a directory, so %q cannot be one (a delivery to it is refused)", dir, base), nil
			}
			break
		}
		// Not found, or not reachable (a parent that is a file, a parent
		// that cannot be searched): the nearest existing parent says which.
		unreadable = unreadable || !errors.Is(serr, fs.ErrNotExist)
		parent := filepath.Dir(dir)
		if parent == dir {
			unreadable = true
			break
		}
		dir, missing = parent, true
	}
	if unreadable {
		return Protected, fmt.Sprintf("the default, as the filesystem of %q could not be read", base), nil
	}
	got, ferr := fsOfPath(dir)
	if ferr != nil {
		return Protected, fmt.Sprintf("the default, as the filesystem of %q could not be read", base), nil
	}
	notYet := ""
	if missing {
		notYet = fmt.Sprintf("; %q does not exist yet, and a delivery needs it to: this is the filesystem of %q, where it would be", base, dir)
	}
	if !got.Local {
		return Protected, fmt.Sprintf("the default, as %q is on %s, not a local disk of the run host%s", base, got.Name, notYet), nil
	}
	return Permitted, "the default, as the destination is a directory on the run host" + notYet, nil
}

// fsOfPath is the filesystem a directory is on; a test replaces it.
var fsOfPath = localfs.OfPath

// LocalDir reports whether p is an absolute path on the run host, not a URL
// and not a network share. A path that starts with two separators, either
// way round (\\server\share, //server/share, \\?\UNC\server\share,
// \\.\UNC\...), names another host or a device namespace on Windows and is
// implementation-defined on POSIX; it is never a local directory, on any OS.
func LocalDir(p string) bool {
	if p == "" {
		return false
	}
	if len(p) >= 2 && isSeparator(p[0]) && isSeparator(p[1]) {
		return false
	}
	for _, s := range cloudSchemes {
		if strings.HasPrefix(strings.ToLower(p), s) {
			return false
		}
	}
	if strings.Contains(p, "://") {
		return false
	}
	return filepath.IsAbs(p)
}

func isSeparator(c byte) bool { return c == '/' || c == '\\' }

// Decide lists every destination of the document that would receive a
// revealed column, or whose rows a revealed column decides, with its policy.
// A document that reveals nothing has none.
func Decide(doc *contract.Document, conns *contract.Connections, cats sources.Catalogs, runEgress string) ([]Decision, error) {
	if !doc.HasReveal() {
		return nil, nil
	}
	if err := CheckRunEgress(runEgress); err != nil {
		return nil, err
	}
	revealed := Revealed(doc)
	decided := Decided(doc)
	var out []Decision
	add := func(ptr, dest string, cols []Column, uses []Use, decide func() (string, string, error)) error {
		if len(cols) == 0 && len(uses) == 0 {
			return nil
		}
		policy, source, err := decide()
		if err != nil {
			if e, ok := err.(*Error); ok && e.Pointer == "" {
				e.Pointer = ptr
			}
			return err
		}
		out = append(out, Decision{Pointer: ptr, Destination: dest, Policy: policy, Source: source, Columns: cols, DecidedBy: uses})
		return nil
	}
	deadLetter := func(ptr string, dl contractDeadLetter, cols []Column, uses []Use) error {
		if dl.Format == "iceberg" || dl.Catalog != "" {
			return add(ptr, fmt.Sprintf("dead letter table %s in catalog %s", dl.Table, dl.Catalog), cols, uses,
				func() (string, string, error) { return ForCatalog(cats, dl.Catalog, runEgress) })
		}
		return add(ptr, fmt.Sprintf("dead letter table %s under --warehouse", dl.Table), cols, uses,
			func() (string, string, error) { return forWarehouse(runEgress) })
	}
	for i, t := range doc.Pipeline.Targets {
		ptr := fmt.Sprintf("/pipeline/targets/%d", i)
		cols := revealed[t.Block].list()
		uses := targetUses(decided, revealed, t, ptr)
		switch {
		case t.Deliver != nil:
			d := t.Deliver
			if err := add(ptr, describeDelivery(d), cols, uses,
				func() (string, string, error) { return ForConnection(conns, d, runEgress) }); err != nil {
				return out, err
			}
		case t.Catalog != "" || t.Format == "iceberg":
			if err := add(ptr, fmt.Sprintf("iceberg table %s in catalog %s", t.Table, t.Catalog), cols, uses,
				func() (string, string, error) { return ForCatalog(cats, t.Catalog, runEgress) }); err != nil {
				return out, err
			}
		default:
			if err := add(ptr, fmt.Sprintf("landed table %s under --warehouse", t.Table), cols, uses,
				func() (string, string, error) { return forWarehouse(runEgress) }); err != nil {
				return out, err
			}
		}
		if t.Quality != nil {
			dl := contractDeadLetter{Format: t.Quality.DeadLetter.Format, Catalog: t.Quality.DeadLetter.Catalog, Table: t.Quality.DeadLetter.Table}
			if err := deadLetter(ptr+"/quality/deadLetter", dl, cols, uses); err != nil {
				return out, err
			}
		}
	}
	for i, b := range doc.Pipeline.Blocks {
		if b.Quality == nil {
			continue
		}
		dl := contractDeadLetter{Format: b.Quality.DeadLetter.Format, Catalog: b.Quality.DeadLetter.Catalog, Table: b.Quality.DeadLetter.Table}
		if err := deadLetter(fmt.Sprintf("/pipeline/blocks/%d/quality/deadLetter", i), dl, revealed[b.Name].list(), decided[b.Name]); err != nil {
			return out, err
		}
	}
	return out, nil
}

type contractDeadLetter struct{ Format, Catalog, Table string }

// Check refuses a document that would send a revealed column to a protected
// destination, naming the destination, why it is protected and every
// revealed column it would receive. It runs before any source is opened and
// before the vault is asked for anything.
func Check(doc *contract.Document, conns *contract.Connections, cats sources.Catalogs, runEgress string) error {
	decisions, err := Decide(doc, conns, cats, runEgress)
	if err != nil {
		return err
	}
	for _, d := range decisions {
		if d.Policy == Permitted {
			continue
		}
		return &Error{Code: CodeRefused, Pointer: d.Pointer, Message: Refusal(d)}
	}
	return nil
}

// Refusal is the message for a protected destination, in artio-run's words,
// naming every revealed column it would receive and every one that would
// decide which rows it receives.
func Refusal(d Decision) string {
	names := make([]string, len(d.Columns))
	for i, c := range d.Columns {
		names[i] = c.String()
	}
	uses := make([]string, len(d.DecidedBy))
	for i, u := range d.DecidedBy {
		uses[i] = u.String()
	}
	msg := fmt.Sprintf("egress in reverse: %s is protected (from %s); clear values go only to a destination on premises", d.Destination, d.Source)
	if len(names) > 0 {
		msg += ", and this one would receive " + strings.Join(names, ", ")
	}
	if len(uses) > 0 {
		msg += "; a revealed column decides which rows it receives, how many or in what order, which tells it the clear value: " +
			strings.Join(uses, ", ")
	}
	return msg
}

func describeDelivery(d *contract.Deliver) string {
	switch d.Kind {
	case contract.DeliverDatabase:
		return fmt.Sprintf("database table %s on connection %s", d.Table, d.Connection)
	case contract.DeliverFile:
		return fmt.Sprintf("file %s on connection %s", d.Path, d.Connection)
	case contract.DeliverKafka:
		return fmt.Sprintf("kafka topic %s on connection %s", d.Topic, d.Connection)
	}
	return d.Connection
}
