package deliver

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// fileStore is where a file delivery lands: a local directory or an SFTP
// server. Paths are slash-separated and already joined to the base.
type fileStore interface {
	exists(p string) (bool, error)
	mkdirAll(dir string) error
	// createExclusive opens a new file for writing, refusing one that
	// exists. Closing the writer makes its bytes durable first.
	createExclusive(p string, perm os.FileMode) (io.WriteCloser, error)
	// renameReplace puts from at to, replacing what is there, atomically.
	renameReplace(from, to string) error
	// renameNoClobber puts from at to, failing with fs.ErrExist when to
	// exists. It never replaces a file.
	renameNoClobber(from, to string) error
	remove(p string) error
	close() error
	describe() string
}

// PartialName is the staging name of a delivered file: a hidden sibling of
// the final name, named after it and the run, so one left by a process that
// died is recognisable and never mistaken for the delivery.
func PartialName(final, runID string) string {
	dir, base := path.Split(final)
	return dir + "." + base + ".artio-partial-" + runID
}

// defaultFileMode is a delivered file's permission: clear values, readable
// by their owner. A connection's file_mode property widens it.
const defaultFileMode os.FileMode = 0o600

func fileMode(conn contract.Connection) (os.FileMode, error) {
	v := strings.TrimSpace(conn.Properties["file_mode"])
	if v == "" {
		return defaultFileMode, nil
	}
	n, err := strconv.ParseUint(v, 8, 32)
	if err != nil || n > 0o777 {
		return 0, refused("file_mode %q is not an octal permission such as 0640", v)
	}
	return os.FileMode(n), nil
}

type fileSink struct {
	store   fileStore
	d       *contract.Deliver
	final   string
	partial string
	perm    os.FileMode

	file    io.WriteCloser
	count   *countingWriter
	enc     encoder
	created bool // the partial exists

	// reopen connects to the store again, to reconcile a commit whose
	// answer was lost on a connection that may be gone.
	reopen func(context.Context) (fileStore, error)
}

func openFile(ctx context.Context, conn contract.Connection, d *contract.Deliver, run Run) (*fileSink, error) {
	if err := contract.CheckDeliveryPath(d.Path); err != nil {
		return nil, refused("%v", err)
	}
	perm, err := fileMode(conn)
	if err != nil {
		return nil, err
	}
	var store fileStore
	var reopen func(context.Context) (fileStore, error)
	switch strings.ToLower(strings.TrimSpace(conn.Driver)) {
	case "file":
		var l *localStore
		l, err = openLocal(conn)
		store = l
		reopen = func(context.Context) (fileStore, error) { return &localStore{base: l.base}, nil }
	case "sftp":
		store, err = openSFTP(ctx, conn)
		reopen = func(ctx context.Context) (fileStore, error) { return openSFTP(ctx, conn) }
	default:
		return nil, refused("a file delivery's connection has driver file or sftp, not %q", conn.Driver)
	}
	if err != nil {
		return nil, err
	}
	s := &fileSink{store: store, d: d, perm: perm, reopen: reopen}
	s.final = joinBase(store, d.Path)
	s.partial = PartialName(s.final, run.RunID)
	if d.Mode == "create" {
		exists, err := store.exists(s.final)
		if err != nil {
			store.close()
			return nil, failed("checking the destination failed: %v", err)
		}
		if exists {
			store.close()
			return nil, refused("%s exists and the mode is create; nothing was written", d.Path)
		}
	}
	return s, nil
}

func joinBase(store fileStore, rel string) string {
	if l, ok := store.(*localStore); ok {
		return filepath.ToSlash(filepath.Join(l.base, filepath.FromSlash(rel)))
	}
	return path.Join(store.(*sftpStore).base, rel)
}

func (s *fileSink) prepare(_ context.Context, fields []frame.Field) error {
	if dir := path.Dir(s.final); dir != "" {
		if err := s.store.mkdirAll(dir); err != nil {
			return failed("creating the destination directory failed: %v", err)
		}
	}
	// Built before the file is created, so a block that does not fit the
	// format is refused without leaving anything behind.
	if s.d.Format == contract.DeliverFixedWidth {
		if _, err := newFixed(io.Discard, fields, s.d.Widths); err != nil {
			return err
		}
	}
	f, err := s.store.createExclusive(s.partial, s.perm)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return failed("the staging file %s already exists", path.Base(s.partial))
		}
		return failed("creating the staging file failed: %v", err)
	}
	s.file, s.created = f, true
	s.count = &countingWriter{w: f}
	switch s.d.Format {
	case contract.DeliverCSV:
		s.enc, err = newCSV(s.count, fields)
	case contract.DeliverFixedWidth:
		s.enc, err = newFixed(s.count, fields, s.d.Widths)
	case contract.DeliverParquet:
		var w *targets.Writer
		w, err = targets.OpenParquetTo(fields, s.partial, nopCloser{s.count})
		if err == nil {
			s.enc = &parquetEncoder{w: w}
		}
	default:
		err = refused("%q is not a delivery format", s.d.Format)
	}
	return err
}

// nopCloser lets the Parquet writer close what it was given without closing
// the file: the file's close (and its sync) is the sink's to do, after the
// footer.
type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }

func (s *fileSink) write(_ context.Context, f *frame.Frame) error { return s.enc.write(f) }

func (s *fileSink) finish(context.Context) error {
	if err := s.enc.close(); err != nil {
		return err
	}
	s.enc = nil
	f := s.file
	s.file = nil
	if err := f.Close(); err != nil {
		return failed("syncing the staging file failed: %v", err)
	}
	return nil
}

func (s *fileSink) commit(context.Context) error {
	var err error
	if s.d.Mode == "create" {
		err = s.store.renameNoClobber(s.partial, s.final)
		if errors.Is(err, fs.ErrExist) {
			return refused("%s appeared while the run was writing it and the mode is create; it was left as it was", s.d.Path)
		}
	} else {
		err = s.store.renameReplace(s.partial, s.final)
	}
	if err != nil {
		// The rename may have happened although its answer did not arrive
		// (an SFTP connection that dropped); reconcile settles it.
		return commitUncertain(failed("moving the staged file to its name failed: %v", err))
	}
	s.created = false
	return nil
}

// reconcile settles a rename whose answer was lost, on a fresh connection.
// The staging name is the run's own and only the commit's rename consumes
// it, so removing it decides the outcome: removed, the rename did not
// happen and now cannot; already gone with the final name present, it did.
// Anything else is unknown.
func (s *fileSink) reconcile(ctx context.Context) outcome {
	store, err := s.reopen(ctx)
	if err != nil {
		return outcomeUnknown
	}
	defer store.close()
	if err := store.remove(s.partial); err == nil {
		s.created = false
		return outcomeNotCommitted
	}
	partial, perr := store.exists(s.partial)
	final, ferr := store.exists(s.final)
	if perr == nil && ferr == nil && !partial && final {
		s.created = false
		return outcomeCommitted
	}
	return outcomeUnknown
}

func (s *fileSink) abort(context.Context) {
	if s.enc != nil {
		_ = s.enc.close()
		s.enc = nil
	}
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	if s.created {
		_ = s.store.remove(s.partial)
		s.created = false
	}
	s.close()
}

func (s *fileSink) close() {
	if s.store != nil {
		_ = s.store.close()
		s.store = nil
	}
}

func (s *fileSink) bytes() int64 {
	if s.count == nil {
		return 0
	}
	return s.count.n
}

// --- a local directory -----------------------------------------------------

type localStore struct{ base string }

func openLocal(conn contract.Connection) (*localStore, error) {
	base := strings.TrimSpace(conn.BasePath)
	if base == "" {
		return nil, refused("a file connection names its directory in basePath")
	}
	info, err := os.Stat(base)
	if err != nil || !info.IsDir() {
		return nil, refused("the connection's basePath is not a directory")
	}
	return &localStore{base: base}, nil
}

func (l *localStore) describe() string { return "file" }

func (l *localStore) exists(p string) (bool, error) {
	_, err := os.Lstat(filepath.FromSlash(p))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func (l *localStore) mkdirAll(dir string) error { return os.MkdirAll(filepath.FromSlash(dir), 0o750) }

func (l *localStore) createExclusive(p string, perm os.FileMode) (io.WriteCloser, error) {
	f, err := os.OpenFile(filepath.FromSlash(p), os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return nil, err
	}
	return syncFile{f}, nil
}

// syncFile syncs before it closes: the rename that commits a delivery must
// never publish a name whose bytes are still in the page cache.
type syncFile struct{ *os.File }

func (f syncFile) Close() error {
	serr := f.File.Sync()
	cerr := f.File.Close()
	if serr != nil {
		return serr
	}
	return cerr
}

func (l *localStore) renameReplace(from, to string) error {
	if err := os.Rename(filepath.FromSlash(from), filepath.FromSlash(to)); err != nil {
		return err
	}
	return syncDir(path.Dir(to))
}

// renameNoClobber links the staged file under its final name, which fails
// when the name exists, then removes the staging name. Between the two the
// file has both names; the final one is already complete, so once the link
// is made the delivery is committed, whatever the removal answers (a
// staging name it could not remove is left, as a crash would leave it).
func (l *localStore) renameNoClobber(from, to string) error {
	if err := os.Link(filepath.FromSlash(from), filepath.FromSlash(to)); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fs.ErrExist
		}
		return err
	}
	_ = os.Remove(filepath.FromSlash(from))
	return syncDir(path.Dir(to))
}

func (l *localStore) remove(p string) error { return os.Remove(filepath.FromSlash(p)) }
func (l *localStore) close() error          { return nil }

// syncDir makes a rename in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(filepath.FromSlash(dir))
	if err != nil {
		return err
	}
	defer d.Close()
	// Some filesystems refuse to sync a directory; the rename has happened
	// either way.
	_ = d.Sync()
	return nil
}
