package deliver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/localfs"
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
	// open reads a regular file; it refuses anything else.
	open(p string) (io.ReadCloser, error)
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

	file  io.WriteCloser
	count *countingWriter
	hash  hash.Hash
	// sum is the SHA-256 of the staged file, once it is written: the
	// delivery's commit record, which reconcile checks the destination by.
	sum     string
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
		l, err = openLocal(conn, run)
		store = l
		if l != nil {
			reopen = func(context.Context) (fileStore, error) { return openLocalAt(l.base, l.requireLocal) }
		}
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
	if c, ok := store.(interface{ checkPath(string) error }); ok {
		if err := c.checkPath(s.final); err != nil {
			store.close()
			return nil, err
		}
	}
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

// joinBase is a delivery's path at the store: beneath the base, as a path
// relative to it, for a local directory, which opens it beneath the base.
func joinBase(store fileStore, rel string) string {
	if _, ok := store.(*localStore); ok {
		return path.Clean(rel)
	}
	return path.Join(store.(*sftpStore).base, rel)
}

func (s *fileSink) prepare(_ context.Context, fields []frame.Field) error {
	if c, ok := s.store.(interface{ checkPath(string) error }); ok {
		if err := c.checkPath(s.final); err != nil {
			return err
		}
	}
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
	s.hash = sha256.New()
	s.count = &countingWriter{w: io.MultiWriter(f, s.hash)}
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
	s.sum = hex.EncodeToString(s.hash.Sum(nil))
	return nil
}

// checksum is the SHA-256 of the delivered file, hex.
func (s *fileSink) checksum() string { return s.sum }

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
	var de *Error
	if errors.As(err, &de) && de.Code == CodeRefused {
		// Refused before the rename was attempted (the directory is not on a
		// local disk): nothing was made visible.
		return err
	}
	if err != nil {
		// The rename may have happened although its answer did not arrive
		// (an SFTP connection that dropped); reconcile settles it.
		return commitUncertain(failed("moving the staged file to its name failed: %v", err))
	}
	s.created = false
	return nil
}

// reconcile settles a rename whose answer was lost, on a fresh connection,
// by content: the size and SHA-256 of the staged file (the commit record)
// against what the destination holds under each name. A name alone proves
// nothing: a link that was made before its answer was lost leaves the
// staging name too, and a final name may hold a file the run did not write.
//
//   - the final name holds the run's bytes: committed (a staging name still
//     there, as a link leaves it, is removed);
//   - otherwise the staging name holds them and is removed: the rename did
//     not happen and now cannot, so not committed;
//   - anything else is unknown.
func (s *fileSink) reconcile(ctx context.Context) outcome {
	if s.sum == "" || s.count == nil {
		return outcomeUnknown
	}
	store, err := s.reopen(ctx)
	if err != nil {
		return outcomeUnknown
	}
	defer store.close()
	if s.holdsRun(store, s.final) {
		_ = store.remove(s.partial)
		s.created = false
		return outcomeCommitted
	}
	if s.holdsRun(store, s.partial) && store.remove(s.partial) == nil {
		s.created = false
		return outcomeNotCommitted
	}
	return outcomeUnknown
}

// holdsRun reports whether p is a regular file of the staged file's size
// and SHA-256.
func (s *fileSink) holdsRun(store fileStore, p string) bool {
	r, err := store.open(p)
	if err != nil {
		return false
	}
	defer r.Close()
	h := sha256.New()
	n, err := io.Copy(h, r)
	return err == nil && n == s.count.n && hex.EncodeToString(h.Sum(nil)) == s.sum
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

// fsOf reports the filesystem an open directory is on; a test replaces it.
var fsOf = localfs.Of

// localStore is a directory on the run host. Every path is relative to the
// base and is opened beneath it (os.Root: one component at a time, each with
// O_NOFOLLOW, a symlink followed only while it stays beneath the base), so a
// symlink or a ".." on the way can never take a write outside the base.
//
// A file is written in its directory as opened once, by descriptor: the
// staging file, the rename or link that commits it and the removal that
// aborts it all happen in that same directory, whatever its path is made to
// point at in between.
//
// requireLocal is set when the delivery may carry revealed values on the
// strength of the local-directory default alone (its entry does not state
// egress "permitted"). The directory a file is written in must then be on a
// local disk of the run host, not a network or FUSE filesystem; it is checked
// when the directory is opened and again immediately before the rename or
// link that makes the file visible.
type localStore struct {
	base         string
	requireLocal bool

	root *os.Root
	dirs map[string]*os.Root
}

func openLocal(conn contract.Connection, run Run) (*localStore, error) {
	base := strings.TrimSpace(conn.BasePath)
	if base == "" {
		return nil, refused("a file connection names its directory in basePath")
	}
	requireLocal := run.Revealed && strings.TrimSpace(conn.Egress) != "permitted"
	return openLocalAt(base, requireLocal)
}

func openLocalAt(base string, requireLocal bool) (*localStore, error) {
	info, err := os.Stat(base)
	if err != nil || !info.IsDir() {
		return nil, refused("the connection's basePath is not a directory")
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, refused("the connection's basePath cannot be opened: %v", err)
	}
	l := &localStore{base: base, requireLocal: requireLocal, root: root, dirs: map[string]*os.Root{".": root}}
	if err := l.checkLocal("."); err != nil {
		root.Close()
		return nil, err
	}
	return l, nil
}

// checkLocal refuses a directory that is not on a local disk when the store
// requires one.
func (l *localStore) checkLocal(dir string) error {
	if !l.requireLocal {
		return nil
	}
	d, err := l.dir(dir)
	if err != nil {
		return err
	}
	f, err := d.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	kind, err := fsOf(f)
	if err != nil {
		return refused("the filesystem of the delivery directory could not be read (%v), so it is not taken for a local disk", err)
	}
	if !kind.Local {
		return refused("the delivery directory is on %s, not a local disk of the run host; "+
			"revealed columns go to a local directory without egress \"permitted\" only when it is one. "+
			"State \"egress\": \"permitted\" in the connection's entry if the destination is on premises", kind.Name)
	}
	return nil
}

// checkPath refuses a delivery path with a symbolic link among its
// directories: a delivery's path is opened beneath the base and never
// through a link (os.Root would refuse one that leaves the base; this names
// the element, and refuses one that stays beneath it too). A directory that
// does not exist yet ends the walk: the run creates it.
func (l *localStore) checkPath(p string) error {
	dir := path.Dir(path.Clean(p))
	if dir == "." {
		return nil
	}
	walked := ""
	for _, seg := range strings.Split(dir, "/") {
		walked = path.Join(walked, seg)
		info, err := l.root.Lstat(filepath.FromSlash(walked))
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return refused("the delivery path's directory %q cannot be inspected beneath the base: %v", walked, err)
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			return refused("the delivery path's directory %q is a symbolic link; a delivery is written beneath the "+
				"connection's base and never through a link", walked)
		}
		if !info.IsDir() {
			return refused("the delivery path's %q is not a directory", walked)
		}
	}
	return nil
}

// dir is the directory rel, opened beneath the base once and kept.
func (l *localStore) dir(rel string) (*os.Root, error) {
	rel = path.Clean(rel)
	if d, ok := l.dirs[rel]; ok {
		return d, nil
	}
	d, err := l.root.OpenRoot(filepath.FromSlash(rel))
	if err != nil {
		return nil, err
	}
	l.dirs[rel] = d
	return d, nil
}

// in is the directory p is in, opened, and p's name in it.
func (l *localStore) in(p string) (*os.Root, string, error) {
	d, err := l.dir(path.Dir(p))
	if err != nil {
		return nil, "", err
	}
	return d, path.Base(p), nil
}

func (l *localStore) describe() string { return "file" }

func (l *localStore) exists(p string) (bool, error) {
	_, err := l.root.Lstat(filepath.FromSlash(p))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func (l *localStore) mkdirAll(dir string) error {
	if dir = path.Clean(dir); dir == "." {
		return nil
	}
	return l.root.MkdirAll(filepath.FromSlash(dir), 0o750)
}

func (l *localStore) createExclusive(p string, perm os.FileMode) (io.WriteCloser, error) {
	if err := l.checkLocal(path.Dir(p)); err != nil {
		return nil, err
	}
	d, name, err := l.in(p)
	if err != nil {
		return nil, err
	}
	f, err := d.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return nil, err
	}
	return syncFile{f}, nil
}

// open opens a regular file for reading, beneath the base.
func (l *localStore) open(p string) (io.ReadCloser, error) {
	d, name, err := l.in(p)
	if err != nil {
		return nil, err
	}
	info, err := d.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	return d.Open(name)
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

// sameDir returns the directory both names are in; a delivery stages beside
// its final name, so they always share one.
func (l *localStore) sameDir(from, to string) (*os.Root, string, string, error) {
	if path.Dir(from) != path.Dir(to) {
		return nil, "", "", fmt.Errorf("INTERNAL: %s and %s are in different directories", from, to)
	}
	// Checked again immediately before the file becomes visible.
	if err := l.checkLocal(path.Dir(to)); err != nil {
		return nil, "", "", err
	}
	d, err := l.dir(path.Dir(to))
	if err != nil {
		return nil, "", "", err
	}
	return d, path.Base(from), path.Base(to), nil
}

func (l *localStore) renameReplace(from, to string) error {
	d, f, t, err := l.sameDir(from, to)
	if err != nil {
		return err
	}
	if err := d.Rename(f, t); err != nil {
		return err
	}
	return syncDir(d)
}

// renameNoClobber links the staged file under its final name, which fails
// when the name exists, then removes the staging name. Between the two the
// file has both names; the final one is already complete, so once the link
// is made the delivery is committed, whatever the removal answers (a
// staging name it could not remove is left, as a crash would leave it).
func (l *localStore) renameNoClobber(from, to string) error {
	d, f, t, err := l.sameDir(from, to)
	if err != nil {
		return err
	}
	if err := d.Link(f, t); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fs.ErrExist
		}
		return err
	}
	_ = d.Remove(f)
	return syncDir(d)
}

func (l *localStore) remove(p string) error {
	d, name, err := l.in(p)
	if err != nil {
		return err
	}
	return d.Remove(name)
}

func (l *localStore) close() error {
	for _, d := range l.dirs {
		_ = d.Close()
	}
	l.dirs = map[string]*os.Root{}
	return nil
}

// syncDir makes a rename in dir durable.
func syncDir(dir *os.Root) error {
	d, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	// Some filesystems refuse to sync a directory; the rename has happened
	// either way.
	_ = d.Sync()
	return nil
}
