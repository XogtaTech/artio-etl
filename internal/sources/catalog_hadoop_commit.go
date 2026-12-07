package sources

import (
	"context"
	"sync"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// A hadoop catalog commits by writing the next metadata file and renaming it
// into place. Rename replaces an existing file, so the "does the next version
// exist" check before it is not a compare-and-swap: two commits that both pass
// the check, one after the other, leave only the second, and the first is gone
// without an error. Measured on this catalog: two goroutines committing 150
// property updates each, 107 of the 300 were lost.
//
// A stream and a maintenance pass in one process both commit to the same table,
// so within a process the commits are serialized here, whole (the requirement
// check, the write and the rename), which makes the check what it claims to be.
// Another process is not covered, and no code here can cover it: two processes
// writing one hadoop-catalog table are exactly as safe as the catalog. A catalog
// that is a real compare-and-swap (REST, Glue, Hive, JDBC) needs none of this
// and does not get it.
var hadoopCommitMu sync.Mutex

type serializedCommits struct{ icecatalog.Catalog }

func (s serializedCommits) CommitTable(ctx context.Context, id icetable.Identifier, reqs []icetable.Requirement, ups []icetable.Update) (icetable.Metadata, string, error) {
	hadoopCommitMu.Lock()
	defer hadoopCommitMu.Unlock()
	return s.Catalog.CommitTable(ctx, id, reqs, ups)
}

// rewrap returns t committing through s, so a transaction on the table takes
// the lock.
func (s serializedCommits) rewrap(t *icetable.Table, err error) (*icetable.Table, error) {
	if err != nil || t == nil {
		return t, err
	}
	return icetable.New(t.Identifier(), t.Metadata(), t.MetadataLocation(), t.FS, s), nil
}

func (s serializedCommits) LoadTable(ctx context.Context, id icetable.Identifier) (*icetable.Table, error) {
	return s.rewrap(s.Catalog.LoadTable(ctx, id))
}

func (s serializedCommits) CreateTable(ctx context.Context, id icetable.Identifier, sc *iceberg.Schema, opts ...icecatalog.CreateTableOpt) (*icetable.Table, error) {
	hadoopCommitMu.Lock()
	defer hadoopCommitMu.Unlock()
	return s.rewrap(s.Catalog.CreateTable(ctx, id, sc, opts...))
}

func (s serializedCommits) RenameTable(ctx context.Context, from, to icetable.Identifier) (*icetable.Table, error) {
	hadoopCommitMu.Lock()
	defer hadoopCommitMu.Unlock()
	return s.rewrap(s.Catalog.RenameTable(ctx, from, to))
}
