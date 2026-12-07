package sources

// The object-store file layer, registered for its side effect. iceberg-go
// dispatches on a path's scheme, and without this import a table whose
// metadata lives in s3://, gs:// or abfs:// fails to load with "io scheme
// not registered" — which is every table a REST catalog on MinIO or a
// cloud bucket holds. artio-load learned the same lesson.
import (
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io/gocloud"

	// And HDFS, for the same reason one layer along: the Hive catalog kind
	// is the one whose warehouse is usually not an object store at all. This
	// package does not exist upstream — see ARTIO-PATCHES.md in the fork.
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io/hdfs"
)
