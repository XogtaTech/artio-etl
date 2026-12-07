package sources

import (
	"slices"
	"testing"

	icebergio "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io"
)

// Every scheme a warehouse may be written with has to be registered by an
// import in this package, and the failure when one is not is far from the
// cause: the catalog opens, the commit is prepared, and the first file
// access fails with "io scheme not registered". hdfs in particular comes
// from a package that does not exist upstream, so a dependency refresh could
// drop it without anything else breaking.
func TestEveryWarehouseSchemeTheEngineClaimsIsRegistered(t *testing.T) {
	registered := icebergio.GetRegisteredSchemes()
	for _, scheme := range []string{
		"",      // a bare path
		"file",  // a local warehouse
		"s3",    // Glue, and a REST catalog on MinIO
		"s3a",   // the same, spelled the Hadoop way
		"gs",    // BigLake
		"abfss", // Unity Catalog and ADLS Gen2
		"hdfs",  // a Hive Metastore on HDFS
	} {
		if !slices.Contains(registered, scheme) {
			t.Errorf("scheme %q is not registered; registered: %v", scheme, registered)
		}
	}
}
