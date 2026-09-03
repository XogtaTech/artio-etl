package sources

// The object-store file layer, registered for its side effect. iceberg-go
// dispatches on a path's scheme, and without this import a table whose
// metadata lives in s3://, gs:// or abfs:// fails to load with "io scheme
// not registered" — which is every table a REST catalog on MinIO or a
// cloud bucket holds. snook-load learned the same lesson.
import _ "github.com/apache/iceberg-go/io/gocloud"
