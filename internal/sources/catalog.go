package sources

// The catalogs file, and the one thing it must say that a protocol cannot.
//
// A catalog entry names how to reach an Iceberg catalog — its kind, its
// warehouse, and whatever credentials that kind needs. It also declares
// something no amount of protocol support can answer: whether this engine is
// allowed to *write* through it.
//
// That distinction is not pedantry. Every platform worth naming speaks a
// catalog protocol we can implement, and they disagree only about who may
// commit. Databricks UniForm publishes Iceberg metadata beside a Delta log that
// remains the source of truth; a Snowflake-managed table keeps its metadata in
// Snowflake. Both will let an outside writer put data files in object storage
// and report success, while the metadata that decides what the table contains
// ignores them entirely — the right row count, the wrong contents.
//
// There is no reliable negative signal to probe for, so the access level is
// declared and never inferred, and it defaults to read-only. This is upstream
// ADR 0004's reasoning one layer down: that record refused to detect a target's
// merge capability and silently fall back, because doing so turns an atomic
// write into a non-atomic one without anyone deciding to. See
// docs/adr/0001-iceberg-writes-without-spark.md.

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-ingest/artio-catalog"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	// The sql catalog opens its database through database/sql, by driver
	// name. sqlite is the one artio-load registers for the estate's catalog
	// (a file on the target host), and modernc's is pure Go, so the engine
	// stays a static binary.
	_ "modernc.org/sqlite"

	// Registered for their init side effects: each catalog kind adds itself to
	// the registry that catalog.Load dispatches through.
	"github.com/xogtatech/artio-ingest/artio-secrets"
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/glue"
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/hadoop"
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/hive"
	icerest "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/rest"
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/sql"
)

// Access levels a catalog entry may declare.
const (
	// AccessRead is the default: tables may be read, never written.
	AccessRead = "read"
	// AccessReadWrite permits this engine to commit to the catalog.
	AccessReadWrite = "readwrite"
)

// supportedCatalogKinds is what a catalogs file may say here.
//
// The kinds are this engine's choice; the type each one opens as is not, and
// is no longer written down twice. It used to be a map of the same providers
// to the same types the loader had, spelled that way — the comment said so —
// "because the loader's catalog profiles spell them that way". Two copies of a
// fact do not stay equal: these two had already drifted, this one carrying
// hadoop and the loader's carrying sql. artio-catalog holds what a provider
// is; each engine holds which it offers.
//
// sql is the installed estate's catalog: artio-load commits the extract's
// files to a SQLite file on the target host (release/estate in artio-ingest),
// and a pipeline reading those tables back, a reveal job among them, opens
// the same file. The entry carries what artio-load's does: uri (file:<path>),
// sql.driver and sql.dialect (sqlite), the warehouse and the s3.* FileIO
// properties. Tested against a SQLite file in catalog_sql_test.go.
//
// hive is listed because it is now tested. It is the catalog a bank already
// has, and the only one here that is not a cloud service — a metastore is
// something an operator runs. deploy/hive-test brings one up and
// hive_live_test.go drives a table through it end to end.
//
// iceberg-hadoop is accepted because documents written against the other
// engine spell it that way.
var supportedCatalogKinds = kindsFor(
	"hadoop", "iceberg-hadoop", "rest", "polaris", "unity", "glue", "hive", "biglake", "sql")

// kindsFor resolves each kind this engine offers to the type the Iceberg
// client dispatches on, and panics on one the shared table has never heard of
// — a typo here is a catalog that silently cannot be opened, and a build that
// stops is better than a run that does.
func kindsFor(kinds ...string) map[string]string {
	out := make(map[string]string, len(kinds))
	for _, k := range kinds {
		protocol, ok := catalog.Protocol(k)
		if !ok {
			panic("sources: catalog kind " + k + " is not one artio-catalog knows")
		}
		out[k] = protocol
	}

	return out
}

// Catalogs is the catalogs file: a catalog name to its definition.
type Catalogs map[string]CatalogDef

// CatalogDef is one catalog entry.
type CatalogDef struct {
	Kind      string `json:"kind"`
	Warehouse string `json:"warehouse"`

	// Access is "read" (the default) or "readwrite". An empty value reads as
	// "read", so a catalogs file written before this field existed keeps
	// working and keeps refusing writes.
	Access string `json:"access,omitempty"`

	// Properties is passed to the catalog constructor untouched. It carries
	// both catalog auth (uri, credential, token, scope) and FileIO
	// configuration (s3.*, gcs.*, adls.*), because iceberg-go reads both from
	// one map. Same shape as contract.Connection.Properties.
	Properties map[string]string `json:"properties,omitempty"`

	// PropertiesRef names properties by reference — vault:, env:, file:,
	// awssm:, azkv: — resolved before the catalog is opened, so a catalogs
	// file carries the shape of its credentials and never a value. The same
	// contract a connection's propertiesRef keeps.
	PropertiesRef map[string]string `json:"propertiesRef,omitempty"`

	// Egress is the environment's statement about where the catalog's
	// tables live: "permitted" says on premises, where a table may hold
	// revealed (clear) values; "protected", or nothing, says only protected
	// values may be written to it. A document that would write a revealed
	// column to a table of a catalog not stated permitted is refused before
	// anything is read (internal/egress).
	Egress string `json:"egress,omitempty"`
}

// CanWrite reports whether the entry declares itself writable.
func (d CatalogDef) CanWrite() bool { return d.Access == AccessReadWrite }

// Resolve turns every propertiesRef into a property, against the resolver's
// backends. A reference that cannot be resolved names the catalog and the
// property and stops the run before anything is opened with a hole in it.
func (c Catalogs) Resolve(ctx context.Context, r *secrets.Resolver) error {
	for name, def := range c {
		for k, ref := range def.PropertiesRef {
			s, err := r.Resolve(ctx, ref)
			if err != nil {
				return fmt.Errorf("CATALOG_SECRET: catalog %q property %q: %w", name, k, err)
			}
			if def.Properties == nil {
				def.Properties = map[string]string{}
			}
			def.Properties[k] = s.Value
		}
		c[name] = def
	}
	return nil
}

// Validate reports whether the entry is one this engine can act on at all.
func (d CatalogDef) Validate(name string) error {
	if _, ok := supportedCatalogKinds[d.Kind]; !ok {
		return fmt.Errorf(
			"UNSUPPORTED_CATALOG: catalog %q is kind %q; this engine supports %s",
			name, d.Kind, kindList())
	}
	switch d.Access {
	case "", AccessRead, AccessReadWrite:
	default:
		return fmt.Errorf(
			"UNSUPPORTED_CATALOG: catalog %q declares access %q; expected %q or %q",
			name, d.Access, AccessRead, AccessReadWrite)
	}
	switch d.Egress {
	case "", "protected", "permitted":
	default:
		return fmt.Errorf("UNSUPPORTED_CATALOG: catalog %q declares egress %q; expected protected or permitted", name, d.Egress)
	}
	if _, err := d.TLSSkipVerify(name); err != nil {
		return err
	}
	return nil
}

// kindList renders the accepted kinds for an error message, in a stable order
// so the text does not depend on map iteration.
func kindList() string {
	seen := map[string]bool{}
	var kinds []string
	for k := range supportedCatalogKinds {
		if !seen[k] {
			seen[k] = true
			kinds = append(kinds, k)
		}
	}
	sort.Strings(kinds)
	out := ""
	for i, k := range kinds {
		switch {
		case i == 0:
			out = k
		case i == len(kinds)-1:
			out += " and " + k
		default:
			out += ", " + k
		}
	}
	return out
}

// catalogProps renders an entry as the property map iceberg-go dispatches on.
//
// The map is built fresh rather than aliasing the entry's own: catalog.Load
// writes uri, credential and warehouse back into whatever it is handed, and a
// run must not mutate the parsed catalogs file.
//
// "type" is always set from the declared kind. Left unset, iceberg-go infers
// the kind from the scheme of the uri, so a REST endpoint reached over https
// would select a catalog by how its address happens to be spelled rather than
// by what the operator declared.
func catalogProps(kind string, def CatalogDef) iceberg.Properties {
	props := iceberg.Properties{}
	for k, v := range def.Properties {
		props[k] = v
	}
	props["type"] = kind
	if def.Warehouse != "" {
		props["warehouse"] = def.Warehouse
	}
	return props
}

// openCatalog builds the catalog an entry describes.
//
// Everything goes through catalog.Load rather than each kind's own constructor:
// the registry is the path the dependency maintains, and it converts a property
// map into whichever option set a kind wants. The type is always set
// explicitly, so a warehouse or uri that happens to carry a scheme can never
// select a different kind than the one declared.
func openCatalog(ctx context.Context, name string, def CatalogDef) (icecatalog.Catalog, error) {
	kind, ok := supportedCatalogKinds[def.Kind]
	if !ok {
		return nil, def.Validate(name)
	}

	props := catalogProps(kind, def)
	if kind == supportedCatalogKinds["rest"] {
		if err := checkCatalogTransport(name, props); err != nil {
			return nil, err
		}
	}
	awsEnvFrom(props)
	suppressNameMapping(def.Kind)
	cat, isBigLake, err := openBigLake(ctx, name, props)
	if isBigLake {
		if err != nil {
			return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: catalog %q: %v", name, err)
		}
		return cat, nil
	}
	cat, err = icecatalog.Load(ctx, name, props)
	if err != nil {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: catalog %q: %v", name, err)
	}
	if kind == "hadoop" {
		// See hadoopCommitMu: its commit is not a compare-and-swap.
		return serializedCommits{cat}, nil
	}
	return cat, nil
}

// suppressNameMapping decides whether a transaction on this catalog's tables
// may write schema.name-mapping.default.
//
// A transaction writes that property whenever the table has none, and Unity
// Catalog refuses any request carrying the key — on table creation and on
// commit alike — so a write to a managed table there is impossible while the
// write is unconditional. The mapping exists to name the columns of files
// that carry no Iceberg field ids; every file this engine commits is written
// by the Iceberg client from the table's own schema, with the field ids on
// it, so nothing on Unity is left unnamed by leaving the mapping out.
//
// Set both ways rather than only on: it is a package variable of the client,
// and one process may open several catalogs. A run that opened Unity and then
// opened Glue would otherwise go on suppressing the mapping for a catalog
// that wants one. Every open passes through here, and a target's catalog is
// opened at the point the target is written, so the value in force at a
// commit is the one that commit's catalog asked for.
//
// It is written only when it changes. Every open used to write it, and a CDC
// stream reads it at each commit while the readers of its target open the
// same catalog: the race detector reported that write racing the read in
// Transaction.AddDataFilesByPath on every live CDC suite. A process whose catalogs
// agree on the mapping now never writes it after the first open, so nothing
// races. One that opens Unity and another kind concurrently still flips a
// variable the other's commits read; the client offers nothing per table.
func suppressNameMapping(kind string) {
	want := !catalog.Of(kind, catalog.AcceptsNameMapping).Available
	nameMappingMu.Lock()
	defer nameMappingMu.Unlock()
	if icetable.SuppressDefaultNameMapping != want {
		icetable.SuppressDefaultNameMapping = want
	}
}

// nameMappingMu orders this package's reads and writes of
// icetable.SuppressDefaultNameMapping among themselves.
var nameMappingMu sync.Mutex

// awsEnvFrom puts a catalog's region and credentials where the AWS SDK's
// default chain looks for them, when nothing is there already.
//
// A Glue catalog resolves its tables' files through the SDK's own
// configuration rather than the catalog properties, so a catalogs file
// that named s3.region and the keys — by reference, from Vault — still read
// "region was not a valid DNS name" the moment it opened a manifest. The
// properties are the declaration; this is what makes the SDK see it. A
// process that already has the environment (a pod with a role) keeps it.
func awsEnvFrom(props iceberg.Properties) {
	set := func(env string, keys ...string) {
		if os.Getenv(env) != "" {
			return
		}
		for _, k := range keys {
			if v := props[k]; v != "" {
				os.Setenv(env, v)
				return
			}
		}
	}
	set("AWS_REGION", "glue.region", "s3.region", "client.region")
	set("AWS_ACCESS_KEY_ID", "glue.access-key-id", "s3.access-key-id")
	set("AWS_SECRET_ACCESS_KEY", "glue.secret-access-key", "s3.secret-access-key")
	set("AWS_SESSION_TOKEN", "glue.session-token", "s3.session-token")
}

// OpenForWrite opens a named catalog for a target. The entry must exist and
// must declare access readwrite; a read-only catalog is refused before any
// table is touched.
func (c Catalogs) OpenForWrite(ctx context.Context, name string) (icecatalog.Catalog, CatalogDef, error) {
	def, ok := c[name]
	if !ok {
		return nil, CatalogDef{}, fmt.Errorf("UNKNOWN_CATALOG: no catalog named %q in the catalogs file", name)
	}
	if err := def.Validate(name); err != nil {
		return nil, def, err
	}
	if !def.CanWrite() {
		return nil, def, fmt.Errorf(
			"CATALOG_READ_ONLY: catalog %q does not declare access %q; a target cannot commit to it",
			name, AccessReadWrite)
	}
	cat, err := openCatalog(ctx, name, def)
	if err != nil {
		return nil, def, err
	}
	if err := refuseIfTheCatalogPublishesNoWrites(name, cat); err != nil {
		return nil, def, err
	}

	return cat, def, nil
}

// refuseIfTheCatalogPublishesNoWrites fails a declared-writable catalog that
// says, itself, that it cannot be written.
//
// A REST catalog answers /v1/config with an "endpoints" list in the spec's
// "METHOD /path" form. Microsoft Fabric's OneLake returns only GET and HEAD
// entries, because its Iceberg view is generated from Delta tables and the
// endpoint accepts no metadata writes at all. Without this the declaration
// stands until the first commit, which means a run does its reads, its joins
// and its whole transform before failing on the one thing that was knowable
// when the catalog was opened.
//
// This does not weaken "declared, never detected" — see
// docs/adr/0001-iceberg-writes-without-spark.md. It refuses a write the
// catalog has already refused; it never grants one. The dangerous case is
// still the catalog that accepts a commit and lets a Delta log outrank it,
// and nothing here can see that.
//
// Silence is not a "no". The field is optional, so a catalog that returns no
// list has said nothing, and a list this cannot parse is equally uninformative
// — both are left to the declaration.
func refuseIfTheCatalogPublishesNoWrites(name string, cat icecatalog.Catalog) error {
	rc, ok := cat.(*icerest.Catalog)
	if !ok {
		return nil
	}
	endpoints := rc.Endpoints()
	if len(endpoints) == 0 {
		return nil
	}

	for _, e := range endpoints {
		method, _, found := strings.Cut(strings.TrimSpace(e), " ")
		if !found || method == "" {
			return nil // unparseable: no conclusion to draw
		}
		switch strings.ToUpper(method) {
		case "GET", "HEAD", "OPTIONS":
		default:
			return nil // it publishes a write
		}
	}

	return fmt.Errorf(
		"CATALOG_READ_ONLY: catalog %q declares access %q, but the catalog itself "+
			"publishes only read endpoints (%s); nothing can be committed to it",
		name, AccessReadWrite, strings.Join(endpoints, ", "))
}

// The REST catalog builds its own transports; they follow the process's
// proxy rule (internal/proxyenv: always-direct hosts, a malformed variable
// refused, the proxy announced and recorded) rather than
// http.ProxyFromEnvironment.
func init() { icerest.SetProxy(proxyenv.Proxy) }

// RESTSkipVerify is the REST catalog property that turns off verifying the
// catalog server's certificate.
const RESTSkipVerify = "rest.tls.skip-verify"

// TLSSkipVerify reads the entry's rest.tls.skip-verify: absent or false
// verifies; true does not. Anything else is refused, naming the value:
// iceberg-go reads every value but "true" as verify, so a typo must not be
// passed through to mean something the author did not write.
func (d CatalogDef) TLSSkipVerify(name string) (bool, error) {
	if _, ref := d.PropertiesRef[RESTSkipVerify]; ref {
		return false, fmt.Errorf("UNSUPPORTED_CATALOG: catalog %q gives %s in propertiesRef; it is a setting, not a secret: "+
			"set it in properties, where the run can see it to record it", name, RESTSkipVerify)
	}
	v, ok := d.Properties[RESTSkipVerify]
	if !ok {
		return false, nil
	}
	switch strings.ToLower(v) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, fmt.Errorf("UNSUPPORTED_CATALOG: catalog %q sets %s to %q; it is true or false", name, RESTSkipVerify, v)
}

// CatalogTransport records a catalog whose server is reached without
// verifying its certificate: the customer's choice for its own catalog,
// allowed, recorded in the run's evidence and warned (ADR 0004).
type CatalogTransport struct {
	Catalog string `json:"catalog"`
	TLS     string `json:"tls"`
	Note    string `json:"note"`
}

// Unverified lists, of the named catalogs, those whose entry sets
// rest.tls.skip-verify true, in the order named and once each. A malformed
// value is an error.
func (c Catalogs) Unverified(names []string) ([]CatalogTransport, error) {
	var out []CatalogTransport
	seen := map[string]bool{}
	for _, n := range names {
		if seen[n] {
			continue
		}
		seen[n] = true
		def, ok := c[n]
		if !ok {
			continue
		}
		skip, err := def.TLSSkipVerify(n)
		if err != nil {
			return out, err
		}
		if skip {
			out = append(out, CatalogTransport{Catalog: n, TLS: "unverified",
				Note: fmt.Sprintf("catalog %q sets %s true: the catalog server's certificate is not verified", n, RESTSkipVerify)})
		}
	}
	return out, nil
}
