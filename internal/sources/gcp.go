package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/rest"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

// BigLake is Google's Iceberg REST catalog: the REST protocol with a Google
// OAuth2 bearer token, a billing-project header and, for the data files,
// GCS. A catalog declared as provider "biglake" is opened over the REST
// implementation with a token source built from the service account's key
// — the key from the catalog's properties (gcp.credentials-file) or the
// environment (GOOGLE_APPLICATION_CREDENTIALS) — the warehouse named from
// the project and the catalog (gcp.project, gcp.catalog) when it is not
// given, and the same key handed to the GCS file IO.
//
// The token source refreshes itself, so a long process keeps working past
// the hour a token lives. The REST implementation ignores a token handed
// to it as a property, which is why the catalog is built here through its
// own options rather than loaded by name.

const (
	biglakeRestURI = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
	cloudScope     = "https://www.googleapis.com/auth/cloud-platform"
)

// googleAuth answers the REST catalog's authorization header from a
// refreshing Google token source.
type googleAuth struct{ ts oauth2.TokenSource }

func (g googleAuth) AuthHeader() (string, string, error) {
	tok, err := g.ts.Token()
	if err != nil {
		return "", "", fmt.Errorf("biglake catalog: minting a token: %w", err)
	}
	return "Authorization", "Bearer " + tok.AccessToken, nil
}

func isBigLake(p iceberg.Properties) bool {
	return p["type"] == "biglake" || strings.Contains(p["uri"], "biglake.googleapis.com")
}

// openBigLake builds the catalog for a biglake declaration. ok is false for
// any other catalog, which the caller then loads the ordinary way.
func openBigLake(ctx context.Context, name string, p iceberg.Properties) (catalog.Catalog, bool, error) {
	if !isBigLake(p) {
		return nil, false, nil
	}
	uri := p["uri"]
	if uri == "" {
		uri = biglakeRestURI
	}
	// The identity: a service account's key when one is named or in the
	// environment; otherwise Application Default Credentials — a pod under
	// Workload Identity, a machine with gcloud's login — with no file at all.
	keyPath := p["gcp.credentials-file"]
	if keyPath == "" {
		keyPath = os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	}
	var ts oauth2.TokenSource
	project := p["gcp.project"]
	if keyPath != "" {
		key, err := os.ReadFile(keyPath) // #nosec G304 G703 -- the path comes from the operator's flags, environment or configuration; the path comes from the operator's flags or environment; the run id is generated internally
		if err != nil {
			return nil, true, fmt.Errorf("biglake catalog: %w", err)
		}
		var meta struct {
			ProjectID string `json:"project_id"`
		}
		_ = json.Unmarshal(key, &meta)
		if project == "" {
			project = meta.ProjectID
		}
		conf, err := google.JWTConfigFromJSON(key, cloudScope)
		if err != nil {
			return nil, true, fmt.Errorf("biglake catalog: reading the key: %w", err)
		}
		ts = conf.TokenSource(ctx)
	} else {
		creds, err := google.FindDefaultCredentials(ctx, cloudScope)
		if err != nil {
			return nil, true, fmt.Errorf("biglake catalog: no service account key and no default credentials — set gcp.credentials-file, GOOGLE_APPLICATION_CREDENTIALS, or run where an identity is attached: %w", err)
		}
		if project == "" {
			project = creds.ProjectID
		}
		ts = creds.TokenSource
	}
	if project == "" {
		return nil, true, fmt.Errorf("biglake catalog: no project — set gcp.project, or use credentials that name one")
	}
	warehouse := p["warehouse"]
	if warehouse == "" && p["gcp.catalog"] != "" {
		warehouse = "bl://projects/" + project + "/catalogs/" + p["gcp.catalog"]
	}
	extra := iceberg.Properties{}
	for k, v := range p {
		switch k {
		case "type", "uri", "warehouse", "token":
			continue
		}
		extra[k] = v
	}
	extra["header.x-goog-user-project"] = project
	if keyPath != "" {
		if extra["gcs.keypath"] == "" && extra["gcs.jsonkey"] == "" {
			extra["gcs.keypath"] = keyPath
		}
		if os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") == "" {
			os.Setenv("GOOGLE_APPLICATION_CREDENTIALS", keyPath)
		}
	}
	opts := []rest.Option{
		rest.WithAuthManager(googleAuth{ts}),
		rest.WithAdditionalProps(extra),
	}
	if warehouse != "" {
		opts = append(opts, rest.WithWarehouseLocation(warehouse))
	}
	cat, err := rest.NewCatalog(ctx, name, uri, opts...)
	if err != nil {
		return nil, true, fmt.Errorf("biglake catalog: %w", err)
	}
	return cat, true, nil
}
