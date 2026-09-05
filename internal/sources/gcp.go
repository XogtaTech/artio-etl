package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/apache/iceberg-go"
	"golang.org/x/oauth2/google"
)

// BigLake is Google's Iceberg REST catalog: the REST protocol with a Google
// OAuth2 bearer token, a billing-project header and, for the data files,
// GCS. A catalog declared as provider "biglake" is opened as "rest" once the
// token is minted from the service account's key — the key from the
// catalog's properties (gcp.credentials-file) or the environment
// (GOOGLE_APPLICATION_CREDENTIALS) — and the warehouse named from the
// project and the catalog (gcp.project, gcp.catalog) when it is not given.
//
// The token is short-lived and minted at open; a load runs well inside its
// hour, and a longer process opens again.

const (
	biglakeRestURI = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
	cloudScope     = "https://www.googleapis.com/auth/cloud-platform"
)

// gcpFrom turns a biglake declaration into a rest one with Google's
// credentials in place, and leaves every other catalog alone.
func gcpFrom(ctx context.Context, p iceberg.Properties) error {
	if p["type"] != "biglake" && !strings.Contains(p["uri"], "biglake.googleapis.com") {
		return nil
	}
	p["type"] = "rest"
	if p["uri"] == "" {
		p["uri"] = biglakeRestURI
	}
	keyPath := p["gcp.credentials-file"]
	if keyPath == "" {
		keyPath = os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	}
	if keyPath == "" {
		return fmt.Errorf("biglake catalog: no service account key — set gcp.credentials-file in the catalog's properties or GOOGLE_APPLICATION_CREDENTIALS")
	}
	key, err := os.ReadFile(keyPath)
	if err != nil {
		return fmt.Errorf("biglake catalog: %w", err)
	}
	var meta struct {
		ProjectID string `json:"project_id"`
	}
	_ = json.Unmarshal(key, &meta)
	project := p["gcp.project"]
	if project == "" {
		project = meta.ProjectID
	}
	if project == "" {
		return fmt.Errorf("biglake catalog: no project — set gcp.project, or use a key that names one")
	}
	if p["token"] == "" {
		conf, err := google.JWTConfigFromJSON(key, cloudScope)
		if err != nil {
			return fmt.Errorf("biglake catalog: reading the key: %w", err)
		}
		tok, err := conf.TokenSource(ctx).Token()
		if err != nil {
			return fmt.Errorf("biglake catalog: minting a token: %w", err)
		}
		p["token"] = tok.AccessToken
	}
	if p["header.x-goog-user-project"] == "" {
		p["header.x-goog-user-project"] = project
	}
	if p["warehouse"] == "" && p["gcp.catalog"] != "" {
		p["warehouse"] = "bl://projects/" + project + "/catalogs/" + p["gcp.catalog"]
	}
	if p["gcs.keypath"] == "" && p["gcs.jsonkey"] == "" {
		p["gcs.keypath"] = keyPath
	}
	if os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") == "" {
		os.Setenv("GOOGLE_APPLICATION_CREDENTIALS", keyPath)
	}
	return nil
}
