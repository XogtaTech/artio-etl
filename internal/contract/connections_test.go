package contract

import (
	"context"
	"testing"

	"github.com/xogtatech/artio-ingest/artio-secrets"
)

func TestConnectionsResolveReferencesInsteadOfHoldingValues(t *testing.T) {
	secretFile(t, "CLAIMS_URL", "jdbc:postgresql://db/claims?user=app&password=new")
	secretFile(t, "CLAIMS_PW", "new")
	c := &Connections{Connections: map[string]Connection{
		"claims": {URLRef: "env:CLAIMS_URL", Driver: "postgresql",
			Properties: map[string]string{"user": "app"}, PropertiesRef: map[string]string{"password": "env:CLAIMS_PW"}},
		"files": {BasePath: "/data"},
	}}
	if err := c.Resolve(context.Background(), secrets.New(nil)); err != nil {
		t.Fatal(err)
	}
	got := c.Connections["claims"]
	if got.URL != "jdbc:postgresql://db/claims?user=app&password=new" || got.Properties["password"] != "new" || got.Properties["user"] != "app" {
		t.Fatalf("%+v", got)
	}
	c.Connections["claims"] = Connection{URLRef: "env:MISSING_URL"}
	err := c.Resolve(context.Background(), secrets.New(nil))
	if err == nil || !contains(err.Error(), "CONNECTION_SECRET") || !contains(err.Error(), "MISSING_URL") {
		t.Fatalf("missing reference: %v", err)
	}
}

func TestResolveKeepsThePreviousVersionForARetry(t *testing.T) {
	secretFile(t, "CLAIMS_URL", "postgres://app:new@db/claims")
	secretFile(t, "CLAIMS_URL_PREVIOUS", "postgres://app:old@db/claims")
	secretFile(t, "CLAIMS_PW", "new")
	secretFile(t, "CLAIMS_PW_PREVIOUS", "old")
	c := &Connections{Connections: map[string]Connection{
		"claims": {URLRef: "env:CLAIMS_URL", PropertiesRef: map[string]string{"password": "env:CLAIMS_PW"}},
	}}
	if err := c.Resolve(context.Background(), secrets.New(nil)); err != nil {
		t.Fatal(err)
	}
	conn := c.Connections["claims"]
	prev, ok := conn.Previous()
	if !ok || prev.URL != "postgres://app:old@db/claims" || prev.Properties["password"] != "old" || conn.Properties["password"] != "new" {
		t.Fatalf("previous=%+v ok=%v", prev, ok)
	}
	if _, ok := (Connection{URL: "x"}).Previous(); ok {
		t.Fatal("a connection with no rotation history claims a previous version")
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
