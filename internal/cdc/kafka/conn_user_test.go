package kafka

import (
	"testing"

	"github.com/segmentio/kafka-go/sasl/plain"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// A driver "kafka" connection is one entry for a delivery and a cdc source:
// both read username. user is read only from an entry with no driver.
func TestTheSASLUserIsUsername(t *testing.T) {
	for _, c := range []struct {
		conn contract.Connection
		want string
	}{
		{contract.Connection{Driver: "kafka", URL: "kafka://b:9092", Properties: map[string]string{"username": "artio", "password": "p"}}, "artio"},
		{contract.Connection{URL: "kafka://b:9092", Properties: map[string]string{"username": "artio", "password": "p"}}, "artio"},
		{contract.Connection{URL: "kafka://b:9092", Properties: map[string]string{"user": "legacy", "password": "p"}}, "legacy"},
		{contract.Connection{Driver: "kafka", URL: "kafka://b:9092", Properties: map[string]string{"user": "ignored", "password": "p"}}, ""},
	} {
		_, mech, _, err := brokersOf(c.conn)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		if m, ok := mech.(plain.Mechanism); ok {
			got = m.Username
		}
		if got != c.want {
			t.Errorf("%+v: user %q, want %q", c.conn.Properties, got, c.want)
		}
	}
}
