package mongo

import (
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// A cluster time is 32-bit seconds since 1970: a replay time outside it
// would wrap to an unrelated position, so open refuses it.
func TestOpenRefusesAStartAfterOutsideClusterTime(t *testing.T) {
	base := cdc.Config{Table: "db.coll"}
	base.Connection.URL = "mongodb://localhost:27017"
	for _, at := range []time.Time{
		time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC),
		time.Date(2106, 2, 7, 6, 28, 16, 0, time.UTC), // 2^32 seconds
		time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC),
	} {
		cfg := base
		cfg.StartAfter = at
		if _, err := open(cfg); err == nil {
			t.Errorf("open accepted StartAfter %s, which a cluster time cannot hold", at)
		}
	}
	cfg := base
	cfg.StartAfter = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := open(cfg); err != nil {
		t.Errorf("open refused StartAfter in range: %v", err)
	}
}
