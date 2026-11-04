package contract

import (
	"regexp"
	"time"
)

// The oracle cdc driver mines the redo log through LogMiner (docs/CDC.md). It
// takes pollInterval (how long a mining cycle waits after the last) and pdb.

var oraclePDBName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_$#]{0,127}$`)

// validateOracle checks the oracle driver's own fields, and that no other
// driver is given them.
func validateOracle(s Source, sp string) error {
	if s.Driver != "oracle" {
		if s.PDB != "" {
			return errAt("INVALID_ORACLE_FIELD", sp+"/pdb", "pdb belongs to an oracle source, not %q", s.Driver)
		}
		if s.HeartbeatInterval != "" {
			return errAt("INVALID_ORACLE_FIELD", sp+"/heartbeatInterval", "heartbeatInterval belongs to an oracle source, not %q", s.Driver)
		}
		return nil
	}
	if h := s.HeartbeatInterval; h != "" && h != "0" && h != "0s" {
		if d, err := time.ParseDuration(h); err != nil || d < time.Second {
			return errAt("INVALID_HEARTBEAT_INTERVAL", sp+"/heartbeatInterval", "%q is not a duration of at least 1s, like \"30s\" or \"5m\" (or \"0\" for none)", h)
		}
	}
	if s.PollInterval != "" {
		if d, err := time.ParseDuration(s.PollInterval); err != nil || d < 50*time.Millisecond {
			return errAt("INVALID_POLL_INTERVAL", sp+"/pollInterval", "%q is not a duration of at least 50ms, like \"500ms\" or \"2s\"", s.PollInterval)
		}
	}
	if s.PDB != "" && !oraclePDBName.MatchString(s.PDB) {
		return errAt("INVALID_PDB", sp+"/pdb", "%q is not a pluggable database name", s.PDB)
	}
	return nil
}
