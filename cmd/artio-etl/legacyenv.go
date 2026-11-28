package main

import (
	"fmt"
	"os"
	"strings"
)

// Before release this product was called Snook ETL, and its variables were
// SNOOK_* or SNOOKETL_*. They are still honoured: each SNOOK_X (SNOOKETL_X)
// without an ARTIO_X (ARTIO_ETL_X) beside it is copied across before anything
// reads the environment, with a one-line warning so the deployment gets
// updated. Child processes inherit the copy.
func init() { copyLegacyEnv() }

func copyLegacyEnv() {
	for _, kv := range os.Environ() {
		name, value, _ := strings.Cut(kv, "=")
		var target string
		if rest, ok := strings.CutPrefix(name, "SNOOKETL_"); ok {
			target = "ARTIO_ETL_" + rest
		} else if rest, ok := strings.CutPrefix(name, "SNOOK_"); ok {
			target = "ARTIO_" + rest
		} else {
			continue
		}
		if _, set := os.LookupEnv(target); set {
			continue
		}
		os.Setenv(target, value)
		fmt.Fprintf(os.Stderr, "warning: %s is deprecated and will be removed; set %s instead\n", name, target)
	}
}
