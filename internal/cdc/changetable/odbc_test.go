package changetable

import "testing"

func TestODBCDialectQuoting(t *testing.T) {
	db2, ok := odbcDialect("db2")
	if !ok {
		t.Fatal("no db2 dialect")
	}
	td, _ := odbcDialect("teradata")
	if _, ok := odbcDialect("postgres"); ok {
		t.Fatal("postgres is not an ODBC flavour")
	}
	// A typed table name is folded the way DB2 folds an unquoted one; a name
	// from the catalog is quoted as it is.
	if got := db2.qualified("asn.ibmsnap_register"); got != `"ASN"."IBMSNAP_REGISTER"` {
		t.Errorf("db2 qualified: %s", got)
	}
	if got := db2.quote("Mixed"); got != `"Mixed"` {
		t.Errorf("db2 catalog column must keep its case: %s", got)
	}
	if got := db2.quote(`we"ird`); got != `"we""ird"` {
		t.Errorf("db2 must double an embedded quote: %s", got)
	}
	// Teradata keeps the spelling.
	if got := td.qualified("Etl.Orders"); got != `"Etl"."Orders"` {
		t.Errorf("teradata qualified: %s", got)
	}
	if got := td.quote(`a"b`); got != `"a""b"` {
		t.Errorf("teradata: %s", got)
	}
	for _, d := range []dialect{db2, td} {
		if d.param(3) != "?" {
			t.Errorf("%s: parameters are ? marks", d.name)
		}
		if len(d.isolation) != 1 || d.isolationNote == "" {
			t.Errorf("%s: the default isolation, with its note", d.name)
		}
	}
	// The pure-Go dialects are unchanged.
	if dPostgres.qualified("Public.T") != `"Public"."T"` {
		t.Error("postgres must not fold")
	}
}
