package predicate

// The SQL inventory: what an analyst writes in a daily pipeline's `filters`,
// run three ways over one dataset with nulls scattered through every column.
//
//  1. predicate.Compile — does the language accept it, or refuse it with a
//     typed UNSUPPORTED_FILTER error?
//  2. Eval row by row against Select over the whole frame — the two must give
//     the same rows wherever Select accepts the shape.
//  3. DuckDB evaluating the same text as a WHERE clause over the same data,
//     written to a CSV — the oracle. Spark is the engine's reference
//     semantics, so where Spark and DuckDB are known to differ the candidate
//     carries an `oracle` rewrite that makes DuckDB compute what Spark would
//     (and says so in `note`); the engine is held to the rewritten answer.
//
// Spark is the reference, and Spark is not installed on most machines, so the
// Spark leg is opt-in. Three commands, from the repo root:
//
//	go test ./internal/predicate/ -run TestSQLInventory -count=1 -v                                   # DuckDB (default)
//	SQL_INVENTORY_ORACLE=spark go test ./internal/predicate/ -run TestSQLInventory -count=1 -v        # Spark
//	SQL_INVENTORY_ORACLE=both SQL_INVENTORY_REPORT=1 SQL_INVENTORY_TSV=/tmp/inv.tsv \
//	    go test ./internal/predicate/ -run TestSQLInventory -count=1 -v                               # three-way
//
// Spark needs `brew install openjdk@17 apache-spark`. When JAVA_HOME is unset
// the test uses /opt/homebrew/opt/openjdk@17, then @21 (the system java is
// unusable and JDK 26 is too new for Spark 4.2), and sets JAVA_HOME and PATH
// for the child. Spark runs with its default ANSI mode, the reference: 1/0,
// overflow and bad casts come back as per-expression errors. The interpreter is found as scripts/refresh_conformance.sh
// does: SPARK_PYTHON (a pyspark python dir), else
// /opt/homebrew/opt/apache-spark/libexec/python, else pyspark importable from
// .bench-venv. The test skips, naming the install command, when none is found.
// The script is scripts/spark_filter_oracle.py; SQL_INVENTORY_SPARK_CMD=<exe>
// replaces it with any program that reads the same JSON request on stdin and
// prints the same JSON answer (the plumbing test uses that).
//
// With "both", an expression where DuckDB and Spark disagree is flagged in the
// report: those are exactly the ones where the engine must follow Spark (give
// them an `oracle` rewrite for DuckDB). The Spark leg asserts engine == Spark
// except for sparkDivergences, an explicit allowlist of documented cases.
//
// The test skips when the DuckDB interpreter is absent, so CI without it
// still passes. SQL_INVENTORY_REPORT=1 prints the table without asserting
// (that is how the before/after columns of the report were taken);
// SQL_INVENTORY_TSV=<path> also writes the rows as TSV, with the DuckDB and
// Spark answers and whether they agree.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

type candidate struct {
	expr string
	// want is "ok" (compiles, evaluators agree, matches the oracle) or
	// "refused" (a typed refusal is the intended answer).
	want string
	// errCode, with want "error", is the typed code Eval must raise (and Spark
	// must raise too): ANSI errors the engine now shares with Spark.
	errCode string
	// oracle replaces the text handed to DuckDB where Spark's answer is not
	// DuckDB's; note says why.
	oracle string
	note   string
	// oracleErrOK: DuckDB itself refuses this text (a binder error), so there
	// is nothing to compare against; the engine's answer is pinned by the
	// unit tests instead.
	oracleErrOK bool
	// sparkOnly: DuckDB's regular expressions are RE2 and cannot say what Java
	// does, so only the Spark oracle (the reference) judges this candidate;
	// the DuckDB-only run still checks it compiles and that Eval == Select.
	sparkOnly bool
	// msg, with want "refused", is text the refusal must contain: the refusals
	// that tell the analyst what to write instead are pinned word for word.
	msg string
}

func ok(expr string) candidate      { return candidate{expr: expr, want: "ok"} }
func refused(expr string) candidate { return candidate{expr: expr, want: "refused"} }

// subqueryRefused is a subquery filter, which the language refuses and the
// contract spells as a join: the message must name the two join types.
func subqueryRefused(expr string) candidate {
	return candidate{expr: expr, want: "refused", msg: "a filter subquery is expressed in this contract as a semi join"}
}

// errored is an expression that compiles and then raises code on this data,
// as Spark's ANSI mode does.
func errored(expr, code string) candidate {
	return candidate{expr: expr, want: "error", errCode: code}
}
func duck(expr, oracle, note string) candidate {
	return candidate{expr: expr, want: "ok", oracle: oracle, note: note}
}

// sparkRef is a candidate only the Spark oracle can judge (see candidate.sparkOnly).
func sparkRef(expr, note string) candidate {
	return candidate{expr: expr, want: "ok", sparkOnly: true, note: note}
}
func spark(expr, oracle, note string) candidate {
	return candidate{expr: expr, want: "ok", oracle: oracle, note: note}
}

func inventoryCandidates() []candidate {
	return []candidate{
		// negative literals
		ok("i <= -5"), ok("-i > 3"), ok("f > -2.5"), ok("d < -1.5"), ok("d > -1.5"), ok("-5 < i"), ok("i BETWEEN -10 AND -1"), ok("i IN (-1, -2, 5)"),
		// arithmetic in a predicate
		ok("amount / 100 > 5"), ok("a + c >= 10"), ok("a * 2 = c"), ok("i % 2 = 0"), ok("a - c < 0"),
		ok("f * 2 > 1"), ok("d + 1 > 12"), ok("d * 2 = 24.68"), ok("d / 3 > 4"), ok("(a + c) * 2 >= 20"),
		errored("a / c > 1", "DIVIDE_BY_ZERO"), ok("amount - d > 100"), ok("a + 0.5 > c"), ok("s || 'x' = 'a1x'"), ok("i + NULL > 0"),
		// column to column
		ok("a > c"), ok("a = c"), ok("a <> c"), ok("f > a"), ok("d > a"), ok("d > d2"), ok("s > s2x"),
		ok("dt < t"), ok("t >= dt"), ok("b = b2"), ok("i >= a AND a >= c"),
		// decimal column against a numeric literal
		ok("d > 10.5"), ok("d = 12.34"), ok("d BETWEEN 1 AND 2"), ok("d > 10"), ok("d <= 12.345"),
		ok("d IN (12.34, 1)"), ok("d <> 12.34"), ok("d = 12.340"), ok("d NOT BETWEEN 1 AND 20"), ok("amount > 1000000"),
		ok("d >= -0.5"),
		// temporal against ISO string literals
		ok("t > '2026-05-01'"), ok("t >= '2026-05-01 12:00:00'"), ok("dt = '2026-05-01'"),
		ok("t < '2026-05-01T12:00:00'"), ok("t = '2026-05-01 12:00:00'"), ok("dt >= '2026-05-02'"),
		ok("t BETWEEN '2026-05-01' AND '2026-05-02'"), ok("dt IN ('2026-05-01', '2026-05-03')"),
		ok("t > '2026-05-01T12:00:00Z'"),
		spark("dt = '2026-05-01 10:00:00'", "dt = CAST('2026-05-01 10:00:00' AS DATE)",
			"Spark casts the string to the date column's type, dropping the time of day"),
		ok("dt < '2026-05-01' OR t > '2026-05-02 00:00:00'"),
		// boolean literal and string forms
		ok("b = true"), ok("b"), ok("NOT b"), ok("b = 'true'"), ok("b = false"), ok("b <> true"), ok("b AND i > 0"),
		ok("b IS NULL"), ok("b = 'TRUE'"), ok("NOT b OR i > 50"), ok("TRUE"), ok("1 = 1"), ok("b = TRUE AND NOT b2"),
		// comparison with NULL is UNKNOWN
		ok("i = NULL"), ok("i <> NULL"), ok("NOT (i = NULL)"), ok("s = NULL"), ok("i IS NULL"), ok("i IS NOT NULL"),
		ok("i = NULL OR i > 0"), refused("NULL"), ok("i > NULL"), ok("NOT (i IN (1, NULL))"),
		// IN / NOT IN
		ok("i IN (1, 2, 3)"), ok("i IN (-100, 2.5, 99)"), ok("s IN ('a1', 'b2')"), ok("s IN ('a1', NULL)"),
		ok("i IN (1, NULL)"), ok("i NOT IN (1, 2)"), ok("i NOT IN (1, NULL)"), ok("s NOT IN ('a1')"),
		ok("f IN (1.25, 2.5)"), ok("i IN (a, 5)"), ok("s2 IN ('5', '12')"),
		refused("s IN ('a1', 5)"), refused("i IN (1, 'a')"), refused("b IN (true, 1)"),
		// BETWEEN
		ok("i BETWEEN 1 AND 10"), ok("i BETWEEN 10 AND 1"), ok("i NOT BETWEEN 1 AND 10"), ok("f BETWEEN -1 AND 1"),
		ok("s BETWEEN 'a' AND 'b'"), ok("i BETWEEN NULL AND 10"), ok("a BETWEEN c AND 45"), ok("i NOT BETWEEN NULL AND 0"),
		// LIKE
		ok("s LIKE 'a%'"), ok("s LIKE '_1'"), spark(`s3 LIKE 'x\\_%'`, `s3 LIKE 'x\_%' ESCAPE '\'`, "Spark escapes with a backslash by default; DuckDB has no default escape"),
		spark(`s3 NOT LIKE 'x\\_%'`, `s3 NOT LIKE 'x\_%' ESCAPE '\'`, "as above"),
		ok("s LIKE '%1%'"), ok("s LIKE 'A%'"), ok("s ILIKE 'A%'"), ok("s NOT LIKE 'a%'"), ok("s LIKE 'a1'"),
		ok("s3 LIKE 'x_1'"), ok("s LIKE '%'"), ok("NOT (s LIKE 'a%')"), ok("s LIKE 'a%' AND s NOT LIKE '%0'"),
		// null-safe comparison
		ok("i IS DISTINCT FROM a"), ok("i IS NOT DISTINCT FROM a"), ok("s IS NOT DISTINCT FROM s3"), ok("s IS DISTINCT FROM 'a1'"),
		ok("i IS DISTINCT FROM NULL"), ok("i IS NOT DISTINCT FROM NULL"), ok("a + 1 IS DISTINCT FROM c * 2"), ok("NOT i IS DISTINCT FROM a"),
		ok("i IS DISTINCT FROM a AND b IS NOT DISTINCT FROM b2"), ok("(i IS DISTINCT FROM a) OR s IS NULL"),
		ok("CASE WHEN a IS NOT DISTINCT FROM c THEN true ELSE false END"), ok("d IS NOT DISTINCT FROM 12.34"), ok("dt IS DISTINCT FROM t"),
		duck("i <=> a", "i IS NOT DISTINCT FROM a", "DuckDB has no <=>"), duck("NOT (a <=> c)", "NOT (a IS NOT DISTINCT FROM c)", "DuckDB has no <=>"),
		// Spark groups IS [NOT] DISTINCT FROM looser than a comparison and tighter than NOT/AND/OR:
		// `i = a IS DISTINCT FROM b` is `(i = a) IS DISTINCT FROM b`, and its right operand is a whole
		// valueExpression (`b IS DISTINCT FROM i = a` is `b IS DISTINCT FROM (i = a)`); <=> is a
		// left-associative comparison. A boolean against a number is Spark's DATATYPE_MISMATCH.
		duck("i = a IS DISTINCT FROM b", "(i = a) IS DISTINCT FROM b", "DuckDB groups it the same way; spelled out so the proof does not lean on it"),
		duck("i BETWEEN 0 AND 5 AND a IS DISTINCT FROM c", "i BETWEEN 0 AND 5 AND (a IS DISTINCT FROM c)", "BETWEEN's own AND is not an operand boundary"),
		duck("b IS DISTINCT FROM i = a", "b IS DISTINCT FROM (i = a)", "the right operand is the whole comparison"),
		duck("i = a IS NOT DISTINCT FROM b2", "(i = a) IS NOT DISTINCT FROM b2", "as above"),
		duck("NOT i = a IS DISTINCT FROM b", "NOT ((i = a) IS DISTINCT FROM b)", "IS binds tighter than NOT"),
		duck("a <=> c IS NOT DISTINCT FROM b", "(a IS NOT DISTINCT FROM c) IS NOT DISTINCT FROM b", "a <=> is a comparison, so it nests inside the predicate's operand"),
		duck("i = a <=> b", "(i = a) IS NOT DISTINCT FROM b", "<=> is left-associative with ="),
		duck("a <=> c <=> b2", "(a IS NOT DISTINCT FROM c) IS NOT DISTINCT FROM b2", "left-associative"),
		duck("a + 1 < c IS DISTINCT FROM b", "(a + 1 < c) IS DISTINCT FROM b", "arithmetic and comparison are one operand"),
		duck("CASE WHEN i = a IS DISTINCT FROM b THEN true ELSE false END", "CASE WHEN (i = a) IS DISTINCT FROM b THEN true ELSE false END", "inside CASE"),
		duck("a IS DISTINCT FROM c AND i BETWEEN -50 AND 50", "(a IS DISTINCT FROM c) AND i BETWEEN -50 AND 50", "BETWEEN after the predicate"),
		duck("i < 0 OR i = a IS NOT DISTINCT FROM b2 OR a IS DISTINCT FROM c", "i < 0 OR (i = a) IS NOT DISTINCT FROM b2 OR (a IS DISTINCT FROM c)", "OR is an operand boundary"),
		errored("b IS DISTINCT FROM i", "DATATYPE_MISMATCH"), errored("i = a IS DISTINCT FROM i", "DATATYPE_MISMATCH"),
		refused("a IS DISTINCT FROM c IS DISTINCT FROM i"), refused("i BETWEEN 0 AND a IS DISTINCT FROM c"), refused("a <=> c = i"),
		refused("i = a IS DISTINCT FROM b LIKE 'x'"),
		// LIKE ... ESCAPE
		ok("s3 LIKE 'x!_%' ESCAPE '!'"), ok("s3 NOT LIKE 'x!_%' ESCAPE '!'"), ok("s3 NOT LIKE 'x!!%' ESCAPE '!'"), ok("s3 ILIKE 'X!_%' ESCAPE '!'"),
		ok("s3 LIKE 'x#_%' ESCAPE '#'"), duck(`s3 LIKE 'x\\_%' ESCAPE '\\'`, `s3 LIKE 'x\_%' ESCAPE '\'`, "DuckDB reads the escape literal without backslash processing"),
		refused("s3 LIKE 'x!y%' ESCAPE '!'"), refused("s3 LIKE 'x!' ESCAPE '!'"), refused("s3 LIKE 'x%' ESCAPE 'ab'"),
		// a per-row pattern with ESCAPE: compiled per distinct pattern text, with the escape the clause names
		ok("s3 LIKE s ESCAPE '!'"), ok("s3 NOT LIKE s ESCAPE '!'"), duck(`s3 LIKE s ESCAPE '\\'`, `s3 LIKE s ESCAPE '\'`, "DuckDB reads the escape literal without backslash processing"), ok("s3 ILIKE upper(s) ESCAPE '!'"),
		duck("s3 LIKE concat(substring(s3, 1, 1), '!_%') ESCAPE '!'", "s3 LIKE (substring(s3, 1, 1) || '!_%') ESCAPE '!'", "the escape makes the _ literal; concat spelled with || for DuckDB"),
		duck("s3 NOT LIKE concat(substring(s3, 1, 1), '!_%') ESCAPE '!'", "s3 NOT LIKE (substring(s3, 1, 1) || '!_%') ESCAPE '!'", "as above"),
		duck("s3 LIKE concat(substring(s3, 1, 1), '#_%') ESCAPE '#' AND i > -100", "s3 LIKE (substring(s3, 1, 1) || '#_%') ESCAPE '#' AND i > -100", "another escape, inside a conjunction"),
		errored("s3 LIKE concat('x!', s3) ESCAPE '!'", "INVALID_FORMAT.ESC_IN_THE_MIDDLE"), errored("s3 LIKE concat(s3, '!') ESCAPE '!'", "INVALID_FORMAT.ESC_AT_THE_END"),
		// a backslash before an ordinary character in a literal: Spark's lexer drops it, so 'x\y%' is 'xy%'
		// (s3 has xy1; s4 has both xy1 and a literal x\y1, which only the dropped-backslash reading tells apart)
		spark(`s3 LIKE 'x\y%'`, `s3 LIKE 'xy%'`, "the lexer drops the backslash: the pattern is xy%"),
		spark(`s4 LIKE 'x\y%'`, `s4 LIKE 'xy%'`, "xy1 matches, the literal x\\y1 does not"),
		spark(`s4 NOT LIKE 'x\y%'`, `s4 NOT LIKE 'xy%'`, "as above"),
		sparkRef(`s4 LIKE 'x\\\\y%'`, "four backslashes read as two, which LIKE reads as one escaped backslash: matches x\\y1"),
		sparkRef(`s4 = 'x\\y1'`, "two backslashes read as one"),
		sparkRef(`s4 = 'x\134y1'`, "octal 134 is a backslash"),
		sparkRef(`s4 LIKE 'x\\y%' ESCAPE '!'`, "a backslash is an ordinary character once the escape is another one"),
		refused(`s3 LIKE 'x\\y%'`), refused(`s3 LIKE 'x\\'`),
		sparkRef(`s4 = 'a\u0663'`, "\\uXXXX"), sparkRef(`s4 = 'a\U00000663'`, "\\UXXXXXXXX"), sparkRef(`s4 = 'a\nb'`, "\\n"), sparkRef(`s4 = 'a\rb'`, "\\r"),
		sparkRef(`s4 = 'ab\r\n'`, "\\r\\n"), sparkRef(`s4 = 'a\u00a0b'`, "a non-breaking space"), sparkRef(`s4 = '\u00e9a'`, "a non-ASCII letter"),
		sparkRef(`s4 LIKE 'abc\n'`, "a newline in a LIKE pattern, which % and _ and a literal all match across"),
		sparkRef(`s4 = 'a\Zb' OR s4 = 'a\0b' OR s4 = 'a\bb' OR s4 = 'a\"b' OR s4 = 'a\'b' OR s4 = 'abc'`, "control-character escapes read as in Spark: \\Z \\0 \\b, and the quotes"),
		sparkRef(`s4 = 'a\ab' OR s4 = 'a\eb' OR s4 = 'a\x41b' OR s4 = 'a\fb' OR s4 = 'abc'`, "\\a \\e \\x \\f are not escapes in Spark: the backslash is dropped"),
		// CASE WHEN
		ok("CASE WHEN i > 0 THEN 1 ELSE 0 END = 1"), ok("CASE WHEN s = 'a1' THEN 'x' ELSE 'y' END = 'x'"),
		ok("CASE i WHEN 1 THEN 10 ELSE 20 END > 15"), ok("CASE WHEN i > 0 THEN a END > 3"),
		ok("CASE WHEN i > 0 AND a > 2 THEN 'p' WHEN i < 0 THEN 'n' ELSE 'z' END = 'n'"),
		// registered functions
		ok("COALESCE(i, 0) > 3"), ok("coalesce(s, 'z') = 'z'"), ok("upper(s) = 'A1'"), ok("length(s) > 2"),
		ok("lower(s) LIKE 'a%'"), ok("abs(i) > 50"), ok("year(t) = 2026"), ok("substring(s, 1, 1) = 'a'"),
		ok("year(dt) = 2026 AND month(dt) = 5"), ok("coalesce(i, a) > 10"), ok("nullif(i, 0) > 0"),
		ok("round(f) > 3"), ok("upper(s) IN ('A1', 'B2')"),
		// CAST
		ok("CAST(s2 AS INT) > 5"), ok("CAST(i AS STRING) = '5'"), refused("CAST(i AS VARCHAR) = '5'"), refused("CAST(i AS TEXT) = '5'"),
		refused("CAST(i AS BOOL)"), refused("CAST(i AS DATETIME) > dt"), refused("CAST(i AS DOUBLE PRECISION) > 1"),
		// VARCHAR(n) / CHAR(n) / CHARACTER(n) in a CAST are STRING in Spark: no truncation to n, no padding
		ok("CAST(s AS VARCHAR(5)) = 'a1'"), ok("CAST(s AS VARCHAR(1)) = 'a1'"), ok("CAST(s AS CHAR(5)) = 'a1'"), ok("CAST(s AS CHAR(1)) = s"),
		ok("CAST(s AS CHARACTER(1)) = 'a1'"), ok("CAST(i AS VARCHAR(1)) = CAST(i AS STRING)"), ok("CAST(a AS CHAR(300)) = CAST(a AS STRING)"), ok("CAST(s AS VARCHAR(0)) = s"),
		ok("CAST(s AS varchar ( 5 )) = 'a1'"), ok("length(CAST(s AS VARCHAR(1))) = length(s)"),
		refused("CAST(s AS CHAR) = 'a1'"), refused("CAST(s AS VARCHAR(-1)) = 'a1'"), refused("CAST(s AS CHARACTER VARYING(5)) = 'a1'"),
		refused("CAST(s AS VARCHAR(5,2)) = 'a1'"), refused("CAST(s AS VARCHAR(99999999999)) = 'a1'"),
		refused("CAST(i AS DECIMAL(40,2)) > 1"), refused("CAST(i AS DECIMAL(10,12)) > 1"),
		ok("CAST(s2 AS DECIMAL(10,2)) > 5.5"), ok("CAST(f AS DECIMAL(10,2)) > 1.5"), ok("CAST(d AS DECIMAL(10,1)) = 12.3"), duck("CAST(d AS DECIMAL) > 12", "CAST(d AS DECIMAL(10,0)) > 12", "a bare DECIMAL is DECIMAL(10,0) in Spark and (18,3) in DuckDB"),
		ok("CAST(i AS DECIMAL(10,2)) > 5"), ok("CAST(d AS NUMERIC(5,1)) > 12"), ok("CAST(i AS DEC(8,1)) < 0"),
		errored("CAST(i AS DECIMAL(2,0)) > 0", "NUMERIC_VALUE_OUT_OF_RANGE"),
		ok("CAST(i AS INTEGER) > 0"), ok("CAST(a AS LONG) > 20"), ok("CAST(a AS SMALLINT) > 20"), ok("CAST(a AS SHORT) > 20"), ok("CAST(a AS TINYINT) > 20"), duck("CAST(a AS BYTE) > 20", "CAST(a AS TINYINT) > 20", "DuckDB has no BYTE"),
		ok("CAST(f AS FLOAT) > 1"), ok("CAST(f AS REAL) > 1"), ok("CAST(i AS BOOLEAN)"), ok("CAST(s2 AS BIGINT) > 5"),
		errored("CAST(i * 3 AS TINYINT) > 0", "CAST_OVERFLOW"), errored("CAST(s AS INT) > 0", "CAST_INVALID_INPUT"), errored("CAST(f * 1e30 AS INT) > 0", "CAST_OVERFLOW"),
		refused("CAST(i AS STRING)"), ok("CAST(d AS DOUBLE) > 10.5"),
		ok("CAST(s2 AS DOUBLE) >= 7"), ok("CAST(t AS DATE) = dt"), ok("CAST(i AS BIGINT) + 1 > 5"),
		// strings
		ok("s = 'a1'"), ok("s > 'b'"), ok("s <> 'a1'"), ok("s < s2x"), ok("s >= 'a10'"),
		spark("s2 = 5", "TRY_CAST(s2 AS DOUBLE) = 5", "Spark casts the string side to the number; DuckDB casts the number to text or errors"),
		spark("s2 > 5", "TRY_CAST(s2 AS DOUBLE) > 5", "Spark casts the string side to the number"),
		ok("s2 > '5'"),
		// ANSI errors the engine shares with Spark
		errored("i * 9223372036854775807 > 0", "ARITHMETIC_OVERFLOW"), errored("a % c > 1", "DIVIDE_BY_ZERO"), errored("amount / (a - a) > 1", "DIVIDE_BY_ZERO"),
		errored("f / (c - c) > 1", "DIVIDE_BY_ZERO"), errored("i + 9223372036854775807 > 0", "ARITHMETIC_OVERFLOW"), errored("-9223372036854775807 - 2 - i < 0", "ARITHMETIC_OVERFLOW"),
		ok("a / (c + 100) > 0.1"), ok("a % (c + 100) > 1"), ok("i * 1000 > 0"), ok("CASE WHEN c = 0 THEN 1 ELSE a / c END > 1"),
		// bare NULL / non-boolean literal as a filter; NULL as an operand is boolean in Spark
		refused("1"), refused("'a'"), refused("CASE WHEN NULL THEN true ELSE false END"), ok("NOT NULL"), ok("i > 0 AND NULL"), ok("i > 0 OR NULL"), ok("b AND NULL"),
		// RLIKE / REGEXP: DuckDB-checkable cases first, then Java-only syntax judged by Spark alone
		duck("s RLIKE 'a.*'", "regexp_matches(s, 'a.*')", "DuckDB spells RLIKE regexp_matches (partial match)"),
		duck("s RLIKE '^a[0-9]$'", "regexp_matches(s, '^a[0-9]$')", "as above"),
		duck("s REGEXP 'a|b'", "regexp_matches(s, 'a|b')", "as above"),
		duck("s NOT RLIKE 'a'", "NOT regexp_matches(s, 'a')", "as above"),
		duck("s NOT REGEXP '^a'", "NOT regexp_matches(s, '^a')", "as above"),
		duck("s3 RLIKE 'x_'", "regexp_matches(s3, 'x_')", "as above"),
		duck("lower(s) RLIKE '^a' AND i > 0", "regexp_matches(lower(s), '^a') AND i > 0", "as above"),
		duck("s RLIKE s2x", "regexp_matches(s, s2x)", "as above"), duck("(s RLIKE 'a') OR (s RLIKE 'b')", "regexp_matches(s, 'a') OR regexp_matches(s, 'b')", "as above"),
		duck("NOT s RLIKE 'a'", "NOT regexp_matches(s, 'a')", "as above"),
		// Java's regular expressions (java.util.regex.find), judged by Spark alone: RE2 differs.
		// What is not valid Java is refused, as Spark refuses it.
		refused("s RLIKE '('"), refused("s RLIKE '(?P<n>a)'"), refused("s RLIKE 'a' ESCAPE '!'"), refused(`s RLIKE 'a**'`),
		refused(`s RLIKE '(?<n_x>a)'`), refused(`s RLIKE 'a{'`), refused(`s RLIKE '[a'`), refused(`s RLIKE '\\y'`), refused(`s RLIKE '*a'`), refused(`s RLIKE '(?<n>a)(?<n>b)'`),
		// lookaround
		sparkRef(`s RLIKE 'a(?=1)'`, "lookahead"), sparkRef(`s4 RLIKE 'a(?!b)'`, "negative lookahead"), sparkRef("s4 RLIKE '(?<=a)b'", "lookbehind"),
		sparkRef("s4 RLIKE '(?<!a)b'", "negative lookbehind"), sparkRef("s4 RLIKE '(?<=a+)b'", "Java 13 and later accept an unbounded repeat in a lookbehind"),
		sparkRef("s4 RLIKE '(?<=a*)b'", "likewise *"), sparkRef("s4 RLIKE '(?<=a{1,})1'", "likewise {n,}"), sparkRef("s4 RLIKE '^a(?<=^a)b'", "a lookbehind anchored at the start"), sparkRef("s4 RLIKE '(?<=a|xy)1'", "lookbehind with alternatives of different lengths"),
		sparkRef("s RLIKE '(?=a)'", "an empty match under a lookahead"),
		// atomic groups and possessive quantifiers
		sparkRef("s4 RLIKE '^a++b'", "possessive"), sparkRef("s4 RLIKE '^(?>a+)b'", "atomic group"), sparkRef("NOT s4 RLIKE '^(?>a|ab)c'", "atomic: no backtracking into a|ab"),
		sparkRef("s4 RLIKE '^a?+b'", "possessive ?"), sparkRef("s4 RLIKE '^[a-c]{1,2}+c'", "possessive {n,m}: the second letter is taken, so c cannot follow"),
		// POSIX-looking brackets are a set of characters in Java
		sparkRef("s4 RLIKE '[[:alpha:]]'", "Java reads it as the set : a l p h, so AB does not match"), sparkRef("s4 RLIKE '^[[:alpha:]]+$'", "as above"),
		// classes
		sparkRef(`s4 RLIKE '\\p{L}1'`, "\\p{L}"), sparkRef(`s4 RLIKE '\\p{Lu}'`, "\\p{Lu}, which includes the Kelvin sign"), sparkRef(`s4 RLIKE '\\P{L}'`, "\\P{L}"),
		sparkRef(`s4 RLIKE '^\\p{Alpha}'`, "POSIX Alpha is ASCII, so \u00e9a does not match"), sparkRef(`s4 RLIKE '^\\p{L}'`, "\\p{L} is Unicode, so it does"),
		sparkRef(`s4 RLIKE '^\\pL'`, "the one-letter form"), sparkRef(`s4 RLIKE '^[\\p{Lu}x]'`, "a category inside a class"), sparkRef(`s4 RLIKE '^\\p{Upper}'`, "POSIX Upper"),
		sparkRef(`s4 RLIKE '^a\\d$'`, "\\d is ASCII: the Arabic-Indic digit does not match"), sparkRef(`s4 RLIKE '^\\w'`, "\\w is ASCII: \u00e9a does not match"),
		sparkRef(`s4 RLIKE 'a\\sb'`, "\\s is [ \\t\\n\\x0B\\f\\r]: not NEL and not a non-breaking space"), sparkRef(`s4 RLIKE '^[\\w]+$'`, "\\w in a class"),
		sparkRef(`s4 RLIKE '^\\W'`, "\\W outside a class"), sparkRef(`s4 RLIKE 'a\\Db'`, "\\D outside a class"), sparkRef(`s4 RLIKE 'a\\Sb'`, "\\S outside a class"),
		sparkRef("s4 RLIKE '^[a-c[x-z]]'", "a nested class is a union"), sparkRef("s4 RLIKE '^[^a-c]'", "negated class"), sparkRef("s4 RLIKE '^[a-]'", "a trailing hyphen is a literal"),
		sparkRef("s4 RLIKE '^[-a]+$'", "a leading hyphen"), sparkRef(`s4 RLIKE '[\\n]'`, "an escape in a class"),
		// backreferences
		sparkRef(`s4 RLIKE '^(a)\\1'`, "backreference"), sparkRef(`s4 RLIKE '^(\\w)\\1$'`, "backreference to \\w"), sparkRef(`s4 RLIKE '^(?<c>a)\\k<c>$'`, "named group and \\k"),
		// word boundaries
		sparkRef(`s4 RLIKE '\\ba'`, "\\b: JDK 17 counts a non-ASCII letter as a word character"), sparkRef(`s4 RLIKE 'a\\b'`, "\\b before a carriage return or a digit"),
		sparkRef(`s4 RLIKE 'a\\B'`, "\\B"),
		// inline flags
		sparkRef("s4 RLIKE '(?i)ab'", "(?i)"), sparkRef(`NOT s4 RLIKE '(?i)\\u00c9A'`, "(?i) folds ASCII only: \u00e9a is not \u00c9A"), sparkRef("NOT s4 RLIKE '(?i)k'", "(?i) does not fold the Kelvin sign to k"),
		sparkRef("s4 RLIKE '^(?i:a)B'", "a scoped flag"), sparkRef("s4 RLIKE '^a(?i)B'", "a flag that starts mid-pattern"), sparkRef("s4 RLIKE '^[a-b](?i)[a-b]$'", "(?i) on a class"),
		sparkRef("s4 RLIKE '(?i)[^a]b'", "(?i) on a negated class"), sparkRef("s4 RLIKE '(?s)^a.b$'", "(?s): . matches every terminator"), sparkRef("s4 RLIKE '^a(?s:.)b$'", "a scoped (?s)"),
		sparkRef("s4 RLIKE '(?-i)ab'", "turning a flag off"),
		// $ and . against line terminators
		sparkRef("s4 RLIKE 'abc$'", "$ matches before a final \\n"), sparkRef("s4 RLIKE '^abc$'", "as above, anchored"), sparkRef(`s4 RLIKE 'abc\\z'`, "\\z does not"),
		sparkRef(`s4 RLIKE 'abc\\Z'`, "\\Z does"), sparkRef("s4 RLIKE 'b$'", "$ before a final \\r\\n, and before a final \\r"), sparkRef(`s4 RLIKE 'b\\Z'`, "\\Z likewise"),
		sparkRef("s4 RLIKE '^a.b$'", ". excludes \\n \\r NEL and U+2028"), sparkRef("s4 RLIKE 'a.b'", "as above, unanchored"), sparkRef("NOT s4 RLIKE '^a$'", "no row is just a"),
		// the rest of the syntax
		sparkRef("s4 RLIKE '^[a-z]{2}$'", "{n}"), sparkRef("s4 RLIKE '^a{1,}b'", "{n,}"), sparkRef("s4 RLIKE '^a*?b'", "lazy"), sparkRef("s4 RLIKE '^(?:ab|a)c'", "non-capturing group"),
		sparkRef(`s4 RLIKE '\\Qa1\\E'`, "\\Q...\\E"), sparkRef(`s4 RLIKE '^\\x41'`, "\\xhh"), sparkRef(`s4 RLIKE '^\\x{41}'`, "\\x{h}"), sparkRef(`s4 RLIKE '^\\u0041'`, "\\uhhhh"),
		sparkRef(`s4 RLIKE 'x\\\\y'`, "an escaped backslash matches the literal one"), sparkRef("s4 RLIKE '^(a|)b'", "an empty alternative"), sparkRef("s4 RLIKE ''", "the empty pattern"),
		sparkRef(`NOT s4 RLIKE '^\\.'`, "an escaped dot"), sparkRef("s4 RLIKE '1|b$'", "alternation with an anchor"), sparkRef(`NOT s4 RLIKE '^\\t'`, "an escaped tab"),
		sparkRef("s4 RLIKE s", "a per-row pattern"), sparkRef("s4 NOT RLIKE 'a' OR s4 RLIKE s2x", "NOT RLIKE and a per-row pattern"),
		sparkRef("s RLIKE concat('^', s)", "a per-row pattern built from the subject"), sparkRef("s4 RLIKE '(?=a)'", "an empty lookahead match"),
		sparkRef(`s4 RLIKE '^(?:a|b)+$'`, "a quantified group"), sparkRef("s4 RLIKE '(a)(b)?(c)'", "an optional group"), sparkRef("s4 RLIKE '^.{3}$'", ". with a count"),
		duck("s NOT REGEXP 'x$'", "NOT regexp_matches(s, 'x$')", "RE2 and Java agree here"),
		// LIKE with a column as the pattern
		ok("s3 LIKE s"), ok("s3 NOT LIKE s"), ok("s LIKE s"), ok("s3 ILIKE upper(s)"), duck("s3 LIKE concat(s, '%')", "s3 LIKE (s || '%')", "DuckDB's concat skips NULLs where Spark's returns NULL"),
		spark("i = '5'", "i = 5", "Spark casts the string literal to the integer column's type"),
		spark("f >= '1.25'", "f >= 1.25", "Spark casts the string literal to the double column's type"),
		// nesting and long chains
		ok("((i > 0) AND (a < 30)) OR (NOT (s = 'a1' AND f > 0))"),
		ok("(((i > -50 AND i < 50) OR a = 7) AND (c <> 3 OR c IS NULL)) AND NOT (b = true AND f < 0)"),
		ok("i > -90 AND i < 90 AND a >= 0 AND a <= 49 AND c >= 0 AND c < 40 AND f > -6 AND f < 6 AND d >= 0 AND d < 100 AND s IS NOT NULL AND t > '2026-04-01' AND dt < '2026-06-01'"),
		ok("i = 1 OR i = 2 OR i = 3 OR i = 4 OR i = 5 OR i = 6 OR i = 7 OR i = 8 OR a = 9 OR a = 10 OR c = 11 OR c = 12 OR s = 'a1' OR s = 'b2'"),
		// out of scope: typed refusal
		subqueryRefused("i IN (SELECT 1)"), subqueryRefused("EXISTS (SELECT 1)"), refused("sum(i) > 3"),
		refused("row_number() OVER () > 1"),
		subqueryRefused("i > ANY (SELECT 1)"), refused("nosuchfunction(i) > 1"),
	}
}

// alwaysEmpty are the candidates whose right answer is no rows at all: the
// comparisons with NULL, reversed BETWEEN bounds, and a bound the data never
// reaches. Any other candidate keeping nothing would be agreeing with the
// oracle about nothing.
var alwaysEmpty = map[string]bool{
	"d < -1.5": true, "i + NULL > 0": true, "i = NULL": true, "i <> NULL": true, "NOT (i = NULL)": true,
	"s = NULL": true, "NULL": true, "i > NULL": true, "NOT (i IN (1, NULL))": true, "i NOT IN (1, NULL)": true,
	"i BETWEEN 10 AND 1": true, "i BETWEEN NULL AND 10": true,
	// a NULL operand leaves the whole conjunction UNKNOWN or FALSE, never TRUE
	"NOT NULL": true, "i > 0 AND NULL": true, "b AND NULL": true,
}

// typedRefusal is the shape of a typed refusal: an upper-case code, then a colon.
var typedRefusal = regexp.MustCompile(`^[A-Z][A-Z_.]*:`)

// sparkRejectsButEngineRuns is the allowlist of expressions the engine executes
// although Spark errors on them, keyed by expression text, valued by the
// reason. The filter language is a strict subset of Spark SQL, so an entry here
// is a bug that has been accepted in writing, and it starts empty. The check is
// run in spark and both modes.
var sparkRejectsButEngineRuns = map[string]string{}

// sparkDivergences is the allowlist of expressions where the engine is known
// to differ from Spark, keyed by expression text, valued by the reason. Empty
// to start; fill it after the first Spark run.
var sparkDivergences = map[string]string{}

type invRow struct {
	expr, compile, agree, oracle, note string
	spark, duckVsSpark                 string
	kept                               int
	failures                           []string
}

func TestSQLInventory(t *testing.T) {
	mode := os.Getenv("SQL_INVENTORY_ORACLE")
	switch mode {
	case "":
		mode = "duckdb"
	case "duckdb", "spark", "both":
	default:
		t.Fatalf("SQL_INVENTORY_ORACLE=%q: want duckdb, spark or both", mode)
	}
	useDuck, useSpark := mode != "spark", mode != "duckdb"
	py, err := filepath.Abs("../../.bench-venv/bin/python")
	if err != nil {
		t.Skip(err)
	}
	if useDuck {
		if _, err := os.Stat(py); err != nil {
			t.Skip("DuckDB oracle interpreter absent: " + py)
		}
		if out, err := exec.Command(py, "-I", "-c", "import duckdb").CombinedOutput(); err != nil { // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
			t.Skipf("duckdb not importable: %s", out)
		}
	}
	var sparkCmd func() *exec.Cmd
	if useSpark {
		var why string
		if sparkCmd, why = locateSpark(py); sparkCmd == nil {
			t.Skip(why)
		}
	}
	report := os.Getenv("SQL_INVENTORY_REPORT") != ""

	f, csvText := inventoryFrame()
	dir := t.TempDir()
	csvPath := filepath.Join(dir, "inv.csv")
	if err := os.WriteFile(csvPath, []byte(csvText), 0o644); err != nil {
		t.Fatal(err)
	}
	cands := inventoryCandidates()
	var oracle, sparkAns map[string]oracleAnswer
	if useDuck {
		oracle = runOracle(t, duckCmd(py), cands, csvPath, true)
	}
	if useSpark {
		sparkAns = runOracle(t, sparkCmd(), cands, csvPath, false)
	}

	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	rows := f.Rows()
	var table []invRow
	engineEqSpark, runsSparkErrors := 0, 0
	var gaps []string // refused by the engine, accepted by Spark: subset gaps, reported only
	for _, c := range cands {
		r := invRow{expr: c.expr, note: c.note}
		e, err := Compile(c.expr)
		switch {
		case err != nil && strings.HasPrefix(err.Error(), "UNSUPPORTED_FILTER"):
			r.compile = "UNSUPPORTED"
		case err != nil:
			r.compile = "ERR " + shortErr(err)
		default:
			r.compile = "ok"
		}
		if c.want == "refused" {
			if err == nil {
				r.failures = append(r.failures, "compiled but should be refused")
			} else if !typedRefusal.MatchString(err.Error()) {
				r.failures = append(r.failures, "refusal is not typed: "+err.Error())
			} else if c.msg != "" && !(strings.Contains(err.Error(), c.msg) && strings.Contains(err.Error(), "anti join")) {
				r.failures = append(r.failures, "refusal does not say what to write instead ("+c.msg+" ... anti join): "+err.Error())
			}
			r.agree, r.oracle = "-", "-"
			r.spark, r.duckVsSpark = threeWay(useDuck, useSpark, oracle[c.expr], sparkAns[c.expr], nil, false)
			if useSpark && err != nil && sparkAns[c.expr].Err == "" {
				// A subset gap, not a failure: the engine says no where Spark says yes.
				gaps = append(gaps, c.expr)
			}
			table = append(table, r)
			assertRow(t, r, report)
			continue
		}
		if err != nil {
			r.failures = append(r.failures, "does not compile: "+err.Error())
			r.agree, r.oracle = "-", "-"
			table = append(table, r)
			assertRow(t, r, report)
			continue
		}

		var evalIDs []int32
		var evalErr error
		for i, row := range rows {
			keep, err := e.Eval(row, index)
			if err != nil {
				evalErr = err
				break
			}
			if keep {
				evalIDs = append(evalIDs, int32(i))
			}
		}
		if c.want == "error" {
			r.agree, r.oracle = "eval error", "-"
			var ee *EvalError
			switch {
			case evalErr == nil:
				r.failures = append(r.failures, "Eval kept going; want a typed "+c.errCode)
			case !errors.As(evalErr, &ee) || ee.Code != c.errCode:
				r.failures = append(r.failures, fmt.Sprintf("Eval error %v; want a typed %s", evalErr, c.errCode))
			case ee.Expr != c.expr:
				r.failures = append(r.failures, "error does not name the expression: "+evalErr.Error())
			}
			if useSpark {
				sa := sparkAns[c.expr]
				r.spark, r.duckVsSpark = threeWay(useDuck, useSpark, oracle[c.expr], sa, nil, false)
				if sa.Err == "" {
					r.failures = append(r.failures, fmt.Sprintf("engine raises %s but Spark answers (%d rows)", c.errCode, len(sa.IDs)))
				} else {
					r.spark = "spark error: " + shortErr(fmt.Errorf("%s", sa.Err))
				}
			}
			table = append(table, r)
			assertRow(t, r, report)
			continue
		}
		if c.want != "ok" {
			r.failures = append(r.failures, "unknown want "+c.want)
		}
		if evalErr != nil {
			r.agree, r.oracle = "eval error", "-"
			r.failures = append(r.failures, "Eval: "+evalErr.Error())
			table = append(table, r)
			assertRow(t, r, report)
			continue
		}
		r.kept = len(evalIDs)
		sel, selOK := e.Select(f, index)
		switch {
		case !selOK:
			r.agree = "row path only"
		case fmt.Sprint(sel) == fmt.Sprint(evalIDs) || (len(sel) == 0 && len(evalIDs) == 0):
			r.agree = "yes"
		default:
			r.agree = "DISAGREE"
			r.failures = append(r.failures, fmt.Sprintf("Select %v vs Eval %v", sel, evalIDs))
		}

		o := oracle[c.expr]
		switch {
		case !useDuck:
			r.oracle = "-"
		case c.sparkOnly:
			r.oracle = "spark only"
		case o.Err != "":
			r.oracle = "oracle error"
			if !c.oracleErrOK {
				r.failures = append(r.failures, "DuckDB: "+shortErr(fmt.Errorf("%s", o.Err)))
			}
		case sameIDs(o.IDs, evalIDs):
			r.oracle = "match"
		default:
			r.oracle = fmt.Sprintf("DIFF (engine %d rows, oracle %d)", len(evalIDs), len(o.IDs))
			r.failures = append(r.failures, fmt.Sprintf("engine kept %v, oracle kept %v", evalIDs, o.IDs))
		}
		if useSpark {
			sa := sparkAns[c.expr]
			r.spark, r.duckVsSpark = threeWay(useDuck, useSpark, o, sa, evalIDs, true)
			_, known := sparkDivergences[c.expr]
			_, allowed := sparkRejectsButEngineRuns[c.expr]
			if sa.Err != "" {
				runsSparkErrors++
				if !allowed {
					r.failures = append(r.failures, "engine executes this but Spark errors (the language must be a subset of Spark SQL): "+shortErr(fmt.Errorf("%s", sa.Err)))
				}
			} else if sameIDs(sa.IDs, evalIDs) {
				engineEqSpark++
			}
			if !known {
				switch {
				case sa.Err != "":
				case !sameIDs(sa.IDs, evalIDs):
					r.failures = append(r.failures, fmt.Sprintf("engine kept %v, Spark kept %v", evalIDs, sa.IDs))
				}
			}
		}
		if r.kept == 0 && !alwaysEmpty[c.expr] {
			r.failures = append(r.failures, "kept no rows on either side: the comparison proves nothing")
		}
		table = append(table, r)
		assertRow(t, r, report)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "expression\tcompile\tEval==Select\toracle\tspark\tduckdb_vs_spark\tkept\tnote\n")
	counts := map[string]int{}
	for _, r := range table {
		if r.spark == "" {
			r.spark, r.duckVsSpark = "-", "-"
		}
		fmt.Fprintf(&b, "%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\n", r.expr, r.compile, r.agree, r.oracle, r.spark, r.duckVsSpark, r.kept, r.note)
		counts["compile "+strings.SplitN(r.compile, " ", 2)[0]]++
		counts["oracle "+strings.SplitN(r.oracle, " ", 2)[0]]++
		if r.spark != "-" {
			counts["spark "+strings.SplitN(r.spark, " ", 2)[0]]++
			counts["duckdb-vs-spark "+strings.SplitN(r.duckVsSpark, " ", 2)[0]]++
		}
	}
	if p := os.Getenv("SQL_INVENTORY_TSV"); p != "" {
		_ = os.WriteFile(p, []byte(b.String()), 0o644)
	}
	if testing.Verbose() || report {
		t.Log("\n" + b.String())
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		t.Logf("%s: %d", k, counts[k])
	}
	if useSpark {
		t.Logf("engine == Spark (rows agree): %d", engineEqSpark)
		t.Logf("engine runs but Spark errors: %d", runsSparkErrors)
		t.Logf("engine refuses but Spark accepts: %d %q", len(gaps), gaps)
	}
}

func assertRow(t *testing.T, r invRow, report bool) {
	t.Helper()
	if report {
		return
	}
	for _, f := range r.failures {
		t.Errorf("%s: %s", r.expr, f)
	}
}

func shortErr(err error) string {
	s := strings.Join(strings.Fields(err.Error()), " ")
	if len(s) > 70 {
		s = s[:70] + "..."
	}
	return s
}

func sameIDs(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type oracleAnswer struct {
	IDs []int32
	Err string
}

func duckCmd(py string) *exec.Cmd {
	const script = `
import sys, json, duckdb
req = json.load(sys.stdin)
con = duckdb.connect()
con.execute("""CREATE VIEW tbl AS SELECT * FROM read_csv('""" + req["csv"].replace("'", "''") + """', header=true, nullstr='', columns={
  'rid':'INTEGER','i':'BIGINT','a':'BIGINT','c':'BIGINT','f':'DOUBLE','d':'DECIMAL(18,2)','d2':'DECIMAL(18,2)',
  'amount':'DECIMAL(18,2)','s':'VARCHAR','s2':'VARCHAR','s2x':'VARCHAR','s3':'VARCHAR','b':'BOOLEAN','b2':'BOOLEAN','dt':'DATE','t':'TIMESTAMP','s4':'VARCHAR'})""")
out = {}
for it in req["items"]:
    try:
        rows = con.execute("SELECT rid FROM tbl WHERE " + it["expr"] + " ORDER BY rid").fetchall()
        out[it["key"]] = {"ids": [r[0] for r in rows]}
    except Exception as e:
        out[it["key"]] = {"err": str(e)}
print(json.dumps(out))
`
	return exec.Command(py, "-I", "-c", script) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
}

const sparkInstall = "brew install openjdk@17 apache-spark"

// sparkJavaHome picks the JDK for the Spark child. A set JAVA_HOME wins;
// otherwise the Homebrew openjdk@17 then @21 (the system java is unusable and
// the unversioned openjdk is JDK 26, which Spark 4.2 cannot bootstrap on).
func sparkJavaHome() string {
	if h := os.Getenv("JAVA_HOME"); h != "" {
		return h
	}
	for _, h := range []string{"/opt/homebrew/opt/openjdk@17", "/opt/homebrew/opt/openjdk@21"} {
		if st, err := os.Stat(filepath.Join(h, "bin", "java")); err == nil && !st.IsDir() {
			return h
		}
	}
	return ""
}

// locateSpark finds a way to run the Spark oracle, as refresh_conformance.sh
// finds its interpreter: SPARK_PYTHON, the Homebrew Spark's python directory,
// then pyspark importable from .bench-venv. The child gets JAVA_HOME and PATH
// from sparkJavaHome, and the venv python with Spark's python dir and the
// py4j zip on PYTHONPATH. Spark runs with its default ANSI mode (the
// conformance golden's reference), so 1/0, overflow and bad casts come back
// as per-expression errors. SQL_INVENTORY_SPARK_CMD overrides the whole thing
// with a program speaking the same JSON.
func locateSpark(venvPy string) (func() *exec.Cmd, string) {
	if fake := os.Getenv("SQL_INVENTORY_SPARK_CMD"); fake != "" {
		return func() *exec.Cmd { return exec.Command(fake) }, "" // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	}
	script, err := filepath.Abs("../../scripts/spark_filter_oracle.py")
	if err != nil {
		return nil, err.Error()
	}
	home := sparkJavaHome()
	env := os.Environ()
	if home != "" {
		env = append(env, "JAVA_HOME="+home, "PATH="+filepath.Join(home, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	javaCheck := exec.Command("java", "-version")
	javaCheck.Env = env
	if javaCheck.Run() != nil {
		return nil, "Spark oracle unavailable: no working Java (set JAVA_HOME, or have /opt/homebrew/opt/openjdk@17 or @21; JDK 26 is too new for Spark 4.2); install with: " + sparkInstall
	}
	skip := "Spark oracle unavailable (no pyspark found via SPARK_PYTHON, /opt/homebrew/opt/apache-spark/libexec/python or .bench-venv); install with: " + sparkInstall
	py := venvPy
	if _, err := os.Stat(py); err != nil {
		py = "python3"
	}
	sparkPy := os.Getenv("SPARK_PYTHON")
	if sparkPy == "" {
		sparkPy = "/opt/homebrew/opt/apache-spark/libexec/python"
	}
	if st, err := os.Stat(sparkPy); err == nil && st.IsDir() {
		py4j, _ := filepath.Glob(filepath.Join(sparkPy, "lib", "py4j-*-src.zip"))
		pp := sparkPy
		if len(py4j) > 0 {
			pp += string(os.PathListSeparator) + py4j[0]
		}
		if old := os.Getenv("PYTHONPATH"); old != "" {
			pp += string(os.PathListSeparator) + old
		}
		return func() *exec.Cmd {
			c := exec.Command(py, script) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
			c.Env = append(append([]string{}, env...), "PYTHONPATH="+pp)
			return c
		}, ""
	}
	if _, err := os.Stat(venvPy); err == nil {
		if exec.Command(venvPy, "-I", "-c", "import pyspark").Run() == nil { // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
			return func() *exec.Cmd {
				c := exec.Command(venvPy, script) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
				c.Env = env
				return c
			}, ""
		}
	}
	return nil, skip
}

// runOracle feeds the candidates to an oracle process as JSON on stdin and
// reads {key: {ids|err}} back. rewrite selects the DuckDB-flavoured text
// (c.oracle) over the expression as written, which is what Spark gets.
func runOracle(t *testing.T, cmd *exec.Cmd, cands []candidate, csvPath string, rewrite bool) map[string]oracleAnswer {
	t.Helper()
	type item struct {
		Key  string `json:"key"`
		Expr string `json:"expr"`
	}
	req := struct {
		CSV   string `json:"csv"`
		Items []item `json:"items"`
	}{CSV: csvPath}
	for _, c := range cands {
		text := c.expr
		if rewrite && c.oracle != "" {
			text = c.oracle
		}
		req.Items = append(req.Items, item{Key: c.expr, Expr: text})
	}
	body, _ := json.Marshal(req)
	cmd.Stdin = bytes.NewReader(body)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("oracle %v failed: %v\n%s", cmd.Args[0], err, stderr.String())
	}
	// JVM chatter can reach stdout; the answer is the last line.
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var parsed map[string]struct {
		IDs []int32 `json:"ids"`
		Err string  `json:"err"`
	}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &parsed); err != nil {
		t.Fatalf("oracle output: %v\n%s", err, raw)
	}
	out := map[string]oracleAnswer{}
	for k, v := range parsed {
		out[k] = oracleAnswer{IDs: v.IDs, Err: v.Err}
	}
	return out
}

// threeWay renders the Spark column and the DuckDB-vs-Spark flag of a row.
// engine is the engine's kept ids when it ran (haveEngine).
func threeWay(useDuck, useSpark bool, duck, spark oracleAnswer, engine []int32, haveEngine bool) (string, string) {
	if !useSpark {
		return "-", "-"
	}
	var sp string
	switch {
	case spark.Err != "":
		sp = "spark error: " + shortErr(fmt.Errorf("%s", spark.Err))
	case !haveEngine:
		sp = fmt.Sprintf("%d rows", len(spark.IDs))
	case sameIDs(spark.IDs, engine):
		sp = "match"
	default:
		sp = fmt.Sprintf("DIFF (engine %d rows, spark %d)", len(engine), len(spark.IDs))
	}
	if !useDuck {
		return sp, "-"
	}
	switch {
	case duck.Err != "" && spark.Err != "":
		return sp, "both error"
	case duck.Err != "" || spark.Err != "":
		return sp, "DUCKDB!=SPARK (one side errors)"
	case sameIDs(duck.IDs, spark.IDs):
		return sp, "same"
	}
	return sp, fmt.Sprintf("DUCKDB!=SPARK (duckdb %d rows, spark %d)", len(duck.IDs), len(spark.IDs))
}

// inventoryFrame builds the dataset in both forms. rid is the row's position,
// which is what the oracle's answer is compared by.
func inventoryFrame() (*frame.Frame, string) {
	fields := []frame.Field{
		{Name: "rid", Kind: frame.KindInt},
		{Name: "i", Kind: frame.KindInt},
		{Name: "a", Kind: frame.KindInt},
		{Name: "c", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat},
		frame.DecimalField("d", 18, 2),
		frame.DecimalField("d2", 18, 2),
		frame.DecimalField("amount", 18, 2),
		{Name: "s", Kind: frame.KindString},
		{Name: "s2", Kind: frame.KindString},
		{Name: "s2x", Kind: frame.KindString},
		{Name: "s3", Kind: frame.KindString},
		{Name: "b", Kind: frame.KindBool},
		{Name: "b2", Kind: frame.KindBool},
		{Name: "dt", Kind: frame.KindDate},
		{Name: "t", Kind: frame.KindTimestamp},
		{Name: "s4", Kind: frame.KindString},
	}
	const n = 60
	f := frame.NewSized(fields, n)
	var csv strings.Builder
	var names []string
	for _, fl := range fields {
		names = append(names, fl.Name)
	}
	csv.WriteString(strings.Join(names, ",") + "\n")

	strs := []string{"a1", "b2", "c3", "a10", "x_1", "xy1", "Abc", "b7", "a1", "z9"}
	nums := []string{"1", "5", "7", "12", "25", "100", "-3", "5"}
	x3 := []string{"x_1", "xy1", "x_ab", "a_1", "b", "xx1"}
	base := time.Date(2026, 4, 30, 12, 0, 0, 0, time.UTC)
	day0 := time.Date(2026, 4, 28, 0, 0, 0, 0, time.UTC)

	for r := 0; r < n; r++ {
		cells := make([]string, len(fields))
		put := func(col int, null bool, v frame.Value, text string) {
			if null {
				f.Col(col).AppendNull()
				cells[col] = ""
				return
			}
			f.Col(col).Append(v)
			cells[col] = text
		}
		put(0, false, frame.Int(int64(r)), strconv.Itoa(r))
		iv := int64((r*7)%200 - 100)
		put(1, r%7 == 3, frame.Int(iv), strconv.FormatInt(iv, 10))
		av := int64((r * 3) % 50)
		put(2, r%11 == 5, frame.Int(av), strconv.FormatInt(av, 10))
		cv := int64((r * 5) % 40)
		put(3, r%13 == 2, frame.Int(cv), strconv.FormatInt(cv, 10))
		fv := float64(r%9)*1.25 - 5
		put(4, r%10 == 4, frame.Float(fv), strconv.FormatFloat(fv, 'g', -1, 64))
		dc := int64((r * 137) % 3000)
		if r%8 == 1 {
			dc = 1234
		}
		if r%8 == 2 {
			dc = 150
		}
		put(5, r%9 == 6, frame.Decimal(dc, 2), centsText(dc))
		d2 := int64((r * 91) % 3000)
		put(6, r%12 == 4, frame.Decimal(d2, 2), centsText(d2))
		am := int64(r) * 12345
		if r%17 == 0 {
			am = 99999999999999
		}
		put(7, r%14 == 9, frame.Decimal(am, 2), centsText(am))
		sv := strs[r%len(strs)]
		put(8, r%12 == 7, frame.Str(sv), sv)
		nv := nums[r%len(nums)]
		put(9, r%9 == 2, frame.Str(nv), nv)
		xv := strs[(r*3+1)%len(strs)]
		put(10, r%15 == 6, frame.Str(xv), xv)
		x3v := x3[r%len(x3)]
		put(11, r%16 == 3, frame.Str(x3v), x3v)
		bv := r%3 == 0
		put(12, r%8 == 5, frame.Bool(bv), strconv.FormatBool(bv))
		b2 := r%2 == 0
		put(13, r%10 == 1, frame.Bool(b2), strconv.FormatBool(b2))
		dv := day0.AddDate(0, 0, r%8)
		put(14, r%10 == 9, frame.Date(dv), dv.Format("2006-01-02"))
		tv := base.Add(time.Duration(r) * 6 * time.Hour)
		put(15, r%11 == 8, frame.Time(tv), tv.Format("2006-01-02 15:04:05"))
		sv4 := s4Values[r%len(s4Values)]
		put(16, r%13 == 4, frame.Str(sv4), sv4)
		for k, c := range cells {
			if strings.ContainsAny(c, ",\"\n\r") {
				cells[k] = `"` + strings.ReplaceAll(c, `"`, `""`) + `"`
			}
		}
		csv.WriteString(strings.Join(cells, ",") + "\n")
	}
	return f, csv.String()
}

// s4Values is the column for the string-literal and regular-expression
// candidates: what tells Java's dialect from RE2 and from .NET's, and the
// readings of a backslash in a literal, apart. Line terminators, a
// backslash, non-ASCII letters and digits, the Kelvin sign (which a Unicode
// case fold would take for k), and a space that is not ASCII.
var s4Values = []string{
	"abc", "abc\n", "a\rb", "a\nb", `x\y1`, "xy1", "AB", "aa",
	"\u00e9a", "a1", "a\u0085b", "a\u2028b", "a\u0663", "a\u00a0b", "\u212a", "ab\r\n",
}

func centsText(c int64) string {
	neg := ""
	if c < 0 {
		neg, c = "-", -c
	}
	return fmt.Sprintf("%s%d.%02d", neg, c/100, c%100)
}
