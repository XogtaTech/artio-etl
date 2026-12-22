package predicate

// A tokenizer-aware pre-pass that turns the Spark predicate spellings the SQL
// parser (GoSQLX) cannot read into forms it can:
//
//   - string literals are decoded the way Spark's lexer decodes them and
//     written back in the one spelling GoSQLX reads (see normaliseStrings);
//   - `a IS [NOT] DISTINCT FROM b` and `a <=> b` become
//     __artio_distinct(a, b) / __artio_not_distinct(a, b);
//   - `a [NOT] RLIKE b` and `a [NOT] REGEXP b` become
//     __artio_rlike(a, b) / __artio_not_rlike(a, b);
//   - `x LIKE 'p' ESCAPE 'c'` becomes `x LIKE 'p''` where p' is the same
//     pattern spelled with the default backslash escape, and
//     `x LIKE <expression> ESCAPE 'c'` becomes __artio_like(x, expression, 'c')
//     (or __artio_not_like / __artio_ilike / __artio_not_ilike).
//
// The marker calls are recognised by compileCond and nowhere else; a marker
// name written by the user is refused. The scan reads the text as tokens, so
// a keyword inside a string literal, a quoted identifier or a comment is never
// touched.
//
// Operands follow Spark's grammar. IS [NOT] DISTINCT FROM, [NOT] RLIKE, LIKE
// and the other predicates take a whole valueExpression on each side: the
// comparison operators (and <=>) and arithmetic bind tighter, so
// `i = a IS DISTINCT FROM b` is `(i = a) IS DISTINCT FROM b` and
// `a IS DISTINCT FROM b = c` is `a IS DISTINCT FROM (b = c)`; AND, OR, NOT, a
// comma, an unmatched bracket and CASE's WHEN/THEN/ELSE end an operand, so
// BETWEEN's own AND does too. A second predicate in the same operand
// (`a IS DISTINCT FROM b IS DISTINCT FROM c`, which Spark refuses to parse) is
// refused. `<=>` is a comparison operator: left-associative with =, <, ...,
// so its left operand is the whole comparison chain to its left and its right
// operand is the single arithmetic value to its right; a comparison operator
// right after that value (`a <=> b = c`) is refused rather than guessed at.
//
// The predicate spellings are rewritten before <=> so that a <=> inside an
// operand is rewritten within the argument list it ends up in, and the
// comparison and marker calls in an operand are read by compileMarkerOperand.

import (
	"fmt"
	"strings"
	"unicode"
)

type tokKind int

const (
	tkWord tokKind = iota
	tkString
	tkQuoted // `identifier` or "string": opaque
	tkNumber
	tkOp
	tkOpen
	tkClose
	tkComma
)

type token struct {
	kind       tokKind
	text       string
	start, end int
}

func (t token) is(word string) bool { return t.kind == tkWord && strings.EqualFold(t.text, word) }

func tokenize(s string) ([]token, error) {
	var out []token
	rs := []rune(s)
	// byte offsets for slicing the original string
	offs := make([]int, len(rs)+1)
	pos := 0
	for i, r := range rs {
		offs[i] = pos
		pos += len(string(r))
	}
	offs[len(rs)] = pos
	i := 0
	for i < len(rs) {
		r := rs[i]
		switch {
		case unicode.IsSpace(r):
			i++
		case r == '-' && i+1 < len(rs) && rs[i+1] == '-':
			for i < len(rs) && rs[i] != '\n' {
				i++
			}
		case r == '/' && i+1 < len(rs) && rs[i+1] == '*':
			j := i + 2
			for j+1 < len(rs) && !(rs[j] == '*' && rs[j+1] == '/') {
				j++
			}
			if j+1 >= len(rs) {
				return nil, fmt.Errorf("UNSUPPORTED_FILTER: unterminated comment")
			}
			i = j + 2
		case r == '\'' || r == '"' || r == '`':
			j := i + 1
			for {
				if j >= len(rs) {
					return nil, fmt.Errorf("UNSUPPORTED_FILTER: unterminated quoted text")
				}
				if rs[j] == '\\' && r != '`' {
					j += 2
					continue
				}
				if rs[j] == r {
					if j+1 < len(rs) && rs[j+1] == r {
						j += 2
						continue
					}
					break
				}
				j++
			}
			kind := tkQuoted
			if r == '\'' {
				kind = tkString
			}
			out = append(out, token{kind, string(rs[i : j+1]), offs[i], offs[j+1]})
			i = j + 1
		case unicode.IsLetter(r) || r == '_':
			j := i + 1
			for j < len(rs) && (unicode.IsLetter(rs[j]) || unicode.IsDigit(rs[j]) || rs[j] == '_' || rs[j] == '$' ||
				(rs[j] == '.' && j+1 < len(rs) && (unicode.IsLetter(rs[j+1]) || rs[j+1] == '_'))) {
				j++
			}
			out = append(out, token{tkWord, string(rs[i:j]), offs[i], offs[j]})
			i = j
		case unicode.IsDigit(r) || (r == '.' && i+1 < len(rs) && unicode.IsDigit(rs[i+1])):
			j := i + 1
			for j < len(rs) && (unicode.IsLetter(rs[j]) || unicode.IsDigit(rs[j]) || rs[j] == '.' || rs[j] == '_') {
				j++
			}
			out = append(out, token{tkNumber, string(rs[i:j]), offs[i], offs[j]})
			i = j
		case r == '(':
			out = append(out, token{tkOpen, "(", offs[i], offs[i+1]})
			i++
		case r == ')':
			out = append(out, token{tkClose, ")", offs[i], offs[i+1]})
			i++
		case r == ',':
			out = append(out, token{tkComma, ",", offs[i], offs[i+1]})
			i++
		default:
			n := 1
			for _, op := range []string{"<=>", "<>", "!=", "==", "<=", ">=", "||", "&&"} {
				if strings.HasPrefix(string(rs[i:min(i+len(op), len(rs))]), op) {
					n = len(op)
					break
				}
			}
			out = append(out, token{tkOp, string(rs[i : i+n]), offs[i], offs[i+n]})
			i += n
		}
	}
	return out, nil
}

const markerPrefix = "__artio_"

var (
	markerDistinct    = markerPrefix + "distinct"
	markerNotDistinct = markerPrefix + "not_distinct"
	markerRlike       = markerPrefix + "rlike"
	markerNotRlike    = markerPrefix + "not_rlike"
)

func isMarker(name string) bool { return strings.HasPrefix(strings.ToLower(name), markerPrefix) }

// rewriteSQL applies the pre-pass. It returns the text unchanged when none of
// the spellings occur.
func rewriteSQL(text string) (string, error) {
	toks, err := tokenize(text)
	if err != nil {
		return "", err
	}
	hasWork, hasBackslash := false, false
	for _, t := range toks {
		switch {
		case t.kind == tkWord && isMarker(t.text):
			return "", fmt.Errorf("UNSUPPORTED_FILTER: the name %q is reserved", t.text)
		case t.kind == tkString && strings.Contains(t.text, `\`):
			hasBackslash = true
		case t.is("ESCAPE"), t.is("DISTINCT"), t.is("RLIKE"), t.is("REGEXP"), t.kind == tkOp && t.text == "<=>":
			hasWork = true
		}
	}
	if hasBackslash {
		if text, err = normaliseStrings(text, toks); err != nil {
			return "", err
		}
		if toks, err = tokenize(text); err != nil {
			return "", err
		}
	}
	if !hasWork {
		return text, nil
	}
	if text, err = rewriteEscapes(text, toks); err != nil {
		return "", err
	}
	for {
		if toks, err = tokenize(text); err != nil {
			return "", err
		}
		next, changed, err := rewriteOneOperator(text, toks)
		if err != nil {
			return "", err
		}
		if !changed {
			return text, nil
		}
		text = next
	}
}

// ---- string literals --------------------------------------------------------

// normaliseStrings rewrites every single-quoted literal that contains a
// backslash into the one spelling GoSQLX reads without complaint: the text
// Spark's lexer makes of it, with only `”` for a quote and `\\` for a
// backslash. GoSQLX refuses a backslash before most characters ('x\y'),
// where Spark's lexer (unescapeSQLString) accepts any of them:
//
//	\0 .. \177 (three octal digits, first 0 or 1), and \0   the character
//	\b \n \r \t \Z (0x1A)                                   the control character
//	\uXXXX, \UXXXXXXXX                                      that code point
//	\' \" \\                                                  the character itself
//	\% \_                                                     both characters, backslash kept
//	a backslash before anything else                         dropped
//
// The last rule is the one that matters: Spark reads 'x\y%' as 'xy%', so
// `s LIKE 'x\y%'` is an ordinary pattern there, not an escape of y. The
// forms were checked against the oracle one by one (the unit test in
// rewrite_test.go lists them). A surrogate or out-of-range \u / \U is
// refused: Spark builds a UTF-16 string from it that this engine's UTF-8
// strings cannot hold.
func normaliseStrings(text string, toks []token) (string, error) {
	for i := len(toks) - 1; i >= 0; i-- {
		t := toks[i]
		if t.kind != tkString || !strings.Contains(t.text, `\`) {
			continue
		}
		dec, err := decodeSparkString(t.text[1 : len(t.text)-1])
		if err != nil {
			return "", err
		}
		text = text[:t.start] + encodeLiteral(dec) + text[t.end:]
	}
	return text, nil
}

func isHex(r rune) bool {
	return r >= '0' && r <= '9' || r >= 'a' && r <= 'f' || r >= 'A' && r <= 'F'
}

func hexVal(rs []rune) int64 {
	var v int64
	for _, r := range rs {
		switch {
		case r >= '0' && r <= '9':
			v = v<<4 | int64(r-'0')
		case r >= 'a' && r <= 'f':
			v = v<<4 | int64(r-'a'+10)
		default:
			v = v<<4 | int64(r-'A'+10)
		}
	}
	return v
}

// decodeSparkString is the body of a quoted literal (quotes stripped) as Spark
// reads it.
func decodeSparkString(body string) (string, error) {
	rs := []rune(body)
	var b strings.Builder
	allHex := func(from, n int) bool {
		if from+n > len(rs) {
			return false
		}
		for _, r := range rs[from : from+n] {
			if !isHex(r) {
				return false
			}
		}
		return true
	}
	for i := 0; i < len(rs); i++ {
		r := rs[i]
		switch {
		case r == '\'' && i+1 < len(rs) && rs[i+1] == '\'':
			b.WriteByte('\'')
			i++
		case r != '\\' || i+1 >= len(rs):
			b.WriteRune(r)
		default:
			n := rs[i+1]
			i++
			switch {
			case (n == '0' || n == '1') && i+2 < len(rs) && rs[i+1] >= '0' && rs[i+1] <= '7' && rs[i+2] >= '0' && rs[i+2] <= '7':
				b.WriteRune((n-'0')<<6 | (rs[i+1]-'0')<<3 | (rs[i+2] - '0'))
				i += 2
			case n == '0':
				b.WriteRune(0)
			case n == 'b':
				b.WriteRune(8)
			case n == 'n':
				b.WriteRune('\n')
			case n == 'r':
				b.WriteRune('\r')
			case n == 't':
				b.WriteRune('\t')
			case n == 'Z':
				b.WriteRune(0x1a)
			case n == '%' || n == '_':
				b.WriteRune('\\')
				b.WriteRune(n)
			case (n == 'u' && allHex(i+1, 4)) || (n == 'U' && allHex(i+1, 8)):
				w := 4
				if n == 'U' {
					w = 8
				}
				cp := hexVal(rs[i+1 : i+1+w])
				if cp > int64(unicode.MaxRune) || (cp >= 0xd800 && cp <= 0xdfff) {
					return "", fmt.Errorf("UNSUPPORTED_FILTER: the escape \\%c%s in a string literal is not a Unicode scalar value; write the character itself", n, string(rs[i+1:i+1+w]))
				}
				b.WriteRune(rune(cp)) // #nosec G115 -- cp <= unicode.MaxRune is checked above
				i += w
			default:
				// \\ \' \" and every other character: the character, backslash dropped.
				b.WriteRune(n)
			}
		}
	}
	return b.String(), nil
}

// encodeLiteral spells a decoded string as a GoSQLX literal.
func encodeLiteral(s string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for _, r := range s {
		switch r {
		case '\'':
			b.WriteString("''")
		case '\\':
			b.WriteString(`\\`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// ---- ESCAPE ---------------------------------------------------------------

var likeMarkers = map[string]struct{ not, fold bool }{
	markerPrefix + "like": {false, false}, markerPrefix + "not_like": {true, false},
	markerPrefix + "ilike": {false, true}, markerPrefix + "not_ilike": {true, true},
}

func likeMarkerName(not, fold bool) string {
	name := "like"
	if fold {
		name = "ilike"
	}
	if not {
		name = "not_" + name
	}
	return markerPrefix + name
}

// decodeQuoted reads a normalised literal token (see normaliseStrings): `”` is
// a quote and a doubled backslash is one backslash.
func decodeQuoted(tok string) string {
	body := []rune(tok[1 : len(tok)-1])
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		if (body[i] == '\'' || body[i] == '\\') && i+1 < len(body) && body[i+1] == body[i] {
			i++
		}
		b.WriteRune(body[i])
	}
	return b.String()
}

func rewriteEscapes(text string, toks []token) (string, error) {
	for i := len(toks) - 1; i >= 0; i-- {
		if !toks[i].is("ESCAPE") {
			continue
		}
		bad := func() error {
			return fmt.Errorf("UNSUPPORTED_FILTER: ESCAPE is supported as `x LIKE pattern ESCAPE 'c'` with a one-character literal")
		}
		if i < 2 || i+1 >= len(toks) || toks[i+1].kind != tkString {
			return "", bad()
		}
		esc := toks[i+1]
		likeIdx := -1
		for j, depth := i-1, 0; j >= 0 && likeIdx < 0; j-- {
			t := toks[j]
			switch {
			case t.kind == tkClose:
				depth++
			case t.kind == tkOpen:
				if depth == 0 {
					return "", bad()
				}
				depth--
			case depth > 0:
			case t.is("LIKE") || t.is("ILIKE"):
				likeIdx = j
			case t.kind == tkComma, t.kind == tkWord && (stopWords[strings.ToUpper(t.text)] || cmpWords[strings.ToUpper(t.text)]),
				t.kind == tkOp && cmpOps[t.text]:
				return "", bad()
			}
		}
		if likeIdx < 1 || likeIdx == i-1 {
			return "", bad()
		}
		escBody := decodeQuoted(esc.text)
		escRunes := []rune(escBody)
		if len(escRunes) != 1 || escBody == "'" || escBody == "%" || escBody == "_" {
			return "", fmt.Errorf("UNSUPPORTED_FILTER: ESCAPE needs a single character other than %% _ and ', saw %s", esc.text)
		}
		ec := escRunes[0]
		fold := toks[likeIdx].is("ILIKE")
		if i-1 == likeIdx+1 && toks[i-1].kind == tkString {
			// A literal pattern: restate it with the default escape so the rest
			// of the pipeline (and source pushdown) sees an ordinary LIKE.
			pat := toks[i-1]
			var repl string
			if ec == '\\' {
				repl = pat.text // the default escape: the clause says nothing new
			} else {
				rs := []rune(decodeQuoted(pat.text))
				var b strings.Builder
				for k := 0; k < len(rs); k++ {
					r := rs[k]
					switch {
					case r == ec:
						if k+1 >= len(rs) {
							return "", fmt.Errorf("INVALID_FORMAT.ESC_AT_THE_END: the escape character %q ends the LIKE pattern", escBody)
						}
						k++
						n := rs[k]
						if n != '%' && n != '_' && n != ec {
							return "", fmt.Errorf("INVALID_FORMAT.ESC_IN_THE_MIDDLE: the escape character %q cannot precede %q in a LIKE pattern", escBody, string(n))
						}
						if n == ec {
							b.WriteRune(n) // the escape escaping itself is just that character
						} else {
							b.WriteRune('\\')
							b.WriteRune(n)
						}
					case r == '\\':
						// an ordinary character once the escape is another one: escape it
						// for the default escape that the rewritten pattern uses
						b.WriteString(`\\`)
					default:
						b.WriteRune(r)
					}
				}
				repl = encodeLiteral(b.String())
			}
			text = text[:pat.start] + repl + text[esc.end:]
			// Offsets after pat.start moved, but every later ESCAPE was handled
			// first (right to left), so the earlier tokens are still valid.
			continue
		}
		// A pattern that is not a literal (a column, a function): the escape
		// cannot be folded into the text, so the whole predicate becomes a
		// marker call that carries the escape character.
		if err := plainOperand(toks[likeIdx+1 : i]); err != nil {
			return "", err
		}
		first := likeIdx
		not := toks[likeIdx-1].is("NOT")
		if not {
			first = likeIdx - 1
		}
		lo, err := leftBoundary(toks, first)
		if err != nil {
			return "", err
		}
		if lo >= first {
			return "", fmt.Errorf("UNSUPPORTED_FILTER: LIKE near offset %d is missing its subject", toks[likeIdx].start)
		}
		subj := text[toks[lo].start:toks[first-1].end]
		pat := text[toks[likeIdx+1].start:toks[i-1].end]
		repl := likeMarkerName(not, fold) + "(" + subj + ", " + pat + ", " + encodeLiteral(escBody) + ")"
		text = text[:toks[lo].start] + repl + text[esc.end:]
	}
	return text, nil
}

// plainOperand checks that a run of tokens is one operand: brackets balance
// and, outside brackets and CASE, no connective, predicate word, comparison
// operator or comma appears in it.
func plainOperand(run []token) error {
	depth, cases := 0, 0
	for _, t := range run {
		switch {
		case t.kind == tkOpen:
			depth++
		case t.kind == tkClose:
			depth--
			if depth < 0 {
				return fmt.Errorf("UNSUPPORTED_FILTER: unbalanced brackets near offset %d", t.start)
			}
		case depth > 0:
		case t.is("CASE"):
			cases++
		case t.is("END"):
			cases--
		case cases > 0:
		case t.kind == tkComma, t.kind == tkWord && (stopWords[strings.ToUpper(t.text)] || cmpWords[strings.ToUpper(t.text)] ||
			t.is("WHEN") || t.is("THEN") || t.is("ELSE")), t.kind == tkOp && cmpOps[t.text]:
			return ambiguous(t)
		}
	}
	return nil
}

// ---- binary predicate spellings -----------------------------------------------

// cmpWords are the predicate words: one valueExpression may carry at most one
// of them, so meeting a second while looking for an operand is ambiguity.
var cmpWords = map[string]bool{
	"IS": true, "LIKE": true, "ILIKE": true, "RLIKE": true, "REGEXP": true, "IN": true,
	"BETWEEN": true, "ESCAPE": true, "DISTINCT": true,
}

// cmpOps are Spark's comparison operators; they and arithmetic belong to the
// valueExpression that a predicate takes as its operand.
var cmpOps = map[string]bool{"=": true, "==": true, "<>": true, "!=": true, "<": true, ">": true, "<=": true, ">=": true, "<=>": true}
var stopWords = map[string]bool{"AND": true, "OR": true, "NOT": true}

// rewriteOneOperator rewrites the rightmost predicate spelling (IS [NOT]
// DISTINCT FROM, RLIKE, REGEXP), and when there is none the rightmost <=>.
func rewriteOneOperator(text string, toks []token) (string, bool, error) {
	op, opLo, opHi := "", -1, -1
	for i := len(toks) - 1; i >= 0 && op == ""; i-- {
		t := toks[i]
		switch {
		case t.is("DISTINCT") && i >= 1 && i+1 < len(toks) && toks[i+1].is("FROM") && toks[i-1].is("IS"):
			op, opLo, opHi = markerDistinct, i-1, i+1
		case t.is("DISTINCT") && i >= 2 && i+1 < len(toks) && toks[i+1].is("FROM") && toks[i-1].is("NOT") && toks[i-2].is("IS"):
			op, opLo, opHi = markerNotDistinct, i-2, i+1
		case t.is("RLIKE") || t.is("REGEXP"):
			if i >= 1 && toks[i-1].is("NOT") {
				op, opLo, opHi = markerNotRlike, i-1, i
			} else {
				op, opLo, opHi = markerRlike, i, i
			}
		}
	}
	predicate := op != ""
	if !predicate {
		for i := len(toks) - 1; i >= 0; i-- {
			if toks[i].kind == tkOp && toks[i].text == "<=>" {
				op, opLo, opHi = markerNotDistinct, i, i
				break
			}
		}
	}
	if op == "" {
		for _, t := range toks {
			if t.is("DISTINCT") {
				return "", false, fmt.Errorf("UNSUPPORTED_FILTER: DISTINCT has no meaning inside a filter expression except as IS [NOT] DISTINCT FROM")
			}
		}
		return text, false, nil
	}
	lo, err := leftBoundary(toks, opLo)
	if err != nil {
		return "", false, err
	}
	hi, err := rightBoundary(toks, opHi, predicate)
	if err != nil {
		return "", false, err
	}
	if lo >= opLo || hi <= opHi {
		return "", false, fmt.Errorf("UNSUPPORTED_FILTER: the operator near offset %d is missing an operand", toks[opLo].start)
	}
	l := text[toks[lo].start:toks[opLo-1].end]
	r := text[toks[opHi+1].start:toks[hi].end]
	return text[:toks[lo].start] + op + "(" + l + ", " + r + ")" + text[toks[hi].end:], true, nil
}

// leftBoundary returns the index of the first token of the left operand of the
// operator that starts at toks[opLo]. Comparison operators belong to the
// operand (they bind tighter than every predicate and, being left-associative,
// also tighter than <=> to their right); a predicate word does not.
func leftBoundary(toks []token, opLo int) (int, error) {
	depth, cases := 0, 0
	j := opLo - 1
	for ; j >= 0; j-- {
		t := toks[j]
		switch {
		case t.kind == tkClose:
			depth++
		case t.kind == tkOpen:
			if depth == 0 {
				return j + 1, nil
			}
			depth--
		case depth > 0:
		case t.is("END"):
			cases++
		case t.is("CASE"):
			if cases == 0 {
				return j + 1, nil
			}
			cases--
		case cases > 0:
		case t.kind == tkComma, t.kind == tkWord && (stopWords[strings.ToUpper(t.text)] ||
			t.is("WHEN") || t.is("THEN") || t.is("ELSE")):
			return j + 1, nil
		case t.kind == tkWord && cmpWords[strings.ToUpper(t.text)]:
			return 0, ambiguous(t)
		}
	}
	return j + 1, nil
}

// rightBoundary returns the index of the last token of the right operand. For a
// predicate the operand is a whole valueExpression, comparisons included; for
// <=> it is the single value up to the next comparison operator, and meeting
// one (`a <=> b = c`) is refused.
func rightBoundary(toks []token, opHi int, predicate bool) (int, error) {
	depth, cases := 0, 0
	j := opHi + 1
	for ; j < len(toks); j++ {
		t := toks[j]
		switch {
		case t.kind == tkOpen:
			depth++
		case t.kind == tkClose:
			if depth == 0 {
				return j - 1, nil
			}
			depth--
		case depth > 0:
		case t.is("CASE"):
			cases++
		case t.is("END"):
			if cases == 0 {
				return j - 1, nil
			}
			cases--
		case cases > 0:
		case t.kind == tkComma, t.kind == tkWord && (stopWords[strings.ToUpper(t.text)] ||
			t.is("WHEN") || t.is("THEN") || t.is("ELSE")):
			return j - 1, nil
		case t.kind == tkWord && cmpWords[strings.ToUpper(t.text)], !predicate && t.kind == tkOp && cmpOps[t.text]:
			return 0, ambiguous(t)
		}
	}
	return j - 1, nil
}

func ambiguous(t token) error {
	return fmt.Errorf("UNSUPPORTED_FILTER: %q next to IS [NOT] DISTINCT FROM, <=>, RLIKE or ESCAPE makes the grouping ambiguous; add parentheses", t.text)
}

// TokenKind is what a Token is, as this engine's tokenizer reads a filter.
type TokenKind int

const (
	TokenWord     TokenKind = TokenKind(tkWord)
	TokenString   TokenKind = TokenKind(tkString) // '...'
	TokenQuoted   TokenKind = TokenKind(tkQuoted) // `...` or "...": a name
	TokenNumber   TokenKind = TokenKind(tkNumber)
	TokenOperator TokenKind = TokenKind(tkOp)
	TokenOpen     TokenKind = TokenKind(tkOpen)
	TokenClose    TokenKind = TokenKind(tkClose)
	TokenComma    TokenKind = TokenKind(tkComma)
)

// Token is one token of a filter with its byte offsets. Comments and
// whitespace are not tokens.
type Token struct {
	Kind       TokenKind
	Text       string
	Start, End int
}

// Tokenize reads s as Compile does, so a caller that substitutes into a filter
// (guards.ExpandFilter) sees the strings, quoted names and comments the
// engine will see.
func Tokenize(s string) ([]Token, error) {
	toks, err := tokenize(s)
	if err != nil {
		return nil, err
	}
	out := make([]Token, len(toks))
	for i, t := range toks {
		out[i] = Token{Kind: TokenKind(t.kind), Text: t.text, Start: t.start, End: t.end}
	}
	return out, nil
}
