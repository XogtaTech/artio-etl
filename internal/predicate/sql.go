package predicate

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// SQL renders the compiled tree as a WHERE-clause fragment: comparisons,
// AND/OR with parentheses where precedence needs them, IN lists, BETWEEN,
// LIKE and null tests. Literals are escaped; identifiers are validated —
// a column name that could close the identifier is refused rather than
// interpolated.
//
// The rendered text composes into source queries: JDBC reads append it to
// their SELECT, which is how a declared filter reaches the database instead
// of filtering rows after they landed.

var safeIdent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.]*$`)

func (e *Expr) SQL() (string, error) {
	root, err := e.Root()
	if err != nil {
		return "", err
	}
	return renderNode(root, false)
}

// renderNode renders one node. forParser says the text will be read by this
// package's own parser rather than sent to a database: this parser (like
// Spark's) reads a backslash inside a string literal as an escape, so it must
// be doubled to survive, where a database receives it as written.
func renderNode(n FilterNode, forParser bool) (string, error) {
	switch t := n.(type) {
	case *AndNode:
		l, r, err := renderBoth(t.Left, t.Right, forParser)
		if err != nil {
			return "", err
		}
		return "(" + l + " AND " + r + ")", nil
	case *OrNode:
		l, r, err := renderBoth(t.Left, t.Right, forParser)
		if err != nil {
			return "", err
		}
		return "(" + l + " OR " + r + ")", nil
	case *NotNode:
		inner, err := renderNode(t.Child, forParser)
		if err != nil {
			return "", err
		}
		return "(NOT " + inner + ")", nil
	case *CompareNode:
		col, err := renderIdent(t.Column)
		if err != nil {
			return "", err
		}
		lit, err := sqlLiteral(t.Lit, t.LitKind, forParser)
		if err != nil {
			return "", err
		}
		return col + " " + t.Op + " " + lit, nil
	case *NullNode:
		col, err := renderIdent(t.Column)
		if err != nil {
			return "", err
		}
		if t.Negated {
			return col + " IS NOT NULL", nil
		}
		return col + " IS NULL", nil
	case *InNode:
		col, err := renderIdent(t.Column)
		if err != nil {
			return "", err
		}
		lits := make([]string, 0, len(t.Values))
		for i, v := range t.Values {
			lit, err := sqlLiteral(v, kindAt(t.Kinds, i), forParser)
			if err != nil {
				return "", err
			}
			lits = append(lits, lit)
		}
		op := "IN"
		if t.Negated {
			op = "NOT IN"
		}
		return col + " " + op + " (" + strings.Join(lits, ", ") + ")", nil
	case *BetweenNode:
		col, err := renderIdent(t.Column)
		if err != nil {
			return "", err
		}
		lo, err := sqlLiteral(t.Low, t.LowKind, forParser)
		if err != nil {
			return "", err
		}
		hi, err := sqlLiteral(t.High, t.HighKind, forParser)
		if err != nil {
			return "", err
		}
		op := "BETWEEN"
		if t.Negated {
			op = "NOT BETWEEN"
		}
		return col + " " + op + " " + lo + " AND " + hi, nil
	case *LikeNode:
		col, err := renderIdent(t.Column)
		if err != nil {
			return "", err
		}
		pat, err := sqlLiteral(t.Pattern, LitString, forParser)
		if err != nil {
			return "", err
		}
		if t.Negated {
			return col + " NOT LIKE " + pat, nil
		}
		return col + " LIKE " + pat, nil
	}
	return "", fmt.Errorf("UNSUPPORTED_FILTER: cannot render %T as SQL", n)
}

func renderBoth(l, r FilterNode, forParser bool) (string, string, error) {
	ls, err := renderNode(l, forParser)
	if err != nil {
		return "", "", err
	}
	rs, err := renderNode(r, forParser)
	if err != nil {
		return "", "", err
	}
	return ls, rs, nil
}

func renderIdent(name string) (string, error) {
	if !safeIdent.MatchString(name) {
		return "", fmt.Errorf(
			"INVALID_IDENTIFIER: %q cannot be used in a pushed-down filter", name)
	}
	return name, nil
}

func kindAt(kinds []LitKind, i int) LitKind {
	if i < len(kinds) {
		return kinds[i]
	}
	return LitString
}

func sqlLiteral(text string, kind LitKind, forParser bool) (string, error) {
	switch {
	case kind.IsNumeric():
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return "", fmt.Errorf("INVALID_LITERAL: %q claims to be numeric", text)
		}
		return text, nil
	case kind == LitBool:
		if text != "true" && text != "false" {
			return "", fmt.Errorf("INVALID_LITERAL: %q claims to be boolean", text)
		}
		return strings.ToUpper(text), nil
	}
	if forParser {
		text = strings.ReplaceAll(text, `\`, `\\`)
	}
	return "'" + strings.ReplaceAll(text, "'", "''") + "'", nil
}
