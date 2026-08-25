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
	return renderNode(root)
}

func renderNode(n FilterNode) (string, error) {
	switch t := n.(type) {
	case *AndNode:
		l, r, err := renderBoth(t.Left, t.Right)
		if err != nil {
			return "", err
		}
		return "(" + l + " AND " + r + ")", nil
	case *OrNode:
		l, r, err := renderBoth(t.Left, t.Right)
		if err != nil {
			return "", err
		}
		return "(" + l + " OR " + r + ")", nil
	case *NotNode:
		inner, err := renderNode(t.Child)
		if err != nil {
			return "", err
		}
		return "(NOT " + inner + ")", nil
	case *CompareNode:
		col, err := renderIdent(t.Column)
		if err != nil {
			return "", err
		}
		lit, err := sqlLiteral(t.Lit, t.IsNum)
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
		for _, v := range t.Values {
			lit, err := sqlLiteral(v, isNumericText(v))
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
		lo, err := sqlLiteral(t.Low, isNumericText(t.Low))
		if err != nil {
			return "", err
		}
		hi, err := sqlLiteral(t.High, isNumericText(t.High))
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
		pat := "'" + strings.ReplaceAll(t.Pattern, "'", "''") + "'"
		if t.Negated {
			return col + " NOT LIKE " + pat, nil
		}
		return col + " LIKE " + pat, nil
	}
	return "", fmt.Errorf("UNSUPPORTED_FILTER: cannot render %T as SQL", n)
}

func renderBoth(l, r FilterNode) (string, string, error) {
	ls, err := renderNode(l)
	if err != nil {
		return "", "", err
	}
	rs, err := renderNode(r)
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

func sqlLiteral(text string, numeric bool) (string, error) {
	if numeric {
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return "", fmt.Errorf("INVALID_LITERAL: %q claims to be numeric", text)
		}
		return text, nil
	}
	return "'" + strings.ReplaceAll(text, "'", "''") + "'", nil
}

func isNumericText(s string) bool {
	_, err := strconv.ParseFloat(s, 64)
	return err == nil
}
