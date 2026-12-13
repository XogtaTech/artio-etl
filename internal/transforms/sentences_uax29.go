package transforms

// sentences(str[, lang[, country]]) splits text into sentences and each
// sentence into words, answering array<array<string>>.
//
// Segmentation follows Unicode Standard Annex #29 (Unicode Text Segmentation):
// sentence boundaries by its Sentence Boundary rules, word boundaries inside
// each sentence by its Word Boundary rules, through
// github.com/clipperhouse/uax29 (MIT), which implements both for Unicode 17
// and is tested against the Unicode Consortium's SentenceBreakTest.txt and
// WordBreakTest.txt. A word is a word-boundary segment that contains a letter
// or a decimal digit; whitespace, punctuation and symbol segments are dropped.
//
// UAX #29 is locale-independent, so lang and country are accepted, may be
// null, and do not change the answer. Spark's sentences() uses the JVM's
// locale break iterators instead, and the two disagree on some inputs: line
// feeds, hyphens, currency and percent signs, CJK and South-East Asian
// scripts. docs/SPARK-DIFFERENCES.md lists them; CLEANROOM.md in this
// directory records how this file was written.

import (
	"fmt"
	"unicode"

	"github.com/clipperhouse/uax29/v2/sentences"
	"github.com/clipperhouse/uax29/v2/words"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func init() {
	register("sentences", "string", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) > 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: sentences takes a string and at most a language and a country, got %d arguments", 1+len(args))
		}
		return sentencesValue(splitSentences(castToString(o).S)), nil
	})
}

// splitSentences is the segmentation itself: every UAX #29 sentence, in
// order, holding its words. A sentence with no words (only spaces or
// punctuation) is kept as an empty list, which is what Spark answers too.
func splitSentences(text string) [][]string {
	out := [][]string{}
	ss := sentences.FromString(text)
	for ss.Next() {
		ws := []string{}
		w := words.FromString(ss.Value())
		for w.Next() {
			if tok := w.Value(); hasLetterOrDigit(tok) {
				ws = append(ws, tok)
			}
		}
		out = append(out, ws)
	}
	return out
}

// hasLetterOrDigit reports whether a word segment is a word: it holds a
// letter (general category L) or a decimal digit (Nd).
func hasLetterOrDigit(s string) bool {
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return true
		}
	}
	return false
}

// sentencesValue builds the array<array<string>> value.
func sentencesValue(ss [][]string) frame.Value {
	str := frame.Field{Kind: frame.KindString}
	inner := frame.Field{Kind: frame.KindList, Elem: &str}
	vals := make([]frame.Value, len(ss))
	for i, s := range ss {
		ws := make([]frame.Value, len(s))
		for j, w := range s {
			ws[j] = frame.Str(w)
		}
		vals[i] = listValueTyped(ws, &str)
	}
	return listValueTyped(vals, &inner)
}
