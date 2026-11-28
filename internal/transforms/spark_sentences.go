package transforms

// sentences(str[, language[, country]]) is Spark's java.text.BreakIterator
// pipeline: split the string into sentences with the sentence instance, split
// each sentence into words with the word instance, and keep the words whose
// first UTF-16 unit is a letter or a digit.
//
// The break rules are not reimplemented. The JDK compiles its rules into a
// state table at build time (sun/text/resources/{Sentence,Word}BreakIteratorData)
// and RuleBasedBreakIterator walks it; breakdata/*.bin is that table, taken
// from OpenJDK 17 (GPLv2 with the Classpath Exception), and breaker below is a
// port of RuleBasedBreakIterator.handleNext over it. Where the JDK decides an
// abbreviation does or does not end a sentence, this decides the same way,
// because it is the same table.
//
// The locale is accepted and ignored: the JDK uses these tables for every
// language except Thai words, which go through a dictionary this does not
// carry. sentences(thai_text, 'th') is the one known divergence.

import (
	_ "embed"
	"encoding/binary"
	"fmt"
	"unicode"
	"unicode/utf16"

	"github.com/xogtatech/artio-etl/internal/frame"
)

//go:embed breakdata/sentence.bin
var sentenceRules []byte

//go:embed breakdata/word.bin
var wordRules []byte

const breakDone = -1

type breaker struct {
	stateTable []int16
	endStates  []bool
	lookahead  []bool
	numCats    int
	bmpIndex   [512]int16
	bmpData    []byte
	supp       []int32
}

func newBreaker(data []byte) *breaker {
	if len(data) < 12 || string(data[:7]) != "BIdata\x00" || data[7] != 1 {
		panic("transforms: corrupt break rule data")
	}
	p := 12 // label, version, int length
	i32 := func() int {
		v := int(int32(binary.BigEndian.Uint32(data[p:])))
		p += 4
		return v
	}
	stateLen, backLen, endLen, lookLen := i32(), i32(), i32(), i32()
	bmpLen, suppLen, addLen := i32(), i32(), i32()
	p += 8 // checksum
	b := &breaker{}
	b.stateTable = make([]int16, stateLen)
	for i := range b.stateTable {
		b.stateTable[i] = int16(binary.BigEndian.Uint16(data[p:]))
		p += 2
	}
	p += 2 * backLen // the backwards table is only for previous()
	b.endStates = make([]bool, endLen)
	for i := range b.endStates {
		b.endStates[i] = data[p] == 1
		p++
	}
	b.lookahead = make([]bool, lookLen)
	for i := range b.lookahead {
		b.lookahead[i] = data[p] == 1
		p++
	}
	for i := range b.bmpIndex {
		b.bmpIndex[i] = int16(binary.BigEndian.Uint16(data[p:]))
		p += 2
	}
	b.bmpData = data[p : p+bmpLen]
	p += bmpLen
	b.supp = make([]int32, suppLen)
	for i := range b.supp {
		b.supp[i] = int32(binary.BigEndian.Uint32(data[p:]))
		p += 4
	}
	_ = addLen
	b.numCats = stateLen / endLen
	return b
}

// category is RuleBasedBreakIterator.lookupCategory; -1 is IGNORE.
func (b *breaker) category(c int) int {
	if c < 0x10000 {
		v := int8(b.bmpData[int(uint16(b.bmpIndex[c>>7]))+(c&127)])
		return int(v)
	}
	i, j := 0, len(b.supp)-1
	for {
		k := (i + j) / 2
		start, end := int(b.supp[k]>>8), int(b.supp[k+1]>>8)
		switch {
		case c < start:
			j = k
		case c > end-1:
			i = k
		default:
			v := int(b.supp[k] & 0xFF)
			if v == 0xFF {
				return -1
			}
			return v
		}
	}
}

// cpAt is the code point at unit index i and how many units it takes. A
// U+FFFF unit is CharacterIterator.DONE to the JDK and is treated as one.
func cpAt(text []uint16, i int) (int, int) {
	c := rune(text[i])
	if utf16.IsSurrogate(c) && c < 0xDC00 && i+1 < len(text) {
		if lo := rune(text[i+1]); lo >= 0xDC00 && lo <= 0xDFFF {
			return int(utf16.DecodeRune(c, lo)), 2
		}
	}
	return int(c), 1
}

// next is handleNext: the end of the break that starts at pos, or breakDone.
func (b *breaker) next(text []uint16, pos int) int {
	end := len(text)
	if pos >= end {
		return breakDone
	}
	c, n := cpAt(text, pos)
	idx := pos
	result := min(idx+n, end)
	lookaheadResult := 0
	state := 1
	done := false
	for !done && c != 0xFFFF && state != 0 {
		if cat := b.category(c); cat != -1 {
			state = int(b.stateTable[state*b.numCats+cat])
		}
		if b.lookahead[state] {
			if b.endStates[state] {
				result = lookaheadResult
			} else {
				lookaheadResult = min(idx+n, end)
			}
		} else if b.endStates[state] {
			result = min(idx+n, end)
		}
		// getNext: DONE when the next index reaches the end, with the
		// iterator left where it was.
		if nxt := idx + n; nxt >= end {
			done = true
		} else {
			idx = nxt
			c, n = cpAt(text, idx)
		}
	}
	if done && lookaheadResult == end {
		result = lookaheadResult
	}
	return result
}

var (
	sentenceBreaker = newBreaker(sentenceRules)
	wordBreaker     = newBreaker(wordRules)
)

// splitBreaks cuts text at every break the iterator finds.
func splitBreaks(b *breaker, text []uint16) [][]uint16 {
	var out [][]uint16
	start := 0
	for {
		end := b.next(text, start)
		if end == breakDone {
			return out
		}
		out = append(out, text[start:end])
		start = end
	}
}

func javaLetterOrDigit(u uint16) bool {
	if utf16.IsSurrogate(rune(u)) {
		return false
	}
	return unicode.IsLetter(rune(u)) || unicode.IsDigit(rune(u))
}

func sparkSentences(s string) frame.Value {
	text := utf16.Encode([]rune(s))
	elem := frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}
	// Empty, not nil: a nil slice is how AppendList spells a null cell.
	sentences := []frame.Value{}
	for _, sent := range splitBreaks(sentenceBreaker, text) {
		words := []frame.Value{}
		for _, w := range splitBreaks(wordBreaker, sent) {
			if len(w) > 0 && javaLetterOrDigit(w[0]) {
				words = append(words, frame.Str(string(utf16.Decode(w))))
			}
		}
		sentences = append(sentences, listValueTyped(words, &frame.Field{Kind: frame.KindString}))
	}
	return listValueTyped(sentences, &elem)
}

func init() {
	// A null string answers null, and a null language or country is the default
	// locale, not a null answer, so the function reads its own nulls.
	register("sentences", "string", frame.KindList, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) > 2 {
			return frame.Value{}, fmt.Errorf("WRONG_NUM_ARGS: sentences takes a string and optionally a language and a country")
		}
		if o.Null {
			return frame.NullOf(frame.KindList), nil
		}
		return sparkSentences(o.String()), nil
	})
}
