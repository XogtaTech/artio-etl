# sentences(): clean-room record

`sentences()` (`sentences_uax29.go`) was written fresh on 2026-12-13, after an
earlier implementation was removed because it carried OpenJDK break-iterator
data (commit e70ccc5).

## Sources used

- **Unicode Standard Annex #29, Unicode Text Segmentation**
  (https://www.unicode.org/reports/tr29/): the sentence and word boundary
  rules the function follows.
- **Unicode Character Database test files** `SentenceBreakTest.txt` and
  `WordBreakTest.txt`, Unicode 17.0.0
  (https://www.unicode.org/Public/17.0.0/ucd/auxiliary/). All 512 sentence and
  1,944 word test lines pass; a subset is kept in `testdata/uax29/` and run by
  `TestUAX29BreakTests`. Unicode License V3, reproduced in
  `THIRD_PARTY_NOTICES.md`.
- **github.com/clipperhouse/uax29 v2.7.0** (MIT), a Go implementation of
  UAX #29 for Unicode 17, used as a module dependency for both segmentations.
  Only its public API, README and licence were read.
- **Go's standard library** (`unicode`) for the letter-or-digit test.
- **Spark 4.2.0 run as a black box** (local `pyspark`, the same installation
  `scripts/refresh_conformance.sh` uses) to observe its answers for null and
  empty input, null and unknown locales, argument types and a range of texts.
  Those observations are the conformance cases in `testdata/conformance/` and
  the differences listed in `docs/SPARK-DIFFERENCES.md`.

## Not consulted

- No OpenJDK source or data: not `java.text.BreakIterator`, not
  `sun.text` / `RuleBasedBreakIterator`, not `BreakIteratorRules`, not any
  `*.brk` file.
- No ICU4J or ICU4C source or data.
- Not the removed implementation: neither the earlier
  `spark_sentences.go` nor `breakdata/`, nor the diffs of the commits that
  added and removed them (a956589, e70ccc5). Their content was not viewed,
  restored or reused.
