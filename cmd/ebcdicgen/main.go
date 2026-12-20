// Command ebcdicgen writes the ebcdic_ingest shape's input: fixed-length
// EBCDIC (CP037) records described by the copybook it also writes, so the
// benchmark has a mainframe file of a chosen size without a mainframe.
//
//	ebcdicgen -rows 5000000 -out /tmp/rivals5m/ebcdic/txn.dat -copybook bench/rivals5m/layouts/txn.cpy
//
// The encoder is hand written (no decoder is run in reverse) so that the two
// readers it is checked with, Cobrix and gomainframe, have not seen it before.
// Every field is a pure function of the record number, so a reader's output can
// be checked against the formula (-check N prints the first N records as TSV).
//
// Field types: CP037 text (PIC X), unsigned zoned decimal (PIC 9(n)), signed
// zoned decimal with a trailing overpunch (PIC S9(n)V99), COMP-3 packed decimal
// (signed, scaled), COMP binary (big-endian), dates as PIC 9(8) YYYYMMDD, and
// FILLER.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

// The copybook. Offsets are listed for the record length check below.
const copybook = `      * Card transaction record, 20 data fields and 2 fillers.
       01  TXN-RECORD.
           05  TXN-ID            PIC 9(10).
           05  ACCT-NO           PIC X(12).
           05  CUST-ID           PIC S9(9) COMP-3.
           05  TXN-DATE          PIC 9(8).
           05  POST-DATE         PIC 9(8).
           05  TXN-TYPE          PIC X(2).
           05  CHANNEL           PIC X(4).
           05  AMOUNT            PIC S9(9)V99 COMP-3.
           05  BALANCE           PIC S9(11)V99 COMP-3.
           05  FEE               PIC S9(5)V99.
           05  CURRENCY          PIC X(3).
           05  MERCHANT-NAME     PIC X(30).
           05  MERCHANT-CITY     PIC X(20).
           05  MCC               PIC 9(4).
           05  STATUS            PIC X(1).
           05  FILLER            PIC X(8).
           05  BRANCH-CODE       PIC 9(5).
           05  TELLER-ID         PIC X(6).
           05  RATE              PIC S9(3)V9(4) COMP-3.
           05  FILLER            PIC X(10).
           05  SEQ-NO            PIC 9(9) COMP.
`

// recordLen: 10+12+5+8+8+2+4+6+7+7+3+30+20+4+1+8+5+6+4+10+4
const recordLen = 164

var cp037 = func() [256]byte {
	var t [256]byte
	for i := range t {
		t[i] = 0x6F // '?'
	}
	set := func(s string, start byte, from rune) {
		for i, r := range s {
			t[r] = start + byte(i)
		}
		_ = from
	}
	set("ABCDEFGHI", 0xC1, 0)
	set("JKLMNOPQR", 0xD1, 0)
	set("STUVWXYZ", 0xE2, 0)
	set("abcdefghi", 0x81, 0)
	set("jklmnopqr", 0x91, 0)
	set("stuvwxyz", 0xA2, 0)
	set("0123456789", 0xF0, 0)
	for r, b := range map[rune]byte{' ': 0x40, '.': 0x4B, '<': 0x4C, '(': 0x4D, '+': 0x4E, '&': 0x50, '*': 0x5C, ')': 0x5D,
		';': 0x5E, '-': 0x60, '/': 0x61, ',': 0x6B, '%': 0x6C, '_': 0x6D, '>': 0x6E, '?': 0x6F, ':': 0x7A, '#': 0x7B,
		'@': 0x7C, '\'': 0x7D, '=': 0x7E, '"': 0x7F} {
		t[r] = b
	}
	return t
}()

func text(dst []byte, s string) {
	for i := range dst {
		if i < len(s) {
			dst[i] = cp037[s[i]]
		} else {
			dst[i] = 0x40
		}
	}
}

// zoned writes an unsigned display number with leading zeros.
func zoned(dst []byte, v int64) {
	for i := len(dst) - 1; i >= 0; i-- {
		dst[i] = 0xF0 | byte(v%10) // #nosec G115 -- v%10 is one decimal digit (callers pass non-negative v), so it fits a byte
		v /= 10
	}
}

// signedZoned writes a signed display number: the sign is the high nibble of
// the last byte (C positive, D negative).
func signedZoned(dst []byte, v int64) {
	neg := v < 0
	if neg {
		v = -v
	}
	zoned(dst, v)
	last := len(dst) - 1
	if neg {
		dst[last] = 0xD0 | dst[last]&0x0F
	} else {
		dst[last] = 0xC0 | dst[last]&0x0F
	}
}

// packed writes COMP-3: two digits per byte, the last nibble the sign.
func packed(dst []byte, v int64) {
	neg := v < 0
	if neg {
		v = -v
	}
	sign := byte(0x0C)
	if neg {
		sign = 0x0D
	}
	dst[len(dst)-1] = byte(v%10)<<4 | sign // #nosec G115 -- v was made non-negative above, so v%10 is a digit 0-9
	v /= 10
	for i := len(dst) - 2; i >= 0; i-- {
		lo := byte(v % 10) // #nosec G115 -- non-negative v, so v%10 is a digit 0-9
		v /= 10
		hi := byte(v % 10) // #nosec G115 -- non-negative v, so v%10 is a digit 0-9 for the high nibble
		v /= 10
		dst[i] = hi<<4 | lo
	}
}

func binary(dst []byte, v uint64) {
	for i := len(dst) - 1; i >= 0; i-- {
		dst[i] = byte(v)
		v >>= 8
	}
}

var (
	types    = []string{"PU", "RF", "WD", "DP", "TR", "FE"}
	channels = []string{"POS", "ATM", "WEB", "APP", "BRN"}
	curs     = []string{"USD", "EUR", "GBP", "JPY", "CAD"}
	names    = []string{"ACME STORES", "BLUE BOTTLE CAFE", "CITY TRANSIT", "DELTA AIR", "EVERGREEN GROCER", "FIRST FUEL", "GLOBEX PHARMACY", "HARBOR HOTEL"}
	cities   = []string{"BERLIN", "PARIS", "TOKYO", "LIMA", "CAIRO", "OSLO", "NEW YORK", "LYON"}
	statuses = "PCRX"
	epoch    = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

func yyyymmdd(d int) int64 {
	t := epoch.AddDate(0, 0, d)
	return int64(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// fields returns the values of record i, as the formulas define them.
type rec struct {
	txnID, cust, txnDate, postDate, mcc, branch, seq int64
	amount, balance, fee, rate                       int64 // scaled: cents / 1e4
	acct, ttype, channel, cur, merchant, city        string
	status, teller                                   string
}

func record(i int) rec {
	r := rec{txnID: int64(i) + 1, cust: int64((i * 7919) % 250000), seq: int64(i % 1_000_000_000)}
	r.acct = fmt.Sprintf("AC%010d", (i*31)%9_999_999_999)
	r.txnDate = yyyymmdd(i % 365)
	r.postDate = yyyymmdd(i%365 + i%4)
	r.ttype = types[i%len(types)]
	r.channel = channels[(i/3)%len(channels)]
	r.amount = int64(i%2_000_000)*7 - 4_000_000 // cents, S9(9)V99
	r.balance = int64((i*13)%900_000_000) - 100_000_000
	r.fee = int64(i%50000) - 20000 // S9(5)V99
	r.cur = curs[i%len(curs)]
	r.merchant = names[i%len(names)] + fmt.Sprintf(" #%d", i%997)
	r.city = cities[(i/5)%len(cities)]
	r.mcc = int64(4000 + i%2000)
	r.status = string(statuses[i%len(statuses)])
	r.branch = int64(i % 90000)
	r.teller = fmt.Sprintf("T%05d", i%100000)
	r.rate = int64(i%2_000_000) - 1_000_000 // S9(3)V9(4)
	return r
}

func encode(dst []byte, r rec) {
	p := 0
	next := func(n int) []byte { b := dst[p : p+n]; p += n; return b }
	zoned(next(10), r.txnID)
	text(next(12), r.acct)
	packed(next(5), r.cust)
	zoned(next(8), r.txnDate)
	zoned(next(8), r.postDate)
	text(next(2), r.ttype)
	text(next(4), r.channel)
	packed(next(6), r.amount)
	packed(next(7), r.balance)
	signedZoned(next(7), r.fee)
	text(next(3), r.cur)
	text(next(30), r.merchant)
	text(next(20), r.city)
	zoned(next(4), r.mcc)
	text(next(1), r.status)
	text(next(8), "")
	zoned(next(5), r.branch)
	text(next(6), r.teller)
	packed(next(4), r.rate)
	text(next(10), "")
	binary(next(4), uint64(r.seq)) // #nosec G115 -- seq is i % 1e9, non-negative and below 2^32, so it fits the 4-byte field
	if p != recordLen {
		panic(fmt.Sprintf("record is %d bytes, expected %d", p, recordLen))
	}
}

func dec(v int64, scale int) string {
	sign := ""
	if v < 0 {
		sign, v = "-", -v
	}
	s := fmt.Sprintf("%d", v)
	for len(s) <= scale {
		s = "0" + s
	}
	return sign + s[:len(s)-scale] + "." + s[len(s)-scale:]
}

func main() {
	rows := flag.Int("rows", 5_000_000, "records to write")
	out := flag.String("out", "", "the EBCDIC data file")
	cpy := flag.String("copybook", "", "write the copybook here")
	check := flag.Int("check", 0, "print the first N records as TSV (the expected decode) and exit")
	flag.Parse()
	if *check > 0 {
		for i := 0; i < *check; i++ {
			r := record(i)
			fmt.Println(strings.Join([]string{
				fmt.Sprint(r.txnID), r.acct, fmt.Sprint(r.cust), fmt.Sprint(r.txnDate), fmt.Sprint(r.postDate), r.ttype, r.channel,
				dec(r.amount, 2), dec(r.balance, 2), dec(r.fee, 2), r.cur, r.merchant, r.city, fmt.Sprint(r.mcc), r.status,
				fmt.Sprint(r.branch), r.teller, dec(r.rate, 4), fmt.Sprint(r.seq)}, "\t"))
		}
		return
	}
	if *cpy != "" {
		if err := os.WriteFile(*cpy, []byte(copybook), 0o644); err != nil { // #nosec G306 -- developer tool: the generated copybook, a test fixture meant to be read; path from its -copybook flag
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	if *out == "" {
		return
	}
	f, err := os.Create(*out)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	buf := make([]byte, recordLen)
	for i := 0; i < *rows; i++ {
		encode(buf, record(i))
		if _, err := w.Write(buf); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	if err := w.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	f.Close()
	fmt.Printf("wrote %d records of %d bytes (%d MB) to %s\n", *rows, recordLen, *rows*recordLen/1_000_000, *out)
}
