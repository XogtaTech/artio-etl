package transforms

import (
	"crypto/md5"  // #nosec G501 -- implements Spark SQL's md5() function, not used for security
	"crypto/sha1" // #nosec G505 -- implements Spark SQL's sha1() function, not used for security
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"hash/crc32"
	"strconv"
	"strings"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// String and hash column kernels. Each runs over the owner's strings and, for
// text results, builds every cell into one shared byte buffer (textOut). A
// cell the byte-wise form cannot decide alone (non-ASCII text where character
// positions matter) is asked of the per-cell function.

// textFn writes the answer for s to dst. ok=false hands the cell to the
// per-cell function; dst must then be returned unchanged in length.
type textFn func(dst []byte, s string) (res []byte, ok bool)

// mapText runs f over an owner string column with literal arguments only.
func (k *kctx) mapText(f textFn, perCell int) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := newTextOut(k.n, k.n*perCell)
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		out.open(i)
		before := len(out.buf)
		res, ok := f(out.buf, text[i])
		if ok {
			out.buf = res
			if !out.close(i) {
				return nil, false, nil
			}
			continue
		}
		out.buf = out.buf[:before]
		out.start[i] = -1
		if args == nil {
			args = append([]resolved(nil), k.args...)
		}
		v, null, err := k.slow(i, args, nil)
		if err != nil {
			return nil, false, err
		}
		if null || v.Null {
			setBit(&onulls, k.n, i)
		} else if v.Kind != frame.KindString {
			return nil, false, nil
		} else {
			out.text[i] = v.S
		}
	}
	return frame.AdoptText(k.out, out.finish(), onulls), true, nil
}

// mapTextInt is mapText for an integer or boolean answer.
func (k *kctx) mapTextInt(outKind frame.Kind, f func(s string) (int64, bool)) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || k.out.Kind != outKind {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		if v, ok := f(text[i]); ok {
			out[i] = v
			continue
		}
		if args == nil {
			args = append([]resolved(nil), k.args...)
		}
		v, null, err := k.slow(i, args, nil)
		if err != nil {
			return nil, false, err
		}
		if null || v.Null {
			setBit(&onulls, k.n, i)
		} else if v.Kind != outKind {
			return nil, false, nil
		} else {
			out[i] = frame.Pack(v)
		}
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

const hexLower = "0123456789abcdef"
const hexUpper = "0123456789ABCDEF"

func appendHex(dst []byte, sum []byte, digits string) []byte {
	for _, c := range sum {
		dst = append(dst, digits[c>>4], digits[c&15])
	}
	return dst
}

func init() {
	colKernels["upper"] = func(k *kctx) (*frame.Column, bool, error) {
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if !isASCII(s) {
				return dst, false
			}
			n := len(dst)
			dst = append(dst, s...)
			for i := n; i < len(dst); i++ {
				if c := dst[i]; c >= 'a' && c <= 'z' {
					dst[i] = c - 32
				}
			}
			return dst, true
		}, 24)
	}
	colKernels["ucase"] = colKernels["upper"]
	colKernels["lower"] = func(k *kctx) (*frame.Column, bool, error) {
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if !isASCII(s) {
				return dst, false
			}
			n := len(dst)
			dst = append(dst, s...)
			for i := n; i < len(dst); i++ {
				if c := dst[i]; c >= 'A' && c <= 'Z' {
					dst[i] = c + 32
				}
			}
			return dst, true
		}, 24)
	}
	colKernels["lcase"] = colKernels["lower"]
	colKernels["initcap"] = func(k *kctx) (*frame.Column, bool, error) {
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if !isASCII(s) {
				return dst, false
			}
			atStart := true
			for i := 0; i < len(s); i++ {
				c := s[i]
				if c >= 'A' && c <= 'Z' {
					c += 32
				}
				if atStart && c >= 'a' && c <= 'z' {
					c -= 32
				}
				atStart = c == ' '
				dst = append(dst, c)
			}
			return dst, true
		}, 40)
	}
	colKernels["substring"] = kernelSubstring
	colKernels["substr"] = kernelSubstring
	length := func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapTextInt(frame.KindInt, func(s string) (int64, bool) {
			if !isASCII(s) {
				return 0, false
			}
			return int64(len(s)), true
		})
	}
	colKernels["length"] = length
	colKernels["char_length"] = length
	colKernels["character_length"] = length

	colKernels["lpad"] = func(k *kctx) (*frame.Column, bool, error) { return kernelPad(k, true) }
	colKernels["rpad"] = func(k *kctx) (*frame.Column, bool, error) { return kernelPad(k, false) }
	colKernels["reverse"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if !isASCII(s) {
				return dst, false
			}
			for i := len(s) - 1; i >= 0; i-- {
				dst = append(dst, s[i])
			}
			return dst, true
		}, 24)
	}
	colKernels["repeat"] = func(k *kctx) (*frame.Column, bool, error) {
		n, ok := k.litInt(0)
		if !ok || len(k.args) != 1 || n > 1<<16 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if len(s) > 0 && n > MaxValueBytes()/int64(len(s)) {
				return dst, false // the cell path refuses it with the error
			}
			for i := int64(0); i < n; i++ {
				dst = append(dst, s...)
			}
			return dst, true
		}, 16)
	}
	side := func(left bool) func(*kctx) (*frame.Column, bool, error) {
		return func(k *kctx) (*frame.Column, bool, error) {
			n, ok := k.litInt(0)
			if !ok || len(k.args) != 1 {
				return nil, false, nil
			}
			return k.mapText(func(dst []byte, s string) ([]byte, bool) {
				if n <= 0 {
					return dst, true
				}
				if !isASCII(s) {
					return dst, false
				}
				if int64(len(s)) <= n {
					return append(dst, s...), true
				}
				if left {
					return append(dst, s[:n]...), true
				}
				return append(dst, s[int64(len(s))-n:]...), true
			}, 8)
		}
	}
	colKernels["left"] = side(true)
	colKernels["right"] = side(false)
	colKernels["translate"] = kernelTranslate
	colKernels["replace"] = func(k *kctx) (*frame.Column, bool, error) {
		search, ok := k.litStr(0)
		if !ok || len(k.args) < 1 || len(k.args) > 2 {
			return nil, false, nil
		}
		repl := ""
		if len(k.args) == 2 {
			if repl, ok = k.litStr(1); !ok {
				return nil, false, nil
			}
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if search == "" {
				return append(dst, s...), true
			}
			return appendReplaceAll(dst, s, search, repl), true
		}, 40)
	}
	colKernels["split_part"] = func(k *kctx) (*frame.Column, bool, error) {
		delim, ok := k.litStr(0)
		n, ok2 := k.litInt(1)
		if !ok || !ok2 || n == 0 || len(k.args) != 2 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if delim == "" {
				if n == 1 || n == -1 {
					return append(dst, s...), true
				}
				return dst, true
			}
			p := n
			if p < 0 {
				p = int64(strings.Count(s, delim)) + 1 + p + 1
			}
			if p < 1 {
				return dst, true
			}
			for ; p > 1; p-- {
				j := strings.Index(s, delim)
				if j < 0 {
					return dst, true // fewer parts than asked
				}
				s = s[j+len(delim):]
			}
			if j := strings.Index(s, delim); j >= 0 {
				s = s[:j]
			}
			return append(dst, s...), true
		}, 12)
	}
	colKernels["substring_index"] = func(k *kctx) (*frame.Column, bool, error) {
		delim, ok := k.litStr(0)
		n, ok2 := k.litInt(1)
		if !ok || !ok2 || len(k.args) != 2 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			if delim == "" || n == 0 {
				return dst, true
			}
			if n > 0 {
				rest, off := s, 0
				for c := int64(0); c < n; c++ {
					j := strings.Index(rest, delim)
					if j < 0 {
						return append(dst, s...), true
					}
					if c == n-1 {
						return append(dst, s[:off+j]...), true
					}
					rest = rest[j+len(delim):]
					off += j + len(delim)
				}
			}
			parts := int64(strings.Count(s, delim)) + 1
			skip := parts + n // number of leading delimiters to pass
			if skip <= 0 {
				return append(dst, s...), true
			}
			for ; skip > 0; skip-- {
				j := strings.Index(s, delim)
				s = s[j+len(delim):]
			}
			return append(dst, s...), true
		}, 12)
	}
	colKernels["instr"] = func(k *kctx) (*frame.Column, bool, error) {
		needle, ok := k.litStr(0)
		if !ok || len(k.args) != 1 {
			return nil, false, nil
		}
		return k.mapTextInt(frame.KindInt, func(s string) (int64, bool) {
			if needle == "" {
				return 1, true
			}
			if !isASCII(s) {
				return 0, false
			}
			return int64(strings.Index(s, needle) + 1), true
		})
	}
	boolFn := func(f func(s, sub string) bool) func(*kctx) (*frame.Column, bool, error) {
		return func(k *kctx) (*frame.Column, bool, error) {
			needle, ok := k.litStr(0)
			if !ok || len(k.args) != 1 {
				return nil, false, nil
			}
			return k.mapTextInt(frame.KindBool, func(s string) (int64, bool) { return b2i(f(s, needle)), true })
		}
	}
	colKernels["contains"] = boolFn(strings.Contains)
	colKernels["startswith"] = boolFn(strings.HasPrefix)
	colKernels["endswith"] = boolFn(strings.HasSuffix)
	colKernels["ascii"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapTextInt(frame.KindInt, func(s string) (int64, bool) {
			if s == "" {
				return 0, true
			}
			if s[0] >= 0x80 {
				return 0, false
			}
			return int64(s[0]), true
		})
	}
	colKernels["hex"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			for i := 0; i < len(s); i++ {
				dst = append(dst, hexUpper[s[i]>>4], hexUpper[s[i]&15])
			}
			return dst, true
		}, 16)
	}
	colKernels["base64"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			return base64.StdEncoding.AppendEncode(dst, bytesOf(s)), true
		}, 40)
	}
	colKernels["md5"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			sum := md5.Sum(bytesOf(s)) // #nosec G401 -- implements Spark SQL's md5()/sha1() functions, not used for security // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- implements Spark SQL's md5() function, not used for security
			return appendHex(dst, sum[:], hexLower), true
		}, 32)
	}
	colKernels["sha1"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			sum := sha1.Sum(bytesOf(s)) // #nosec G401 -- implements Spark SQL's md5()/sha1() functions, not used for security // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-sha1 -- implements Spark SQL's sha1() function, not used for security
			return appendHex(dst, sum[:], hexLower), true
		}, 40)
	}
	colKernels["sha2"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 1 {
			return nil, false, nil
		}
		bits, ok := k.litInt(0)
		if !ok {
			return nil, false, nil
		}
		if bits == 0 {
			bits = 256
		}
		switch bits {
		case 224, 256, 384, 512:
		default:
			return nil, false, nil
		}
		return k.mapText(func(dst []byte, s string) ([]byte, bool) {
			b := bytesOf(s)
			switch bits {
			case 224:
				sum := sha256.Sum224(b) // nosemgrep: go.lang.security.audit.crypto.sha224-hash.sha224-hash -- implements Spark SQL's sha2(x, 224) function, not used for security
				return appendHex(dst, sum[:], hexLower), true
			case 256:
				sum := sha256.Sum256(b)
				return appendHex(dst, sum[:], hexLower), true
			case 384:
				sum := sha512.Sum384(b)
				return appendHex(dst, sum[:], hexLower), true
			}
			sum := sha512.Sum512(b)
			return appendHex(dst, sum[:], hexLower), true
		}, 64)
	}
	colKernels["crc32"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 0 {
			return nil, false, nil
		}
		return k.mapTextInt(frame.KindInt, func(s string) (int64, bool) {
			return int64(crc32.ChecksumIEEE(bytesOf(s))), true
		})
	}
	colKernels["concat_ws"] = kernelConcat
	colKernels["concat"] = kernelConcat
}

func kernelSubstring(k *kctx) (*frame.Column, bool, error) {
	pos, ok := k.litInt(0)
	if !ok || len(k.args) < 1 || len(k.args) > 2 {
		return nil, false, nil
	}
	length := int64(1<<31 - 1)
	if len(k.args) == 2 {
		if length, ok = k.litInt(1); !ok {
			return nil, false, nil
		}
	}
	text, ok := k.ownerText()
	if !ok || !k.literals() || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]string, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = sparkSubstring(text[i], pos, length) // a sub-slice of the cell: no copy
	}
	return frame.AdoptText(k.out, out, onulls), true, nil
}

func kernelPad(k *kctx, left bool) (*frame.Column, bool, error) {
	width, ok := k.litInt(0)
	if !ok || len(k.args) < 1 || len(k.args) > 2 || width > 1<<16 || width > MaxValueBytes() {
		return nil, false, nil
	}
	fill := " "
	if len(k.args) == 2 {
		if fill, ok = k.litStr(1); !ok {
			return nil, false, nil
		}
	}
	if fill == "" || !isASCII(fill) {
		return nil, false, nil
	}
	return k.mapText(func(dst []byte, s string) ([]byte, bool) {
		if width <= 0 {
			return dst, true
		}
		if !isASCII(s) {
			return dst, false
		}
		w := int(width)
		if len(s) >= w {
			return append(dst, s[:w]...), true
		}
		need := w - len(s)
		if left {
			for i := 0; i < need; i++ {
				dst = append(dst, fill[i%len(fill)])
			}
			return append(dst, s...), true
		}
		dst = append(dst, s...)
		for i := 0; i < need; i++ {
			dst = append(dst, fill[i%len(fill)])
		}
		return dst, true
	}, int(width)+2)
}

func kernelTranslate(k *kctx) (*frame.Column, bool, error) {
	from, ok := k.litStr(0)
	to, ok2 := k.litStr(1)
	if !ok || !ok2 || len(k.args) != 2 || !isASCII(from) || !isASCII(to) {
		return nil, false, nil
	}
	var table [128]int16 // -1 keep, -2 delete, else the replacement byte
	for i := range table {
		table[i] = -1
	}
	for i := len(from) - 1; i >= 0; i-- { // the first occurrence wins
		if i < len(to) {
			table[from[i]] = int16(to[i])
		} else {
			table[from[i]] = -2
		}
	}
	return k.mapText(func(dst []byte, s string) ([]byte, bool) {
		if !isASCII(s) {
			return dst, false
		}
		for i := 0; i < len(s); i++ {
			switch t := table[s[i]]; {
			case t == -1:
				dst = append(dst, s[i])
			case t >= 0:
				dst = append(dst, byte(t)) // #nosec G115 -- t >= 0 in this case, and the table holds only bytes of an ASCII literal (or -1/-2)
			}
		}
		return dst, true
	}, 24)
}

// kernelConcat is concat and concat_ws over string columns and string
// literals. concat_ws's owner is the separator and a null argument is
// skipped; concat's owner is the first piece and a null anywhere is null.
func kernelConcat(k *kctx) (*frame.Column, bool, error) {
	ws := k.call.Fn == "concat_ws"
	text, ok := k.ownerText()
	if !ok || k.out.Kind != frame.KindString || len(k.args) == 0 {
		return nil, false, nil
	}
	if !ws && k.litNull {
		return nil, false, nil
	}
	if ws && k.litNull {
		return nil, false, nil
	}
	type piece struct {
		col   []string
		nulls []uint64
		lit   string
	}
	pieces := make([]piece, len(k.args))
	for i := range k.args {
		if k.cols[i] != nil {
			c, nl, ok := k.argText(i)
			if !ok {
				return nil, false, nil
			}
			pieces[i] = piece{col: c, nulls: nl}
			continue
		}
		s, ok := k.litStr(i)
		if !ok {
			return nil, false, nil
		}
		pieces[i] = piece{lit: s}
	}
	nulls := k.ownerNulls()
	out := newTextOut(k.n, k.n*32)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		out.open(i)
		sep := text[i]
		if ws {
			first := true
			for _, p := range pieces {
				var s string
				if p.col != nil {
					if bitSet(p.nulls, i) {
						continue
					}
					s = p.col[i]
				} else {
					s = p.lit
				}
				if !first {
					out.buf = append(out.buf, sep...)
				}
				first = false
				out.buf = append(out.buf, s...)
			}
		} else {
			out.buf = append(out.buf, sep...)
			null := false
			for _, p := range pieces {
				if p.col != nil {
					if bitSet(p.nulls, i) {
						null = true
						break
					}
					out.buf = append(out.buf, p.col[i]...)
				} else {
					out.buf = append(out.buf, p.lit...)
				}
			}
			if null {
				out.start[i] = -1
				setBit(&onulls, k.n, i)
				continue
			}
		}
		if !out.close(i) {
			return nil, false, nil
		}
	}
	return frame.AdoptText(k.out, out.finish(), onulls), true, nil
}

// bytesOf views a string's bytes without copying; the callee must not write.
func bytesOf(s string) []byte { return unsafe.Slice(unsafe.StringData(s), len(s)) }

var _ = strconv.Itoa

func init() {
	colKernels["levenshtein"] = kernelLevenshtein
}

func kernelLevenshtein(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || k.out.Kind != frame.KindInt || len(k.args) < 1 || len(k.args) > 2 || k.litNull {
		return nil, false, nil
	}
	threshold := int64(-1)
	if len(k.args) == 2 {
		if threshold, ok = k.litInt(1); !ok {
			return nil, false, nil
		}
	}
	var other []string
	var onull []uint64
	lit := ""
	if k.cols[0] != nil {
		if other, onull, ok = k.argText(0); !ok {
			return nil, false, nil
		}
	} else if lit, ok = k.litStr(0); !ok {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	var prev, cur []int32
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) || (other != nil && bitSet(onull, i)) {
			setBit(&onulls, k.n, i)
			continue
		}
		a, b := text[i], lit
		if other != nil {
			b = other[i]
		}
		if !isASCII(a) || !isASCII(b) {
			if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
				return nil, false, err
			}
			continue
		}
		if cap(prev) < len(b)+1 {
			prev, cur = make([]int32, len(b)+1), make([]int32, len(b)+1)
		}
		prev, cur = prev[:len(b)+1], cur[:len(b)+1]
		for j := range prev {
			prev[j] = int32(j)
		}
		for x := 1; x <= len(a); x++ {
			cur[0] = int32(x)
			for y := 1; y <= len(b); y++ {
				cost := int32(1)
				if a[x-1] == b[y-1] {
					cost = 0
				}
				m := cur[y-1] + 1
				if v := prev[y] + 1; v < m {
					m = v
				}
				if v := prev[y-1] + cost; v < m {
					m = v
				}
				cur[y] = m
			}
			prev, cur = cur, prev
		}
		d := int64(prev[len(b)])
		if threshold >= 0 && d > threshold {
			d = -1
		}
		out[i] = d
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}
