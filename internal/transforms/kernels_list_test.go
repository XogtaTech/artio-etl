package transforms

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestKernelArraySortLongLists(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	ef := &frame.Field{Kind: frame.KindString}
	fl := frame.Field{Name: "x", Kind: frame.KindList, Elem: ef}
	lists := frame.New([]frame.Field{fl})
	for i := 0; i < 600; i++ {
		if i%17 == 0 {
			_ = lists.Append([]frame.Value{frame.NullOf(frame.KindList)})
			continue
		}
		n := r.Intn(30)
		c := make([]frame.Value, n)
		for j := range c {
			if r.Intn(9) == 0 {
				c[j] = frame.NullOf(frame.KindString)
			} else {
				c[j] = frame.Str(randText(r, []string{"a", "b", "é", "Z", "0"}, 3))
			}
		}
		_ = lists.Append([]frame.Value{ListOf(c)})
	}
	compareCols(t, "array_sort long", "array_sort", nil, lists, fl)
}
