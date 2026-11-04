package oracle

import (
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

func TestIdleBeatDecision(t *testing.T) {
	base := beatInput{Got: 0, End: 5000, Next: 4990, Delivered: 1000, Since: 2 * time.Minute, Interval: time.Minute}
	with := func(f func(*beatInput)) beatInput { in := base; f(&in); return in }
	cases := []struct {
		name string
		in   beatInput
		want SCN
		ok   bool
	}{
		{"idle past the interval commits the end SCN with the cycle's floor", base, SCN{Commit: 5000, Floor: 4990}, true},
		{"floor at or above the end says nothing", with(func(i *beatInput) { i.Next = 5000 }), SCN{Commit: 5000}, true},
		{"not due yet", with(func(i *beatInput) { i.Since = 10 * time.Second }), SCN{}, false},
		{"disabled", with(func(i *beatInput) { i.Interval = 0 }), SCN{}, false},
		{"the cycle found changes", with(func(i *beatInput) { i.Got = 3 }), SCN{}, false},
		{"changes are waiting in the batcher", with(func(i *beatInput) { i.Pending = true }), SCN{}, false},
		{"the position is already at the end", with(func(i *beatInput) { i.Delivered = 5000 }), SCN{}, false},
		{"a transaction older than the position is open", with(func(i *beatInput) { i.Oldest = 900 }), SCN{}, false},
		{"one that began exactly at the position is older", with(func(i *beatInput) { i.Oldest = 1000 }), SCN{}, false},
		{"one that began after the position keeps its floor", with(func(i *beatInput) { i.Oldest = 4000; i.Next = 3999 }), SCN{Commit: 5000, Floor: 3999}, true},
	}
	for _, c := range cases {
		got, ok := idleBeat(c.in)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("%s: got %v, %v; want %v, %v", c.name, got, ok, c.want, c.ok)
		}
	}
}

func TestHeartbeatOption(t *testing.T) {
	for _, c := range []struct {
		in      string
		want    time.Duration
		invalid bool
	}{{"", time.Minute, false}, {"30s", 30 * time.Second, false}, {"5m", 5 * time.Minute, false},
		{"0", 0, false}, {"0s", 0, false}, {"500ms", 0, true}, {"soon", 0, true}} {
		o := cdc.Options{}
		if c.in != "" {
			o[OptHeartbeat] = c.in
		}
		got, err := heartbeatInterval(o)
		if c.invalid {
			if cdc.CodeOf(err) != cdc.ErrOptionInvalid {
				t.Errorf("%q: want the option-invalid code, got %v", c.in, err)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%q: %v, %v; want %v", c.in, got, err, c.want)
		}
	}
}
