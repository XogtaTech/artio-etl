package cdc

import (
	"testing"
	"time"
)

func TestOptionAccessors(t *testing.T) {
	o := Options{"topic": "t", "format": "xml", "serverId": "0", "pollInterval": "1ms"}
	if v, err := o.Require("kafka", "topic"); err != nil || v != "t" {
		t.Errorf("Require: %q %v", v, err)
	}
	if _, err := o.Require("kafka", "nope"); CodeOf(err) != ErrOptionMissing {
		t.Errorf("a missing option is %v", err)
	}
	if _, err := o.Oneof("kafka", "format", "debezium", "debezium", "json"); CodeOf(err) != ErrOptionInvalid {
		t.Errorf("a bad value is %v", err)
	}
	if v, err := o.Oneof("kafka", "onBadRecord", "fail", "fail", "skip"); err != nil || v != "fail" {
		t.Errorf("default: %q %v", v, err)
	}
	if _, err := o.Uint32("mysql", "serverId"); CodeOf(err) != ErrOptionInvalid {
		t.Errorf("serverId 0 is %v", err)
	}
	if _, err := o.Duration("sqlserver", "pollInterval", time.Second, 50*time.Millisecond); CodeOf(err) != ErrOptionInvalid {
		t.Errorf("1ms poll is %v", err)
	}
	if d, err := o.Duration("sqlserver", "absent", time.Second, 50*time.Millisecond); err != nil || d != time.Second {
		t.Errorf("default duration: %v %v", d, err)
	}
}
