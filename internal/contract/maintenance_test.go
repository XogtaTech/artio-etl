package contract

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/xeipuuv/gojsonschema"
)

func TestParseDurationAcceptsDays(t *testing.T) {
	for in, want := range map[string]time.Duration{"7d": 168 * time.Hour, "36h": 36 * time.Hour, "90s": 90 * time.Second, "1d12h": 36 * time.Hour} {
		got, err := ParseDuration(in)
		if err != nil || got != want {
			t.Errorf("%q = %v %v, want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "x", "-1d", "d"} {
		if _, err := ParseDuration(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestParseEveryReadsADurationOrACommitCount(t *testing.T) {
	e, err := ParseEvery("10m")
	if err != nil || e.Interval != 10*time.Minute || e.Commits != 0 {
		t.Fatalf("%+v %v", e, err)
	}
	e, err = ParseEvery("50 commits")
	if err != nil || e.Commits != 50 || e.Interval != 0 {
		t.Fatalf("%+v %v", e, err)
	}
	e, err = ParseEvery("1 commit")
	if err != nil || e.Commits != 1 {
		t.Fatalf("%+v %v", e, err)
	}
	for _, bad := range []string{"", "0 commits", "-3 commits", "often", "0s"} {
		if _, err := ParseEvery(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"134217728": 134217728, "128MiB": 128 << 20, "64mb": 64 << 20, "1GiB": 1 << 30, "512 KiB": 512 << 10} {
		got, err := ParseSize(in)
		if err != nil || got != want {
			t.Errorf("%q = %d %v, want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "big", "-1", "0MiB"} {
		if _, err := ParseSize(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestVersionsCompareByNumber(t *testing.T) {
	cases := []struct {
		v, min string
		before bool
	}{{"1.9", "1.10", true}, {"1.10", "1.9", false}, {"1.10", "1.7", false}, {"1.2", "1.10", true}, {"1.10", "1.10", false}, {"1.0", "1.1", true}}
	for _, c := range cases {
		if got := versionBefore(c.v, c.min); got != c.before {
			t.Errorf("versionBefore(%s, %s) = %v", c.v, c.min, got)
		}
	}
}

const maintDoc = `{"version":"%s","pipeline":{"name":"p","blocks":[{"name":"orders",
 "source":{"kind":"%s","connection":"pg","driver":"postgres","table":"public.orders","publication":"pub","slot":"s"},
 "columns":[{"name":"id","type":"bigint","keep":true}]}],"joins":[],
 "targets":[{"block":"orders","catalog":"lake","table":"db.orders","format":"iceberg",
  "maintenance":%s,
  "load":{"mode":"cdc","keys":["id"],"operationColumn":"_cdc_op","sequenceColumn":"_cdc_seq",
   "operations":{"insert":["I"],"update":["U"],"delete":["D"]},"deleteMode":"hard"}}]}}`

func parseMaint(version, kind, m string) error {
	_, err := Parse([]byte(fmt.Sprintf(maintDoc, version, kind, m)))
	return err
}

func TestMaintenanceNeedsVersion110AndACdcTarget(t *testing.T) {
	good := `{"compactEvery":"10m","expireEvery":"1d","retention":"7d","keep":3,"targetFileSize":"128MiB"}`
	if err := parseMaint("1.10", "cdc", good); err != nil {
		t.Fatalf("a valid block: %v", err)
	}
	if err := parseMaint("1.9", "cdc", good); err == nil || !strings.Contains(err.Error(), "1.10") {
		t.Fatalf("version 1.9 must refuse maintenance naming 1.10: %v", err)
	}
	// And a 1.10 document still passes the gates written before it existed.
	if err := parseMaint("1.10", "cdc", `{"compactEvery":"50 commits"}`); err != nil {
		t.Fatal(err)
	}
	for name, m := range map[string]string{
		"nothing scheduled": `{"retention":"7d"}`,
		"bad schedule":      `{"compactEvery":"sometimes"}`,
		"zero commits":      `{"compactEvery":"0 commits"}`,
		"bad retention":     `{"expireEvery":"1d","retention":"a week"}`,
		"negative keep":     `{"expireEvery":"1d","keep":-1}`,
		"bad size":          `{"compactEvery":"1h","targetFileSize":"huge"}`,
	} {
		if err := parseMaint("1.10", "cdc", m); err == nil {
			t.Errorf("%s: accepted %s", name, m)
		}
	}
}

func TestTheSchemaDescribesMaintenance(t *testing.T) {
	raw, err := os.ReadFile("../../schemas/pipeline.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var whole struct {
		Properties struct {
			Version struct {
				Pattern string `json:"pattern"`
			} `json:"version"`
		} `json:"properties"`
		Defs map[string]json.RawMessage `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &whole); err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(whole.Properties.Version.Pattern)
	for _, v := range []string{"1.0", "1.9", "1.10", "1.11", "1.12", "1.13"} {
		if !re.MatchString(v) {
			t.Errorf("the schema's version pattern rejects %s", v)
		}
	}
	if re.MatchString("1.14") || re.MatchString("1.100") {
		t.Error("the schema's version pattern accepts a version that does not exist")
	}
	var m json.RawMessage
	var target struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal(whole.Defs["tableTarget"], &target); err != nil {
		t.Fatal(err)
	}
	if m = target.Properties["maintenance"]; m == nil {
		t.Fatal("the schema's table target has no maintenance")
	}
	sch, _ := json.Marshal(json.RawMessage(m))
	every := `{"compactEvery":"10m","expireEvery":"1d","retention":"7d","keep":3,"targetFileSize":"128MiB"}`
	for inst, ok := range map[string]bool{
		every:                                  true,
		`{"compactEvery":"10m","vacuum":true}`: false,
		`{"keep":"three"}`:                     false,
	} {
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(sch), gojsonschema.NewStringLoader(inst))
		if err != nil {
			t.Fatal(err)
		}
		if res.Valid() != ok {
			t.Errorf("%s: valid=%v, want %v (%v)", inst, res.Valid(), ok, res.Errors())
		}
	}
}
