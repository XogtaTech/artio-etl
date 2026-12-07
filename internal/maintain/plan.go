package maintain

import (
	"fmt"
	"sort"
	"strings"

	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// Defaults for a rewrite.
const (
	DefaultTargetFileSize int64 = 128 << 20
	// A file at least this fraction of the target is "big enough" and is left
	// alone unless a delete applies to it.
	minFileFraction = 0.75
)

// Policy says which data files a rewrite takes and how it packs them.
type Policy struct {
	// Target is the size a rewritten file aims for, and the size a bin of
	// input files is filled to.
	Target int64
	// Min is the size under which a file counts as small. Zero is 75% of Target.
	Min int64
	// MinDeleteFiles is how many delete files must apply to a data file for it
	// to be rewritten however big it is. Zero means one; a negative value
	// switches the delete trigger off, leaving size alone to select files.
	MinDeleteFiles int
}

func (p Policy) normalized() Policy {
	if p.Target <= 0 {
		p.Target = DefaultTargetFileSize
	}
	if p.Min <= 0 {
		p.Min = int64(float64(p.Target) * minFileFraction)
	}
	if p.MinDeleteFiles == 0 {
		p.MinDeleteFiles = 1
	}
	return p
}

// candidate is a data file with what applies to it.
type candidate struct {
	ref     *fileRef
	deletes int  // delete files that apply to it, of every kind
	hasDV   bool // a deletion vector applies: this reader cannot apply it, so the file is left alone
	task    icetable.FileScanTask
}

// group is the files of one partition that are rewritten together, one output
// stream.
type group struct {
	Key     string
	Files   []candidate
	Size    int64
	Deletes int
}

// selectable says whether a file is taken: small, or with deletes pending.
func (p Policy) selectable(c candidate) bool {
	if c.hasDV {
		return false
	}
	if c.ref.Size < p.Min {
		return true
	}
	return p.MinDeleteFiles > 0 && c.deletes >= p.MinDeleteFiles
}

// partitionKey keys a file's partition together with its spec: files of
// different specs are never packed together, because a rewritten file carries
// one spec.
func partitionKey(r *fileRef) string {
	if len(r.Partition) == 0 {
		return fmt.Sprintf("%d:_", r.SpecID)
	}
	ids := make([]int, 0, len(r.Partition))
	for id := range r.Partition {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	var b strings.Builder
	fmt.Fprintf(&b, "%d:", r.SpecID)
	for _, id := range ids {
		fmt.Fprintf(&b, "%d=%v;", id, r.Partition[id])
	}
	return b.String()
}

// selectGroups chooses the files to rewrite and packs them.
//
// Per partition, the selected files are packed first-fit decreasing into bins
// whose capacity is the target size, and each bin is one group: its files are
// read together and written as one stream, so a small table ends as one file
// and a large one as files near the target. A file that is itself over the
// target (selected because deletes apply to it) takes a bin of its own. A bin of
// one file that has no delete applying is dropped: rewriting it would produce
// the same file.
func selectGroups(cands []candidate, p Policy) []group {
	p = p.normalized()
	byPart := map[string][]candidate{}
	var order []string
	for _, c := range cands {
		if !p.selectable(c) {
			continue
		}
		k := partitionKey(c.ref)
		if _, ok := byPart[k]; !ok {
			order = append(order, k)
		}
		byPart[k] = append(byPart[k], c)
	}
	sort.Strings(order)

	var out []group
	for _, k := range order {
		files := byPart[k]
		sort.SliceStable(files, func(i, j int) bool {
			if files[i].ref.Size != files[j].ref.Size {
				return files[i].ref.Size > files[j].ref.Size
			}
			return files[i].ref.Path < files[j].ref.Path
		})
		var bins []*group
		for _, c := range files {
			placed := false
			for _, b := range bins {
				if b.Size+c.ref.Size <= p.Target {
					b.Files = append(b.Files, c)
					b.Size += c.ref.Size
					b.Deletes += c.deletes
					placed = true
					break
				}
			}
			if !placed {
				bins = append(bins, &group{Key: k, Files: []candidate{c}, Size: c.ref.Size, Deletes: c.deletes})
			}
		}
		for _, b := range bins {
			if len(b.Files) == 1 && b.Deletes == 0 {
				continue
			}
			out = append(out, *b)
		}
	}
	return out
}
