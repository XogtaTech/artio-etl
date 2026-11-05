package aggregate

// pairBuf collects (group, value) pairs whose number is not known in advance.
//
// A single growing slice copies itself at every doubling (Go's append grows
// large slices by a quarter, so about four times the final size is allocated
// and dropped on the way) and keeps up to a quarter of its capacity unused. On
// a 5M-row grouped aggregate with eight gathering columns that was over a
// gigabyte of garbage per run for 240 MB of data. The pairs are kept instead
// in chunks that are never copied: a chunk is as large as the pairs held so
// far (so the number of chunks stays logarithmic until chunkMax), between
// chunkMin and chunkMax, and the one being filled is the only slack.
//
// The group ids and the value columns are chunked in step, so chunk i of each
// describes the same pairs.
type pairBuf struct {
	text   bool // values are strings (tx), else int64 (fx)
	hashes bool // a hash per pair (hs) is kept too
	first  int  // capacity of the first chunk; 0 means chunkMin
	n      int

	gid [][]int32
	fx  [][]int64
	tx  [][]string
	hs  [][]uint64

	cg []int32
	cf []int64
	ct []string
	ch []uint64
}

const (
	chunkMin = 256
	chunkMax = 16384
)

// push moves the chunk being filled to the list.
func (b *pairBuf) push() {
	if len(b.cg) > 0 {
		b.gid = append(b.gid, b.cg)
		if b.text {
			b.tx = append(b.tx, b.ct)
		} else {
			b.fx = append(b.fx, b.cf)
		}
		if b.hashes {
			b.hs = append(b.hs, b.ch)
		}
	}
}

// seal pushes the chunk being filled and starts a new one.
func (b *pairBuf) seal() {
	b.push()
	c := min(max(b.n, chunkMin), chunkMax)
	if b.n == 0 && b.first > 0 {
		c = b.first
	}
	b.cg = make([]int32, 0, c)
	if b.text {
		b.ct = make([]string, 0, c)
	} else {
		b.cf = make([]int64, 0, c)
	}
	if b.hashes {
		b.ch = make([]uint64, 0, c)
	}
}

func (b *pairBuf) addFixed(g int32, x int64) {
	if len(b.cg) == cap(b.cg) {
		b.seal()
	}
	b.cg = append(b.cg, g)
	b.cf = append(b.cf, x)
	b.n++
}

func (b *pairBuf) addText(g int32, s string) {
	if len(b.cg) == cap(b.cg) {
		b.seal()
	}
	b.cg = append(b.cg, g)
	b.ct = append(b.ct, s)
	b.n++
}

func (b *pairBuf) addHashed(g int32, s string, h uint64) {
	if len(b.cg) == cap(b.cg) {
		b.seal()
	}
	b.cg = append(b.cg, g)
	b.ct = append(b.ct, s)
	b.ch = append(b.ch, h)
	b.n++
}

// done seals the last chunk; the lists then hold every pair.
func (b *pairBuf) done() {
	b.push()
	b.cg, b.cf, b.ct, b.ch = nil, nil, nil, nil
}

// release drops chunk i once it has been consumed.
func (b *pairBuf) release(i int) {
	b.gid[i] = nil
	if b.text {
		b.tx[i] = nil
	} else {
		b.fx[i] = nil
	}
	if b.hashes {
		b.hs[i] = nil
	}
}

func (b *pairBuf) reset() { *b = pairBuf{text: b.text, hashes: b.hashes, first: b.first} }
