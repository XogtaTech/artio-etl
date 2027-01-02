package spill

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// A partition file is encrypted, under a key that its Run makes and that is
// nowhere but in this process's memory. A process that is killed, or a host
// that loses its power, leaves files that nobody can read, this engine
// included.
//
// The file is a row of chunks, each sealed by itself with AES-256-GCM: four
// bytes of length, then the ciphertext and its tag. The nonce is never used
// twice under one key: it has the partition's number, the chunk's number in
// the partition, and whether the chunk is the last. So a chunk that was
// changed, moved, left out or taken from another partition does not open, and
// a file that was cut off is an error and not a short answer.

// chunkSize is what one chunk holds in the clear. It is the buffer that each
// open partition has, in place of a buffered writer's and no larger.
const chunkSize = 64 << 10

const (
	lengthSize = 4
	tagSize    = 16
)

// newSeal makes a run's key and returns the cipher that has it.
func newSeal() (cipher.AEAD, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	defer clear(key[:])
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func nonce(part int, chunk uint64, last bool) [12]byte {
	var n [12]byte
	binary.BigEndian.PutUint32(n[:4], uint32(part)) // #nosec G115 -- a partition's number, from 0 to the run's count of them
	binary.BigEndian.PutUint64(n[4:], chunk<<1)
	if last {
		n[11] |= 1
	}
	return n
}

// sealer encrypts what is written to it. Close writes the last chunk; it does
// not close the file.
type sealer struct {
	w     io.Writer
	aead  cipher.AEAD
	part  int
	chunk uint64
	buf   []byte // a length, then up to chunkSize of clear text, with room for the tag
	err   error
}

func newSealer(w io.Writer, aead cipher.AEAD, part int) *sealer {
	return &sealer{w: w, aead: aead, part: part, buf: make([]byte, lengthSize, lengthSize+chunkSize+tagSize)}
}

func (s *sealer) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if s.err != nil {
			return n - len(p), s.err
		}
		if len(s.buf) == lengthSize+chunkSize { // full, and more follows: not the last one
			s.seal(false)
			continue
		}
		take := min(len(p), lengthSize+chunkSize-len(s.buf))
		s.buf = append(s.buf, p[:take]...)
		p = p[take:]
	}
	return n, s.err
}

// seal encrypts the buffer where it is, so a partition holds no second one.
func (s *sealer) seal(last bool) {
	n := nonce(s.part, s.chunk, last)
	out := s.aead.Seal(s.buf[lengthSize:lengthSize], n[:], s.buf[lengthSize:], nil)
	binary.BigEndian.PutUint32(s.buf[:lengthSize], uint32(len(out))) // #nosec G115 -- at most chunkSize+tagSize
	if _, err := s.w.Write(s.buf[:lengthSize+len(out)]); err != nil {
		s.err = err
	}
	s.chunk++
	s.buf = s.buf[:lengthSize]
}

func (s *sealer) Close() error {
	if s.err == nil {
		s.seal(true)
	}
	return s.err
}

var errNotOurs = errors.New("a spilled partition was changed, or cut off, since it was written")

// opener decrypts what a sealer wrote.
type opener struct {
	r     io.Reader
	aead  cipher.AEAD
	part  int
	chunk uint64
	buf   []byte
	clear []byte // what of buf is open and not read yet
	last  bool
}

func newOpener(r io.Reader, aead cipher.AEAD, part int) *opener {
	return &opener{r: r, aead: aead, part: part, buf: make([]byte, chunkSize+tagSize)}
}

func (o *opener) Read(p []byte) (int, error) {
	for len(o.clear) == 0 {
		if o.last {
			return 0, io.EOF
		}
		if err := o.next(); err != nil {
			return 0, err
		}
	}
	n := copy(p, o.clear)
	o.clear = o.clear[n:]
	return n, nil
}

func (o *opener) next() error {
	var head [lengthSize]byte
	if _, err := io.ReadFull(o.r, head[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errNotOurs // before the last chunk
		}
		return err
	}
	size := binary.BigEndian.Uint32(head[:])
	if size < tagSize || size > chunkSize+tagSize {
		return errNotOurs
	}
	sealed := o.buf[:size]
	if _, err := io.ReadFull(o.r, sealed); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errNotOurs
		}
		return err
	}
	// A chunk shorter than a full one is the last. A full one can be either,
	// and a failed Open may overwrite what it was given: so where the file ends
	// says which, and the nonce whether that is true.
	last := size < chunkSize+tagSize
	if !last {
		at, err := o.atEnd()
		if err != nil {
			return err
		}
		last = at
	}
	n := nonce(o.part, o.chunk, last)
	opened, err := o.aead.Open(sealed[:0], n[:], sealed, nil)
	if err != nil {
		return fmt.Errorf("%w (partition %d, chunk %d)", errNotOurs, o.part, o.chunk)
	}
	o.chunk++
	o.clear, o.last = opened, last
	return nil
}

// peeker is a reader that can look ahead; Reader hands one over.
type peeker interface{ Peek(int) ([]byte, error) }

func (o *opener) atEnd() (bool, error) {
	_, err := o.r.(peeker).Peek(1)
	if errors.Is(err, io.EOF) {
		return true, nil
	}
	return false, err
}
