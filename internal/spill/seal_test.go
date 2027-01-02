package spill

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func sealed(t *testing.T, text []byte, part int) ([]byte, func([]byte, int) ([]byte, error)) {
	t.Helper()
	aead, err := newSeal()
	if err != nil {
		t.Fatal(err)
	}
	var file bytes.Buffer
	s := newSealer(&file, aead, part)
	for rest := text; len(rest) > 0; { // in pieces that do not meet the chunks' ends
		n := min(len(rest), 7001)
		if _, err := s.Write(rest[:n]); err != nil {
			t.Fatal(err)
		}
		rest = rest[n:]
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return file.Bytes(), func(b []byte, part int) ([]byte, error) {
		return io.ReadAll(newOpener(bufio.NewReader(bytes.NewReader(b)), aead, part))
	}
}

func TestSealedFilesComeBack(t *testing.T) {
	for _, size := range []int{0, 1, chunkSize - 1, chunkSize, chunkSize + 1, 3 * chunkSize, 3*chunkSize + 17} {
		text := bytes.Repeat([]byte("4111111111111111"), size/16+1)[:size]
		file, open := sealed(t, text, 3)
		if size >= 16 && bytes.Contains(file, text[:16]) {
			t.Errorf("%d bytes: the clear text is in the file", size)
		}
		got, err := open(file, 3)
		if err != nil || !bytes.Equal(got, text) {
			t.Errorf("%d bytes: %d came back, %v", size, len(got), err)
		}
	}
}

// A file that is not what was written is an error, never a shorter answer.
func TestSealedFilesThatWereChanged(t *testing.T) {
	text := bytes.Repeat([]byte("0123456789abcdef"), 3*chunkSize/16) // three full chunks, the last one full too
	file, open := sealed(t, text, 1)
	const chunk = lengthSize + chunkSize + tagSize
	if len(file) != 3*chunk {
		t.Fatalf("%d bytes, want three chunks", len(file))
	}
	flipped := bytes.Clone(file)
	flipped[chunk+100] ^= 1
	swapped := append(append(bytes.Clone(file[chunk:2*chunk]), file[:chunk]...), file[2*chunk:]...)
	long := bytes.Clone(file)
	long[0] = 0xff
	for name, b := range map[string][]byte{
		"a bit": flipped, "two chunks swapped": swapped, "the last chunk gone": file[:2*chunk],
		"the first chunk gone": file[chunk:], "cut in a chunk": file[:chunk+50], "cut in a length": file[:chunk+2],
		"nothing left": nil, "a length beyond a chunk": long, "more behind the end": append(bytes.Clone(file), file[:chunk]...),
	} {
		if _, err := open(b, 1); !errors.Is(err, errNotOurs) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := open(file, 2); !errors.Is(err, errNotOurs) {
		t.Errorf("as another partition: %v", err)
	}
	if _, other := sealed(t, text, 1); true {
		if _, err := other(file, 1); !errors.Is(err, errNotOurs) {
			t.Errorf("with another run's key: %v", err)
		}
	}
}

// What a killed run leaves: no value of the rows is in any of its files.
func TestNoValueIsOnTheDisk(t *testing.T) {
	fields := []frame.Field{{Name: "pan", Kind: frame.KindString}}
	r, err := NewRun(t.TempDir(), "clear", 3, fields, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	const n = 5000
	for i := range n {
		if err := r.AppendRow(i%3, []frame.Value{frame.Str(fmt.Sprintf("41111111%08d", i))}, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(r.Dir(), "p*.gob"))
	if len(files) != 3 {
		t.Fatalf("%d files", len(files))
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(b, []byte("41111111")) || bytes.Contains(b, []byte("Batch")) {
			t.Errorf("%s is readable", f)
		}
	}
	rows := 0
	for part := range 3 {
		f, index, err := r.Load(part)
		if err != nil {
			t.Fatal(err)
		}
		for i := range index {
			if got, want := f.At(i, 0).S, fmt.Sprintf("41111111%08d", index[i]); got != want {
				t.Fatalf("row %d: %q, want %q", index[i], got, want)
			}
		}
		rows += len(index)
	}
	if rows != n {
		t.Fatalf("%d rows, want %d", rows, n)
	}
}

func BenchmarkSeal(b *testing.B) {
	aead, _ := newSeal()
	text := make([]byte, 1<<20)
	b.SetBytes(int64(len(text)))
	for b.Loop() {
		s := newSealer(io.Discard, aead, 0)
		_, _ = s.Write(text)
		_ = s.Close()
	}
}
