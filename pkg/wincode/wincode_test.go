package wincode

import (
	"bytes"
	"testing"
)

func TestWriterReaderPrimitives(t *testing.T) {
	w := NewWriter(0)
	w.WriteU8(0xff)
	w.WriteU16(0x0102)
	w.WriteU32(0x03040506)
	w.WriteU64(0x0708090a0b0c0d0e)
	w.WriteByteVec([]byte{0xaa, 0xbb})

	want := []byte{
		0xff,
		0x02, 0x01,
		0x06, 0x05, 0x04, 0x03,
		0x0e, 0x0d, 0x0c, 0x0b, 0x0a, 0x09, 0x08, 0x07,
		0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0xaa, 0xbb,
	}
	if !bytes.Equal(w.Bytes(), want) {
		t.Fatalf("encoded bytes mismatch:\n got %x\nwant %x", w.Bytes(), want)
	}

	r := NewReader(w.Bytes())
	if got, err := r.ReadU8(); err != nil || got != 0xff {
		t.Fatalf("ReadU8 got %x err %v", got, err)
	}
	if got, err := r.ReadU16(); err != nil || got != 0x0102 {
		t.Fatalf("ReadU16 got %x err %v", got, err)
	}
	if got, err := r.ReadU32(); err != nil || got != 0x03040506 {
		t.Fatalf("ReadU32 got %x err %v", got, err)
	}
	if got, err := r.ReadU64(); err != nil || got != 0x0708090a0b0c0d0e {
		t.Fatalf("ReadU64 got %x err %v", got, err)
	}
	gotVec, err := r.ReadByteVec(2)
	if err != nil {
		t.Fatalf("ReadByteVec: %v", err)
	}
	if !bytes.Equal(gotVec, []byte{0xaa, 0xbb}) {
		t.Fatalf("byte vec mismatch: %x", gotVec)
	}
	if err := r.EnsureEOF(); err != nil {
		t.Fatalf("EnsureEOF: %v", err)
	}
}

func TestReaderViewAndCopy(t *testing.T) {
	data := []byte{1, 2}
	r := NewReader(data)
	for _, n := range []int{-1, 3} {
		if _, err := r.ReadView(n); err == nil || r.Offset() != 0 {
			t.Fatalf("invalid length %d accepted or consumed input", n)
		}
	}
	view, err := r.ReadView(1)
	if err != nil || len(view) != 1 || cap(view) != 1 || &view[0] != &data[0] {
		t.Fatalf("expected a bounded view, got %v, %v", view, err)
	}
	owned, err := r.ReadBytes(1)
	clear(data)
	if err != nil || !bytes.Equal(owned, []byte{2}) || r.Remaining() != 0 {
		t.Fatalf("expected an independent copy, got %v, %v", owned, err)
	}
}

func TestReaderRejectsOversizedByteVec(t *testing.T) {
	w := NewWriter(0)
	w.WriteByteVec([]byte{0xaa, 0xbb})

	r := NewReader(w.Bytes())
	if _, err := r.ReadByteVec(1); err == nil {
		t.Fatalf("expected byte vector limit error")
	}
}
