package msgpack_test

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	dueencoding "github.com/dobyte/due/v2/encoding"
	duemsgpack "github.com/dobyte/due/v2/encoding/msgpack"
)

var _ dueencoding.Appender = duemsgpack.DefaultCodec

// TestAppend verifies that Append matches Marshal and appends to dst in place when dst has enough
// capacity.
func TestAppend(t *testing.T) {
	value := map[string]string{"message": "hello"}

	want, err := duemsgpack.Marshal(value)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	got, err := duemsgpack.DefaultCodec.Append(nil, value)
	if err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("Append = %v, want %v", got, want)
	}

	dst := make([]byte, 2, len(want)+16)
	dst[0], dst[1] = 'x', 'y'

	got, err = duemsgpack.DefaultCodec.Append(dst, value)
	if err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if !bytes.Equal(got[:2], []byte("xy")) || !bytes.Equal(got[2:], want) {
		t.Errorf("Append with prefix = %v, want %v", got, append([]byte("xy"), want...))
	}
	if &got[0] != &dst[0] {
		t.Error("Append reallocated despite sufficient capacity")
	}
}

// TestAppendError verifies that Append reports encoding failures.
func TestAppendError(t *testing.T) {
	if _, err := duemsgpack.DefaultCodec.Append(nil, make(chan int)); err == nil {
		t.Fatal("expect an error for an unsupported value")
	}
}

// TestRoundTrip verifies wire-format compatibility and encode/decode round-trip.
func TestRoundTrip(t *testing.T) {
	type payload struct {
		ID    int64  `msgpack:"id"`
		Name  string `msgpack:"name"`
		Flags []bool `msgpack:"flags"`
	}

	want := payload{ID: 42, Name: "due", Flags: []bool{true, false, true}}
	encoded, err := duemsgpack.Marshal(want)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	const wantWire = "83a269642aa46e616d65a3647565a5666c61677393c3c2c3"
	if got := fmt.Sprintf("%x", encoded); got != wantWire {
		t.Fatalf("wire bytes = %s, want %s", got, wantWire)
	}
	var got payload
	if err := duemsgpack.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip = %#v, want %#v", got, want)
	}
}

// TestUnmarshalRejectsMalformedWithoutPanic verifies truncated fixext and oversized container
// headers return errors without panicking or exhausting memory (CVE-2026-32284 regression).
func TestUnmarshalRejectsMalformedWithoutPanic(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "fixext1_truncated", raw: []byte{0xd4, 0}},
		{name: "fixext2_truncated", raw: []byte{0xd5, 0}},
		{name: "fixext4_truncated", raw: []byte{0xd6, 0}},
		{name: "fixext8_truncated", raw: []byte{0xd7, 0}},
		{name: "fixext16_truncated", raw: []byte{0xd8, 0}},
		{name: "ext8_truncated", raw: []byte{0xc7, 0x04, 0x01}},
		{name: "ext16_truncated", raw: []byte{0xc8, 0x00, 0x04, 0x01}},
		{name: "ext32_oversized", raw: []byte{0xc9, 0xff, 0xff, 0xff, 0xff, 0x01}},
		{name: "bin32_oversized", raw: []byte{0xc6, 0xff, 0xff, 0xff, 0xff}},
		{name: "str32_oversized", raw: []byte{0xdb, 0xff, 0xff, 0xff, 0xff}},
		{name: "array32_oversized", raw: []byte{0xdd, 0xff, 0xff, 0xff, 0xff}},
		{name: "map32_oversized", raw: []byte{0xdf, 0xff, 0xff, 0xff, 0xff}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var value any
			if err := duemsgpack.Unmarshal(tc.raw, &value); err == nil {
				t.Fatalf("Unmarshal(%x) returned nil error", tc.raw)
			}
		})
	}
}

// BenchmarkMarshal measures encoding a 1KB value into a new slice.
func BenchmarkMarshal(b *testing.B) {
	value := map[string]string{"message": string(make([]byte, 1024))}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		if _, err := duemsgpack.Marshal(value); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAppend measures encoding a 1KB value into a reusable buffer.
func BenchmarkAppend(b *testing.B) {
	value := map[string]string{"message": string(make([]byte, 1024))}
	dst := make([]byte, 0, 2048)

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		var err error
		dst, err = duemsgpack.DefaultCodec.Append(dst[:0], value)
		if err != nil {
			b.Fatal(err)
		}
	}
}
