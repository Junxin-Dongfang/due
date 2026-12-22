package protocol_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/transporter/internal/codes"
	"github.com/dobyte/due/v2/internal/transporter/internal/def"
	"github.com/dobyte/due/v2/internal/transporter/internal/protocol"
	duetrace "github.com/dobyte/due/v2/trace"
)

func sampleTraceContext(seed byte) []byte {
	tc := make([]byte, duetrace.ContextLength)
	for i := range tc {
		tc[i] = seed + byte(i)
	}
	return tc
}

func TestEncodeDeliverReq(t *testing.T) {
	buf := protocol.EncodeDeliverReq(1, 2, 3, nil, buffer.NewNocopyBuffer([]byte("hello world")))
	defer buf.Release()

	raw := buf.Bytes()
	if raw[def.SizeBytes] != def.DataBit {
		t.Fatalf("header = %#x, want %#x", raw[def.SizeBytes], def.DataBit)
	}
}

func TestEncodeDeliverReqBuffer(t *testing.T) {
	cases := []struct {
		name     string
		seq      uint64
		cid      int64
		uid      int64
		tc       []byte
		headroom int
		payload  []byte
		wantHdr  uint8
	}{
		{
			name:     "without_trace",
			seq:      1,
			cid:      2,
			uid:      3,
			tc:       nil,
			headroom: protocol.DeliverReqHeadroom(),
			payload:  []byte("hello world"),
			wantHdr:  def.DataBit,
		},
		{
			name:     "with_trace_inplace",
			seq:      9,
			cid:      42,
			uid:      99,
			tc:       sampleTraceContext(0x10),
			headroom: protocol.DeliverReqTraceHeadroom(),
			payload:  []byte("traced payload"),
			wantHdr:  def.DataBit | def.TraceBit,
		},
		{
			name:     "with_trace_empty_payload",
			seq:      math.MaxUint64,
			cid:      math.MaxInt64,
			uid:      -1,
			tc:       sampleTraceContext(0xa0),
			headroom: protocol.DeliverReqTraceHeadroom(),
			payload:  nil,
			wantHdr:  def.DataBit | def.TraceBit,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := protocol.EncodeDeliverReq(tc.seq, tc.cid, tc.uid, tc.tc, buffer.NewBytes(append([]byte(nil), tc.payload...)))
			defer want.Release()
			wantBytes := append([]byte(nil), want.Bytes()...)

			message := buffer.MallocBytesWithHeadroom(tc.headroom, len(tc.payload))
			if message == nil {
				t.Fatal("MallocBytesWithHeadroom returned nil")
			}
			defer message.Release()

			copy(message.Bytes(), tc.payload)

			got := protocol.EncodeDeliverReqBuffer(tc.seq, tc.cid, tc.uid, tc.tc, message)
			if got != message {
				t.Fatal("expect the pooled buffer to be reused in place")
			}
			if nodes := got.Nodes(); nodes != 1 {
				t.Fatalf("Nodes() = %d, want 1", nodes)
			}
			gotBytes := got.Bytes()
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("frame = %v, want %v", gotBytes, wantBytes)
			}
			hdr := gotBytes[def.SizeBytes]
			if hdr != tc.wantHdr {
				t.Fatalf("header = %#x, want %#x", hdr, tc.wantHdr)
			}

			body := append([]byte(nil), gotBytes[def.SizeBytes+def.HeaderBytes+def.RouteBytes+def.SeqBytes:]...)
			data := buffer.NewBytes(body, true)
			cid, uid, gotTC, messageData, err := protocol.DecodeDeliverReq(hdr, data)
			if err != nil {
				t.Fatalf("DecodeDeliverReq failed: %v", err)
			}
			if cid != tc.cid || uid != tc.uid {
				t.Errorf("cid/uid = %d/%d, want %d/%d", cid, uid, tc.cid, tc.uid)
			}
			if !bytes.Equal(gotTC, tc.tc) {
				t.Errorf("trace = %x, want %x", gotTC, tc.tc)
			}
			if !bytes.Equal(messageData.Bytes(), tc.payload) {
				t.Errorf("payload = %q, want %q", messageData.Bytes(), tc.payload)
			}

			// Mutating the underlying frame bytes after decode must not corrupt gotTC.
			for i := range body {
				body[i] = 0xff
			}
			if !bytes.Equal(gotTC, tc.tc) {
				t.Errorf("trace aliased input buffer: got %x, want %x", gotTC, tc.tc)
			}
		})
	}
}

func TestEncodeDeliverReqBufferFallback(t *testing.T) {
	payload := []byte("hello world")

	t.Run("no_headroom_without_trace", func(t *testing.T) {
		want := protocol.EncodeDeliverReq(1, 2, 3, nil, buffer.NewBytes(append([]byte(nil), payload...)))
		defer want.Release()
		wantBytes := want.Bytes()

		message := buffer.MallocBytes(len(payload))
		copy(message.Bytes(), payload)

		got := protocol.EncodeDeliverReqBuffer(1, 2, 3, nil, message)
		defer got.Release()

		if _, ok := got.(*buffer.NocopyBuffer); !ok {
			t.Errorf("expect a segmented buffer without headroom, got %T", got)
		}
		if !bytes.Equal(got.Bytes(), wantBytes) {
			t.Errorf("frame = %v, want %v", got.Bytes(), wantBytes)
		}
	})

	t.Run("non_trace_headroom_with_trace_falls_back", func(t *testing.T) {
		tc := sampleTraceContext(0x33)
		want := protocol.EncodeDeliverReq(1, 2, 3, tc, buffer.NewBytes(append([]byte(nil), payload...)))
		defer want.Release()
		wantBytes := want.Bytes()

		message := buffer.MallocBytesWithHeadroom(protocol.DeliverReqHeadroom(), len(payload))
		copy(message.Bytes(), payload)

		got := protocol.EncodeDeliverReqBuffer(1, 2, 3, tc, message)
		defer got.Release()

		if _, ok := got.(*buffer.NocopyBuffer); !ok {
			t.Errorf("expect fallback to NocopyBuffer when headroom < DeliverReqTraceHeadroom, got %T", got)
		}
		if !bytes.Equal(got.Bytes(), wantBytes) {
			t.Errorf("frame = %v, want %v", got.Bytes(), wantBytes)
		}
	})
}

func TestEncodeDeliverReqIgnoresInvalidTraceContext(t *testing.T) {
	payload := []byte("hello world")
	base := protocol.EncodeDeliverReq(1, 2, 3, nil, buffer.NewNocopyBuffer(payload))
	defer base.Release()
	wantBytes := append([]byte(nil), base.Bytes()...)

	for _, invalid := range [][]byte{
		{},
		[]byte("short"),
		make([]byte, duetrace.ContextLength-1),
		make([]byte, duetrace.ContextLength+1),
	} {
		got := protocol.EncodeDeliverReq(1, 2, 3, invalid, buffer.NewNocopyBuffer(payload))
		gotBytes := append([]byte(nil), got.Bytes()...)
		got.Release()

		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("len=%d changed wire bytes:\ngot =%v\nwant=%v", len(invalid), gotBytes, wantBytes)
		}

		msg := buffer.MallocBytesWithHeadroom(protocol.DeliverReqHeadroom(), len(payload))
		copy(msg.Bytes(), payload)
		buf := protocol.EncodeDeliverReqBuffer(1, 2, 3, invalid, msg)
		if buf != msg {
			t.Fatalf("len=%d did not reuse headroom in place", len(invalid))
		}
		if !bytes.Equal(buf.Bytes(), wantBytes) {
			t.Fatalf("len=%d buffer path changed wire bytes", len(invalid))
		}
		buf.Release()
	}
}

func TestDecodeDeliverReqRejectsTruncatedFrames(t *testing.T) {
	cases := []struct {
		name   string
		header uint8
		body   []byte
	}{
		{name: "no_trace_empty", header: def.DataBit, body: nil},
		{name: "no_trace_short", header: def.DataBit, body: make([]byte, def.B64*2-1)},
		{name: "trace_empty", header: def.DataBit | def.TraceBit, body: nil},
		{name: "trace_only_ids", header: def.DataBit | def.TraceBit, body: make([]byte, def.B64*2)},
		{name: "trace_truncated_by_one", header: def.DataBit | def.TraceBit, body: make([]byte, def.B64*2+duetrace.ContextLength-1)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := buffer.NewBytes(tc.body, true)
			if _, _, _, _, err := protocol.DecodeDeliverReq(tc.header, buf); !errors.Is(err, errors.ErrInvalidMessage) {
				t.Fatalf("DecodeDeliverReq error = %v, want %v", err, errors.ErrInvalidMessage)
			}
			if buf.Len() != len(tc.body) {
				t.Fatalf("failed decode mutated buffer len = %d, want %d", buf.Len(), len(tc.body))
			}
		})
	}
}

func TestEncodeDeliverRes(t *testing.T) {
	buf := protocol.EncodeDeliverRes(1, codes.OK)
	defer buf.Release()

	t.Log(buf.Bytes())
}

func TestDecodeDeliverRes(t *testing.T) {
	req := protocol.EncodeDeliverRes(1, codes.OK)
	buf := buffer.NewBytes(req.Bytes()[def.SizeBytes+def.HeaderBytes+def.RouteBytes+def.SeqBytes:])
	defer req.Release()

	code, err := protocol.DecodeDeliverRes(buf)
	if err != nil {
		t.Fatal(err)
	}
	if code != codes.OK {
		t.Fatalf("code = %d, want %d", code, codes.OK)
	}
}
