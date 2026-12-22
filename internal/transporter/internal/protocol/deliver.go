package protocol

import (
	"encoding/binary"

	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/transporter/internal/def"
	"github.com/dobyte/due/v2/internal/transporter/internal/route"
	duetrace "github.com/dobyte/due/v2/trace"
)

const (
	deliverReqBytes      = def.SizeBytes + def.HeaderBytes + def.RouteBytes + def.SeqBytes + def.B64 + def.B64
	deliverTraceReqBytes = deliverReqBytes + duetrace.ContextLength
	deliverResBytes      = def.SizeBytes + def.HeaderBytes + def.RouteBytes + def.SeqBytes + def.CodeBytes
)

// EncodeDeliverReq encodes a deliver request.
// Note that buf contains the full protocol.
// Protocol: public section: {size + header + route + seq} + private section: {cid + uid + [trace] + <message packet>}
func EncodeDeliverReq(seq uint64, cid int64, uid int64, tc []byte, buf buffer.Buffer) *buffer.NocopyBuffer {
	hasTrace := len(tc) == duetrace.ContextLength
	header := def.DataBit
	headerBytes := deliverReqBytes
	if hasTrace {
		header |= def.TraceBit
		headerBytes = deliverTraceReqBytes
	}

	writer := buffer.MallocWriter(headerBytes)
	writer.WriteUint32s(binary.BigEndian, uint32(headerBytes-def.SizeBytes+buf.Len()))
	writer.WriteUint8s(header)
	writer.WriteUint8s(route.Deliver)
	writer.WriteUint64s(binary.BigEndian, seq)
	writer.WriteInt64s(binary.BigEndian, cid, uid)
	if hasTrace {
		writer.WriteBytes(tc...)
	}

	return buffer.NewNocopyBuffer(writer, buf)
}

// DeliverReqHeadroom returns the headroom required to prepend a deliver request header without trace in place.
func DeliverReqHeadroom() int {
	return deliverReqBytes
}

// DeliverReqTraceHeadroom returns the headroom required to prepend a deliver request header with trace in place.
func DeliverReqTraceHeadroom() int {
	return deliverTraceReqBytes
}

// EncodeDeliverReqBuffer encodes a deliver request into the headroom reserved by message. It
// returns message itself on success and falls back to EncodeDeliverReq when the headroom is
// insufficient.
func EncodeDeliverReqBuffer(seq uint64, cid int64, uid int64, tc []byte, message *buffer.Bytes) buffer.Buffer {
	hasTrace := len(tc) == duetrace.ContextLength
	headerFlag := def.DataBit
	headerBytes := deliverReqBytes
	if hasTrace {
		headerFlag |= def.TraceBit
		headerBytes = deliverTraceReqBytes
	}

	payload := message.Len()

	header := message.Prepend(headerBytes)
	if header == nil {
		return EncodeDeliverReq(seq, cid, uid, tc, message)
	}

	binary.BigEndian.PutUint32(header, uint32(headerBytes-def.SizeBytes+payload))

	offset := def.SizeBytes
	header[offset] = headerFlag
	offset += def.HeaderBytes
	header[offset] = route.Deliver
	offset += def.RouteBytes
	binary.BigEndian.PutUint64(header[offset:], seq)
	offset += def.SeqBytes
	binary.BigEndian.PutUint64(header[offset:], uint64(cid))
	offset += def.B64
	binary.BigEndian.PutUint64(header[offset:], uint64(uid))
	if hasTrace {
		offset += def.B64
		copy(header[offset:], tc)
	}

	return message
}

// DecodeDeliverReq decodes a deliver request.
// Note that req contains only the private section; header carries the frame flags byte.
// Protocol: public section: {size + header + route + seq} + private section: {cid + uid + [trace] + <message packet>}
func DecodeDeliverReq(header uint8, req *buffer.Bytes) (int64, int64, []byte, *buffer.Bytes, error) {
	hasTrace := header&def.TraceBit == def.TraceBit
	minBytes := def.B64 * 2
	if hasTrace {
		minBytes += duetrace.ContextLength
	}

	if req.Len() < minBytes {
		return 0, 0, nil, nil, errors.ErrInvalidMessage
	}

	data := req.Bytes()
	cid := int64(binary.BigEndian.Uint64(data[:def.B64]))
	uid := int64(binary.BigEndian.Uint64(data[def.B64 : def.B64*2]))

	var tc []byte
	if hasTrace {
		// Copy out of req because pooled buffers are reused after release.
		tc = append([]byte(nil), data[def.B64*2:minBytes]...)
	}

	req.Slide(minBytes)

	return cid, uid, tc, req, nil
}

// EncodeDeliverRes encodes a deliver response.
// Protocol: size + header + route + seq + code
func EncodeDeliverRes(seq uint64, code uint16) *buffer.NocopyBuffer {
	writer := buffer.MallocWriter(deliverResBytes)
	writer.WriteUint32s(binary.BigEndian, uint32(deliverResBytes-def.SizeBytes))
	writer.WriteUint8s(def.DataBit)
	writer.WriteUint8s(route.Deliver)
	writer.WriteUint64s(binary.BigEndian, seq)
	writer.WriteUint16s(binary.BigEndian, code)

	return buffer.NewNocopyBuffer(writer)
}

// DecodeDeliverRes decodes a deliver response.
// Note that buf contains only the private section.
// Protocol: public section: {size + header + route + seq} + private section: {code}
func DecodeDeliverRes(buf buffer.Buffer) (uint16, error) {
	if buf.Len() != def.CodeBytes {
		return 0, errors.ErrInvalidMessage
	}

	return binary.BigEndian.Uint16(buf.Bytes()), nil
}
