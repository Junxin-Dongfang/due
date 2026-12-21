package trace_test

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/network"
	"github.com/dobyte/due/v2/trace"
)

func TestContextCarrier(t *testing.T) {
	if got := trace.TraceContextFromContext(nil); got != nil {
		t.Fatalf("TraceContextFromContext(nil) = %x, want nil", got)
	}
	if got := trace.TraceContextFromContext(context.Background()); got != nil {
		t.Fatalf("TraceContextFromContext(background) = %x, want nil", got)
	}

	raw := make([]byte, trace.ContextLength)
	for i := range raw {
		raw[i] = byte(i + 1)
	}

	ctx := trace.WithTraceContext(nil, raw)
	raw[0] = 0xff

	got := trace.TraceContextFromContext(ctx)
	if len(got) != trace.ContextLength || got[0] != 1 {
		t.Fatalf("TraceContextFromContext = %x, want immutable copy starting with 0x01", got)
	}

	got[1] = 0xee
	again := trace.TraceContextFromContext(ctx)
	if again[1] != 2 {
		t.Fatalf("mutating returned slice affected stored carrier: %x", again)
	}

	for _, bad := range [][]byte{nil, {}, make([]byte, trace.ContextLength-1), make([]byte, trace.ContextLength+1)} {
		base := context.Background()
		if out := trace.WithTraceContext(base, bad); out != base {
			t.Fatalf("WithTraceContext with len=%d wrapped context, want unchanged base", len(bad))
		}
	}
}

func TestConnCarrier(t *testing.T) {
	trace.StoreTraceContext(nil, make([]byte, trace.ContextLength))
	trace.ClearTraceContext(nil)
	if got := trace.TraceContextFromConn(nil); got != nil {
		t.Fatalf("TraceContextFromConn(nil) = %x, want nil", got)
	}

	nilAttrConn := &nilAttrConn{}
	trace.StoreTraceContext(nilAttrConn, make([]byte, trace.ContextLength))
	trace.ClearTraceContext(nilAttrConn)
	if got := trace.TraceContextFromConn(nilAttrConn); got != nil {
		t.Fatalf("TraceContextFromConn(nilAttrConn) = %x, want nil", got)
	}

	conn := &stubConn{attr: &stubAttr{values: map[any]any{}}}
	raw := make([]byte, trace.ContextLength)
	for i := range raw {
		raw[i] = byte(0x20 + i)
	}

	trace.StoreTraceContext(conn, []byte("invalid"))
	if got := trace.TraceContextFromConn(conn); got != nil {
		t.Fatalf("invalid trace stored on conn: %x", got)
	}

	trace.StoreTraceContext(conn, raw)
	want := append([]byte(nil), raw...)
	raw[0] = 0x99

	got := trace.TraceContextFromConn(conn)
	if !bytes.Equal(got, want) {
		t.Fatalf("TraceContextFromConn = %x, want %x", got, want)
	}

	trace.ClearTraceContext(conn)
	if got := trace.TraceContextFromConn(conn); got != nil {
		t.Fatalf("TraceContextFromConn after Clear = %x, want nil", got)
	}
}

type nilAttrConn struct {
	stubConn
}

func (c *nilAttrConn) Attr() network.Attr { return nil }

type stubConn struct {
	attr *stubAttr
}

func (c *stubConn) ID() int64                { return 1 }
func (c *stubConn) UID() int64               { return 2 }
func (c *stubConn) Attr() network.Attr       { return c.attr }
func (c *stubConn) Bind(int64) error         { return nil }
func (c *stubConn) Unbind() error            { return nil }
func (c *stubConn) Push(buffer.Buffer) error { return nil }
func (c *stubConn) State() network.ConnState { return network.ConnOpened }
func (c *stubConn) Close(...bool) error      { return nil }
func (c *stubConn) CloseIf(int64) error      { return nil }
func (c *stubConn) LocalIP() (string, error) { return "127.0.0.1", nil }
func (c *stubConn) LocalAddr() (net.Addr, error) {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}, nil
}
func (c *stubConn) RemoteIP() (string, error) { return "127.0.0.1", nil }
func (c *stubConn) RemoteAddr() (net.Addr, error) {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}, nil
}

type stubAttr struct {
	values map[any]any
}

func (a *stubAttr) Set(key, value any) { a.values[key] = value }
func (a *stubAttr) Get(key any) (any, bool) {
	v, ok := a.values[key]
	return v, ok
}
func (a *stubAttr) Del(key any) bool {
	if _, ok := a.values[key]; !ok {
		return false
	}
	delete(a.values, key)
	return true
}
func (a *stubAttr) Clear() { clear(a.values) }
func (a *stubAttr) Visit(fn func(key, value any) bool) {
	for k, v := range a.values {
		if !fn(k, v) {
			return
		}
	}
}
