package ws_test

import (
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/network/ws/v2"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/network"
	"github.com/dobyte/due/v2/packet"
	"github.com/gorilla/websocket"
)

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func dialWS(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, _, err := (&websocket.Dialer{}).Dial(url, nil)
		if err == nil {
			return conn
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("dial %s timed out", url)
	return nil
}

func TestServer_MaxMessageBytes(t *testing.T) {
	t.Run("oversized rejected with close 1009", func(t *testing.T) {
		port := freeTCPPort(t)
		var received atomic.Int32

		server := ws.NewServer(
			ws.WithServerAddr("127.0.0.1:"+strconv.Itoa(port)),
			ws.WithServerPath("/read-limit-test"),
			ws.WithServerMaxMessageBytes(1024),
		)
		server.OnReceive(func(conn network.Conn, buf buffer.Buffer) {
			received.Add(1)
			buf.Release()
		})

		if err := server.Start(); err != nil {
			t.Fatalf("server start: %v", err)
		}
		defer server.Stop()

		conn := dialWS(t, "ws://127.0.0.1:"+strconv.Itoa(port)+"/read-limit-test")
		defer conn.Close()

		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		// Write a fragmented 64KB binary message so gorilla trips the 1KB read limit
		// and sends close 1009 cleanly without kernel recv-buffer RST flakiness.
		w, err := conn.NextWriter(websocket.BinaryMessage)
		if err != nil {
			t.Fatalf("NextWriter: %v", err)
		}
		_, _ = w.Write(make([]byte, 64*1024))
		_ = w.Close()

		_, _, err = conn.ReadMessage()
		if err == nil {
			t.Fatal("expected read error after oversized message, got nil")
		}
		closeErr, ok := err.(*websocket.CloseError)
		if !ok || closeErr.Code != websocket.CloseMessageTooBig {
			t.Fatalf("expected close 1009 (message too big), got %v", err)
		}

		if got := received.Load(); got != 0 {
			t.Fatalf("oversized message should never be delivered, delivered=%d", got)
		}
	})

	t.Run("just over custom limit rejected with close 1009", func(t *testing.T) {
		port := freeTCPPort(t)
		var received atomic.Int32

		server := ws.NewServer(
			ws.WithServerAddr("127.0.0.1:"+strconv.Itoa(port)),
			ws.WithServerPath("/read-limit-boundary"),
			ws.WithServerMaxMessageBytes(1024),
		)
		server.OnReceive(func(conn network.Conn, buf buffer.Buffer) {
			received.Add(1)
			buf.Release()
		})

		if err := server.Start(); err != nil {
			t.Fatalf("server start: %v", err)
		}
		defer server.Stop()

		conn := dialWS(t, "ws://127.0.0.1:"+strconv.Itoa(port)+"/read-limit-boundary")
		defer conn.Close()

		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		if err := conn.WriteMessage(websocket.BinaryMessage, make([]byte, 1025)); err != nil {
			t.Fatalf("write boundary oversized message: %v", err)
		}

		_, _, err := conn.ReadMessage()
		closeErr, ok := err.(*websocket.CloseError)
		if !ok || closeErr.Code != websocket.CloseMessageTooBig {
			t.Fatalf("expected close 1009 (message too big), got %v", err)
		}
		if got := received.Load(); got != 0 {
			t.Fatalf("oversized message delivered=%d, want 0", got)
		}
	})

	t.Run("within custom limit delivered", func(t *testing.T) {
		port := freeTCPPort(t)
		delivered := make(chan []byte, 1)

		server := ws.NewServer(
			ws.WithServerAddr("127.0.0.1:"+strconv.Itoa(port)),
			ws.WithServerPath("/read-limit-ok"),
			ws.WithServerMaxMessageBytes(1024),
		)
		server.OnReceive(func(conn network.Conn, buf buffer.Buffer) {
			data := append([]byte(nil), buf.Bytes()...)
			buf.Release()
			delivered <- data
		})

		if err := server.Start(); err != nil {
			t.Fatalf("server start: %v", err)
		}
		defer server.Stop()

		conn := dialWS(t, "ws://127.0.0.1:"+strconv.Itoa(port)+"/read-limit-ok")
		defer conn.Close()

		msgBuf, err := packet.PackMessage(1001, 1, []byte("ok"))
		if err != nil {
			t.Fatalf("PackMessage: %v", err)
		}
		raw := append([]byte(nil), msgBuf.Bytes()...)
		msgBuf.Release()

		if err := conn.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write message: %v", err)
		}

		select {
		case got := <-delivered:
			if len(got) != len(raw) {
				t.Fatalf("delivered len = %d, want %d", len(got), len(raw))
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for message within read limit")
		}
	})

	t.Run("default 256KB limit enforced and non-positive option ignored", func(t *testing.T) {
		for _, opt := range []ws.ServerOption{
			ws.WithServerMaxMessageBytes(0),
			ws.WithServerMaxMessageBytes(-1),
		} {
			port := freeTCPPort(t)
			var received atomic.Int32

			server := ws.NewServer(
				ws.WithServerAddr("127.0.0.1:"+strconv.Itoa(port)),
				ws.WithServerPath("/read-limit-default"),
				opt,
			)
			server.OnReceive(func(conn network.Conn, buf buffer.Buffer) {
				received.Add(1)
				buf.Release()
			})

			if err := server.Start(); err != nil {
				t.Fatalf("server start: %v", err)
			}

			conn := dialWS(t, "ws://127.0.0.1:"+strconv.Itoa(port)+"/read-limit-default")
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))

			// Write a fragmented message totaling 256KB+1 bytes so the server
			// consumes frames up to the 256KB limit and emits close 1009 cleanly
			// without triggering a TCP RST from unread kernel buffer bytes.
			w, err := conn.NextWriter(websocket.TextMessage)
			if err != nil {
				_ = conn.Close()
				_ = server.Stop()
				t.Fatalf("NextWriter: %v", err)
			}
			_, _ = w.Write(make([]byte, 256*1024+1))
			_ = w.Close()

			_, _, err = conn.ReadMessage()
			_ = conn.Close()
			_ = server.Stop()

			closeErr, ok := err.(*websocket.CloseError)
			if !ok || closeErr.Code != websocket.CloseMessageTooBig {
				t.Fatalf("expected close 1009 for >256KB default limit, got %v", err)
			}
			if got := received.Load(); got != 0 {
				t.Fatalf("oversized message delivered=%d, want 0", got)
			}
		}
	})
}
