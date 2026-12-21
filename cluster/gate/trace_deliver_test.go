package gate

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	nodetransport "github.com/dobyte/due/v2/internal/transporter/node"
	"github.com/dobyte/due/v2/packet"
	"github.com/dobyte/due/v2/registry"
	duetrace "github.com/dobyte/due/v2/trace"
)

type traceDeliverRecord struct {
	gid     string
	cid     int64
	uid     int64
	tc      []byte
	route   int32
	seq     int32
	payload []byte
}

type traceDeliverNode struct {
	delivered chan traceDeliverRecord
}

func (*traceDeliverNode) Trigger(context.Context, string, int64, int64, cluster.Event) error {
	return nil
}

func (p *traceDeliverNode) Deliver(ctx context.Context, gid, _ string, cid, uid int64, buf buffer.Buffer) error {
	route, seq, msg, err := packet.UnpackMessage(buf)
	if err != nil {
		buf.Release()
		return err
	}
	payload := append([]byte(nil), msg.Bytes()...)
	buf.Release()

	p.delivered <- traceDeliverRecord{
		gid:     gid,
		cid:     cid,
		uid:     uid,
		tc:      duetrace.TraceContextFromContext(ctx),
		route:   route,
		seq:     seq,
		payload: payload,
	}
	return nil
}

func (*traceDeliverNode) GetState() (cluster.State, error) { return cluster.Work, nil }
func (*traceDeliverNode) SetState(cluster.State) error     { return nil }

func TestGateHandleReceivePropagatesTraceCarrierToNode(t *testing.T) {
	recorder := &traceDeliverNode{delivered: make(chan traceDeliverRecord, 4)}
	server, err := nodetransport.NewServer(recorder, &nodetransport.ServerOptions{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Stop() })

	f := newGateFixture(t)
	g := f.gate
	t.Cleanup(func() {
		g.proxy.close()
		g.cancel()
	})
	g.opts.registry = &disconnectRegistry{
		gateRegistry: f.registry,
		instance: &registry.ServiceInstance{
			ID:       "trace-node",
			Name:     "node",
			Kind:     "node",
			State:    cluster.Work.String(),
			Endpoint: server.Endpoint().String(),
			Routes:   []registry.Route{{ID: 1001}},
		},
	}
	g.proxy = newProxy(g)
	g.proxy.nodeLinker.WatchClusterInstance()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for !g.proxy.nodeLinker.HasNode("trace-node") {
		select {
		case <-ctx.Done():
			t.Fatal("node was not discovered")
		case <-time.After(time.Millisecond):
		}
	}

	g.state.Store(int32(cluster.Work))
	conn := newGateConn(7, 99)

	wantTC := make([]byte, duetrace.ContextLength)
	for i := range wantTC {
		wantTC[i] = byte(0x70 + i)
	}
	duetrace.StoreTraceContext(conn, wantTC)

	msg1, err := packet.PackMessage(1001, 42, []byte(`{"ping":1}`))
	if err != nil {
		t.Fatalf("PackMessage: %v", err)
	}
	g.handleReceive(conn, msg1)

	select {
	case rec := <-recorder.delivered:
		if rec.gid != g.opts.id || rec.cid != 7 || rec.uid != 99 {
			t.Fatalf("unexpected delivery metadata: %+v", rec)
		}
		if rec.route != 1001 || rec.seq != 42 || string(rec.payload) != `{"ping":1}` {
			t.Fatalf("unexpected message: route=%d seq=%d payload=%q", rec.route, rec.seq, rec.payload)
		}
		if !bytes.Equal(rec.tc, wantTC) {
			t.Fatalf("trace carrier = %x, want %x", rec.tc, wantTC)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for traced delivery")
	}

	duetrace.ClearTraceContext(conn)

	msg2, err := packet.PackMessage(1001, 43, []byte(`{"ping":2}`))
	if err != nil {
		t.Fatalf("PackMessage: %v", err)
	}
	g.handleReceive(conn, msg2)

	select {
	case rec := <-recorder.delivered:
		if rec.route != 1001 || rec.seq != 43 || string(rec.payload) != `{"ping":2}` {
			t.Fatalf("unexpected plain message: route=%d seq=%d payload=%q", rec.route, rec.seq, rec.payload)
		}
		if rec.tc != nil {
			t.Fatalf("trace carrier after clear = %x, want nil", rec.tc)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for plain delivery")
	}
}
