//go:build livedb

package pgmo

import (
	"context"
	"io"
	"net"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// relay forwards each connection ln accepts to target, as a tunnel's local
// end does, until ln is closed.
func relay(ln net.Listener, target string) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			u, err := net.Dial("tcp", target)
			if err != nil {
				return
			}
			go func() { io.Copy(u, c); u.Close() }()
			io.Copy(c, u)
		}()
	}
}

// TestLiveTransport runs the transport's hook sites against -livedb through
// a loopback relay: the root pool, another database's pool, a dedicated
// session and a cancel request each dial through the transport.
func TestLiveTransport(t *testing.T) {
	_, ctx, done := liveDB(t)
	defer done()
	pc, err := pgconn.ParseConfig(*liveConnString)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go relay(ln, net.JoinHostPort(pc.Host, strconv.Itoa(int(pc.Port))))
	port := ln.Addr().(*net.TCPAddr).Port
	tr := &recordingTransport{}
	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return tr.dial(ctx, network, ln.Addr().String())
	}
	s, err := Connect(ctx, ConnectionOptions{ConnString: *liveConnString, ApplicationName: "pgmo - live transport"}, WithTransport(dial, tr.lookup))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if !s.Transported() {
		t.Error("Transported() = false")
	}
	other := "postgres"
	if s.CurrentDatabase() == other {
		other = "template1"
	}
	if db := currentDatabase(t, s.DatabaseQuerier(other)); db != other {
		t.Errorf("another database's pool is on %q, want %q", db, other)
	}
	c, err := s.OpenSession(ctx, "", SessionHandlers{})
	if err != nil {
		t.Fatal(err)
	}
	c.Close(ctx)
	if n := tr.dialsTo("", port); n < 3 {
		t.Errorf("%d dials through the relay for the root pool, %s and a session, want 3 or more", n, other)
	}
	var v any
	liveCancelled(t, "cancel over the transport", cancelSoon(t), context.Canceled, func(ctx context.Context) error {
		return queryRowScan(ctx, s.Querier(), liveSleep, nil, &v)
	})
	if n := tr.dialsTo("transport", port); n != 1 {
		t.Errorf("%d cancel dials through the relay, want 1", n)
	}
}
