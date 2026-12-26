package pgmo

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"maps"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// recordingTransport dials over TCP whatever network it is asked for,
// recording each dial and lookup. Its conns report network "transport"
// from RemoteAddr, so a dial back to one (a cancel request) is told apart.
type recordingTransport struct {
	mu      sync.Mutex
	dials   [][2]string // network, address
	lookups []string
	conns   []*transportConn
	err     error         // when set, every dial fails with it
	hold    chan struct{} // when set, a dial waits for it to close
}

// unresolvable is a host only the transport reaches, at the loopback, as it
// does any host under .invalid: a default dial of it fails.
const unresolvable = "pgmo-transport.invalid"

type transportConn struct {
	net.Conn
	addr    string
	retired atomic.Bool
}

func (c *transportConn) RemoteAddr() net.Addr { return transportAddr(c.addr) }
func (c *transportConn) Retired() bool        { return c.retired.Load() }

type transportAddr string

func (transportAddr) Network() string  { return "transport" }
func (a transportAddr) String() string { return string(a) }

func (r *recordingTransport) dial(_ context.Context, network, addr string) (net.Conn, error) {
	if host, port, _ := net.SplitHostPort(addr); strings.HasSuffix(host, ".invalid") {
		addr = net.JoinHostPort("127.0.0.1", port)
	}
	r.mu.Lock()
	r.dials = append(r.dials, [2]string{network, addr})
	err, hold := r.err, r.hold
	r.mu.Unlock()
	if hold != nil {
		<-hold
	}
	if err != nil {
		return nil, err
	}
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	tc := &transportConn{Conn: c, addr: addr}
	r.mu.Lock()
	r.conns = append(r.conns, tc)
	r.mu.Unlock()
	return tc, nil
}

func (r *recordingTransport) lookup(_ context.Context, host string) ([]string, error) {
	r.mu.Lock()
	r.lookups = append(r.lookups, host)
	r.mu.Unlock()
	return []string{host}, nil
}

func (r *recordingTransport) option() ServerOption { return WithTransport(r.dial, r.lookup) }

// dialsTo is how many dials reached the loopback port, over network when it
// is not "".
func (r *recordingTransport) dialsTo(network string, port int) int {
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, d := range r.dials {
		if d[1] == addr && (network == "" || d[0] == network) {
			n++
		}
	}
	return n
}

func (r *recordingTransport) retireAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.conns {
		c.retired.Store(true)
	}
}

// notifyRecorder is a WithCleanupNotify callback keeping each done.
type notifyRecorder struct {
	mu   sync.Mutex
	done []<-chan struct{}
}

func (n *notifyRecorder) notify(done <-chan struct{}) {
	n.mu.Lock()
	n.done = append(n.done, done)
	n.mu.Unlock()
}

func (n *notifyRecorder) calls() []<-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.done
}

// TestTransportHookSites: every connection the Server dials — its pool, a
// multi-host probe and the pool pinned after it, another database's pool, a
// dedicated session — goes through the transport, none through the default
// dialer; a failing dial fails Connect with its error.
func TestTransportHookSites(t *testing.T) {
	f := startFakeServer(t, 170002)
	o := f.options(t)
	o.Host = unresolvable
	tr := &recordingTransport{}
	s, err := Connect(testContext(t), o, tr.option())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	currentDatabase(t, s.DatabaseQuerier("other"))
	c, err := s.OpenSession(testContext(t), "third", SessionHandlers{})
	if err != nil {
		t.Fatal(err)
	}
	c.Close(testContext(t))
	if n := tr.dialsTo("", f.port()); n != 3 || f.sessions() != n || len(tr.lookups) == 0 {
		t.Errorf("single host: %d transport dials, %d sessions (%q), lookups %q; want 3 each, all looked up",
			n, f.sessions(), f.dbs(), tr.lookups)
	}

	g, dead := startFakeServer(t, 170002), deadPort(t)
	tr = &recordingTransport{}
	o = multiHost(t, g, dead, g.port())
	o.ConnString = strings.Replace(strings.Replace(o.ConnString, "127.0.0.1", "dead.invalid", 1), "127.0.0.1", "up.invalid", 1)
	s, err = Connect(testContext(t), o, tr.option())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	currentDatabase(t, s.Pool())
	if n := tr.dialsTo("", g.port()); n < 2 || g.sessions() != n || tr.dialsTo("", dead) == 0 ||
		len(tr.lookups) < 3 || !slices.Equal(slices.Compact(slices.Clone(tr.lookups)), []string{"dead.invalid", "up.invalid"}) {
		t.Errorf("multi-host: dials %q, %d sessions, lookups %q; want the probe of both and the pinned pool through the transport, dead.invalid then up.invalid looked up", tr.dials, g.sessions(), tr.lookups)
	}

	h := startFakeServer(t, 170002)
	tr = &recordingTransport{err: errors.New("the test's transport refuses")}
	if _, err := Connect(testContext(t), h.options(t), tr.option()); !errors.Is(err, tr.err) || h.sessions() != 0 {
		t.Errorf("failing dial: err = %v, %d sessions; want the dial's error and none", err, h.sessions())
	}

	for _, o := range []ServerOption{WithTransport(nil, tr.lookup), WithTransport(tr.dial, nil)} {
		if _, err := Connect(testContext(t), h.options(t), o); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("nil dial or lookup: err = %v, want ErrInvalidRequest", err)
		}
	}
}

// TestTransportRootPoolMinimums: through a transport the root pool dials
// nothing ahead, whatever the connection string asks; without one it keeps
// what was asked.
func TestTransportRootPoolMinimums(t *testing.T) {
	f := startFakeServer(t, 170002)
	o := f.options(t)
	o.ConnString += " pool_min_conns=2 pool_min_idle_conns=1"
	for _, tc := range []struct {
		opts          []ServerOption
		minConns, idl int32
	}{{[]ServerOption{(&recordingTransport{}).option()}, 0, 0}, {nil, 2, 1}} {
		s, err := Connect(testContext(t), o, tc.opts...)
		if err != nil {
			t.Fatal(err)
		}
		cfg := s.Pool().Config()
		s.Close()
		if cfg.MinConns != tc.minConns || cfg.MinIdleConns != tc.idl {
			t.Errorf("transport %v: MinConns %d, MinIdleConns %d; want %d, %d",
				tc.opts != nil, cfg.MinConns, cfg.MinIdleConns, tc.minConns, tc.idl)
		}
	}
}

// TestTransportRetiredConnCheckout: an idle connection whose transport has
// retired is not lent again: the next statement dials a fresh one, on the
// root pool and another database's, in plaintext and under TLS.
func TestTransportRetiredConnCheckout(t *testing.T) {
	rc := &transportConn{}
	rc.retired.Store(true)
	if !retiredTransport(tls.Client(tls.Client(rc, &tls.Config{}), &tls.Config{})) {
		t.Error("a retired conn under two TLS layers is not retired")
	}
	for _, name := range []string{"plaintext", "verify_full"} {
		t.Run(name, func(t *testing.T) {
			var root string
			f := startFakeServer(t, 170002, func(f *fakeServer) {
				if name == "verify_full" {
					f.tls, root = serverTLS(t)
				}
			})
			o := f.options(t)
			if name == "verify_full" {
				o.SSLRootCert, o.SSLMode = root, SSLModeVerifyFull
			}
			tr := &recordingTransport{}
			s, err := Connect(testContext(t), o, tr.option())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			currentDatabase(t, s.DatabaseQuerier("other"))
			s.mu.Lock()
			other := s.pools["other"].q.(*pgxpool.Pool)
			s.mu.Unlock()

			for _, p := range []*pgxpool.Pool{s.Pool(), other} {
				c, err := p.Acquire(testContext(t))
				if err != nil {
					t.Fatal(err)
				}
				nc := c.Conn().PgConn().Conn()
				if _, isTLS := nc.(*tls.Conn); isTLS != (name == "verify_full") {
					t.Errorf("%s: the pooled conn is a %T", p.Config().ConnConfig.Database, nc)
				}
				tr.retireAll()
				c.Release()
				n := f.sessions()
				currentDatabase(t, p)
				if f.sessions() != n+1 {
					t.Errorf("%s: %d sessions after the retired conn's checkout, want %d", p.Config().ConnConfig.Database, f.sessions(), n+1)
				}
			}
		})
	}
}

// TestTransportNewServerRejected: a transport is Connect's alone; NewServer
// refuses it before reading anything and leaves the caller's pool open.
func TestTransportNewServerRejected(t *testing.T) {
	f := startFakeServer(t, 170002)
	cfg, err := f.options(t).poolConfig()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(testContext(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	_, err = NewServer(testContext(t), pool, (&recordingTransport{}).option())
	if !errors.Is(err, ErrInvalidRequest) || !strings.HasPrefix(err.Error(), "pgmo: new server: ") {
		t.Errorf("NewServer with a transport: err = %v, want ErrInvalidRequest", err)
	}
	if queries, _, _ := f.seen(t, 0); len(queries) != 0 {
		t.Errorf("queries %q before the refusal, want none", queries)
	}
	currentDatabase(t, pool)
}

// TestTransportRejectsDatabaseOpener: a DatabaseOpener would reach other
// databases around the transport, so the two together are refused before
// any dial; each alone connects.
func TestTransportRejectsDatabaseOpener(t *testing.T) {
	f := startFakeServer(t, 170002)
	opener := WithDatabaseOpener(func(context.Context, string) (Querier, error) { return nil, errors.New("unused") })
	tr := &recordingTransport{}
	for _, opts := range [][]ServerOption{{opener, tr.option()}, {tr.option(), opener}} {
		if _, err := Connect(testContext(t), f.options(t), opts...); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("opener and transport: err = %v, want ErrInvalidRequest", err)
		}
	}
	if len(tr.dials) != 0 || f.sessions() != 0 {
		t.Errorf("%d transport dials, %d sessions before the refusal, want none", len(tr.dials), f.sessions())
	}
	for _, o := range []ServerOption{opener, tr.option()} {
		s, err := Connect(testContext(t), f.options(t), o)
		if err != nil {
			t.Fatal(err)
		}
		s.Close()
	}
}

// TestTransportCancelOverTLS: a cancel request is dialled through the
// transport to the session's own address, and sent there under TLS.
func TestTransportCancelOverTLS(t *testing.T) {
	var root string
	f := startFakeServer(t, 170002, func(f *fakeServer) { f.tls, root = serverTLS(t) })
	o := f.options(t)
	o.SSLRootCert, o.SSLMode = root, SSLModeVerifyFull
	tr := &recordingTransport{}
	s, err := Connect(testContext(t), o, tr.option())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	sleepIsCancelled(t, func(ctx context.Context) error {
		_, err := s.Pool().Exec(ctx, "sleep")
		return err
	})
	f.mu.Lock()
	tlsCancels, requests := f.tlsCancels, len(f.cancelRequests)
	f.mu.Unlock()
	if n := tr.dialsTo("transport", f.port()); n != 1 || tlsCancels != 1 || requests != 1 {
		t.Errorf("%d cancel dials through the transport, %d under TLS, %d accepted; want 1 each (dials %q)", n, tlsCancels, requests, tr.dials)
	}
	currentDatabase(t, s.Pool())
}

// TestTransportFailedConnectReturnsBeforeCleanup: with a transport, a
// Connect whose context ends while a dial is held returns at once and
// reports the pool's close through WithCleanupNotify, its done closing once
// the dial is let go.
func TestTransportFailedConnectReturnsBeforeCleanup(t *testing.T) {
	f := startFakeServer(t, 170002)
	tr := &recordingTransport{hold: make(chan struct{})}
	n := &notifyRecorder{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	result := make(chan error, 1)
	o := f.options(t)
	go func() {
		s, err := Connect(ctx, o, tr.option(), WithCleanupNotify(n.notify))
		if err == nil {
			s.Close()
		}
		result <- err
	}()
	for deadline := time.Now().Add(5 * time.Second); tr.dialsTo("", f.port()) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			close(tr.hold)
			t.Fatal("no dial reached the transport")
		}
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Connect: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		close(tr.hold)
		t.Fatal("Connect waited for the held dial")
	}
	calls := n.calls()
	if len(calls) != 1 {
		close(tr.hold)
		t.Fatalf("%d cleanup notifications, want 1", len(calls))
	}
	// The pool's close runs in the background: give a done closed out of
	// turn the time to show, while the held dial keeps a correct one open.
	select {
	case <-calls[0]:
		t.Error("done closed while the dial was held")
	case <-time.After(200 * time.Millisecond):
	}
	close(tr.hold)
	recv(t, calls[0], "the done after the held dial")
}

// TestTransportCleanupNotifyRequiresTransport: WithCleanupNotify means
// nothing without a transport, nor with a nil callback; Transported says
// whether a transport is in use.
func TestTransportCleanupNotifyRequiresTransport(t *testing.T) {
	f := startFakeServer(t, 170002)
	tr := &recordingTransport{}
	for _, opts := range [][]ServerOption{
		{WithCleanupNotify(func(<-chan struct{}) {})},
		{tr.option(), WithCleanupNotify(nil)},
	} {
		if _, err := Connect(testContext(t), f.options(t), opts...); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("err = %v, want ErrInvalidRequest", err)
		}
	}
	if len(tr.dials) != 0 || f.sessions() != 0 {
		t.Errorf("%d transport dials, %d sessions before the refusal, want none", len(tr.dials), f.sessions())
	}

	for _, opts := range [][]ServerOption{nil, {tr.option()}} {
		s, err := Connect(testContext(t), f.options(t), opts...)
		if err != nil {
			t.Fatal(err)
		}
		if s.Transported() != (opts != nil) {
			t.Errorf("Connect with %d options: Transported() = %v", len(opts), s.Transported())
		}
		s.Close()
	}
	cfg, err := f.options(t).poolConfig()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(testContext(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(testContext(t), pool)
	if err != nil {
		t.Fatal(err)
	}
	if s.Transported() {
		t.Error("NewServer: Transported() = true")
	}
	s.Close()
}

// TestTransportSASLprepRetry: the retry with the SASLprep-prepared password
// goes through the transport too, without the explicit-empty password
// keyword that would undo it, and the first attempt's pool is reported.
func TestTransportSASLprepRetry(t *testing.T) {
	f := startFakeServer(t, 170002, func(f *fakeServer) { f.password = "Pass" })
	o := f.options(t)
	o.Host = unresolvable
	pass := filepath.Join(t.TempDir(), "pgpass")
	t.Setenv("PGPASSFILE", pass)
	writeFile(t, pass, unresolvable+":*:*:u:\uff30ass\n") // a full-width P
	o.ExtraKeywords = map[string]string{"password": ""}
	tr, n := &recordingTransport{}, &notifyRecorder{}
	s, err := Connect(testContext(t), o, tr.option(), WithCleanupNotify(n.notify))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	calls := n.calls()

	t.Run("hooked", func(t *testing.T) {
		if d := tr.dialsTo("", f.port()); d < 2 || f.sessions() != d || len(tr.lookups) == 0 {
			t.Errorf("%d transport dials, %d sessions, lookups %q; want both attempts through the transport", d, f.sessions(), tr.lookups)
		}
	})
	t.Run("empty_password_dropped", func(t *testing.T) {
		_, kept := s.connectOpts.ExtraKeywords["password"]
		if kept || s.connectOpts.Password != "Pass" || !maps.Equal(o.ExtraKeywords, map[string]string{"password": ""}) {
			t.Errorf("retry's options: ExtraKeywords %q, Password %q; caller's map %q", s.connectOpts.ExtraKeywords, s.connectOpts.Password, o.ExtraKeywords)
		}
	})
	t.Run("discarded_pool_notified", func(t *testing.T) {
		if len(calls) != 1 {
			t.Fatalf("%d cleanup notifications before Connect returned, want 1", len(calls))
		}
		recv(t, calls[0], "the discarded pool's done")
		// Accepted at once: no pool discarded. Refused with a password
		// SASLprep leaves unchanged: no retry, only the failed pool's own.
		for p, want := range map[string]int{"Pass": 0, "Wrong": 1} {
			writeFile(t, pass, unresolvable+":*:*:u:"+p+"\n")
			n := &notifyRecorder{}
			if s, err := Connect(testContext(t), o, (&recordingTransport{}).option(), WithCleanupNotify(n.notify)); err == nil {
				s.Close()
			}
			if len(n.calls()) != want {
				t.Errorf("password %s: %d cleanup notifications, want %d", p, len(n.calls()), want)
			}
		}
	})
}

// wireMapped is what TestErrorMapperOnTheWire's mapper returns: the driver's
// error kept for errors.Is and errors.As, its text marked.
type wireMapped struct{ err error }

func (e wireMapped) Error() string { return "mapped: " + e.err.Error() }
func (e wireMapped) Unwrap() error { return e.err }

// TestErrorMapperOnTheWire: on a Server that dials, the mapper sees every
// error pgx returns outside the Querier methods pgmotest's fake reaches —
// a multi-host probe's, a dedicated session's dial and AfterConnect, another
// database's own pool, an unbound $N statement, COPY in both directions —
// and a mapped pool is still the Server's Pool.
func TestErrorMapperOnTheWire(t *testing.T) {
	mapper := WithErrorMapper(func(err error) error { return wireMapped{err} })
	refused := errors.New("the test's transport refuses")
	check := func(t *testing.T, err, cause error) {
		t.Helper()
		if _, ok := errors.AsType[wireMapped](err); !ok || (cause != nil && !errors.Is(err, cause)) {
			t.Errorf("err = %v, want it mapped, %v kept", err, cause)
		}
		if _, ok := errors.AsType[*pgconn.PgError](err); cause == nil && !ok {
			t.Errorf("err = %v lost the server's PgError", err)
		}
	}
	f := startFakeServer(t, 170002, func(f *fakeServer) {
		f.respond = func(be *pgproto3.Backend, query string) bool {
			if !strings.Contains(query, "fail_") {
				return false
			}
			if strings.Contains(query, "FROM STDIN") {
				be.Send(&pgproto3.CopyInResponse{})
				if be.Flush() != nil {
					return false
				}
				for {
					msg, err := be.Receive()
					if err != nil {
						return false
					}
					if _, done := msg.(*pgproto3.CopyDone); done {
						break
					}
				}
			}
			be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "42501", Message: "permission denied"})
			return true
		}
	})

	t.Run("connect_probe", func(t *testing.T) {
		tr := &recordingTransport{err: refused}
		_, err := Connect(testContext(t), multiHost(t, f, f.port(), deadPort(t)), tr.option(), mapper)
		check(t, err, refused)
	})

	tr := &recordingTransport{}
	s, err := Connect(testContext(t), f.options(t), tr.option(), mapper)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)

	t.Run("pool", func(t *testing.T) {
		if s.Pool() == nil {
			t.Errorf("Pool() = nil on a mapped Server over %T", s.Querier())
		}
	})
	t.Run("database_pool", func(t *testing.T) {
		_, err := s.ExecIn(testContext(t), "other", "SELECT fail_other")
		check(t, err, nil)
	})
	t.Run("unbound_statement", func(t *testing.T) {
		_, err := sendText(testContext(t), s.Querier(), "SELECT fail_unbound($1)", true, false)
		check(t, err, nil)
	})
	t.Run("copy_in", func(t *testing.T) {
		_, err := copyIn(testContext(t), s.Querier(), "COPY fail_in FROM STDIN", strings.NewReader("1\n"))
		check(t, err, nil)
	})
	t.Run("copy_out", func(t *testing.T) {
		_, err := copyOut(testContext(t), s.Querier(), "COPY fail_out TO STDOUT", io.Discard)
		check(t, err, nil)
	})
	t.Run("open_session_dial", func(t *testing.T) {
		tr.mu.Lock()
		tr.err = refused
		tr.mu.Unlock()
		t.Cleanup(func() {
			tr.mu.Lock()
			tr.err = nil
			tr.mu.Unlock()
		})
		_, err := s.OpenSession(testContext(t), "third", SessionHandlers{})
		check(t, err, refused)
	})
	t.Run("open_session_after_connect", func(t *testing.T) {
		cfg, err := f.options(t).poolConfig()
		if err != nil {
			t.Fatal(err)
		}
		hookErr := errors.New("the test's AfterConnect refuses")
		cfg.AfterConnect = func(_ context.Context, c *pgx.Conn) error {
			if c.Config().Database == "third" {
				return hookErr
			}
			return nil
		}
		pool, err := pgxpool.NewWithConfig(testContext(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		ps, err := NewServer(testContext(t), pool, mapper)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ps.Close)
		_, err = ps.OpenSession(testContext(t), "third", SessionHandlers{})
		check(t, err, hookErr)
	})
}
