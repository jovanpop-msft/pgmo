package pgmo

import (
	"crypto/tls"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
)

// WithTransport makes every connection the Server dials go through dial,
// resolving host names with lookup. Valid with Connect only.
func WithTransport(dial pgconn.DialFunc, lookup pgconn.LookupFunc) ServerOption {
	return func(o *serverOptions) {
		if dial == nil || lookup == nil {
			o.invalidOpts = append(o.invalidOpts, "WithTransport with a nil dial or lookup")
			return
		}
		o.dial, o.lookup = dial, lookup
	}
}

// RetiredConn is implemented by a net.Conn from a transport dial that can
// become unusable while idle in a pool.
type RetiredConn interface{ Retired() bool }

// WithCleanupNotify registers notify, called once for each pool Connect
// builds and then discards, before that attempt returns, with a channel
// closed when the pool's background Close has finished. It is never called
// for the returned Server's pool. Valid only with WithTransport.
func WithCleanupNotify(notify func(done <-chan struct{})) ServerOption {
	return func(o *serverOptions) {
		if notify == nil {
			o.invalidOpts = append(o.invalidOpts, "WithCleanupNotify requires WithTransport")
			return
		}
		o.notify = notify
	}
}

// Transported reports whether the Server was built with WithTransport.
func (s *Server) Transported() bool { return s.opts.dial != nil }

// retiredTransport reports whether c, under its TLS if any, is a RetiredConn
// that has retired.
func retiredTransport(c net.Conn) bool {
	for tc, ok := c.(*tls.Conn); ok; tc, ok = c.(*tls.Conn) {
		c = tc.NetConn()
	}
	r, ok := c.(RetiredConn)
	return ok && r.Retired()
}
