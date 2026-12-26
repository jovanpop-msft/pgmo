package pgmo

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// WithErrorMapper makes every error the Server gets back from pgx — a
// statement's, a scan's, a transaction's, a dial's — pass through mapper
// before pgmo wraps it, so pgmo's own text is kept around the mapped one.
// mapper must keep errors.Is and errors.As working (wrap, not replace), and
// map nil to nil. A Server without it returns pgx's errors as they are.
func WithErrorMapper(mapper func(error) error) ServerOption {
	return func(o *serverOptions) {
		if mapper == nil {
			o.invalidOpts = append(o.invalidOpts, "WithErrorMapper(nil)")
			return
		}
		o.mapErr = mapper
	}
}

// MapError is err through the Server's error mapper (WithErrorMapper), err
// itself without one: for an error pgx returned on a session of
// OpenSession, whose *pgx.Conn pgmo does not wrap.
func (s *Server) MapError(err error) error { return s.opts.mapError(err) }

// mapError is err through so's mapper, if any.
func (so serverOptions) mapError(err error) error {
	if err == nil || so.mapErr == nil {
		return err
	}
	return so.mapErr(err)
}

// mapQuerier is q with every pgx error it returns passed through so's
// mapper; q itself without one.
func (so serverOptions) mapQuerier(q Querier) Querier {
	if so.mapErr == nil || q == nil {
		return q
	}
	if tx, ok := q.(pgx.Tx); ok {
		return mappedTx{tx, so.mapErr}
	}
	return mappedQuerier{q, so.mapErr}
}

// rawQuerier is the Querier a mapped one wraps, for what its type decides.
func rawQuerier(q Querier) Querier {
	switch m := q.(type) {
	case mappedQuerier:
		return m.Querier
	case mappedTx:
		return m.Tx
	}
	return q
}

// mapDriverError is err through q's mapper, for an error pgx returned on q's
// session outside its Querier methods (COPY, an unbound statement).
func mapDriverError(q Querier, err error) error {
	if m, ok := q.(mappedTx); ok && err != nil {
		return m.m(err)
	}
	return err
}

// mappedQuerier is a Querier whose pgx errors pass through m.
type mappedQuerier struct {
	Querier
	m func(error) error
}

func (q mappedQuerier) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := q.Querier.Exec(ctx, sql, args...)
	return tag, mapNonNil(q.m, err)
}

func (q mappedQuerier) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := q.Querier.Query(ctx, sql, args...)
	if rows != nil {
		rows = mappedRows{rows, q.m}
	}
	return rows, mapNonNil(q.m, err)
}

func (q mappedQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return mappedRow{q.Querier.QueryRow(ctx, sql, args...), q.m}
}

func (q mappedQuerier) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	n, err := q.Querier.CopyFrom(ctx, table, columns, rows)
	return n, mapNonNil(q.m, err)
}

func (q mappedQuerier) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := q.Querier.Begin(ctx)
	if err != nil {
		return nil, q.m(err)
	}
	return mappedTx{tx, q.m}, nil
}

// mappedTx is a pgx.Tx whose errors pass through m.
type mappedTx struct {
	pgx.Tx
	m func(error) error
}

func (t mappedTx) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := t.Tx.Begin(ctx)
	if err != nil {
		return nil, t.m(err)
	}
	return mappedTx{tx, t.m}, nil
}

func (t mappedTx) Commit(ctx context.Context) error   { return mapNonNil(t.m, t.Tx.Commit(ctx)) }
func (t mappedTx) Rollback(ctx context.Context) error { return mapNonNil(t.m, t.Tx.Rollback(ctx)) }

func (t mappedTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := t.Tx.Exec(ctx, sql, args...)
	return tag, mapNonNil(t.m, err)
}

func (t mappedTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := t.Tx.Query(ctx, sql, args...)
	if rows != nil {
		rows = mappedRows{rows, t.m}
	}
	return rows, mapNonNil(t.m, err)
}

func (t mappedTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return mappedRow{t.Tx.QueryRow(ctx, sql, args...), t.m}
}

func (t mappedTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	n, err := t.Tx.CopyFrom(ctx, table, columns, rows)
	return n, mapNonNil(t.m, err)
}

// mappedRows are pgx.Rows whose errors pass through m.
type mappedRows struct {
	pgx.Rows
	m func(error) error
}

func (r mappedRows) Err() error { return mapNonNil(r.m, r.Rows.Err()) }

func (r mappedRows) Scan(dest ...any) error { return mapNonNil(r.m, r.Rows.Scan(dest...)) }

func (r mappedRows) Values() ([]any, error) {
	v, err := r.Rows.Values()
	return v, mapNonNil(r.m, err)
}

// mappedRow is a pgx.Row whose Scan error passes through m.
type mappedRow struct {
	pgx.Row
	m func(error) error
}

func (r mappedRow) Scan(dest ...any) error { return mapNonNil(r.m, r.Row.Scan(dest...)) }

func mapNonNil(m func(error) error, err error) error {
	if err == nil {
		return nil
	}
	return m(err)
}
