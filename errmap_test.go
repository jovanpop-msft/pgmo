package pgmo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/radix29/pgmo"
	"github.com/radix29/pgmo/pgmotest"
)

// mappedErr is the error a WithErrorMapper test mapper returns: a fixed
// text that keeps the driver's error reachable.
type mappedErr struct{ err error }

func (e mappedErr) Error() string { return "mapped" }
func (e mappedErr) Unwrap() error { return e.err }

// WithErrorMapper maps the driver's error before pgmo wraps it, on the
// Server's own Querier, another database's, and inside InTransaction, and
// keeps errors.As; without it the driver's text is pgmo's cause.
func TestWithErrorMapper(t *testing.T) {
	raw := &pgconn.PgError{Code: "42501", Message: "permission denied for secret host"}
	mapper := pgmo.WithErrorMapper(func(err error) error { return mappedErr{err} })
	check := func(name string, err error, mapped bool) {
		t.Helper()
		if _, ok := errors.AsType[*pgconn.PgError](err); !ok {
			t.Errorf("%s: %v lost the PgError", name, err)
		}
		if got := strings.Contains(err.Error(), raw.Message); got == mapped {
			t.Errorf("%s: %q, mapped %v", name, err, mapped)
		}
		if mapped && !strings.HasSuffix(err.Error(), "mapped") {
			t.Errorf("%s: %q, want the mapped text", name, err)
		}
	}

	f := pgmotest.New(t)
	f.OnExec("CREATE", pgmotest.Fail(raw))
	f.Database("appdb").OnExec("CREATE", pgmotest.Fail(raw))
	s := f.Server(mapper)
	_, err := s.Exec(t.Context(), "CREATE TABLE t ()")
	check("exec", err, true)
	_, err = s.ExecIn(t.Context(), "appdb", "CREATE TABLE t ()")
	check("exec in", err, true)
	err = s.InTransaction(t.Context(), func(ctx context.Context) error {
		_, err := s.Exec(ctx, "CREATE TABLE t ()")
		return err
	})
	check("in transaction", err, true)

	f = pgmotest.New(t)
	f.OnExec("CREATE", pgmotest.Fail(raw))
	_, err = f.Server().Exec(t.Context(), "CREATE TABLE t ()")
	check("no mapper", err, false)

	if _, err := pgmo.NewServer(t.Context(), pgmotest.New(t), pgmo.WithErrorMapper(nil)); !errors.Is(err, pgmo.ErrInvalidRequest) {
		t.Errorf("nil mapper: %v", err)
	}
}

// TestWithErrorMapperQuerierPaths: every error a mapped Querier hands back
// is mapped — a query's, its rows' and row's, a CopyFrom's, a Begin's, and
// each of a transaction's and a savepoint's — and a Server over a caller's
// transaction keeps it a pgx.Tx: a read there is not retried.
func TestWithErrorMapperQuerierPaths(t *testing.T) {
	raw := &pgconn.PgError{Code: "08006", Message: "connection failure at the secret host"}
	mapper := pgmo.WithErrorMapper(func(err error) error { return mappedErr{err} })
	mapped := func(t *testing.T, what string, err error) {
		t.Helper()
		if _, ok := errors.AsType[mappedErr](err); !ok {
			t.Errorf("%s: err = %v, want it mapped", what, err)
		}
	}
	ctx := t.Context()
	copySrc := pgx.CopyFromRows([][]any{{int64(1)}})

	t.Run("querier", func(t *testing.T) {
		f := pgmotest.New(t)
		f.On("fail_query", pgmotest.Fail(raw))
		f.On("late_rows", func(pgmotest.Query) pgmotest.Result {
			return pgmotest.Result{Rows: [][]any{{int64(1)}}, Err: raw}
		})
		f.On("text_rows", pgmotest.Rows([]any{"x"}))
		f.OnExec("fail_copy", pgmotest.Fail(raw))
		f.OnExec("begin", pgmotest.Fail(raw))
		q := f.Server(mapper).Querier()

		_, err := q.Query(ctx, "SELECT fail_query")
		mapped(t, "query", err)
		rows, err := q.Query(ctx, "SELECT late_rows")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
		}
		mapped(t, "rows.Err", rows.Err())
		rows, err = q.Query(ctx, "SELECT text_rows")
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		for rows.Next() {
			mapped(t, "rows.Scan", rows.Scan(&n))
		}
		rows.Close()
		_, err = rows.Values()
		mapped(t, "rows.Values", err)
		mapped(t, "row.Scan", q.QueryRow(ctx, "SELECT text_rows").Scan(&n))
		_, err = q.CopyFrom(ctx, pgx.Identifier{"fail_copy"}, []string{"a"}, copySrc)
		mapped(t, "copy from", err)
		_, err = q.Begin(ctx)
		mapped(t, "begin", err)
	})

	t.Run("transaction", func(t *testing.T) {
		f := pgmotest.New(t)
		f.On("fail_query", pgmotest.Fail(raw))
		f.On("text_rows", pgmotest.Rows([]any{"x"}))
		f.OnExec("fail_", pgmotest.Fail(raw))
		f.OnExec("commit", pgmotest.Fail(raw))
		tx, err := f.Server(mapper).Querier().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sp, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, err = sp.Exec(ctx, "CREATE TABLE fail_savepoint ()")
		mapped(t, "savepoint exec", err)
		if err := sp.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		_, err = tx.Query(ctx, "SELECT fail_query")
		mapped(t, "tx query", err)
		var n int64
		mapped(t, "tx row.Scan", tx.QueryRow(ctx, "SELECT text_rows").Scan(&n))
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"fail_copy"}, []string{"a"}, copySrc)
		mapped(t, "tx copy from", err)
		mapped(t, "commit", tx.Commit(ctx))
	})

	t.Run("rollback", func(t *testing.T) {
		f := pgmotest.New(t)
		f.OnExec("rollback", pgmotest.Fail(raw))
		tx, err := f.Server(mapper).Querier().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		mapped(t, "rollback", tx.Rollback(ctx))
	})

	t.Run("server_over_a_transaction", func(t *testing.T) {
		f := pgmotest.New(t)
		f.On("pg_control_system", pgmotest.Fail(raw))
		tx, err := f.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
		s, err := pgmo.NewServer(ctx, tx, mapper)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.SystemIdentifier(ctx)
		mapped(t, "read", err)
		sent := 0
		for _, q := range f.Queries() {
			if strings.Contains(q.Text, "pg_control_system") {
				sent++
			}
		}
		if _, isTx := s.Querier().(pgx.Tx); !isTx || sent != 1 {
			t.Errorf("Querier() is a %T, the read sent %d times; want a pgx.Tx and once", s.Querier(), sent)
		}
	})
}
