package gouploads

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"

	"github.com/assurrussa/gouploads/host"
	"go.laravel.com/db"
)

// HostReader resolves the active Laravel transaction or the same configured
// writer for a committed read. Mismatched ambient transactions fail closed.
func HostReader(conn *db.DB) host.SQLReader {
	return func(ctx context.Context) (host.SQLExecutor, error) { return hostDB(ctx, conn) }
}

func hostDB(ctx context.Context, conn *db.DB) (*db.DB, error) {
	if conn == nil || conn.Pool() == nil || conn.InTransaction() {
		return nil, errors.New("gouploads: configured Laravel writer is required")
	}
	tx := conn.Within(ctx)
	if db.InTransaction(ctx) && !tx.InTransaction() {
		return nil, errors.New("gouploads: active transaction belongs to a different Laravel writer")
	}
	return tx.Writer(), nil
}

// HostTransaction uses the configured Laravel write connection to run file
// operations. An ambient transaction on a different writer is an error.
func HostTransaction(conn *db.DB) host.SQLTransaction {
	return func(ctx context.Context, callback func(context.Context, host.SQLExecutor) error) error {
		if callback == nil {
			return errors.New("gouploads: transaction callback required")
		}
		tx, err := hostDB(ctx, conn)
		if err != nil {
			return err
		}
		return db.Transaction(tx.Context(ctx), func(ctx context.Context) error {
			exec := db.From(ctx)
			if conn.Dialect() == db.MySQL {
				var isolation string
				if err := exec.QueryRowContext(ctx, "select @@transaction_isolation").Scan(&isolation); err != nil {
					return err
				}
				if isolation != "READ-COMMITTED" {
					return errors.New("gouploads: Laravel MySQL writer must use READ COMMITTED")
				}
			}
			scoped := &scopedExecutor{bound: exec}
			defer scoped.closed.Store(true)
			return callback(ctx, scoped)
		})
	}
}

var errWriterScope = errors.New("gouploads: SQL operation requires the active Laravel transaction or its descendant savepoint")

// Resolve each statement against its own context: Laravel uses a distinct DB
// handle at every savepoint depth, even though all share the same SQL transaction.
type scopedExecutor struct {
	bound  *db.DB
	closed atomic.Bool
}

var _ host.SQLExecutor = (*scopedExecutor)(nil)

func (e *scopedExecutor) current(ctx context.Context) (*db.DB, error) {
	if e.closed.Load() || !db.InTransaction(ctx) {
		return nil, errWriterScope
	}
	current := db.From(ctx)
	if e.bound.Within(ctx) != current {
		return nil, errWriterScope
	}
	return current, nil
}

func (e *scopedExecutor) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	current, err := e.current(ctx)
	if err != nil {
		return nil, err
	}
	return current.ExecContext(ctx, query, args...)
}

func (e *scopedExecutor) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	current, err := e.current(ctx)
	if err != nil {
		return nil, err
	}
	return current.QueryContext(ctx, query, args...)
}

func (e *scopedExecutor) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	current, err := e.current(ctx)
	if err != nil {
		// database/sql exposes row errors through Scan. This connector rejects
		// every request without ever opening a database connection.
		return rejectedScopeRows.QueryRowContext(ctx, "")
	}
	return current.QueryRowContext(ctx, query, args...)
}

var rejectedScopeRows = sql.OpenDB(rejectedScopeConnector{})

type rejectedScopeConnector struct{}

func (rejectedScopeConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, errWriterScope
}
func (rejectedScopeConnector) Driver() driver.Driver { return nil }
