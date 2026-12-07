package gouploads

import (
	"context"
	"errors"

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
	return tx, nil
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
			return callback(ctx, exec)
		})
	}
}
