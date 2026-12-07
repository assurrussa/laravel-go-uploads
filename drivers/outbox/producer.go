// Package outbox stages Outbox jobs on the selected Laravel transaction.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	mysqljobs "github.com/assurrussa/outbox/backends/mysql/repositories/jobsrepo"
	pgsql "github.com/assurrussa/outbox/backends/pgsql"
	pgjobs "github.com/assurrussa/outbox/backends/pgsql/repositories/jobsrepo"
	sqlitejobs "github.com/assurrussa/outbox/backends/sqlite/repositories/jobsrepo"
	core "github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
)

// ErrTransactionRequired is returned rather than falling back to a pool write.
var ErrTransactionRequired = errors.New("outbox requires an active transaction on the configured Laravel connection")

var jobsIdentifier = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// Producer stages jobs without owning migrations, workers, or connections.
type Producer struct {
	connection *db.DB
	stage      func(context.Context, *db.DB, string, string, time.Time) (core.JobID, error)
}

var _ core.Putter = (*Producer)(nil)

// NewProducer uses an already configured Laravel writer connection. jobsTable
// must be the same configured table as the existing worker. It opens no pool
// and neither migrates nor starts a worker.
func NewProducer(conn *db.DB, jobsTable string) (*Producer, error) {
	if conn == nil || conn.Pool() == nil || conn.InTransaction() {
		return nil, errors.New("outbox requires a configured Laravel writer connection")
	}
	if !jobsIdentifier.MatchString(jobsTable) || strings.EqualFold(jobsTable, "jobs") {
		return nil, errors.New("outbox requires an explicit unqualified lowercase jobs table distinct from Laravel jobs")
	}
	p := &Producer{connection: conn}
	switch conn.Dialect() {
	case db.Postgres:
		w, err := pgjobs.NewJobWriter(pgsql.TableNames{Jobs: jobsTable})
		if err != nil {
			return nil, err
		}
		p.stage = func(ctx context.Context, tx *db.DB, name, payload string, at time.Time) (core.JobID, error) {
			return w.Put(ctx, tx.QueryRowContext, name, payload, at)
		}
	case db.MySQL:
		w, err := mysqljobs.NewJobWriter(jobsTable)
		if err != nil {
			return nil, err
		}
		p.stage = func(ctx context.Context, tx *db.DB, name, payload string, at time.Time) (core.JobID, error) {
			return w.Put(ctx, tx.ExecContext, name, payload, at)
		}
	case db.SQLite:
		w, err := sqlitejobs.NewJobWriter(jobsTable)
		if err != nil {
			return nil, err
		}
		p.stage = func(ctx context.Context, tx *db.DB, name, payload string, at time.Time) (core.JobID, error) {
			return w.Put(ctx, tx.ExecContext, name, payload, at)
		}
	default:
		return nil, fmt.Errorf("unsupported Laravel database dialect %v", conn.Dialect())
	}
	return p, nil
}

// Put never falls back to the connection pool. Its result is provisional until
// the application's transaction commits. The caller should propagate errors.
func (p *Producer) Put(ctx context.Context, name, payload string, at time.Time) (core.JobID, error) {
	if p == nil || p.stage == nil || !db.InTransaction(ctx) {
		return core.JobID{}, ErrTransactionRequired
	}
	tx := p.connection.Within(ctx)
	if !tx.InTransaction() {
		return core.JobID{}, ErrTransactionRequired
	}
	return p.stage(ctx, tx, name, payload, at)
}
