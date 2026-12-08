package probe

import (
	"context"
	"log/slog"
	"time"

	"github.com/assurrussa/gouploads/backends/sqluploads"
	"github.com/assurrussa/gouploads/host"
	pgsql "github.com/assurrussa/outbox/backends/pgsql"
	pgmigrate "github.com/assurrussa/outbox/backends/pgsql/migrator"
	pgruntime "github.com/assurrussa/outbox/backends/pgsql/runtime"
	"github.com/assurrussa/outbox/outbox"
	"github.com/assurrussa/outbox/outbox/logger"
	"go.laravel.com/db"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
	laraveloutbox "github.com/assurrussa/laravel-go-uploads/drivers/outbox"
)

const nativeUploadJobs = "gouploads_jobs"

func newLaravelOwnedUploads(
	ctx context.Context, conn *db.DB, dsn, dialect, prefix string, cfg host.StorageConfig, disk host.Storage, migrate bool,
) (*uploads, *host.PersistentOriginalRuntime, func(), error) {
	writer := nativeUploadWriter{conn: conn, transaction: laraveluploads.HostTransaction(conn)}
	return newLaravelOwnedUploadsWithWriter(ctx, writer, dsn, dialect, prefix, cfg, disk, migrate)
}

type nativeUploadWriter struct {
	conn        *db.DB
	transaction host.SQLTransaction
}

func newLaravelOwnedUploadsWithWriter(
	ctx context.Context, writer nativeUploadWriter, dsn, dialect, prefix string,
	cfg host.StorageConfig, disk host.Storage, migrate bool,
) (*uploads, *host.PersistentOriginalRuntime, func(), error) {
	cleanup := func() {}
	conn := writer.conn
	reader := laraveluploads.HostReader(conn)
	producer, err := laraveloutbox.NewProducer(conn, nativeUploadJobs)
	if err != nil {
		return nil, nil, cleanup, err
	}
	log := host.NewSlogLogger(slog.Default())
	if dialect != "postgres" {
		if migrate {
			if err := sqluploads.Migrate(ctx, dialect, conn.Pool()); err != nil {
				return nil, nil, cleanup, err
			}
		}
		r, err := sqluploads.NewWithHostTransaction(sqluploads.Options{
			Dialect: dialect, Pool: conn.Pool(), Storage: cfg, LocalStorage: disk, Logger: log,
		}, reader, writer.transaction, producer)
		if err != nil {
			return nil, nil, cleanup, err
		}
		view, err := mountUploads(r.Uploader, r.Files, r.TusStore, r.Worker, log, prefix)
		return view, r.PersistentOriginalRuntime, cleanup, err
	}
	tables, err := host.PostgresTablesWithPrefix("gouploads_", host.PostgresTableNames{})
	if err != nil {
		return nil, nil, cleanup, err
	}
	jobs := pgsql.TableNames{
		Jobs: tables.Jobs, FailedJobs: tables.FailedJobs,
		Idempotency: "gouploads_outbox_idempotency_keys", Replays: "gouploads_replays",
	}
	if migrate {
		if err := pgmigrate.ApplyEmbeddedLayout(ctx, conn.Pool(), jobs, "gouploads_outbox_history"); err != nil {
			return nil, nil, cleanup, err
		}
		if err := host.MigratePostgresTables(ctx, conn.Pool(), tables, "gouploads_files_history"); err != nil {
			return nil, nil, cleanup, err
		}
	}
	r, err := host.NewPostgresWithHostTransaction(cfg, reader, writer.transaction, tables, host.OriginalPersistence{
		Outbox: producer, Storage: disk, Logger: log,
	})
	if err != nil {
		return nil, nil, cleanup, err
	}
	view, err := mountUploads(r.Uploader, r.Files, r.TusStore, nil, log, prefix)
	if err != nil {
		return nil, nil, cleanup, err
	}
	view.openWorker = func(ctx context.Context) (*outbox.Service, func(), error) {
		worker, err := pgruntime.Open(ctx, pgruntime.Config{
			DSN: dsn, Tables: jobs, Workers: 1, IdleTime: 100 * time.Millisecond, Logger: logger.Discard(),
		})
		if err != nil {
			return nil, nil, err
		}
		closeWorker := func() { _ = worker.Close() }
		if err := worker.Service().RegisterJobs(r.Jobs...); err != nil {
			closeWorker()
			return nil, nil, err
		}
		return worker.Service(), closeWorker, nil
	}
	return view, r, cleanup, nil
}
