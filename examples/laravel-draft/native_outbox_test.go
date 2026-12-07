package probe //nolint:testpackage // The integration test reuses the unexported database fixtures.

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"net/url"
	"testing"
	"time"

	mysqlmigrations "github.com/assurrussa/outbox/backends/mysql/migrations"
	mysqlfailed "github.com/assurrussa/outbox/backends/mysql/repositories/jobsfailedrepo"
	mysqljobs "github.com/assurrussa/outbox/backends/mysql/repositories/jobsrepo"
	mysqltx "github.com/assurrussa/outbox/backends/mysql/storage/transaction"
	pgsql "github.com/assurrussa/outbox/backends/pgsql"
	pgmigrate "github.com/assurrussa/outbox/backends/pgsql/migrator"
	pgruntime "github.com/assurrussa/outbox/backends/pgsql/runtime"
	sqlitemigrations "github.com/assurrussa/outbox/backends/sqlite/migrations"
	sqlitefailed "github.com/assurrussa/outbox/backends/sqlite/repositories/jobsfailedrepo"
	sqlitejobs "github.com/assurrussa/outbox/backends/sqlite/repositories/jobsrepo"
	sqlitetx "github.com/assurrussa/outbox/backends/sqlite/storage/transaction"
	"github.com/assurrussa/outbox/outbox"
	"github.com/assurrussa/outbox/outbox/logger"
	"github.com/pressly/goose/v3"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"

	laraveloutbox "github.com/assurrussa/laravel-go-uploads/drivers/outbox"
)

const nativeJobs = "native_probe_jobs"

type nativeJob struct{ result chan<- string }

func (nativeJob) Name() string                    { return "native.boundary" }
func (nativeJob) ExecutionTimeout() time.Duration { return time.Second }
func (nativeJob) MaxAttempts() int                { return 1 }
func (j nativeJob) Handle(_ context.Context, payload string) error {
	j.result <- payload
	return nil
}

type nativeBorrowedPool struct{ pool *sql.DB }

func (p nativeBorrowedPool) DB() *sql.DB { return p.pool }
func (nativeBorrowedPool) Close() error  { return nil }

func TestNativeLaravelOutbox(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			testNativeLaravelOutbox(t, engine)
		})
	}
}

func testNativeLaravelOutbox(t *testing.T, engine string) {
	t.Helper()
	dsn := isolatedHostDB(t, engine)
	if engine != "sqlite" {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		if engine == "postgres" {
			q.Set("search_path", "public")
		} else {
			q.Set("multiStatements", "true")
		}
		u.RawQuery = q.Encode()
		dsn = u.String()
	}
	conn, err := db.Open(db.Config{URL: dsn}, postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := conn.Context(t.Context())
	openWorker := prepareNativeOutbox(t, ctx, engine, dsn, conn.Pool())
	for _, stmt := range []string{
		"create table jobs (id integer primary key)",
		"insert into jobs values (7)",
		"create table native_probe_files (id integer primary key)",
	} {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}

	producer, err := laraveloutbox.NewProducer(conn, nativeJobs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := producer.Put(ctx, "native.boundary", "outside", time.Now()); !errors.Is(err, laraveloutbox.ErrTransactionRequired) {
		t.Fatalf("outside transaction: %v", err)
	}
	other, err := db.Open(db.Config{URL: dsn}, postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	err = db.Transaction(other.Context(t.Context()), func(txCtx context.Context) error {
		_, err := producer.Put(txCtx, "native.boundary", "foreign pool", time.Now())
		return err
	})
	if !errors.Is(err, laraveloutbox.ErrTransactionRequired) {
		t.Fatalf("foreign pool: %v", err)
	}

	rollback := errors.New("roll back upload file and notification")
	write := func(reject bool) func(context.Context) error {
		return func(txCtx context.Context) error {
			if _, err := db.Exec(txCtx, "insert into native_probe_files values (1)"); err != nil {
				return err
			}
			payload := "committed"
			if reject {
				payload = "rolled back"
			}
			if _, err := producer.Put(txCtx, "native.boundary", payload, time.Now()); err != nil {
				return err
			}
			if reject {
				return rollback
			}
			return nil
		}
	}
	if err := db.Transaction(ctx, write(true)); !errors.Is(err, rollback) {
		t.Fatalf("rollback: %v", err)
	}
	requireNativeCount(t, ctx, "native_probe_files", 0)
	requireNativeCount(t, ctx, nativeJobs, 0)
	if err := db.Transaction(ctx, write(false)); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, "native_probe_files", 1)
	requireNativeCount(t, ctx, nativeJobs, 1)
	requireNativeCount(t, ctx, "jobs", 1)

	verifyNativeWorker(t, ctx, openWorker())
	requireNativeCount(t, ctx, "jobs", 1)
}

func verifyNativeWorker(t *testing.T, ctx context.Context, worker *outbox.Service) {
	t.Helper()
	str := make(chan string, 2)
	if err := worker.RegisterJobs(nativeJob{result: str}); err != nil {
		t.Fatal(err)
	}
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(workerCtx) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	}()
	select {
	case msg := <-str:
		if msg != "committed" {
			t.Fatalf("unexpected delivered payload: %q", msg)
		}
	case err := <-done:
		done <- err
		t.Fatalf("worker stopped: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not consume the committed job")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		var n int
		if err := db.From(ctx).QueryRowContext(ctx, "select count(*) from "+nativeJobs).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker did not acknowledge the committed job")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func requireNativeCount(t *testing.T, ctx context.Context, table string, want int) {
	t.Helper()
	var n int
	if err := db.From(ctx).QueryRowContext(ctx, "select count(*) from "+table).Scan(&n); err != nil || n != want {
		t.Fatalf("%s count=%d want=%d err=%v", table, n, want, err)
	}
}

func prepareNativeOutbox(t *testing.T, ctx context.Context, engine, dsn string, pool *sql.DB) func() *outbox.Service {
	t.Helper()
	if engine == "postgres" {
		names := pgsql.TableNames{Jobs: nativeJobs}
		if err := pgmigrate.ApplyEmbeddedLayout(ctx, pool, names, "probe_outbox_history"); err != nil {
			t.Fatal(err)
		}
		return func() *outbox.Service {
			worker, err := pgruntime.Open(ctx, pgruntime.Config{
				DSN: dsn, Tables: names, Workers: 1, IdleTime: 100 * time.Millisecond, Logger: logger.Discard(),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = worker.Close() })
			return worker.Service()
		}
	}
	var migrations fs.FS = sqlitemigrations.FS
	dialect := goose.DialectSQLite3
	if engine == "mysql" {
		migrations = mysqlmigrations.FS
		dialect = goose.DialectMySQL
	}
	provider, err := goose.NewProvider(dialect, pool, migrations, goose.WithDisableGlobalRegistry(true))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "alter table jobs rename to "+nativeJobs); err != nil {
		t.Fatal(err)
	}
	return func() *outbox.Service {
		borrow := nativeBorrowedPool{pool: pool}
		var jobs outbox.JobsRepository
		var failed outbox.JobsFailedRepository
		var tx outbox.Transactor
		if engine == "mysql" {
			jobs = mysqljobs.Must(borrow, mysqljobs.WithJobsTable(nativeJobs))
			failed = mysqlfailed.Must(borrow)
			tx = mysqltx.New(pool)
		} else {
			jobs = sqlitejobs.Must(borrow, sqlitejobs.WithJobsTable(nativeJobs))
			failed = sqlitefailed.Must(borrow)
			tx = sqlitetx.New(pool)
		}
		worker, err := outbox.New(outbox.WithJobsRepo(jobs), outbox.WithJobsFailedRepo(failed), outbox.WithTransactor(tx),
			outbox.WithWorkers(1), outbox.WithIdleTime(100*time.Millisecond), outbox.WithLogger(logger.Discard()))
		if err != nil {
			t.Fatal(err)
		}
		return worker
	}
}
