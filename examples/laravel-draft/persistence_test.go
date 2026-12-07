package probe //nolint:testpackage // The test shares unexported fixtures with the acceptance test.

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/backends/sqlfiles"
	"github.com/assurrussa/gouploads/backends/sqloutbox"
	"github.com/assurrussa/gouploads/backends/sqluploads"
	"github.com/assurrussa/gouploads/host"
	"github.com/google/uuid"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/sqlite"
)

func TestSingleDatabaseFinalizationConcurrency(t *testing.T) {
	for _, dialect := range []string{sqlfiles.MySQL, sqlfiles.SQLite} {
		t.Run(dialect, func(t *testing.T) {
			testSingleDatabaseFinalization(t, dialect)
		})
	}
}

func testSingleDatabaseFinalization(t *testing.T, dialect string) {
	t.Helper()
	ctx := t.Context()
	dsn := isolatedHostDB(t, dialect)
	driver := sqlite.Driver
	if dialect == sqlfiles.MySQL {
		driver = mysql.Driver
	}
	pool, _, err := driver.Open(db.Config{URL: dsn})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := sqluploads.Migrate(ctx, dialect, pool); err != nil {
		t.Fatal(err)
	}
	files, err := sqlfiles.New(dialect, pool)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := sqloutbox.New(dialect, pool)
	if err != nil {
		t.Fatal(err)
	}
	key, binding := uuid.NewString(), strings.Repeat("a", 64)
	injected := errors.New("fail after file and queued job")
	var createCalls atomic.Int32
	create := func(ctx context.Context, fail bool) (host.File, error) {
		createCalls.Add(1)
		f, err := createFileAndJob(ctx, files, queue)
		if err != nil {
			return host.File{}, err
		}
		if fail {
			return host.File{}, injected
		}
		return f, nil
	}
	count := func(table string, want int) {
		t.Helper()
		var got int
		if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: count=%d, want %d (%v)", table, got, want, err)
		}
	}

	f, err := files.FinalizeUpload(ctx, key, binding, false, func(ctx context.Context) (host.File, error) {
		return create(ctx, true)
	})
	if !errors.Is(err, injected) || f.ID != 0 {
		t.Fatalf("rollback returned a committed file: %d (%v)", f.ID, err)
	}
	count("gouploads_files", 0)
	count(sqloutbox.JobsTable, 0)
	count("gouploads_finalizations", 0)

	id := finalizeConcurrently(t, files, key, binding, func(ctx context.Context) (host.File, error) {
		return create(ctx, false)
	})
	if n := createCalls.Load(); n != 2 {
		t.Fatalf("ran creation %d times, expected one rollback and one commit", n)
	}
	count("gouploads_files", 1)
	count(sqloutbox.JobsTable, 1)
	count("gouploads_finalizations", 1)
	assertFinalizationReplay(t, pool, files, key, binding, id)
	count(sqloutbox.JobsTable, 1)
}

func createFileAndJob(ctx context.Context, files *sqlfiles.Store, queue *sqloutbox.Runtime) (host.File, error) {
	f := host.File{
		ObjectType: draftObject, ObjectID: host.ObjectIDPtr(1), OriginalFileName: "file.png",
		FileName: "file.png", FileType: host.FileTypeImage, Size: 16,
		Slug: uuid.NewString(), CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	id, err := files.Create(ctx, f)
	if err != nil {
		return host.File{}, err
	}
	f.ID = id
	tx, err := files.Tx(ctx)
	if err != nil {
		return host.File{}, err
	}
	bound, err := queue.BindTx(ctx, tx)
	if err != nil {
		return host.File{}, err
	}
	if _, err := queue.Producer.Put(bound, "finalize_original_file", "{}", time.Now()); err != nil {
		return host.File{}, err
	}
	return f, nil
}

func finalizeConcurrently(
	t *testing.T, files host.OriginalFilePersistence, key, binding string, create func(context.Context) (host.File, error),
) int64 {
	t.Helper()
	ctx := t.Context()
	start := make(chan struct{})
	type result struct {
		id  int64
		err error
	}
	results := make(chan result, 4)
	var wg sync.WaitGroup
	for range cap(results) {
		wg.Go(func() {
			<-start
			f, err := files.FinalizeUpload(ctx, key, binding, false, create)
			results <- result{f.ID, err}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	var id int64
	for res := range results {
		if res.err != nil || res.id <= 0 || (id != 0 && res.id != id) {
			t.Fatalf("same finalization changed file id: got %d, expected %d (%v)", res.id, id, res.err)
		}
		id = res.id
	}
	return id
}

func assertFinalizationReplay(t *testing.T, pool *sql.DB, files *sqlfiles.Store, key, binding string, id int64) {
	t.Helper()
	ctx := t.Context()
	rejectCreate := func(context.Context) (host.File, error) {
		return host.File{}, errors.New("must not create on replay")
	}
	_, err := files.FinalizeUpload(ctx, key, strings.Repeat("b", 64), false, rejectCreate)
	if !errors.Is(err, host.ErrFinalizationConflict) {
		t.Fatalf("conflicting binding: %v", err)
	}
	if err := files.DeleteByID(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := files.FinalizeUpload(ctx, key, binding, false, rejectCreate); !errors.Is(err, host.ErrFinalizationGone) {
		t.Fatalf("deleted file resurrected: %v", err)
	}
	// The durable handoff tombstone must not resolve to a different file,
	// even if the old row has been purged out of the files table.
	if _, err := pool.ExecContext(ctx, "DELETE FROM gouploads_files WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	later, err := files.Create(ctx, host.File{
		ObjectType: draftObject, ObjectID: host.ObjectIDPtr(2), Slug: uuid.NewString(),
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	})
	if err != nil || later <= id {
		t.Fatalf("durable file id reused: old=%d new=%d (%v)", id, later, err)
	}
	if _, err := files.FinalizeUpload(ctx, key, binding, false, rejectCreate); !errors.Is(err, host.ErrFinalizationGone) {
		t.Fatalf("purged file replay returned a different file: %v", err)
	}
}
