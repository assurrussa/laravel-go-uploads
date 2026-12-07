package probe //nolint:testpackage // Reuses the integration fixture and runtime.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/google/uuid"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"

	laraveloutbox "github.com/assurrussa/laravel-go-uploads/drivers/outbox"
)

func TestNativeFileAndOutbox(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) { nativeFileAndOutbox(t, engine) })
	}
}

func nativeFileAndOutbox(t *testing.T, engine string) {
	t.Helper()
	dsn := nativeHostDSN(t, engine, isolatedHostDB(t, engine))
	conn, err := db.Open(nativeDBConfig(engine, dsn), postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := conn.Context(t.Context())
	_, runtime, cleanup, err := newLaravelOwnedUploads(ctx, conn, dsn, engine, "", localStorage(t.TempDir()), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	files := runtime.Files
	checkForeignFileConnection(t, ctx, dsn, files)
	producer, err := laraveloutbox.NewProducer(conn, nativeUploadJobs)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"jobs", "JOBS", "main.jobs", "`jobs`", "\"jobs\"", ""} {
		if _, err := laraveloutbox.NewProducer(conn, bad); err == nil {
			t.Fatalf("accepted native jobs alias %q", bad)
		}
	}
	key, binding := uuid.NewString(), strings.Repeat("a", 64)
	var calls atomic.Int32
	create := func(ctx context.Context) (host.File, error) {
		calls.Add(1)
		f := host.File{
			ObjectType: draftObject, ObjectID: host.ObjectIDPtr(1), OriginalFileName: "file.png", FileName: "file.png",
			FileType: host.FileTypeImage, Size: 16, Slug: uuid.NewString(), CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}
		id, err := files.Create(ctx, f)
		if err != nil {
			return host.File{}, err
		}
		f.ID = id
		if _, err := producer.Put(ctx, "native.boundary", "actual file", time.Now()); err != nil {
			return host.File{}, err
		}
		return f, nil
	}
	fail := errors.New("rollback outer Laravel transaction")
	err = db.Transaction(ctx, func(ctx context.Context) error {
		f, err := files.FinalizeUpload(ctx, key, binding, false, create)
		if err != nil {
			return err
		}
		if f.ID <= 0 {
			return errors.New("missing file id inside Laravel transaction")
		}
		visible, err := files.GetByID(ctx, f.ID)
		if err != nil || visible.ID != f.ID {
			return errors.New("Laravel transaction did not see its own upload")
		}
		return fail
	})
	if !errors.Is(err, fail) {
		t.Fatalf("outer rollback: %v", err)
	}
	requireNativeCount(t, ctx, "gouploads_files", 0)
	requireNativeCount(t, ctx, nativeUploadJobs, 0)
	checkSavepointIsolation(t, ctx, files, create, key, binding, fail)
	id := finalizeConcurrently(t, files, key, binding, create)
	if calls.Load() != 3 {
		t.Fatalf("expected two rollbacks and one creation, calls=%d", calls.Load())
	}
	loaded, err := files.GetByID(ctx, id)
	if err != nil || loaded.ID != id {
		t.Fatalf("committed row = %#v, err=%v", loaded, err)
	}
	requireNativeCount(t, ctx, "gouploads_files", 1)
	requireNativeCount(t, ctx, nativeUploadJobs, 1)
}

func checkSavepointIsolation(t *testing.T, ctx context.Context, files host.OriginalFilePersistence,
	create func(context.Context) (host.File, error), key, binding string, fail error,
) {
	t.Helper()
	if _, err := db.Exec(ctx, "create table host_probe (id integer primary key)"); err != nil {
		t.Fatal(err)
	}
	err := db.Transaction(ctx, func(txCtx context.Context) error {
		if _, err := db.Exec(txCtx, "insert into host_probe values (1)"); err != nil {
			return err
		}
		if _, err := files.FinalizeUpload(txCtx, key, binding, false, func(ctx context.Context) (host.File, error) {
			if _, err := create(ctx); err != nil {
				return host.File{}, err
			}
			return host.File{}, fail
		}); !errors.Is(err, fail) {
			return fmt.Errorf("unexpected savepoint error: %w", err)
		}
		requireNativeCount(t, txCtx, "gouploads_files", 0)
		requireNativeCount(t, txCtx, nativeUploadJobs, 0)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, "host_probe", 1)
}

func checkForeignFileConnection(t *testing.T, original context.Context, dsn string, files host.OriginalFilePersistence) {
	t.Helper()
	foreign, err := db.Open(db.Config{URL: dsn}, postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	defer foreign.Close()
	foreignCtx := foreign.Context(original)
	err = db.Transaction(foreignCtx, func(ctx context.Context) error {
		if _, err := files.GetByID(ctx, 1); err == nil {
			return errors.New("read accepted a different writer")
		}
		var ran bool
		_, err := files.FinalizeUpload(ctx, uuid.NewString(), strings.Repeat("a", 64), false, func(context.Context) (host.File, error) {
			ran = true
			return host.File{}, errors.New("unexpected callback")
		})
		if err == nil || ran {
			return errors.New("mutation accepted a different writer")
		}
		requireNativeCount(t, ctx, "gouploads_files", 0)
		requireNativeCount(t, ctx, nativeUploadJobs, 0)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, original, "gouploads_files", 0)
	requireNativeCount(t, original, nativeUploadJobs, 0)
}
