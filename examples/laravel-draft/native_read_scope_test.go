package probe //nolint:testpackage // Reuses the integration fixture and runtime.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/google/uuid"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
)

func TestNativeDeleteUsesWriterWithStaleReplica(t *testing.T) {
	replicaDSN := isolatedHostDB(t, "sqlite")
	replica := openNativeScopeDB(t, "sqlite", replicaDSN)
	_, _, closeReplicaUploads, err := newLaravelOwnedUploads(t.Context(), replica, replicaDSN, "sqlite", "",
		localStorage(t.TempDir()), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeReplicaUploads)
	writerDSN := isolatedHostDB(t, "sqlite")
	conn, err := db.Open(db.Config{URL: writerDSN, ReadHosts: []string{replicaDSN}}, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := conn.Context(t.Context())
	_, runtime, closeUploads, err := newLaravelOwnedUploads(ctx, conn, writerDSN, "sqlite", "", localStorage(t.TempDir()), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeUploads)
	f, err := runtime.Files.FinalizeUpload(ctx, uuid.NewString(), strings.Repeat("a", 64), false,
		func(ctx context.Context) (host.File, error) { return createNativeScopeFile(ctx, runtime.Files) })
	if err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, "gouploads_files", 0) // Normal host reads still use the replica.
	if err := runtime.Uploader.DeleteFile(ctx, host.DeleteRequest{FileID: f.ID, UserRequestID: host.NewUserID()}); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, db.Writer(ctx), nativeUploadJobs, 1)
}

func TestNativeFinalizationUsesCallbackSavepoint(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			dsn := nativeHostDSN(t, engine, isolatedHostDB(t, engine))
			conn := openNativeScopeDB(t, engine, dsn)
			ctx := conn.Context(t.Context())
			_, runtime, closeUploads, err := newLaravelOwnedUploads(ctx, conn, dsn, engine, "", localStorage(t.TempDir()), nil, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(closeUploads)
			files := runtime.Files
			fail := errors.New("rollback inner savepoint")
			finalize := func(ctx context.Context) (host.File, error) {
				err := db.Transaction(ctx, func(innerCtx context.Context) error {
					if _, err := createNativeScopeFile(innerCtx, files); err != nil {
						return err
					}
					return fail
				})
				if !errors.Is(err, fail) {
					return host.File{}, err
				}
				var saved host.File
				err = db.Transaction(ctx, func(innerCtx context.Context) error {
					saved, err = createNativeScopeFile(innerCtx, files)
					return err
				})
				return saved, err
			}
			f, err := files.FinalizeUpload(ctx, uuid.NewString(), strings.Repeat("a", 64), false, finalize)
			if err != nil || f.ID <= 0 {
				t.Fatalf("finalization inside callback savepoint: id=%d, err=%v", f.ID, err)
			}
			requireNativeCount(t, ctx, "gouploads_files", 1)
		})
	}
}

func createNativeScopeFile(ctx context.Context, files host.OriginalFilePersistence) (host.File, error) {
	f := host.File{
		ObjectType: draftObject, ObjectID: host.ObjectIDPtr(1), OriginalFileName: "file.png", FileName: "file.png",
		FileType: host.FileTypeImage, Size: 16, Slug: uuid.NewString(), CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	id, err := files.Create(ctx, f)
	f.ID = id
	return f, err
}

func openNativeScopeDB(t *testing.T, engine, dsn string) *db.DB {
	t.Helper()
	conn, err := db.Open(nativeDBConfig(engine, dsn), postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestNativeExecutorRejectsMismatchedScope(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			dsn := nativeHostDSN(t, engine, isolatedHostDB(t, engine))
			conn := openNativeScopeDB(t, engine, dsn)
			foreign := openNativeScopeDB(t, "sqlite", isolatedHostDB(t, "sqlite"))
			ctx := conn.Context(t.Context())
			err := db.Transaction(ctx, func(parent context.Context) error {
				var retained host.SQLExecutor
				err := laraveluploads.HostTransaction(conn)(parent, func(bound context.Context, exec host.SQLExecutor) error {
					retained = exec
					requireRejectedNativeScope(t, parent, exec)
					requireRejectedNativeScope(t, db.Outside(bound), exec)
					if err := db.Transaction(foreign.Context(bound), func(ctx context.Context) error {
						requireRejectedNativeScope(t, ctx, exec)
						return nil
					}); err != nil {
						return err
					}
					if engine != "sqlite" {
						if err := db.Transaction(db.Outside(bound), func(ctx context.Context) error {
							requireRejectedNativeScope(t, ctx, exec)
							return nil
						}); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					return err
				}
				return db.Transaction(parent, func(sibling context.Context) error {
					requireRejectedNativeScope(t, sibling, retained)
					return nil
				})
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func requireRejectedNativeScope(t *testing.T, ctx context.Context, exec host.SQLExecutor) {
	t.Helper()
	if _, err := exec.ExecContext(ctx, "select 1"); err == nil {
		t.Error("Exec accepted an unrelated scope")
	}
	rows, err := exec.QueryContext(ctx, "select 1")
	if err == nil {
		defer rows.Close()
		if err := rows.Err(); err != nil {
			t.Errorf("Query returned rows with an error: %v", err)
		}
		t.Error("Query accepted an unrelated scope")
	}
	var value int
	if err := exec.QueryRowContext(ctx, "select 1").Scan(&value); err == nil {
		t.Error("QueryRow accepted an unrelated scope")
	}
}

func TestNativeMySQLRejectsRepeatableRead(t *testing.T) {
	dsn := isolatedHostDB(t, "mysql")
	cfg := db.Config{URL: dsn, Init: []string{"SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"}}
	conn, err := db.Open(cfg, mysql.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	err = laraveluploads.HostTransaction(conn)(conn.Context(t.Context()), func(context.Context, host.SQLExecutor) error {
		t.Error("native upload accepted a transaction at REPEATABLE READ")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "must use READ COMMITTED") {
		t.Fatalf("unexpected isolation result: %v", err)
	}
}
