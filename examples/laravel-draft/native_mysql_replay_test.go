package probe //nolint:testpackage // Reuses the integration runtime.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/google/uuid"
)

func TestMySQLReplayAfterStaleSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dsn := nativeHostDSN(t, "mysql", isolatedHostDB(t, "mysql"))
	writer := openNativeScopeDB(t, "mysql", dsn)
	_, runtime, cleanup, err := newLaravelOwnedUploads(ctx, writer, dsn, "mysql", "", localStorage(t.TempDir()), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	// A separate Laravel pool lets the first completion commit independently
	// while the outer transaction keeps its original read snapshot.
	reader := openNativeScopeDB(t, "mysql", dsn)
	reader.Pool().SetMaxOpenConns(1)
	_, staleRuntime, closeStale, err := newLaravelOwnedUploads(
		ctx, reader, dsn, "mysql", "", localStorage(t.TempDir()), nil, false,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeStale)
	// Only the next transaction changes isolation. The session default and
	// the adapter's default check still report READ COMMITTED.
	if _, err := reader.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		t.Fatal(err)
	}
	key, binding := uuid.NewString(), strings.Repeat("a", 64)
	outer, err := reader.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = outer.Rollback(ctx) }()
	tx := outer.Context(ctx)
	var defaultIsolation string
	if err := outer.QueryRowContext(tx, "SELECT @@transaction_isolation").Scan(&defaultIsolation); err != nil {
		t.Fatal(err)
	}
	if defaultIsolation != "READ-COMMITTED" {
		t.Fatalf("session default: %s", defaultIsolation)
	}
	requireNativeCount(t, tx, "gouploads_files", 0)
	committed, err := runtime.Files.FinalizeUpload(writer.Context(ctx), key, binding, false,
		func(ctx context.Context) (host.File, error) { return createNativeScopeFile(ctx, runtime.Files) })
	if err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, tx, "gouploads_files", 0)
	replayed, err := staleRuntime.Files.FinalizeUpload(tx, key, binding, false,
		func(context.Context) (host.File, error) {
			return host.File{}, errors.New("idempotent replay invoked the create callback")
		})
	if err != nil || replayed.ID != committed.ID {
		t.Fatalf("replayed file=%d, want=%d, error=%v", replayed.ID, committed.ID, err)
	}
	if err := outer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
