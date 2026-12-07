package probe //nolint:testpackage // Uses the example's real migration wiring.

import (
	"context"
	"database/sql"
	"testing"

	"github.com/pressly/goose/v3"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
)

const probeHostMigrationVersion = 20261207171000

func TestMigrationRegistryIsolation(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) { checkMigrationRegistryIsolation(t, engine) })
	}
}

func checkMigrationRegistryIsolation(t *testing.T, engine string) {
	t.Helper()
	dsn := isolatedHostDB(t, engine)
	calls := 0
	goose.AddNamedMigrationContext("20261207171000_host_only.go",
		func(_ context.Context, _ *sql.Tx) error {
			calls++
			return nil
		}, nil)
	t.Cleanup(goose.ResetGlobalMigrations)

	_, closeUploads, err := newUploads(t.Context(), engine, dsn, "", localStorage(t.TempDir()), true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeUploads()
	if calls != 0 {
		t.Fatalf("upload migrations called an unrelated host migration %d times", calls)
	}
	host, err := db.Open(db.Config{URL: dsn}, postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	ledgers := []string{"gouploads_schema_versions", "gouploads_outbox_schema_versions"}
	dialects := map[string]goose.Dialect{
		"postgres": goose.DialectPostgres,
		"mysql":    goose.DialectMySQL,
		"sqlite":   goose.DialectSQLite3,
	}
	if engine == "postgres" {
		ledgers = []string{"gouploads.gouploads_schema_versions", "gouploads.outbox_schema_versions"}
	}
	ctx := host.Context(t.Context())
	for _, ledger := range ledgers {
		n, err := db.Table(ledger).WhereEq("version_id", probeHostMigrationVersion).Count(ctx)
		if err != nil || n != 0 {
			t.Fatalf("unrelated host migration in %s history: count=%d, err=%v", ledger, n, err)
		}
	}

	// The application's own provider still reads its global registry.
	provider, err := goose.NewProvider(dialects[engine], host.Pool(), nil, goose.WithTableName("probe_host_history"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("host provider called its migration %d times; want 1", calls)
	}
}
