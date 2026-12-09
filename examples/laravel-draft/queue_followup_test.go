package probe //nolint:testpackage // Reuses the disposable Laravel database fixture.

import (
	"context"
	"errors"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
)

const followupArtifactTable = "demo_queue_artifacts"

type followupSettings struct {
	Enabled bool   `json:"enabled"`
	Label   string `json:"label"`
}

// Application job fields travel in the native Laravel payload. Neither the
// Laravel queue nor a GoUploads strategy needs to interpret these settings.
type followupParentJob struct {
	ArtifactID int64
	Meta       *followupSettings `json:"meta,omitempty"`
}

func (followupParentJob) JobName() string { return "demo.queue.parent.v1" }

func (j followupParentJob) Handle(ctx context.Context) error {
	if j.Meta != nil && j.Meta.Enabled && j.Meta.Label == "" {
		return errors.New("enabled follow-up requires a label")
	}
	changed, err := db.Table(followupArtifactTable).WhereEq("id", j.ArtifactID).
		WhereEq("state", "pending").Update(ctx, db.Values{"state": "processed"})
	if err != nil {
		return err
	}
	if changed != 1 {
		return errors.New("no pending artifact to process")
	}
	if j.Meta == nil || !j.Meta.Enabled {
		return nil
	}
	_, err = queue.Dispatch(ctx, followupChildJob{ArtifactID: j.ArtifactID, Label: j.Meta.Label})
	return err
}

type followupChildJob struct {
	ArtifactID int64
	Label      string
}

func (followupChildJob) JobName() string { return "demo.queue.child.v1" }

func (j followupChildJob) Handle(ctx context.Context) error {
	changed, err := db.Table(followupArtifactTable).WhereEq("id", j.ArtifactID).
		WhereEq("state", "processed").Update(ctx, db.Values{"state": "labeled", "label": j.Label})
	if err != nil {
		return err
	}
	if changed != 1 {
		return errors.New("follow-up requires a processed artifact")
	}
	return nil
}

type followupCase struct {
	name  string
	id    int64
	meta  *followupSettings
	state string
	child bool
	err   string
}

func TestLaravelWorkerDispatchesMetadataFollowup(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			ctx := followupFixture(t, engine)
			worker, err := queue.From(ctx).Worker("database")
			if err != nil {
				t.Fatal(err)
			}
			for _, tc := range []followupCase{
				{name: "enabled", id: 1, meta: &followupSettings{Enabled: true, Label: "review-ready"}, state: "processed", child: true},
				{name: "omitted", id: 2, state: "processed"},
				{name: "disabled", id: 3, meta: &followupSettings{Label: "ignore-me"}, state: "processed"},
				{
					name: "malformed", id: 4, meta: &followupSettings{Enabled: true},
					state: "pending", err: "enabled follow-up requires a label",
				},
				{
					name: "operation-error", id: 5, meta: &followupSettings{Enabled: true, Label: "never-enqueued"},
					err: "no pending artifact to process",
				},
			} {
				t.Run(tc.name, func(t *testing.T) { tc.verify(t, ctx, worker) })
			}
		})
	}
}

func (tc followupCase) verify(t *testing.T, ctx context.Context, worker *queue.Worker) {
	t.Helper()
	if tc.state != "" {
		if err := db.Table(followupArtifactTable).Insert(ctx,
			db.Values{"id": tc.id, "state": "pending", "label": ""}); err != nil {
			t.Fatal(err)
		}
	}
	parent := followupParentJob{ArtifactID: tc.id, Meta: tc.meta}
	if _, err := queue.Dispatch(ctx, parent); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, "jobs", 1)
	processFollowupJob(t, ctx, worker, parent.JobName(), tc.err)
	if tc.state != "" {
		requireFollowupArtifact(t, ctx, tc.id, tc.state, "")
	}
	if tc.child {
		requireNativeCount(t, ctx, "jobs", 1)
		processFollowupJob(t, ctx, worker, (followupChildJob{}).JobName(), "")
		requireFollowupArtifact(t, ctx, tc.id, "labeled", tc.meta.Label)
	}
	requireNativeCount(t, ctx, "jobs", 0)
}

func processFollowupJob(t *testing.T, ctx context.Context, worker *queue.Worker, name, wantErr string) {
	t.Helper()
	reserved, err := worker.Reserve(ctx, []string{"default"})
	if err != nil || reserved == nil {
		t.Fatalf("reserve %s: %v", name, err)
	}
	result, err := worker.Process(ctx, reserved)
	gotErr := ""
	if result.Err != nil {
		gotErr = result.Err.Error()
	}
	if err != nil || result.Name != name || gotErr != wantErr {
		t.Fatalf("process %s (want job error %q): %+v, %v", name, wantErr, result, err)
	}
}

func requireFollowupArtifact(t *testing.T, ctx context.Context, id int64, state, label string) {
	t.Helper()
	row, err := db.Table(followupArtifactTable).WhereEq("id", id).First[struct {
		State string
		Label string
	}](ctx)
	if err != nil || row.State != state || row.Label != label {
		t.Fatalf("artifact state / label = %+v, want %q / %q: %v", row, state, label, err)
	}
}

func followupFixture(t *testing.T, engine string) context.Context {
	t.Helper()
	dsn := nativeHostDSN(t, engine, isolatedHostDB(t, engine))
	opts := options(t.TempDir(), "", dsn, "cookie", config.LocalDisk{Root: t.TempDir()}, nil)
	opts.Env = opts.Env.With(map[string]string{"QUEUE_CONNECTION": "database"})
	opts.Jobs = append(opts.Jobs, followupParentJob{}, followupChildJob{})
	opts.Migrations = []db.Migration{
		{Name: "create_laravel_queue_tables", Run: queue.CreateTables},
		{Name: "create_demo_queue_artifacts", Run: func(ctx context.Context) error {
			return schema.Create(ctx, followupArtifactTable, func(b *schema.Blueprint) {
				b.BigInteger("id")
				b.Primary("id")
				b.String("state")
				b.String("label")
			})
		}},
	}
	app, err := laravel.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := app.Context(t.Context())
	t.Cleanup(func() { closeLaravelFixtureDB(db.From(ctx)) })
	migrations, err := laravel.Migrations(opts)
	if err != nil {
		t.Fatal(err)
	}
	migrator := db.Migrator{DB: db.From(ctx), Migrations: migrations}
	if _, err := migrator.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx
}
