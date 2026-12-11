package probe //nolint:testpackage // Reuses disposable host and native Outbox fixtures.

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/schema"

	laraveloutbox "github.com/assurrussa/laravel-go-uploads/drivers/outbox"
)

const (
	dispatchLogTable = "dispatch_contract_log"
	dispatchJobName  = "probe.dispatch-contract.v1"
)

type dispatchStep struct {
	Number     int   `json:"number"`
	PreviousID int64 `json:"previousId,omitempty"`
	Remaining  []int `json:"remaining,omitempty"`
	FailAt     int   `json:"failAt,omitempty"`
}

type dispatchResult struct{ ID int64 }

// A test-only host contract. The worker sees one ordinary registered job and
// does not know whether a given row came from Then, Chain, or Bulk.
type stageDispatch func(context.Context, string, string, time.Time) (outbox.JobID, error)

func (put stageDispatch) bulk(ctx context.Context, steps ...dispatchStep) error {
	for _, step := range steps {
		payload, err := json.Marshal(step)
		if err != nil {
			return err
		}
		if _, err := put(ctx, dispatchJobName, string(payload), time.Now()); err != nil {
			return err
		}
	}
	return nil
}

func (put stageDispatch) chain(ctx context.Context, failAt int, steps ...int) error {
	if len(steps) == 0 {
		return nil
	}
	return put.bulk(ctx, dispatchStep{Number: steps[0], Remaining: steps[1:], FailAt: failAt})
}

func dispatchThen[T any](ctx context.Context, put stageDispatch, result T, next func(T) dispatchStep) error {
	return put.bulk(ctx, next(result))
}

func TestDispatchContractSerializesOnlyRunnableSteps(t *testing.T) {
	var staged []string
	put := stageDispatch(func(_ context.Context, name, payload string, _ time.Time) (outbox.JobID, error) {
		if name != dispatchJobName {
			t.Fatalf("job name = %q", name)
		}
		staged = append(staged, payload)
		return outbox.JobID{}, nil
	})
	ctx := t.Context()
	err := errors.Join(
		dispatchThen(ctx, put, dispatchResult{ID: 47}, func(r dispatchResult) dispatchStep {
			return dispatchStep{Number: 2, PreviousID: r.ID}
		}),
		put.chain(ctx, 0, 3, 4, 5),
		put.bulk(ctx, dispatchStep{Number: 6}, dispatchStep{Number: 7}, dispatchStep{Number: 8}),
	)
	if err != nil || len(staged) != 5 {
		t.Fatalf("staged %d jobs: %v", len(staged), err)
	}
	got := make([]dispatchStep, len(staged))
	for i, payload := range staged {
		if err := json.Unmarshal([]byte(payload), &got[i]); err != nil {
			t.Fatal(err)
		}
	}
	if got[0].Number != 2 || got[0].PreviousID != 47 ||
		got[1].Number != 3 || !slices.Equal(got[1].Remaining, []int{4, 5}) {
		t.Fatalf("typed Then or Chain payload incorrect: %+v", got)
	}
	for i, step := range got[2:] {
		if step.Number != i+6 || step.PreviousID != 0 || len(step.Remaining) != 0 {
			t.Fatalf("Bulk unexpectedly depends on another job: %+v", step)
		}
	}
}

type dispatchLogJob struct {
	writer     *db.DB
	put        stageDispatch
	deliveries *[3]atomic.Int32
}

func (dispatchLogJob) Name() string                    { return dispatchJobName }
func (dispatchLogJob) MaxAttempts() int                { return 1 }
func (dispatchLogJob) ExecutionTimeout() time.Duration { return 5 * time.Second }

func (j dispatchLogJob) Handle(ctx context.Context, payload string) error {
	var step dispatchStep
	if err := json.Unmarshal([]byte(payload), &step); err != nil {
		return outbox.Permanent(err)
	}
	if j.deliveries != nil && (step.Number == 1 || step.Number == 2) {
		j.deliveries[step.Number].Add(1)
	}
	return j.run(j.writer.Context(ctx), step)
}

func (j dispatchLogJob) run(ctx context.Context, step dispatchStep) error {
	return db.Transaction(ctx, func(tx context.Context) error {
		if step.PreviousID != 0 {
			prev, err := db.Table(dispatchLogTable).WhereEq("id", step.PreviousID).First[dispatchRow](tx)
			if err != nil || prev.ID != step.PreviousID || prev.Step != step.Number-1 {
				return errors.New("preceding step not committed")
			}
		}
		row := db.Table(dispatchLogTable)
		n, err := row.InsertOrIgnore(tx, db.Values{"step": step.Number, "previous_id": step.PreviousID})
		if err != nil || n == 0 {
			// A replay after the handler committed but before acknowledgement
			// must not stage a second child. The log and child share the commit.
			return err
		}
		if step.Number == step.FailAt {
			return outbox.Permanent(errors.New("test step failed permanently"))
		}
		entry, err := row.WhereEq("step", step.Number).First[dispatchRow](tx)
		if err != nil {
			return err
		}
		return j.scheduleNext(tx, step, dispatchResult{ID: entry.ID})
	})
}

func (j dispatchLogJob) scheduleNext(ctx context.Context, step dispatchStep, result dispatchResult) error {
	if step.Number == 1 {
		return dispatchThen(ctx, j.put, result, func(r dispatchResult) dispatchStep {
			return dispatchStep{Number: 2, PreviousID: r.ID}
		})
	}
	if len(step.Remaining) == 0 {
		return nil
	}
	return dispatchThen(ctx, j.put, result, func(r dispatchResult) dispatchStep {
		return dispatchStep{
			Number: step.Remaining[0], PreviousID: r.ID, Remaining: step.Remaining[1:], FailAt: step.FailAt,
		}
	})
}

type dispatchRow struct {
	ID         int64
	Step       int
	PreviousID int64
}

func TestLaravelOutboxDispatchContracts(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			testLaravelDispatchContracts(t, engine)
		})
	}
}

func testLaravelDispatchContracts(t *testing.T, engine string) {
	t.Helper()
	dsn := nativeHostDSN(t, engine, isolatedHostDB(t, engine))
	if engine == "mysql" {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("multiStatements", "true")
		u.RawQuery = q.Encode()
		dsn = u.String()
	}
	open := func() *db.DB {
		conn, err := db.Open(nativeDBConfig(engine, dsn), postgres.Driver, mysql.Driver, sqlite.Driver)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	pool := open()
	ctx := pool.Context(t.Context())
	openWorker := prepareNativeOutbox(t, ctx, engine, dsn, pool.Pool())
	if err := schema.Create(ctx, dispatchLogTable, func(b *schema.Blueprint) {
		b.ID()
		b.Integer("step").Unique()
		b.BigInteger("previous_id")
	}); err != nil {
		t.Fatal(err)
	}

	initial := open()
	first := newDispatchLogJob(t, initial)
	stageDispatchProbe(t, initial.Context(t.Context()), first)
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	// Same durable tables, but a fresh writer, handler and Outbox worker.
	next := newDispatchLogJob(t, open())
	var deliveries [3]atomic.Int32
	next.deliveries = &deliveries
	serveDispatchProbe(t, ctx, openWorker(), next)
	if parent, child := deliveries[1].Load(), deliveries[2].Load(); parent != 1 || child != 1 {
		t.Fatalf("expected one replay of step 1 and only one delivery of step 2, got %d and %d", parent, child)
	}
	verifyDispatchLog(t, ctx)
}

func newDispatchLogJob(t *testing.T, conn *db.DB) dispatchLogJob {
	t.Helper()
	put, err := laraveloutbox.NewProducer(conn, nativeJobs)
	if err != nil {
		t.Fatal(err)
	}
	return dispatchLogJob{writer: conn, put: put.Put}
}

func stageDispatchProbe(t *testing.T, ctx context.Context, first dispatchLogJob) {
	t.Helper()
	root := dispatchStep{Number: 1}
	abort := errors.New("discard test transaction")
	err := db.Transaction(ctx, func(tx context.Context) error {
		if err := first.run(tx, root); err != nil {
			return err
		}
		requireNativeCount(t, tx, dispatchLogTable, 1)
		requireNativeCount(t, tx, nativeJobs, 1)
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatalf("rollback = %v", err)
	}
	requireNativeCount(t, ctx, dispatchLogTable, 0)
	requireNativeCount(t, ctx, nativeJobs, 0)
	if err := db.Transaction(ctx, func(tx context.Context) error {
		return errors.Join(
			first.put.bulk(tx, root),
			first.put.chain(tx, 0, 3, 4, 5),
			first.put.chain(tx, 14, 13, 14, 15),
			first.put.bulk(tx, dispatchStep{Number: 6}, dispatchStep{Number: 7}, dispatchStep{Number: 8}),
		)
	}); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, nativeJobs, 6)
	// Execute the first handler, leave its already queued entry unacknowledged,
	// and discard this writer. A replacement will replay it and see the child.
	if err := first.run(ctx, root); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, nativeJobs, 7)
}

func serveDispatchProbe(t *testing.T, ctx context.Context, worker *outbox.Service, job dispatchLogJob) {
	t.Helper()
	if err := worker.RegisterJobs(job); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	})
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		left, err := db.Table(nativeJobs).Count(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if left == 0 {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("still waiting for the worker to acknowledge jobs")
		}
	}
}

func verifyDispatchLog(t *testing.T, ctx context.Context) {
	t.Helper()
	const failedTable = "jobs_failed"
	requireNativeCount(t, ctx, failedTable, 1)
	failed, err := db.Table(failedTable).First[struct{ Payload string }](ctx)
	if err != nil {
		t.Fatal(err)
	}
	var failedStep dispatchStep
	if err := json.Unmarshal([]byte(failed.Payload), &failedStep); err != nil || failedStep.Number != 14 {
		t.Fatalf("expected step 14 in the DLQ, got %d: %v", failedStep.Number, err)
	}
	rows, err := db.Table(dispatchLogTable).OrderBy("id").Get[dispatchRow](ctx)
	if err != nil {
		t.Fatal(err)
	}
	indexed := make(map[int]dispatchRow, len(rows))
	for _, row := range rows {
		indexed[row.Step] = row
	}
	if len(rows) != 9 || len(indexed) != 9 {
		t.Fatalf("expected nine unique successful steps: %+v", rows)
	}
	for _, step := range []int{2, 4, 5} {
		current, previous := indexed[step], indexed[step-1]
		if previous.ID <= 0 || current.ID <= previous.ID || current.PreviousID != previous.ID {
			t.Fatalf("step %d must follow the committed predecessor: %+v", step, rows)
		}
	}
	for _, step := range []int{1, 3, 6, 7, 8, 13} {
		if row := indexed[step]; row.ID <= 0 || row.PreviousID != 0 {
			t.Fatalf("missing or unexpectedly dependent step %d: %+v", step, rows)
		}
	}
}
