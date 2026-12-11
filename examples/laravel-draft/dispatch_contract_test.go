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

const dispatchLogTable = "dispatch_contract_log"

// These types are host-side test scaffolding. Outbox only receives a registered
// job name and its input JSON. The deployed host would need to keep old job
// names and payloads readable for as long as jobs using them can be replayed.
type stageDispatch func(context.Context, string, string, time.Time) (outbox.JobID, error)

type dispatchJob[In, Out any] struct {
	name   string
	writer *db.DB
	put    stageDispatch
	run    func(context.Context, In) (Out, error)
	next   func(context.Context, Out) error
}

var errDispatchAlreadyCommitted = errors.New("test step already committed")

func (j dispatchJob[In, Out]) Name() string                  { return j.name }
func (dispatchJob[In, Out]) MaxAttempts() int                { return 1 }
func (dispatchJob[In, Out]) ExecutionTimeout() time.Duration { return 5 * time.Second }

func (j dispatchJob[In, Out]) Handle(ctx context.Context, payload string) error {
	var input In
	if err := json.Unmarshal([]byte(payload), &input); err != nil {
		return outbox.Permanent(err)
	}
	return j.execute(j.writer.Context(ctx), input)
}

func (j dispatchJob[In, Out]) execute(ctx context.Context, input In) error {
	return db.Transaction(ctx, func(tx context.Context) error {
		result, err := j.run(tx, input)
		if errors.Is(err, errDispatchAlreadyCommitted) {
			return nil
		}
		if err != nil || j.next == nil {
			return err
		}
		return j.next(tx, result)
	})
}

// The edge is checked at compile time, before any conversion to a queue job.
// Build a chain from the tail so each edge keeps both of its Go types.
func dispatchThen[A, B, C, D any](
	first dispatchJob[A, B], mapInput func(B) C, next dispatchJob[C, D],
) dispatchJob[A, B] {
	first.next = func(ctx context.Context, result B) error {
		return next.bind(mapInput(result))(ctx)
	}
	return first
}

type dispatchReady func(context.Context) error

func (j dispatchJob[In, Out]) bind(input In) dispatchReady {
	return func(ctx context.Context) error {
		payload, err := json.Marshal(input)
		if err != nil {
			return err
		}
		_, err = j.put(ctx, j.name, string(payload), time.Now())
		return err
	}
}

// A chain starts with its first runnable job; successor inputs don't exist yet.
func dispatchChain[In, Out any](ctx context.Context, first dispatchJob[In, Out], input In) error {
	return first.bind(input)(ctx)
}

// Bulk may receive jobs with different input types after each input is bound.
func dispatchBulk(ctx context.Context, jobs ...dispatchReady) error {
	for _, enqueue := range jobs {
		if err := enqueue(ctx); err != nil {
			return err
		}
	}
	return nil
}

type dispatchStart struct {
	Run int `json:"run"`
}

type dispatchFollowing struct {
	Run   int   `json:"run"`
	RowID int64 `json:"rowId"`
}

type dispatchLast struct {
	Run      int   `json:"run"`
	Previous int64 `json:"previous"`
}

type dispatchResult struct {
	Run int
	ID  int64
}

type dispatchCheckpoint struct {
	Run   int
	LogID int64
}

func logResult(run int, id int64) dispatchResult { return dispatchResult{Run: run, ID: id} }

func logCheckpoint(run int, id int64) dispatchCheckpoint {
	return dispatchCheckpoint{Run: run, LogID: id}
}

func followingInput(r dispatchResult) dispatchFollowing {
	return dispatchFollowing{Run: r.Run, RowID: r.ID}
}

func lastInput(r dispatchCheckpoint) dispatchLast {
	return dispatchLast{Run: r.Run, Previous: r.LogID}
}

func TestDispatchContractSerializesOnlyRunnableSteps(t *testing.T) {
	type queued struct{ name, payload string }
	var staged []queued
	put := stageDispatch(func(_ context.Context, name, payload string, _ time.Time) (outbox.JobID, error) {
		staged = append(staged, queued{name: name, payload: payload})
		return outbox.JobID{}, nil
	})
	host := dispatchFixture{put: put}
	jobs := host.jobs()
	ctx := t.Context()
	first := jobs.thenStart
	err := errors.Join(
		first.next(ctx, dispatchResult{Run: 1, ID: 47}),
		dispatchChain(ctx, jobs.chainStart, dispatchStart{Run: 1}),
		dispatchBulk(ctx,
			jobs.bulkA.bind(dispatchStart{Run: 1}),
			jobs.bulkB.bind(dispatchLast{Run: 1}),
			jobs.bulkC.bind(dispatchStart{Run: 1}),
		),
	)
	want := []queued{
		{name: "probe.then-finish.v1", payload: `{"run":1,"rowId":47}`},
		{name: "probe.chain-start.v1", payload: `{"run":1}`},
		{name: "probe.bulk-a.v1", payload: `{"run":1}`},
		{name: "probe.bulk-b.v1", payload: `{"run":1,"previous":0}`},
		{name: "probe.bulk-c.v1", payload: `{"run":1}`},
	}
	if err != nil || !slices.Equal(staged, want) {
		t.Fatalf("staged %v, want %v: %v", staged, want, err)
	}
}

type dispatchFixture struct {
	writer     *db.DB
	put        stageDispatch
	deliveries *[3][6]atomic.Int32
}

type dispatchJobs struct {
	all        []outbox.Job
	thenStart  dispatchJob[dispatchStart, dispatchResult]
	chainStart dispatchJob[dispatchStart, dispatchResult]
	failStart  dispatchJob[dispatchStart, dispatchResult]
	bulkA      dispatchJob[dispatchStart, dispatchResult]
	bulkB      dispatchJob[dispatchLast, dispatchResult]
	bulkC      dispatchJob[dispatchStart, dispatchResult]
}

func (f dispatchFixture) jobs() dispatchJobs {
	thenFinish := newDispatchJob(
		f, "then-finish", 2, func(i dispatchFollowing) (int, int64) { return i.Run, i.RowID }, logResult, false,
	)
	thenStart := dispatchThen(f.start("then-start", 1), followingInput, thenFinish)
	chainLast := f.last("chain-last", 5)
	chainMiddle := dispatchThen(f.middle("chain-middle", 4, false), lastInput, chainLast)
	chainStart := dispatchThen(f.start("chain-start", 3), followingInput, chainMiddle)
	failLast := f.last("fail-last", 15)
	failMiddle := dispatchThen(f.middle("fail-middle", 14, true), lastInput, failLast)
	failStart := dispatchThen(f.start("fail-start", 13), followingInput, failMiddle)
	bulkA := f.start("bulk-a", 6)
	bulkB := f.last("bulk-b", 7)
	bulkC := f.start("bulk-c", 8)
	return dispatchJobs{
		all: []outbox.Job{
			thenStart, thenFinish, chainStart, chainMiddle, chainLast, failStart, failMiddle, failLast, bulkA, bulkB, bulkC,
		},
		thenStart: thenStart, chainStart: chainStart, failStart: failStart,
		bulkA: bulkA, bulkB: bulkB, bulkC: bulkC,
	}
}

func (f dispatchFixture) start(name string, step int) dispatchJob[dispatchStart, dispatchResult] {
	return newDispatchJob(f, name, step, func(i dispatchStart) (int, int64) { return i.Run, 0 }, logResult, false)
}

func (f dispatchFixture) middle(name string, step int, fail bool) dispatchJob[dispatchFollowing, dispatchCheckpoint] {
	return newDispatchJob(f, name, step, func(i dispatchFollowing) (int, int64) { return i.Run, i.RowID }, logCheckpoint, fail)
}

func (f dispatchFixture) last(name string, step int) dispatchJob[dispatchLast, dispatchResult] {
	return newDispatchJob(f, name, step, func(i dispatchLast) (int, int64) { return i.Run, i.Previous }, logResult, false)
}

func newDispatchJob[I, O any](
	f dispatchFixture, name string, step int, parent func(I) (int, int64), result func(int, int64) O, fail bool,
) dispatchJob[I, O] {
	return dispatchJob[I, O]{
		name: "probe." + name + ".v1", writer: f.writer, put: f.put,
		run: func(ctx context.Context, input I) (O, error) {
			run, previous := parent(input)
			if run < 1 || run > 2 {
				var zero O
				return zero, outbox.Permanent(errors.New("unknown fixture run"))
			}
			if f.deliveries != nil && step <= 5 {
				f.deliveries[run][step].Add(1)
			}
			id, err := writeDispatchStep(ctx, run, step, previous, fail)
			if err != nil {
				var zero O
				return zero, err
			}
			return result(run, id), nil
		},
	}
}

func writeDispatchStep(ctx context.Context, run, step int, previousID int64, fail bool) (int64, error) {
	if previousID != 0 {
		prev, err := db.Table(dispatchLogTable).WhereEq("id", previousID).First[dispatchRow](ctx)
		if err != nil || prev.ID != previousID || prev.Run != run || prev.Step != step-1 {
			return 0, errors.New("preceding step not committed")
		}
	}
	row := db.Table(dispatchLogTable)
	n, err := row.InsertOrIgnore(ctx, db.Values{"run": run, "step": step, "previous_id": previousID})
	if err != nil {
		return 0, err
	}
	if n == 0 {
		// A replay after commit must not stage a second child.
		return 0, errDispatchAlreadyCommitted
	}
	if fail {
		return 0, outbox.Permanent(errors.New("test step failed permanently"))
	}
	entry, err := row.WhereEq("run", run).WhereEq("step", step).First[dispatchRow](ctx)
	return entry.ID, err
}

type dispatchRow struct {
	ID         int64
	Run        int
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
		b.Integer("run")
		b.Integer("step")
		b.Unique("run", "step")
		b.BigInteger("previous_id")
	}); err != nil {
		t.Fatal(err)
	}

	initial := open()
	first := newDispatchFixture(t, initial).jobs()
	stageDispatchProbe(t, initial.Context(t.Context()), first)
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	// Same durable tables, but a fresh writer, handler and Outbox worker.
	next := newDispatchFixture(t, open())
	var deliveries [3][6]atomic.Int32
	next.deliveries = &deliveries
	serveDispatchProbe(t, ctx, openWorker(), next.jobs().all)
	for run, steps := range map[int][]int{1: {1, 2, 3, 4, 5}, 2: {3, 4, 5}} {
		for _, step := range steps {
			if got := deliveries[run][step].Load(); got != 1 {
				t.Fatalf("replacement worker deliveries for run %d step %d: %d, want one", run, step, got)
			}
		}
	}
	verifyDispatchLog(t, ctx)
}

func newDispatchFixture(t *testing.T, conn *db.DB) dispatchFixture {
	t.Helper()
	put, err := laraveloutbox.NewProducer(conn, nativeJobs)
	if err != nil {
		t.Fatal(err)
	}
	return dispatchFixture{writer: conn, put: put.Put}
}

func stageDispatchProbe(t *testing.T, ctx context.Context, first dispatchJobs) {
	t.Helper()
	abort := errors.New("discard test transaction")
	err := db.Transaction(ctx, func(tx context.Context) error {
		if err := first.thenStart.execute(tx, dispatchStart{Run: 1}); err != nil {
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
			first.thenStart.bind(dispatchStart{Run: 1})(tx),
			dispatchChain(tx, first.chainStart, dispatchStart{Run: 1}),
			dispatchChain(tx, first.chainStart, dispatchStart{Run: 2}),
			dispatchChain(tx, first.failStart, dispatchStart{Run: 1}),
			dispatchBulk(tx,
				first.bulkA.bind(dispatchStart{Run: 1}),
				first.bulkB.bind(dispatchLast{Run: 1}),
				first.bulkC.bind(dispatchStart{Run: 1}),
			),
		)
	}); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, nativeJobs, 7)
	// Commit both a Then parent and the second chain parent without acknowledging
	// their queue records, then discard the writer before replay.
	if err := first.thenStart.execute(ctx, dispatchStart{Run: 1}); err != nil {
		t.Fatal(err)
	}
	if err := first.chainStart.execute(ctx, dispatchStart{Run: 2}); err != nil {
		t.Fatal(err)
	}
	requireNativeCount(t, ctx, nativeJobs, 9)
}

func serveDispatchProbe(t *testing.T, ctx context.Context, worker *outbox.Service, jobs []outbox.Job) {
	t.Helper()
	if err := worker.RegisterJobs(jobs...); err != nil {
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
	failed, err := db.Table(failedTable).First[struct{ Name, Payload string }](ctx)
	if err != nil {
		t.Fatal(err)
	}
	var failedStep dispatchFollowing
	if err := json.Unmarshal([]byte(failed.Payload), &failedStep); err != nil || failed.Name != "probe.fail-middle.v1" {
		t.Fatalf("expected failing middle job in the DLQ, got %q: %v", failed.Name, err)
	}
	rows, err := db.Table(dispatchLogTable).OrderBy("id").Get[dispatchRow](ctx)
	if err != nil {
		t.Fatal(err)
	}
	indexed := make(map[[2]int]dispatchRow, len(rows))
	for _, row := range rows {
		indexed[[2]int{row.Run, row.Step}] = row
	}
	if failedStep.Run != 1 || failedStep.RowID == 0 || failedStep.RowID != indexed[[2]int{1, 13}].ID {
		t.Fatalf("failed middle job lost its preceding row ID: %+v", failedStep)
	}
	if len(rows) != 12 || len(indexed) != 12 {
		t.Fatalf("expected twelve unique successful steps: %+v", rows)
	}
	for run, steps := range map[int][]int{1: {2, 4, 5}, 2: {4, 5}} {
		for _, step := range steps {
			current, previous := indexed[[2]int{run, step}], indexed[[2]int{run, step - 1}]
			if previous.ID <= 0 || current.ID <= previous.ID || current.PreviousID != previous.ID {
				t.Fatalf("run %d step %d must follow its own committed predecessor: %+v", run, step, rows)
			}
		}
	}
	for _, key := range [][2]int{{1, 1}, {1, 3}, {1, 6}, {1, 7}, {1, 8}, {1, 13}, {2, 3}} {
		if row := indexed[key]; row.ID <= 0 || row.PreviousID != 0 {
			t.Fatalf("missing or unexpectedly dependent run/step %v: %+v", key, rows)
		}
	}
}
