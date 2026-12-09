package probe //nolint:testpackage // Exercises the opt-in draft application.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
	"go.laravel.com/model"
	"go.laravel.com/queue"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
	laraveloutbox "github.com/assurrussa/laravel-go-uploads/drivers/outbox"
)

func TestDraftPhotoChecksum(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres", "mysql"} {
		for _, mode := range []processingMode{viaLaravel, viaOutbox} {
			t.Run(engine+"/"+string(mode), func(t *testing.T) {
				runLaravelTUSWithProcessing(t, engine, "cookie", false, true, mode)
			})
		}
	}
}

func verifyChecksumExample(t *testing.T, ctx context.Context, mode processingMode, id int64, original []byte) {
	t.Helper()
	switch mode {
	case viaLaravel:
		requireNativeCount(t, ctx, checksumTable, 0)
		// One dispatch was triggered by publication; replay through the same
		// Laravel worker to demonstrate operation-level idempotence.
		requireNativeCount(t, ctx, "jobs", 1)
		if err := queuePhotoChecksum(ctx, id); err != nil {
			t.Fatal(err)
		}
		worker, err := queue.From(ctx).Worker("database")
		if err != nil {
			t.Fatal(err)
		}
		queues := []string{"default"}
		for range 2 {
			job, err := worker.Reserve(ctx, queues)
			if err != nil || job == nil {
				t.Fatalf("reserve native Laravel job: %v", err)
			}
			assertLaravelChecksumPayload(t, job.Payload(), id)
			if result, err := worker.Process(ctx, job); err != nil || result.Err != nil {
				t.Fatalf("process native Laravel job: %+v %v", result, err)
			}
		}
	case viaOutbox:
		waitForChecksumJobs(t, ctx)
		requireNativeCount(t, ctx, checksumTable, 1)
		// Re-deliver the same after-process job through the real Outbox, not
		// the shared operation directly.
		conn := db.From(ctx)
		producer, err := laraveloutbox.NewProducer(conn, nativeUploadJobs)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := host.MarshalAfterProcessPayload(host.AfterProcessPayload{
			FileID: id, EventType: checksumTask, Meta: map[string]any{"ignored": "not a storage key"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := laraveluploads.HostTransaction(conn)(ctx, func(tx context.Context, _ host.SQLExecutor) error {
			_, err := producer.Put(tx, checksumTask, payload, time.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		waitForChecksumJobs(t, ctx)
	}
	requireNativeCount(t, ctx, "jobs", 0)
	requireNativeCount(t, ctx, checksumTable, 1)
	row, err := db.Table(checksumTable).WhereEq("file_id", id).First[struct{ SHA256 string }](ctx)
	sum := sha256.Sum256(original)
	if want := hex.EncodeToString(sum[:]); err != nil || row.SHA256 != want {
		t.Fatalf("checksum=%q want=%q err=%v", row.SHA256, want, err)
	}
}

func publishChecksumDraft(t *testing.T, ctx context.Context, d *draft, fileID int64, key string) {
	t.Helper()
	rolledBack := errors.New("rollback host publication")
	if err := db.Transaction(ctx, func(tx context.Context) error {
		rollbackDraft := *d
		if err := publishDraft(tx, &rollbackDraft, key); err != nil {
			return err
		}
		if err := queuePhotoChecksum(tx, fileID); err != nil {
			return err
		}
		return rolledBack
	}); !errors.Is(err, rolledBack) {
		t.Fatalf("Laravel dispatch rollback: %v", err)
	}
	requireNativeCount(t, ctx, "jobs", 0)
	pending, err := model.Query[draft]().Find(ctx, d.ID)
	if err != nil || !pending.IsDraft || pending.PhotoKey != "" {
		t.Fatalf("publication escaped rollback: %+v %v", pending, err)
	}
	if err := db.Transaction(ctx, func(tx context.Context) error {
		if err := publishDraft(tx, d, key); err != nil {
			return err
		}
		return queuePhotoChecksum(tx, fileID)
	}); err != nil {
		t.Fatal(err)
	}
}

func waitForChecksumJobs(t *testing.T, ctx context.Context) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		jobs, err := db.Table(nativeUploadJobs).WhereEq("name", checksumTask).Count(wait)
		if err != nil {
			t.Fatal(err)
		}
		if jobs == 0 {
			return
		}
		select {
		case <-wait.Done():
			t.Fatal("checksum job did not settle")
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Fail the real worker after its first successful finalization callback has
// staged the AfterJob, but before that writer transaction commits.
type checksumRollback struct {
	observed chan error
	release  chan struct{}
	tripped  atomic.Bool
}

func newChecksumRollback() *checksumRollback {
	return &checksumRollback{observed: make(chan error, 1), release: make(chan struct{})}
}

var errAfterJobRollback = errors.New("rollback after staging the checksum job")

func (p *checksumRollback) wrap(native host.SQLTransaction) host.SQLTransaction {
	return func(ctx context.Context, callback func(context.Context, host.SQLExecutor) error) error {
		var fail bool
		err := native(ctx, func(tx context.Context, exec host.SQLExecutor) error {
			if err := callback(tx, exec); err != nil || p.tripped.Load() {
				return err
			}
			jobs, err := db.Table(nativeUploadJobs).WhereEq("name", checksumTask).Pluck[string](tx, "payload")
			if err != nil {
				return err
			}
			if len(jobs) == 1 && p.tripped.CompareAndSwap(false, true) {
				fail = true
				payload, err := host.UnmarshalAfterProcessPayload(jobs[0])
				if err != nil || payload.EventType != checksumTask || payload.FileID <= 0 || payload.Meta["fileName"] == nil {
					return errors.New("GoUploads did not stage its real after-process job")
				}
				return errAfterJobRollback
			}
			return nil
		})
		if fail {
			p.observed <- err
			select {
			case <-p.release:
			case <-ctx.Done():
			}
			return outbox.RetryAt(err, time.Now()) // No real backoff in this fixture.
		}
		return err
	}
}

func (p *checksumRollback) verify(t *testing.T, ctx context.Context, files host.FileRepository, id int64) {
	t.Helper()
	defer close(p.release)
	select {
	case err := <-p.observed:
		if !errors.Is(err, errAfterJobRollback) {
			t.Fatalf("AfterJobs pre-commit failure: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("finalizer did not stage the actual AfterJob")
	}
	requireNativeCount(t, ctx, checksumTable, 0)
	n, err := db.Table(nativeUploadJobs).WhereEq("name", checksumTask).Count(ctx)
	if err != nil || n != 0 {
		t.Fatalf("staged checksum job escaped rolled-back transaction: count=%d %v", n, err)
	}
	row, err := files.GetByID(ctx, id)
	if err != nil || row.ID != id || row.IsUploadCompleted() {
		t.Fatalf("file finalization escaped rolled-back transaction: id=%d %v", row.ID, err)
	}
}

func assertLaravelChecksumPayload(t *testing.T, body []byte, id int64) {
	t.Helper()
	var envelope struct {
		Job  string                     `json:"job"`
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Job != checksumTask || len(envelope.Data) != 1 {
		t.Fatalf("unexpected native Laravel job encoding: %v", err)
	}
	var fileID int64
	if err := json.Unmarshal(envelope.Data["file_id"], &fileID); err != nil || fileID != id {
		t.Fatalf("native Laravel job file ID=%d want=%d: %v", fileID, id, err)
	}
}

func TestChecksumRejectsOtherQueuePayload(t *testing.T) {
	// There is deliberately no app, disk or DB context. Any attempt to start
	// processing would panic at ServicesOf, so success requires early rejection.
	ctx := t.Context()
	after := host.AfterProcessPayload{FileID: 31, EventType: checksumTask}
	afterBody, err := host.MarshalAfterProcessPayload(after)
	if err != nil {
		t.Fatal(err)
	}
	var native checksumLaravelJob
	if err := json.Unmarshal([]byte(afterBody), &native); err != nil {
		t.Fatal(err)
	}
	if err := native.Handle(ctx); err == nil {
		t.Fatal("Laravel job consumed GoUploads' after-process JSON")
	}
	nativeBody, err := json.Marshal(checksumLaravelJob{FileID: 31})
	if err != nil {
		t.Fatal(err)
	}
	job := checksumOutboxJob{}
	for _, bad := range []string{
		string(nativeBody), `{"data":{"file_id":31}}`, `{"fileId":1.5}`, `{`,
		`{"fileId":31,"eventType":"wrong-operation"}`,
	} {
		if err := job.Handle(ctx, bad); err == nil {
			t.Errorf("GoUploads adapter accepted wrong or malformed payload %q", bad)
		}
	}
}
