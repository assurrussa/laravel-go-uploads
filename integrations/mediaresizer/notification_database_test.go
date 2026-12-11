//go:build ignore

// Run using the same disposable module manifest as status_database_test.go:
// go test -mod=mod -modfile="$tmp/status.mod" pipeline_test.go status_database_test.go notification_database_test.go
package mediaresizer_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/schema"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

func (c *fixtureClient) SubmitWithWebhook(ctx context.Context, kind, identity, source, callback string, preset resizer.Preset) (outbox.JobID, error) {
	if !strings.Contains(callback, "/webhook/") || !strings.Contains(source, "/source/") {
		return outbox.JobID{}, fmt.Errorf("missing operation-scoped callback or source")
	}
	return c.Submit(ctx, kind, identity, source, preset)
}

type notificationWorker struct {
	*existingWorker
	enqueued map[string]string
}

func (w *notificationWorker) PutVersionedUnique(_ context.Context, key, name string, _ outbox.SchemaVersion, body string, _ time.Time) (outbox.UniquePutResult, error) {
	if name != "mediaresizer.reconcile" {
		return outbox.UniquePutResult{}, fmt.Errorf("unexpected job: %s", name)
	}
	if prior, exists := w.enqueued[key]; !exists {
		w.enqueued[key] = body
	} else if prior != body {
		return outbox.UniquePutResult{}, outbox.ErrIdempotencyConflict
	}
	return outbox.UniquePutResult{}, nil
}

func notificationEngines(t *testing.T, run func(*testing.T, *db.DB)) {
	t.Helper()
	for _, engine := range []struct {
		name, variable string
		driver         db.Driver
	}{
		{"sqlite", "", sqlite.Driver}, {"postgres", "MEDIARESIZER_TEST_POSTGRES", postgres.Driver}, {"mysql", "MEDIARESIZER_TEST_MYSQL", mysql.Driver},
	} {
		t.Run(engine.name, func(t *testing.T) { run(t, statusFixtureDB(t, engine.variable, engine.driver)) })
	}
}

func notificationFixture(t *testing.T, writer *db.DB) (context.Context, *fixture, *notificationWorker, resizer.NotificationConfig) {
	t.Helper()
	ctx, disk, _ := privateDisk(t)
	ctx = writer.Context(ctx)
	if err := resizer.NotificationMigration().Run(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := schema.Drop(context.WithoutCancel(ctx), "gouploads_media_operations"); err != nil {
			t.Error(err)
		}
	})
	f := newFixture(t, ctx, disk)
	f.files.transaction = func(ctx context.Context, run func(context.Context) error) error {
		return db.Transaction(writer.Context(ctx), run)
	}
	worker := &notificationWorker{existingWorker: f.worker, enqueued: map[string]string{}}
	cfg := resizer.NotificationConfig{BaseURL: "https://consumer.example.test/media", SourceKey: "source-only-fixture", WebhookSecret: "webhook-only-fixture"}
	if err := f.pipeline.EnableNotifications(cfg, writer, worker); err != nil {
		t.Fatal(err)
	}
	if err := f.pipeline.Register(worker); err != nil {
		t.Fatal(err)
	}
	return ctx, f, worker, cfg
}

func TestNotificationSourceAndDurableCallback(t *testing.T) {
	notificationEngines(t, checkNotificationSourceAndCallback)
}

func checkNotificationSourceAndCallback(t *testing.T, writer *db.DB) {
	ctx, f, worker, cfg := notificationFixture(t, writer)
	// Queue delay outlasts the fixed local presign of the published legacy protocol.
	at := time.Now().Add(-35 * time.Minute)
	if err := f.admitAt(ctx, f.actor, at); err != nil {
		t.Fatal(err)
	}
	source := f.client.source
	if err := f.admitAt(ctx, f.actor, at); err != nil || source != f.client.source || f.client.submitted != 1 {
		t.Fatalf("lost admission ACK: calls=%d same-source=%v err=%v", f.client.submitted, source == f.client.source, err)
	}
	attempt, proof := path.Base(path.Dir(source)), path.Base(source)
	cfg.PreviousSourceKeys = []string{cfg.SourceKey}
	cfg.SourceKey = "rotated-signing-key"
	cfg.BaseURL = "https://next.example.test/media"
	if err := f.pipeline.EnableNotifications(cfg, writer, worker); err != nil {
		t.Fatal(err)
	}
	// Replay a lost admission response after a rolling configuration change.
	setRemote := func(id string) {
		t.Helper()
		if _, err := db.Table("gouploads_media_operations").WhereEq("attempt_id", attempt).Update(ctx, db.Values{"remote_id": id}); err != nil {
			t.Fatal(err)
		}
	}
	setRemote("")
	if err := f.admitAt(ctx, f.actor, at); err != nil || f.client.source != source {
		t.Fatalf("changed submitted source: stable=%v err=%v", source == f.client.source, err)
	}
	get := func(method, rangeHdr, signature string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, method, source, nil)
		req.SetPathValue("attempt", attempt)
		req.SetPathValue("proof", signature)
		req.Header.Set("Range", rangeHdr)
		out := httptest.NewRecorder()
		f.pipeline.ServeSource(out, req)
		return out
	}
	if got := get("GET", "", "invalid"); got.Code != 404 {
		t.Fatalf("invalid proof: %d", got.Code)
	}
	if got := get("HEAD", "", proof); got.Code != 200 || got.Body.Len() != 0 {
		t.Fatalf("head: %d %q", got.Code, got.Body.String())
	}
	if got := get("GET", "bytes=1-3", proof); got.Code != 206 || got.Body.String() != "rig" {
		t.Fatalf("range: %d %q", got.Code, got.Body.String())
	}
	event, err := json.Marshal(map[string]string{
		"job_id": f.client.id.String(), "idempotency_key": f.client.identity,
		"status": "done", "artifact_url": "https://untrusted.invalid/path",
	})
	if err != nil {
		t.Fatal(err)
	}
	post := func(sig string) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/webhook/"+attempt, bytes.NewReader(event))
		req.SetPathValue("attempt", attempt)
		req.Header.Set("X-Signature", sig)
		out := httptest.NewRecorder()
		f.pipeline.ServeWebhook(out, req)
		return out.Code
	}
	mac := hmac.New(sha256.New, []byte(cfg.WebhookSecret))
	mac.Write(event)
	signature := hex.EncodeToString(mac.Sum(nil))
	if status := post("bad"); status != 401 || len(worker.enqueued) != 1 {
		t.Fatalf("unverified callback: %d", status)
	}
	// A fast authenticated callback can arrive before the submit response is recorded.
	setRemote("")
	if status := post(signature); status != 204 {
		t.Fatalf("signed callback: %d", status)
	}
	if got := get("GET", "", proof); got.Code != 404 {
		t.Fatalf("terminal callback did not revoke source: %d", got.Code)
	}
	if status := post(signature); status != 204 || len(worker.enqueued) != 2 {
		t.Fatalf("duplicate callback: %d jobs=%d", status, len(worker.enqueued))
	}
	payload := worker.enqueued["mediaresizer.reconcile:webhook:"+attempt]
	if payload == "" {
		t.Fatal("callback did not enqueue reconciliation")
	}
	if err := worker.jobs["mediaresizer.reconcile"].Handle(ctx, payload); err != nil {
		t.Fatal(err)
	}
	if got := get("GET", "", proof); got.Code != 404 {
		t.Fatalf("terminal source: %d", got.Code)
	}
	if err := worker.jobs["mediaresizer.reconcile"].Handle(ctx, payload); err != nil || f.client.downloads != 1 || f.ready != 1 {
		t.Fatalf("replayed completion: downloads=%d wake=%d err=%v", f.client.downloads, f.ready, err)
	}
}

func TestFailedNotificationAttemptRejectsLateResult(t *testing.T) {
	notificationEngines(t, checkFailedAttempt)
}

func checkFailedAttempt(t *testing.T, writer *db.DB) {
	ctx, f, worker, _ := notificationFixture(t, writer)
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	oldAttempt := path.Base(path.Dir(f.client.source))
	oldPayload := worker.enqueued["mediaresizer.reconcile:watch:"+oldAttempt]
	f.client.status = "failed"
	job := worker.jobs["mediaresizer.reconcile"]
	if err := job.Handle(ctx, oldPayload); err != nil {
		t.Fatal(err)
	}
	if err := f.pipeline.RetryNotification(ctx, f.files.file, originalKey); err != nil {
		t.Fatal(err)
	}
	if err := f.pipeline.RetryNotification(ctx, f.files.file, originalKey); err != nil {
		t.Fatalf("duplicate retry: %v", err)
	}
	payload := worker.enqueued["mediaresizer.reconcile:retry:"+oldAttempt]
	if payload == "" {
		t.Fatal("retry not queued")
	}
	f.client.id = outbox.NewJobID()
	if err := job.Handle(ctx, payload); err != nil {
		t.Fatal(err)
	}
	attempt := path.Base(path.Dir(f.client.source))
	if attempt == oldAttempt || f.client.submitted != 2 {
		t.Fatal("new admission did not fence old attempt")
	}
	f.client.status = "done"
	if err := job.Handle(ctx, oldPayload); err != nil || f.client.downloads != 0 {
		t.Fatalf("stale result after retry: downloads=%d err=%v", f.client.downloads, err)
	}
	if err := job.Handle(ctx, worker.enqueued["mediaresizer.reconcile:watch:"+attempt]); err != nil || f.client.downloads != 1 {
		t.Fatalf("new attempt did not complete once: downloads=%d err=%v", f.client.downloads, err)
	}
}

func TestExpiringAttemptDuringArtifactDownload(t *testing.T) {
	notificationEngines(t, func(t *testing.T, writer *db.DB) {
		ctx, f, worker, _ := notificationFixture(t, writer)
		if err := f.admit(ctx, f.actor); err != nil {
			t.Fatal(err)
		}
		old := path.Base(path.Dir(f.client.source))
		watch := worker.enqueued["mediaresizer.reconcile:watch:"+old]
		job := worker.jobs["mediaresizer.reconcile"]
		// The download finishes after the first attempt's persistence interval.
		// A second worker has expired that operation and admitted its replacement.
		f.client.onDownload = func() {
			f.client.onDownload = nil
			_, err := db.Table("gouploads_media_operations").WhereEq("attempt_id", old).Update(ctx, db.Values{"expires_at": int64(0)})
			if err != nil {
				t.Fatal(err)
			}
			if err := job.Handle(ctx, watch); err != nil {
				t.Fatal(err)
			}
			if err := f.pipeline.RetryNotification(ctx, f.files.file, originalKey); err != nil {
				t.Fatal(err)
			}
			f.client.id = outbox.NewJobID()
			if err := job.Handle(ctx, worker.enqueued["mediaresizer.reconcile:retry:"+old]); err != nil {
				t.Fatal(err)
			}
		}
		if err := job.Handle(ctx, watch); err != nil || f.ready != 0 {
			t.Fatalf("expired download published: ready=%d err=%v", f.ready, err)
		}
		attempt := path.Base(path.Dir(f.client.source))
		if err := job.Handle(ctx, worker.enqueued["mediaresizer.reconcile:watch:"+attempt]); err != nil || f.ready != 1 {
			t.Fatalf("new attempt failed: ready=%d err=%v", f.ready, err)
		}
	})
}

func TestExpiredSourceStaysRevokedAfterPoll(t *testing.T) {
	notificationEngines(t, func(t *testing.T, writer *db.DB) {
		ctx, f, worker, _ := notificationFixture(t, writer)
		if err := f.admit(ctx, f.actor); err != nil {
			t.Fatal(err)
		}
		attempt, proof := path.Base(path.Dir(f.client.source)), path.Base(f.client.source)
		if _, err := db.Table("gouploads_media_operations").WhereEq("attempt_id", attempt).Update(ctx, db.Values{"expires_at": int64(0)}); err != nil {
			t.Fatal(err)
		}
		f.client.status = "running"
		if err := worker.jobs["mediaresizer.reconcile"].Handle(ctx, worker.enqueued["mediaresizer.reconcile:watch:"+attempt]); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodHead, f.client.source, nil)
		req.SetPathValue("attempt", attempt)
		req.SetPathValue("proof", proof)
		w := httptest.NewRecorder()
		f.pipeline.ServeSource(w, req)
		if w.Code != http.StatusNotFound {
			t.Fatalf("expired source after poll: %d", w.Code)
		}
		state, err := f.pipeline.NotificationState(ctx, f.files.file, originalKey)
		if err != nil || state != resizer.JobFailed {
			t.Fatalf("expired operation state: %s err=%v", state, err)
		}
	})
}
