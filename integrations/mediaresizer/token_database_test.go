//go:build ignore

// Run from the repository root with make test-mediaresizer-sql.
package mediaresizer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
	"go.laravel.com/schema"
	"go.laravel.com/storage"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

type tokenFixtureClient struct {
	*fixtureClient
	credential, callback string
	admissions           map[string]outbox.JobID
	requests             map[string][2]string
	lostResponse         bool
	blockArtifact        string
	artifact             []byte
	presets              []resizer.Preset
}

func (c *tokenFixtureClient) Download(ctx context.Context, kind string, artifact resizer.Artifact) (resizer.Stream, error) {
	if c.blockArtifact == artifact.Preset {
		return resizer.Stream{}, errors.New("fixture artifact unavailable")
	}
	if c.artifact == nil {
		return c.fixtureClient.Download(ctx, kind, artifact)
	}
	c.downloads++
	return resizer.Stream{Body: io.NopCloser(bytes.NewReader(c.artifact)), ContentLength: int64(len(c.artifact))}, nil
}

type transactionFixtureJobs struct {
	worker *notificationWorker
	err    error
}

func (j *transactionFixtureJobs) Put(ctx context.Context, name, payload string, at time.Time) (outbox.JobID, error) {
	if j.err != nil {
		return outbox.JobID{}, j.err
	}
	result, err := j.worker.PutVersionedUnique(ctx, name+":"+payload, name, outbox.DefaultSchemaVersion, payload, at)
	return result.JobID, err
}

func (c *tokenFixtureClient) CredentialIdentity() string { return c.credential }

func (*tokenFixtureClient) CanonicalPresets(kind string, presets []resizer.Preset) ([]byte, error) {
	return json.Marshal(struct {
		Kind    string
		Presets []resizer.Preset
	}{kind, presets})
}

func (c *tokenFixtureClient) SubmitPresets(
	_ context.Context, _, identity, source, webhook string, presets []resizer.Preset,
) (outbox.JobID, error) {
	c.source, c.callback = source, webhook
	c.submitted++
	if remote, exists := c.admissions[identity]; exists {
		if c.requests[identity] != [2]string{source, webhook} {
			return outbox.JobID{}, errors.New("unstable URL after lost response")
		}
		return remote, nil
	}
	c.presets = presets
	c.admissions[identity] = outbox.NewJobID()
	c.requests[identity] = [2]string{source, webhook}
	if c.lostResponse {
		c.lostResponse = false
		return outbox.JobID{}, errors.New("response lost after remote admission")
	}
	return c.admissions[identity], nil
}

func (c *tokenFixtureClient) PollPresets(_ context.Context, _ string, id outbox.JobID) (resizer.Job, error) {
	for identity, remote := range c.admissions {
		if remote != id {
			continue
		}
		result := resizer.Job{ID: id, IdempotencyKey: identity, Status: c.status}
		for _, preset := range c.presets {
			result.Artifacts = append(result.Artifacts, resizer.Artifact{
				Preset: preset.Name, URL: "https://processor.invalid/" + preset.Name, Size: int64(len(artifactBytes)),
			})
		}
		return result, nil
	}
	return resizer.Job{}, errors.New("unknown admitted job")
}

func TestTokenPipelineReplaysAndRotatesOneMultiPresetOperation(t *testing.T) {
	notificationEngines(t, testTokenPipeline)
}

func testTokenPipeline(t *testing.T, writer *db.DB) {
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
	if err := resizer.NotificationCredentialMigration().Run(ctx); err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, ctx, disk)
	f.files.transaction = func(ctx context.Context, run func(context.Context) error) error {
		return db.Transaction(writer.Context(ctx), run)
	}
	worker := &notificationWorker{existingWorker: f.worker, enqueued: map[string]string{}, dueAt: map[string]time.Time{}}
	transactionJobs := &transactionFixtureJobs{worker: worker}
	cfg := resizer.NotificationConfig{BaseURL: "https://consumer.example.test/media", SourceKey: "application-key-only"}
	wire := &tokenFixtureClient{
		fixtureClient: f.client, credential: "old-app-token", lostResponse: true,
		admissions: map[string]outbox.JobID{}, requests: map[string][2]string{},
	}
	ready := 0
	pipeline, err := resizer.New(resizer.Config{
		ProcessorIdentity: "https://processor.invalid/jobs", MediaType: "video", ProfileID: "catalog-video",
		Presets: []resizer.Preset{
			{Name: "small", Format: "mp4", Width: 32, Height: 32},
			{Name: "compressed", Format: "mp4", Width: 64, Height: 64},
		},
		Primary: "compressed", MaxArtifactBytes: 1000, Window: time.Hour,
	}, resizer.Dependencies{
		Client: wire, Files: f.files, Transaction: f.files, TransactionJobs: transactionJobs,
		ResolveDisk: func(context.Context, host.File) (*storage.Disk, error) { return disk, nil },
		ActorID:     func(int64) host.UserID { return f.actor },
		BeforeReady: func(ctx context.Context, _ host.File, result resizer.ReadyResult) error {
			ready++
			if !writer.Within(ctx).InTransaction() || !f.files.inTx || result.SourceKey != originalKey ||
				result.Primary != "compressed" || len(result.Variants) != 2 ||
				result.Variants["small"].RelativePath == result.Variants["compressed"].RelativePath {
				t.Fatal("the host did not receive all verified distinct versions inside the commit")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pipeline.EnableNotifications(cfg, writer, worker); err != nil {
		t.Fatal(err)
	}
	if err := resizer.RegisterProfiles(worker, f.pipeline, pipeline); err != nil {
		t.Fatal(err)
	}
	f.pipeline = pipeline
	if err := pipeline.Enqueue(ctx, f.files.file.ID); err == nil {
		t.Fatal("durable admission outside the writer transaction was accepted")
	}
	// The upload predates the processing window, but this is its first explicit enqueue.
	before := time.Now().UTC()
	f.files.file.CreatedAt = before.Add(-2 * time.Hour)
	if err := f.files.RunInTx(ctx, func(ctx context.Context) error { return pipeline.Enqueue(ctx, f.files.file.ID) }); err != nil {
		t.Fatal(err)
	}
	after := time.Now().UTC()
	var admission string
	var due time.Time
	for key, payload := range worker.enqueued {
		if strings.HasPrefix(key, "mediaresizer.admit.notified:") {
			admission = payload
			due = worker.dueAt[key]
		}
	}
	if admission == "" {
		t.Fatal("admission was not enqueued")
	}
	admit := worker.jobs["mediaresizer.admit.notified"]
	if _, deferred := outbox.DeferTime(admit.Handle(ctx, admission)); !deferred || wire.submitted != 1 {
		t.Fatal("new admission for an old file did not reach the processor")
	}
	event, err := host.UnmarshalAfterProcessPayload(admission)
	if err != nil || event.FinalizedAt == nil || event.FinalizedAt.Before(before) ||
		event.FinalizedAt.After(after) || !event.FinalizedAt.Equal(due) {
		t.Fatalf("admission payload and delivery must share the enqueue time: %v", err)
	}
	expiresAt := due.Add(time.Hour).UnixMilli()
	oldAttempt := path.Base(strings.SplitN(wire.callback, "?", 2)[0])
	firstCallback := wire.callback
	firstSource := wire.source
	if _, err := outbox.ParseJobID(oldAttempt); err != nil || wire.admissions[oldAttempt].IsZero() {
		t.Fatalf("remote admission was not keyed by the durable attempt: %v", err)
	}
	post := func(target string) int {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, target,
			strings.NewReader(`{"job_id":"unverified","status":"done"}`))
		req.SetPathValue("attempt", path.Base(req.URL.Path))
		w := httptest.NewRecorder()
		resizer.ServeNotificationWebhook([]*resizer.Pipeline{pipeline}, w, req)
		return w.Code
	}
	if result := post(strings.SplitN(firstCallback, "?", 2)[0]); result != http.StatusUnauthorized {
		t.Fatalf("callback without its URL proof accepted: %d", result)
	}
	if result := post(firstCallback); result != http.StatusNoContent {
		t.Fatalf("callback on an admitted operation did not wake it: %d", result)
	}
	remote, err := db.Table("gouploads_media_operations").WhereEq("attempt_id", oldAttempt).First[struct {
		RemoteID  string `db:"remote_id"`
		ExpiresAt int64  `db:"expires_at"`
	}](ctx)
	if err != nil || remote.RemoteID != "" || remote.ExpiresAt != expiresAt {
		t.Fatalf("unexpected attempt before replay: %+v, %v", remote, err)
	}
	watch := worker.jobs["mediaresizer.reconcile"]
	firstWatch := worker.enqueued["mediaresizer.reconcile:watch:"+oldAttempt]
	if _, deferred := outbox.DeferTime(watch.Handle(ctx, firstWatch)); !deferred ||
		wire.submitted != 2 || wire.callback != firstCallback || wire.source != firstSource {
		t.Fatal("watch did not replay the exact durable admission")
	}
	if err := admit.Handle(ctx, admission); err != nil {
		t.Fatal(err)
	}
	replay, err := db.Table("gouploads_media_operations").WhereEq("attempt_id", oldAttempt).First[struct {
		RemoteID  string `db:"remote_id"`
		ExpiresAt int64  `db:"expires_at"`
	}](ctx)
	if err != nil || replay.RemoteID != wire.admissions[oldAttempt].String() ||
		replay.ExpiresAt != expiresAt || wire.submitted != 2 {
		t.Fatalf("admission replay changed the attempt, remote identity or deadline: %+v, %v", replay, err)
	}
	get := func(target string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		req.SetPathValue("attempt", path.Base(req.URL.Path))
		req.Header.Set("Range", "bytes=1-3")
		w := httptest.NewRecorder()
		resizer.ServeNotificationSource([]*resizer.Pipeline{pipeline}, w, req)
		return w
	}
	if got := get(firstSource); got.Code != http.StatusPartialContent || got.Body.String() != "rig" {
		t.Fatalf("original range response = %d %q", got.Code, got.Body.String())
	}
	callback, err := url.Parse(firstCallback)
	if err != nil {
		t.Fatal(err)
	}
	source, err := url.Parse(firstSource)
	if err != nil {
		t.Fatal(err)
	}
	if callback.Query().Get("proof") == source.Query().Get("proof") {
		t.Fatal("callback and original must not share a proof")
	}
	wire.blockArtifact = "compressed"
	if _, deferred := outbox.DeferTime(watch.Handle(ctx, firstWatch)); !deferred || wire.downloads != 1 || ready != 0 {
		t.Fatal("fixture did not commit only the first variant before rotating the token")
	}
	wire.blockArtifact = ""
	wire.artifact = bytes.Clone(artifactBytes)
	wire.artifact[len(wire.artifact)-1] ^= 1
	wire.credential = "new-app-token"
	if err := pipeline.EnableNotifications(cfg, writer, worker); err != nil {
		t.Fatal(err)
	}
	if err := watch.Handle(ctx, firstWatch); err != nil {
		t.Fatal(err)
	}
	if got := get(firstSource); got.Code != http.StatusNotFound || post(firstCallback) != http.StatusNoContent {
		t.Fatalf("rotating the credential did not fence its old operation: %d", got.Code)
	}
	var rotation string
	for key, payload := range worker.enqueued {
		if strings.HasPrefix(key, "mediaresizer.reconcile:{") {
			rotation = payload
		}
	}
	if rotation == "" {
		t.Fatal("rotation was not durable")
	}
	if err := watch.Handle(ctx, rotation); err != nil {
		if _, deferred := outbox.DeferTime(err); !deferred {
			t.Fatal(err)
		}
	}
	nextAttempt := path.Base(strings.SplitN(wire.callback, "?", 2)[0])
	if nextAttempt == oldAttempt || wire.admissions[nextAttempt].IsZero() || len(wire.admissions) != 2 {
		t.Fatal("rotation did not submit a new job with the new attempt's key")
	}
	if err := watch.Handle(ctx, firstWatch); err != nil || wire.downloads != 1 {
		t.Fatalf("old watcher was allowed to publish: %v", err)
	}
	rotatedWatch := worker.enqueued["mediaresizer.reconcile:watch:"+nextAttempt]
	wire.status = "failed"
	if err := watch.Handle(ctx, rotatedWatch); err != nil {
		t.Fatal(err)
	}
	assertState := func(want string) {
		t.Helper()
		if observed, err := pipeline.NotificationState(ctx, f.files.file, originalKey); err != nil || observed != want {
			t.Fatalf("notification state = %q, %v, want %q", observed, err, want)
		}
	}
	assertState(resizer.JobFailed)
	transactionJobs.err = errors.New("fixture: queue write rejected")
	if err := pipeline.RetryNotification(ctx, f.files.file, originalKey); !errors.Is(err, transactionJobs.err) {
		t.Fatalf("queue error = %v", err)
	}
	assertState(resizer.JobFailed)
	transactionJobs.err = nil
	queued := len(worker.enqueued)
	for i := 0; i < 2; i++ {
		if err := pipeline.RetryNotification(ctx, f.files.file, originalKey); err != nil {
			t.Fatal(err)
		}
		assertState(resizer.JobPending)
	}
	if len(worker.enqueued) != queued+1 || wire.submitted != 3 {
		t.Fatal("retry must persist one new ticket before the worker submits it")
	}
	if err := watch.Handle(ctx, rotatedWatch); err != nil || wire.downloads != 1 {
		t.Fatalf("retry did not fence its predecessor: %v", err)
	}
	var retry string
	for key, payload := range worker.enqueued {
		if strings.HasPrefix(key, "mediaresizer.reconcile:{") && payload != rotation {
			retry = payload
		}
	}
	if retry == "" {
		t.Fatal("retry was not durable")
	}
	if err := watch.Handle(ctx, retry); err != nil {
		if _, deferred := outbox.DeferTime(err); !deferred {
			t.Fatal(err)
		}
	}
	retryAttempt := path.Base(strings.SplitN(wire.callback, "?", 2)[0])
	if retryAttempt == nextAttempt || len(wire.admissions) != 3 {
		t.Fatal("retry did not submit a fenced successor")
	}
	wire.status = "done"
	if err := watch.Handle(ctx, worker.enqueued["mediaresizer.reconcile:watch:"+retryAttempt]); err != nil {
		t.Fatal(err)
	}
	result, err := pipeline.ReadyVariants(ctx, f.files.file, originalKey)
	if err != nil || len(result.Variants) != 2 || ready != 1 || wire.downloads != 3 {
		t.Fatalf("unexpected publication: variants=%d ready=%d downloads=%d err=%v", len(result.Variants), ready, wire.downloads, err)
	}
	for _, variant := range result.Variants {
		if got, err := disk.Get(ctx, variant.RelativePath); err != nil || !bytes.Equal(got, wire.artifact) {
			t.Fatalf("invalid stored variant: %v", err)
		}
	}
}
