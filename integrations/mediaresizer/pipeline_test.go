package mediaresizer_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/storage"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

const originalKey = "media/video/main.mp4"

var artifactBytes = []byte{
	0, 0, 0, 24, 'f', 't', 'y', 'p', 'm', 'p', '4', '2', 0, 0, 0, 0, 'm', 'p', '4', '2', 'i', 's', 'o', 'm',
}

type memoryFiles struct {
	file        host.File
	inTx        bool
	transaction func(context.Context, func(context.Context) error) error
}

func (f *memoryFiles) GetByID(context.Context, int64) (host.File, error) {
	return f.file, nil
}

func (f *memoryFiles) GetByIDForUpdate(context.Context, int64) (host.File, error) {
	if !f.inTx {
		return host.File{}, errors.New("missing row lock transaction")
	}
	return f.file, nil
}

func (f *memoryFiles) Update(_ context.Context, _ int64, file host.File) error {
	if !f.inTx {
		return errors.New("missing update transaction")
	}
	f.file = file
	return nil
}

func (f *memoryFiles) RunInTx(ctx context.Context, run func(context.Context) error) error {
	f.inTx = true
	defer func() { f.inTx = false }()
	if f.transaction != nil {
		return f.transaction(ctx, run)
	}
	return run(ctx)
}

type existingWorker struct {
	jobs    map[string]outbox.Job
	payload string
}

func (w *existingWorker) RegisterJobs(jobs ...outbox.Job) error {
	for _, j := range jobs {
		w.jobs[j.Name()] = j
	}
	return nil
}

func (w *existingWorker) PutVersionedUnique(
	_ context.Context, key, name string, _ outbox.SchemaVersion, payload string, _ time.Time,
) (outbox.UniquePutResult, error) {
	if name != resizer.PollJob || !strings.HasPrefix(key, name+":flint-") {
		return outbox.UniquePutResult{}, errors.New("invalid durable continuation")
	}
	w.payload = payload
	return outbox.UniquePutResult{}, nil
}

type fixtureClient struct {
	id                   outbox.JobID
	identity, source     string
	submitted, downloads int
	onDownload, onPoll   func()
	status               string
}

func (c *fixtureClient) CanonicalSpec(string, resizer.Preset) ([]byte, error) {
	return []byte(`{"idempotency_key":"","type":"video","skip_resize":false,"notify_webhook_url":"","metadata":null,` +
		`"presets":[{"format":"mp4","height":32,"name":"compressed","target":"","fit":"","width":32,"quality":80,` +
		`"video_bitrate":0,"audio_bitrate":0}],"source":{"url":""}}`), nil
}

func (c *fixtureClient) Submit(
	_ context.Context, _, identity, source string, _ resizer.Preset,
) (outbox.JobID, error) {
	c.identity, c.source = identity, source
	c.submitted++
	return c.id, nil
}

func (c *fixtureClient) Poll(context.Context, string, outbox.JobID) (resizer.Job, error) {
	if c.onPoll != nil {
		c.onPoll()
	}
	return resizer.Job{
		ID: c.id, IdempotencyKey: c.identity, Status: c.status,
		Artifacts: []resizer.Artifact{
			{Preset: "compressed", URL: "https://processor.invalid/artifact", Size: int64(len(artifactBytes))},
		},
	}, nil
}

func (c *fixtureClient) Download(context.Context, string, resizer.Artifact) (resizer.Stream, error) {
	c.downloads++
	if c.onDownload != nil {
		c.onDownload()
	}
	return resizer.Stream{Body: io.NopCloser(bytes.NewReader(artifactBytes)), ContentLength: int64(len(artifactBytes))}, nil
}

func TestPipelineUsesOneExistingWorkerAndPrivateDisk(t *testing.T) {
	ctx, disk, server := privateDisk(t)
	f := newFixture(t, ctx, disk)
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	f.checkSource(t, server)
	if f.pipeline.ProfileVersion() != "starter-video-process-6bb06d02f258442c2f7d1c996e17228e" ||
		f.client.identity != "flint-67407e8c915a1c53e16580e442ff0c8c3c3570b1bad7b5f17bc8306a7d9d3c50" {
		t.Fatal("legacy admission or derivative identity changed")
	}
	if f.worker.payload == "" || strings.Contains(f.worker.payload, f.client.source) {
		t.Fatal("queued continuation must omit the signed source")
	}
	f.client.status = "processing"
	if _, ok := outbox.DeferTime(f.poll(ctx)); !ok || f.client.downloads != 0 {
		t.Fatal("unfinished job should defer without downloading")
	}
	f.client.status = "done"
	if err := f.poll(ctx); err != nil {
		t.Fatal(err)
	}
	key, err := f.pipeline.ReadyDerivative(ctx, f.files.file, originalKey)
	if err != nil || !strings.HasPrefix(key, "media/video/flint-resized-") {
		t.Fatalf("missing authorized derivative key: %q: %v", key, err)
	}
	data, err := disk.Get(ctx, key)
	if err != nil || !bytes.Equal(data, artifactBytes) {
		t.Fatalf("derivative bytes mismatch: %v", err)
	}
	data, err = disk.Get(ctx, originalKey)
	if err != nil || string(data) != "original" {
		t.Fatalf("original changed: %v", err)
	}
	if err := f.poll(ctx); err != nil || f.client.downloads != 1 || f.ready != 1 {
		t.Fatalf("retry downloaded again or re-notified: downloads=%d, ready=%d, err=%v", f.client.downloads, f.ready, err)
	}
}

func TestLocalAdmissionReplayKeepsSignedSource(t *testing.T) {
	ctx, disk, server := privateDisk(t)
	f := newFixture(t, ctx, disk)
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	firstURL, firstIdentity := f.client.source, f.client.identity
	signed, err := url.Parse(firstURL)
	if err != nil || signed.Query().Get("expires") != strconv.FormatInt(f.files.file.CreatedAt.Add(15*time.Minute).Unix(), 10) {
		t.Fatalf("source did not use the committed file time: %v", err)
	}
	// The framework's relative TTL would produce a different URL on the
	// next second even though this is the very same original and job.
	time.Sleep(1100 * time.Millisecond)
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	if firstURL != f.client.source || firstIdentity != f.client.identity {
		t.Fatal("admission retry changed the signed source or identity")
	}
	f.checkSource(t, server)
}

func TestPipelineRejectsWrongActorAndReplacement(t *testing.T) {
	ctx, disk, _ := privateDisk(t)
	f := newFixture(t, ctx, disk)
	if err := f.admit(ctx, host.NewUserID()); err == nil || f.client.submitted != 0 {
		t.Fatalf("forged actor reached admission: %v", err)
	}
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	f.client.onDownload = func() {
		f.files.file.GetData().Presets["main"] = host.FilePreset{
			PresetName: "main", RelativePath: "media/video/new.mp4", Size: 20,
		}
	}
	if err := f.poll(ctx); err != nil {
		t.Fatal(err)
	}
	key, err := f.pipeline.ReadyDerivative(ctx, f.files.file, originalKey)
	if err != nil || key != "" || len(f.files.file.GetData().Presets) != 1 || f.ready != 0 {
		t.Fatalf("the stale result must never become visible: %q: %v", key, err)
	}
}

type fixture struct {
	pipeline *resizer.Pipeline
	client   *fixtureClient
	worker   *existingWorker
	files    *memoryFiles
	actor    host.UserID
	ready    int
}

func newFixture(t *testing.T, ctx context.Context, disk *storage.Disk) *fixture {
	t.Helper()
	owner := int64(42)
	f := &fixture{
		actor: host.NewUserID(), client: &fixtureClient{id: outbox.NewJobID(), status: "done"},
		worker: &existingWorker{jobs: make(map[string]outbox.Job)},
		files: &memoryFiles{file: host.File{
			ID: 1, UserID: &owner, FileType: host.FileTypeVideo, CreatedAt: time.Now().UTC(),
			Data: &host.FileData{Presets: map[host.PresetName]host.FilePreset{
				"main": {PresetName: "main", RelativePath: originalKey, Size: 8},
			}},
		}},
	}
	f.pipeline = f.pipelineWithArtifactLimit(t, disk, 1000)
	if err := disk.Put(ctx, originalKey, []byte("original")); err != nil {
		t.Fatal(err)
	}
	if err := f.pipeline.Register(f.worker); err != nil || len(f.worker.jobs) != 3 {
		t.Fatalf("both handlers must use the supplied registry: %v", err)
	}
	return f
}

func (f *fixture) pipelineWithArtifactLimit(t *testing.T, disk *storage.Disk, limit int64) *resizer.Pipeline {
	t.Helper()
	owner := *f.files.file.UserID
	cfg := resizer.Config{
		Namespace: "host", ProcessorIdentity: "https://processor.invalid", MediaType: "video",
		Preset:           resizer.Preset{Name: "compressed", Format: "mp4", Width: 32, Height: 32, Quality: 80},
		MaxArtifactBytes: limit, Window: time.Hour,
	}
	version, err := cfg.ProfileVersion(f.client)
	if err != nil {
		t.Fatal(err)
	}
	pipeline, err := resizer.New(cfg, resizer.Dependencies{
		Client: f.client, Files: f.files, Transaction: f.files,
		ResolveDisk: func(_ context.Context, file host.File) (*storage.Disk, error) {
			if file.UserID == nil || *file.UserID != owner ||
				!strings.HasPrefix(file.GetData().Presets["main"].RelativePath, "media/video/") {
				return nil, nil //nolint:nilnil // by contract, nil disk skips a file not selected by the host.
			}
			return disk, nil
		},
		ActorID: func(id int64) host.UserID {
			if id == owner {
				return f.actor
			}
			return host.UserID{}
		},
		OnReady: func(_ context.Context, file host.File) {
			if f.files.inTx || file.ID != f.files.file.ID {
				t.Error("publication hook ran before commit")
			}
			f.ready++
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if pipeline.ProfileVersion() != version {
		t.Fatal("boot configuration and registered worker disagree on the strategy ID")
	}
	return pipeline
}

func (f *fixture) admit(ctx context.Context, actor host.UserID) error {
	return f.admitAt(ctx, actor, f.files.file.CreatedAt)
}

func (f *fixture) admitAt(ctx context.Context, actor host.UserID, at time.Time) error {
	job, payload, err := f.admission(actor, at)
	if err != nil {
		return err
	}
	return job.Handle(ctx, payload)
}

func (f *fixture) admission(actor host.UserID, at time.Time) (outbox.Job, string, error) {
	event := f.pipeline.AfterJob(actor)
	envelope := host.NewAfterProcessPayload(actor, "admin", f.files.file.ID, event.JobName, event.Meta)
	envelope.FinalizedAt = &at
	payload, err := host.MarshalAfterProcessPayload(envelope)
	return f.worker.jobs[event.JobName], payload, err
}

func (f *fixture) poll(ctx context.Context) error {
	return f.worker.jobs[resizer.PollJob].Handle(ctx, f.worker.payload)
}

func (f *fixture) checkSource(t *testing.T, server *httptest.Server) {
	t.Helper()
	u, err := url.Parse(f.client.source)
	if err != nil || u.Path != "/private-media/"+originalKey || u.Host != server.Listener.Addr().String() {
		t.Fatalf("wrong signed source: %v", err)
	}
	for _, signed := range []bool{true, false} {
		if !signed {
			u.RawQuery = ""
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, u.String(), nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("read source: %v; close: %v", err, closeErr)
		}
		if signed && (resp.StatusCode != http.StatusOK || string(data) != "original") {
			t.Fatalf("cannot read signed source: status=%d", resp.StatusCode)
		}
		if !signed && resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unauthorized source was exposed: status=%d", resp.StatusCode)
		}
	}
}

func privateDisk(t *testing.T) (context.Context, *storage.Disk, *httptest.Server) {
	t.Helper()
	root := t.TempDir()
	var app *laravel.App
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		app.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	hostPort := server.Listener.Addr().String()
	if host, _, err := net.SplitHostPort(hostPort); err != nil || !net.ParseIP(host).IsLoopback() {
		t.Fatal("test source server must bind loopback")
	}
	var err error
	app, err = laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_BASE_PATH": root, "APP_ENV": "testing", "APP_KEY": crypt.GenerateKey(crypt.AES256CBC),
			"APP_URL": "http://" + hostPort,
		}),
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.Filesystems.Disks["media"] = config.LocalDisk{Root: filepath.Join(root, "media"), Mount: "/private-media"}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	server.Start()
	ctx := app.Context(t.Context())
	return ctx, storage.From(ctx).Disk("media"), server
}
