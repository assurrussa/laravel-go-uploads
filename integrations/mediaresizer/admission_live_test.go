//go:build integration

package mediaresizer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/storage"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

// The endpoint must be an isolated Media Resizer with durable admission,
// fixture token authentication and access to this test's loopback source.
func TestLiveAdmissionResponseAndAckLoss(t *testing.T) {
	endpoint, token := os.Getenv("TEST_MEDIA_RESIZER_ENDPOINT"), os.Getenv("TEST_MEDIA_RESIZER_TOKEN")
	if endpoint == "" || token == "" {
		t.Skip("isolated Media Resizer endpoint and test token required")
	}
	checkAdmissionResponseAndAckLoss(t, endpoint, token)
}

// Exercise the fault injector and adapter in normal engineering environments.
// Only the live test establishes the processor's deduplication contract.
func TestAdmissionResponseAndAckLossWithFixture(t *testing.T) {
	const token = "fixture"
	id := outbox.NewJobID()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/jobs" || r.Header.Get("X-API-Token") != token {
			http.Error(w, "unexpected test request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprintf(w, `{"job_id":%q,"status":"queued"}`, id.String())
	}))
	defer server.Close()
	checkAdmissionResponseAndAckLoss(t, server.URL+"/jobs", token)
}

func checkAdmissionResponseAndAckLoss(t *testing.T, endpoint, token string) {
	t.Helper()
	upstream, err := url.Parse(endpoint)
	if err != nil || upstream.Scheme != "http" || (upstream.Hostname() != "127.0.0.1" && upstream.Hostname() != "::1") {
		t.Fatal("use an isolated loopback processor")
	}
	ctx, disk, _ := privateDisk(t)
	f := newFixture(t, ctx, disk)
	var mu sync.Mutex
	var admissions []outbox.JobID
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: upstream.Scheme, Host: upstream.Host})
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method != http.MethodPost || resp.StatusCode != http.StatusAccepted {
			return nil
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		var submitted struct {
			JobID outbox.JobID `json:"job_id"` //nolint:tagliatelle // The processor wire protocol uses snake_case.
		}
		if err != nil || json.Unmarshal(body, &submitted) != nil || submitted.JobID.IsZero() {
			return errors.New("invalid processor admission")
		}
		mu.Lock()
		admissions = append(admissions, submitted.JobID)
		first := len(admissions) == 1
		mu.Unlock()
		if first {
			// The processor committed and returned a job ID, but the client
			// receives no HTTP response at all.
			return io.ErrUnexpectedEOF
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		return nil
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == upstream.Path && r.Method == http.MethodPost {
			proxy.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}
	defer server.Close()
	client, err := resizer.NewGoUploadsClient(server.URL+upstream.Path, token)
	if err != nil {
		t.Fatal(err)
	}
	worker := &admissionTestWorker{existingWorker: existingWorker{jobs: make(map[string]outbox.Job)}}
	f.pipeline, err = resizer.New(resizer.Config{
		Namespace: "admission-acceptance-" + outbox.NewJobID().String(), ProcessorIdentity: endpoint, MediaType: "video",
		Preset:           resizer.Preset{Name: "compressed", Format: "mp4", Width: 32, Height: 32, Quality: 80},
		MaxArtifactBytes: 1 << 20, Window: time.Hour,
	}, resizer.Dependencies{
		Client: client, Files: f.files, Transaction: f.files,
		ResolveDisk: func(context.Context, host.File) (*storage.Disk, error) { return disk, nil },
		ActorID:     func(int64) host.UserID { return f.actor },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.pipeline.Register(worker); err != nil {
		t.Fatal(err)
	}
	f.worker = &worker.existingWorker
	if err := f.admit(ctx, f.actor); err == nil || worker.writes != 0 {
		t.Fatalf("expected lost response and no local continuation: writes=%d, err=%v", worker.writes, err)
	}
	// Cross a signing-clock tick, so replay would also catch an unstable
	// source URL against the real processor's request fingerprint.
	time.Sleep(1100 * time.Millisecond)
	if err := f.admit(ctx, f.actor); err != nil || worker.writes != 1 {
		t.Fatalf("retry must write one continuation: writes=%d, err=%v", worker.writes, err)
	}
	worker.jobs = make(map[string]outbox.Job)
	if err := f.pipeline.Register(worker); err != nil {
		t.Fatal(err)
	}
	if err := f.admit(ctx, f.actor); err != nil || worker.writes != 1 {
		t.Fatalf("replay after lost ACK must reuse the continuation: writes=%d, err=%v", worker.writes, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(admissions) != 3 || admissions[0] != admissions[1] || admissions[0] != admissions[2] {
		t.Fatalf("processor did not deduplicate three submissions: %v", admissions)
	}
}

type admissionTestWorker struct {
	existingWorker
	key    string
	writes int
}

func (w *admissionTestWorker) PutVersionedUnique(
	ctx context.Context, key, name string, version outbox.SchemaVersion, payload string, at time.Time,
) (outbox.UniquePutResult, error) {
	if w.writes > 0 {
		if w.key != key || w.payload != payload {
			return outbox.UniquePutResult{}, outbox.ErrIdempotencyConflict
		}
		return outbox.UniquePutResult{}, nil
	}
	result, err := w.existingWorker.PutVersionedUnique(ctx, key, name, version, payload, at)
	if err == nil {
		w.key, w.writes = key, 1
	}
	return result, err
}
