package mediaresizer_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/assurrussa/outbox/outbox"

	"github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

func TestReusableModuleUsesRealGoUploadsWireClient(t *testing.T) {
	t.Parallel()
	const token = "test-only"
	const identity = "test-request"
	id := outbox.NewJobID()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/jobs":
			if got := r.Header.Get("X-API-Token"); got != token {
				t.Error("missing API token")
			}
			var request struct {
				ID     string `json:"idempotency_key"` //nolint:tagliatelle // The processor wire protocol uses snake_case.
				Source struct {
					URL string `json:"url"`
				} `json:"source"`
			}
			if json.NewDecoder(r.Body).Decode(&request) != nil || request.ID != identity || request.Source.URL == "" {
				t.Error("invalid admission payload")
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": id.String(), "status": "queued"})
		case r.URL.Path == "/jobs/"+id.String():
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id": id.String(), "idempotency_key": identity, "status": "done",
				"artifacts": []map[string]any{{"preset": "web", "url": "http://" + r.Host + "/artifact", "size": 3}},
			})
		case r.URL.Path == "/artifact":
			if r.Header.Get("Authorization") != "" || r.Header.Get("X-API-Token") != "" {
				t.Error("processor credentials were forwarded to the artifact download")
			}
			_, _ = io.WriteString(w, "mp4")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	wire, err := mediaresizer.NewGoUploadsClient(server.URL+"/jobs", token)
	if err != nil {
		t.Fatal(err)
	}
	preset := mediaresizer.Preset{Name: "web", Format: "mp4", Width: 32, Height: 24, Quality: 82}
	got, err := wire.Submit(t.Context(), "video", identity, server.URL+"/signed-test-file", preset)
	if err != nil || got != id {
		t.Fatalf("admission: %v, %v", got, err)
	}
	job, err := wire.Poll(t.Context(), "video", got)
	if err != nil || job.IdempotencyKey != identity || job.Status != "done" || len(job.Artifacts) != 1 {
		t.Fatalf("poll: %v, %v", job.Status, err)
	}
	stream, err := wire.Download(t.Context(), "video", job.Artifacts[0])
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	body, err := io.ReadAll(stream.Body)
	if err != nil || string(body) != "mp4" {
		t.Fatalf("download: %q, %v", body, err)
	}
}

func TestTokenMediaPresetClientUsesBearerAndNamedImagePresets(t *testing.T) {
	t.Parallel()
	token := outbox.NewJobID().String()
	id := outbox.NewJobID()
	attempt := outbox.NewJobID().String()
	var checked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-API-Token") != "" {
			t.Error("missing Bearer authorization")
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/jobs":
			var request struct {
				ID       string `json:"idempotency_key"`    //nolint:tagliatelle // The processor wire protocol uses snake_case.
				Callback string `json:"notify_webhook_url"` //nolint:tagliatelle // The processor wire protocol uses snake_case.
				Presets  []struct {
					Name   string `json:"name"`
					Format string `json:"format"`
					Fit    string `json:"fit"`
				} `json:"presets"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.ID != attempt ||
				request.Callback != "https://host.example.test/media/webhook/id?proof=fixture" ||
				len(request.Presets) != 2 || request.Presets[0].Name != "preview" ||
				request.Presets[1].Name != "display" || request.Presets[0].Fit != "inside" {
				t.Errorf("incorrect token media payload: %v", err)
			}
			checked.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": id.String(), "status": "queued"})
		case r.Method == http.MethodGet && r.URL.Path == "/jobs/"+id.String():
			checked.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id": id.String(), "idempotency_key": attempt, "status": "done",
				"artifacts": []map[string]any{{"preset": "display", "url": "http://" + r.Host + "/artifact", "size": 3}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	wire, err := mediaresizer.NewGoUploadsClient(server.URL+"/jobs", token)
	if err != nil {
		t.Fatal(err)
	}
	client, ok := wire.(interface {
		SubmitPresets(ctx context.Context, kind, identity, source, callback string, presets []mediaresizer.Preset) (outbox.JobID, error)
		PollPresets(ctx context.Context, kind string, id outbox.JobID) (mediaresizer.Job, error)
	})
	if !ok {
		t.Fatal("missing named preset API")
	}
	got, err := client.SubmitPresets(t.Context(), "image", attempt, "https://host.example.test/media/source/id?proof=fixture",
		"https://host.example.test/media/webhook/id?proof=fixture", []mediaresizer.Preset{
			{Name: "preview", Format: "png", Width: 32, Height: 24, Fit: "inside"},
			{Name: "display", Format: "png", Width: 160, Height: 120, Fit: "inside"},
		})
	if err != nil || got != id {
		t.Fatalf("admission: %s, %v", got, err)
	}
	job, err := client.PollPresets(t.Context(), "image", id)
	if err != nil || job.ID != id || job.IdempotencyKey != attempt || job.Status != "done" || checked.Load() != 2 {
		t.Fatalf("poll: %v, %v", job.Status, err)
	}
}
