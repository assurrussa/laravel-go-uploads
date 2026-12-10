package mediaresizer_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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
				ID     string               `json:"idempotency_key"`
				Source struct{ URL string } `json:"source"`
			}
			if json.NewDecoder(r.Body).Decode(&request) != nil || request.ID != identity || request.Source.URL == "" {
				t.Error("invalid admission payload")
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = fmt.Fprintf(w, `{"job_id":%q,"status":"queued"}`, id.String())
		case r.URL.Path == "/jobs/"+id.String():
			_, _ = fmt.Fprintf(w, `{"job_id":%q,"idempotency_key":%q,"status":"done","artifacts":[{"preset":"web","url":%q,"size":3}]}`,
				id.String(), identity, "http://"+r.Host+"/artifact")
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
