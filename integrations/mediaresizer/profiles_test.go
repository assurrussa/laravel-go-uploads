package mediaresizer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/storage"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

type mixedClient struct {
	fixtureClient
	binary []byte
}

func (c *mixedClient) CanonicalSpec(kind string, preset resizer.Preset) ([]byte, error) {
	return json.Marshal(map[string]any{"Kind": kind, "Preset": preset})
}

func (c *mixedClient) Poll(context.Context, string, outbox.JobID) (resizer.Job, error) {
	return resizer.Job{ID: c.id, IdempotencyKey: c.identity, Status: "done", Artifacts: []resizer.Artifact{
		{Preset: "compressed", URL: "https://processor.invalid/artifact", Size: int64(len(c.binary))},
	}}, nil
}

func (c *mixedClient) Download(context.Context, string, resizer.Artifact) (resizer.Stream, error) {
	c.downloads++
	return resizer.Stream{Body: io.NopCloser(bytes.NewReader(c.binary)), ContentLength: int64(len(c.binary))}, nil
}

func TestProfilesShareWorkerAndReplayExistingTickets(t *testing.T) {
	ctx, disk, _ := privateDisk(t)
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	actor, owner := host.NewUserID(), int64(42)
	makeProfile := func(
		id int64, kind, format string, fileType host.FileType, binary []byte,
	) (*resizer.Pipeline, *memoryFiles, *mixedClient, string) {
		key := "media/" + kind + "/original." + format
		files := &memoryFiles{file: host.File{
			ID: id, UserID: &owner, FileType: fileType, CreatedAt: time.Now().UTC(),
			Data: &host.FileData{Presets: map[host.PresetName]host.FilePreset{
				"main": {PresetName: "main", RelativePath: key, Size: int64(len("original"))},
			}},
		}}
		client := &mixedClient{fixtureClient: fixtureClient{id: outbox.NewJobID()}, binary: binary}
		profile, err := resizer.New(resizer.Config{
			Namespace: "mixed", ProcessorIdentity: "test", MediaType: kind,
			Preset: resizer.Preset{Name: "compressed", Format: format, Width: 32, Height: 32, Quality: 80},
			Window: time.Hour, MaxArtifactBytes: 1 << 20,
		}, resizer.Dependencies{
			Client: client, Files: files, Transaction: files,
			ResolveDisk: func(context.Context, host.File) (*storage.Disk, error) { return disk, nil },
			ActorID:     func(int64) host.UserID { return actor },
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := disk.Put(ctx, key, []byte("original")); err != nil {
			t.Fatal(err)
		}
		return profile, files, client, key
	}
	photo, photoFiles, photoClient, photoKey := makeProfile(1, "image", "png", host.FileTypeImage, encoded.Bytes())
	video, videoFiles, videoClient, videoKey := makeProfile(2, "video", "mp4", host.FileTypeVideo, artifactBytes)
	newWorker := func() *existingWorker { return &existingWorker{jobs: map[string]outbox.Job{}} }
	worker := newWorker()
	if err := resizer.RegisterProfiles(worker, photo, photo); err == nil || len(worker.jobs) != 0 {
		t.Fatal("duplicate profiles must fail before worker registration")
	}
	if err := resizer.RegisterProfiles(worker, photo, video); err != nil || len(worker.jobs) != 3 {
		t.Fatalf("expected one pair: %v", err)
	}
	const unprocessedKey = "media/original-only.png"
	if err := disk.Put(ctx, unprocessedKey, encoded.Bytes()); err != nil {
		t.Fatal(err)
	}
	tickets := make([]string, 0, 2)
	for i, profile := range []*resizer.Pipeline{photo, video} {
		event := profile.AfterJob(actor)
		event.JobName = resizer.AdmissionJob // exercise already persisted legacy jobs
		envelope := host.NewAfterProcessPayload(actor, "admin", int64(i+1), event.JobName, event.Meta)
		payload, err := host.MarshalAfterProcessPayload(envelope)
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.jobs[event.JobName].Handle(ctx, payload); err != nil {
			t.Fatal(err)
		}
		tickets = append(tickets, worker.payload)
	}
	// Rebuild the handler registry as a fresh worker would. Use the former
	// ticket shape without an added profileVersion field.
	worker = newWorker()
	if err := resizer.RegisterProfiles(worker, video, photo); err != nil {
		t.Fatal(err)
	}
	for _, queued := range []string{tickets[1], tickets[0], tickets[0]} {
		if err := worker.jobs[resizer.PollJob].Handle(ctx, queued); err != nil {
			t.Fatal(err)
		}
	}
	if body, err := disk.Get(ctx, unprocessedKey); err != nil || !bytes.Equal(body, encoded.Bytes()) {
		t.Fatalf("original-only upload changed: %v", err)
	}
	for _, check := range []profileResult{
		{photo, photoFiles, photoClient, photoKey}, {video, videoFiles, videoClient, videoKey},
	} {
		checkProfileResult(t, ctx, disk, check)
	}
}

type profileResult struct {
	profile *resizer.Pipeline
	files   *memoryFiles
	client  *mixedClient
	key     string
}

func checkProfileResult(t *testing.T, ctx context.Context, disk *storage.Disk, check profileResult) {
	t.Helper()
	key, err := check.profile.ReadyDerivative(ctx, check.files.file, check.key)
	if err != nil || key == "" {
		t.Fatalf("missing derivative for %q: %v", check.key, err)
	}
	derivative, err := disk.Get(ctx, key)
	if err != nil || !bytes.Equal(derivative, check.client.binary) || check.client.downloads != 1 {
		t.Fatalf("wrong routed result for %q: %v", check.key, err)
	}
	original, err := disk.Get(ctx, check.key)
	if err != nil || string(original) != "original" {
		t.Fatalf("original changed: %v", err)
	}
}
