package mediaresizer_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/storage"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

type recoveryClient struct {
	*fixtureClient
	polls   int
	pollErr error
}

func (c *recoveryClient) Poll(ctx context.Context, media string, id outbox.JobID) (resizer.Job, error) {
	c.polls++
	if c.pollErr != nil {
		return resizer.Job{}, c.pollErr
	}
	return c.fixtureClient.Poll(ctx, media, id)
}

type replayArtifactTx struct {
	files            *memoryFiles
	concurrentWinner bool
	calls, replays   int
}

func (r *replayArtifactTx) RunInTx(ctx context.Context, fn func(context.Context) error) error {
	r.calls++
	if r.calls != 2 {
		return r.files.RunInTx(ctx, fn)
	}
	// Save an independent snapshot of the reservation so rollback discards
	// both the updated model and any mutation to its map.
	before := r.files.file
	var data host.FileData
	body, err := json.Marshal(before.GetData())
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, &data); err != nil {
		return err
	}
	before.SetData(&data)
	if err := r.files.RunInTx(ctx, fn); err != nil {
		return err
	}
	winner := r.files.file
	r.files.file = before
	if r.concurrentWinner {
		// Another invocation committed while this invocation retried.
		r.files.file = winner
	}
	r.replays++
	return r.files.RunInTx(ctx, fn)
}

func newRecoveryFixture(t *testing.T, ctx context.Context, disk *storage.Disk) (*fixture, *recoveryClient, *replayArtifactTx) {
	t.Helper()
	f := newFixture(t, ctx, disk)
	client := &recoveryClient{fixtureClient: f.client}
	tx := &replayArtifactTx{files: f.files}
	f.pipeline = recoveryProfile(t, disk, f, client, tx, "host")
	if err := f.pipeline.Register(f.worker); err != nil {
		t.Fatal(err)
	}
	return f, client, tx
}

func recoveryProfile(
	t *testing.T, disk *storage.Disk, f *fixture, client *recoveryClient, tx *replayArtifactTx, namespace string,
) *resizer.Pipeline {
	t.Helper()
	pipeline, err := resizer.New(resizer.Config{
		Namespace: namespace, ProcessorIdentity: "https://processor.invalid", MediaType: "video",
		Preset:           resizer.Preset{Name: "compressed", Format: "mp4", Width: 32, Height: 32, Quality: 80},
		MaxArtifactBytes: 1000, Window: time.Hour,
	}, resizer.Dependencies{
		Client: client, Files: f.files, Transaction: tx,
		ResolveDisk: func(context.Context, host.File) (*storage.Disk, error) { return disk, nil },
		ActorID:     func(int64) host.UserID { return f.actor },
		OnReady: func(_ context.Context, _ host.File) {
			if f.files.inTx {
				t.Error("notified before commit")
			}
			f.ready++
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return pipeline
}

func TestArtifactTransactionReplaysVerifiedBytes(t *testing.T) {
	for _, winner := range []bool{false, true} {
		t.Run(fmt.Sprint("concurrent_winner=", winner), func(t *testing.T) {
			checkArtifactTransactionReplay(t, winner)
		})
	}
}

func checkArtifactTransactionReplay(t *testing.T, winner bool) {
	t.Helper()
	ctx, disk, _ := privateDisk(t)
	f, _, tx := newRecoveryFixture(t, ctx, disk)
	tx.concurrentWinner = winner
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	if err := f.poll(ctx); err != nil {
		t.Fatal(err)
	}
	key, err := f.pipeline.ReadyDerivative(ctx, f.files.file, originalKey)
	if err != nil || key == "" || tx.replays != 1 {
		t.Fatalf("key=%q, replays=%d, err=%v", key, tx.replays, err)
	}
	stored, err := disk.Get(ctx, key)
	if err != nil || !bytes.Equal(stored, artifactBytes) {
		t.Fatalf("written derivative differs from verified bytes: %v; size=%d", err, len(stored))
	}
	for _, preset := range f.files.file.GetData().Presets {
		if preset.RelativePath == key &&
			(preset.Size != int64(len(stored)) || preset.ChecksumSHA256 != fmt.Sprintf("%x", sha256.Sum256(stored))) {
			t.Fatal("committed size or SHA differs from disk contents")
		}
	}
	original, err := disk.Get(ctx, originalKey)
	if err != nil || string(original) != "original" {
		t.Fatalf("original changed: %v", err)
	}
	want := 1
	if winner {
		want = 0 // A no-op retry must not report a stale first callback.
	}
	if f.ready != want || f.client.downloads != 1 {
		t.Fatalf("ready=%d (want %d), downloads=%d", f.ready, want, f.client.downloads)
	}
}

func TestCommittedDerivativeStopsPollReplayBeforeRemoteOrDeadline(t *testing.T) {
	ctx, disk, _ := privateDisk(t)
	f, client, _ := newRecoveryFixture(t, ctx, disk)
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	if err := f.poll(ctx); err != nil {
		t.Fatal(err)
	}
	payload := f.worker.payload
	client.pollErr = errors.New("processor unavailable")
	if err := f.poll(ctx); err != nil {
		t.Fatalf("committed replay called unavailable processor: %v", err)
	}
	client.pollErr = nil
	f.client.status = "failed"
	if err := f.poll(ctx); err != nil {
		t.Fatalf("committed replay relied on removed output: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &fields); err != nil {
		t.Fatal(err)
	}
	expired, err := json.Marshal(time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	fields["deadline"] = expired
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	f.worker.payload = string(body)
	if err := f.poll(ctx); err != nil {
		t.Fatalf("committed replay considered deadline: %v", err)
	}
	if client.polls != 1 || f.client.downloads != 1 || f.ready != 1 {
		t.Fatalf("duplicate external activity: polls=%d downloads=%d notifications=%d", client.polls, f.client.downloads, f.ready)
	}

	// A similarly named artifact with a different key is not this ticket's
	// committed output, and cannot make an expired ticket successful.
	data := f.files.file.GetData()
	for name, preset := range data.Presets {
		if name != "main" {
			preset.RelativePath += ".wrong"
			data.Presets[name] = preset
		}
	}
	f.files.file.SetData(data)
	if err := f.poll(ctx); err == nil {
		t.Fatal("mismatched derivative passed the committed replay check")
	}
}

func TestExpiredAdmissionDoesNotSubmitOrSchedulePoll(t *testing.T) {
	ctx, disk, _ := privateDisk(t)
	f := newFixture(t, ctx, disk)
	f.files.file.CreatedAt = time.Now().Add(-2 * time.Hour)
	if err := f.admit(ctx, f.actor); err == nil {
		t.Fatal("expired admission unexpectedly succeeded")
	}
	if f.client.submitted != 0 || f.worker.payload != "" {
		t.Fatalf("expired admission triggered side effects: submit=%d continuation=%t", f.client.submitted, f.worker.payload != "")
	}
}

func TestReviewAdmissionReplayAfterCommittedOutput(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprint("expired=", expired), func(t *testing.T) {
			ctx, disk, _ := privateDisk(t)
			f, _, _ := newRecoveryFixture(t, ctx, disk)
			if err := f.admit(ctx, f.actor); err != nil {
				t.Fatal(err)
			}
			if err := f.poll(ctx); err != nil {
				t.Fatal(err)
			}
			if key, err := f.pipeline.ReadyDerivative(ctx, f.files.file, originalKey); err != nil || key == "" {
				t.Fatalf("fixture has no committed derivative: key=%q err=%v", key, err)
			}
			at := f.files.file.CreatedAt
			if expired {
				at = at.Add(-48 * time.Hour)
			}
			f.worker.payload = ""
			err := f.admitAt(ctx, f.actor, at)
			if err != nil || f.client.submitted != 1 || f.worker.payload != "" {
				t.Fatalf("replay after committed output: err=%v submits=%d continuation=%t", err, f.client.submitted, f.worker.payload != "")
			}
		})
	}
}

func TestAdmissionDoesNotReuseAnotherProfilesDerivative(t *testing.T) {
	ctx, disk, _ := privateDisk(t)
	f, client, tx := newRecoveryFixture(t, ctx, disk)
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	if err := f.poll(ctx); err != nil {
		t.Fatal(err)
	}
	previousIdentity := f.client.identity
	if key := resizer.FindReadyDerivative(f.files.file, originalKey, "video", "mp4"); key == "" {
		t.Fatal("fixture has no same-format committed derivative")
	}

	other := recoveryProfile(t, disk, f, client, tx, "other")
	f.worker = &existingWorker{jobs: make(map[string]outbox.Job)}
	if err := resizer.RegisterProfiles(f.worker, f.pipeline, other); err != nil {
		t.Fatal(err)
	}
	f.pipeline = other
	if err := f.admitAt(ctx, f.actor, f.files.file.CreatedAt.Add(-48*time.Hour)); err == nil {
		t.Fatal("another profile's copy acknowledged an expired admission")
	}
	if f.client.submitted != 1 || f.worker.payload != "" {
		t.Fatal("expired admission triggered a submission or continuation")
	}
	if err := f.admit(ctx, f.actor); err != nil {
		t.Fatal(err)
	}
	if f.client.submitted != 2 || f.client.identity == previousIdentity || f.worker.payload == "" {
		t.Fatal("the other profile did not submit and schedule its own processing")
	}
}
