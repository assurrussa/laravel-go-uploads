package mediaresizer_test

import (
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"

	resizer "github.com/assurrussa/laravel-go-uploads/integrations/mediaresizer"
)

func TestLocalFirstAdmissionAfterSlowUpload(t *testing.T) {
	ctx, disk, server := privateDisk(t)
	f := newFixture(t, ctx, disk)
	finalizedAt := time.Now().UTC().Truncate(time.Second)
	f.files.file.CreatedAt = finalizedAt.Add(-16 * time.Minute)
	f.files.file.UpdatedAt = finalizedAt
	if err := f.admitAt(ctx, f.actor, finalizedAt); err != nil {
		t.Fatal(err)
	}
	firstURL, firstIdentity, firstTicket := f.client.source, f.client.identity, f.worker.payload
	f.checkSource(t, server)
	// Editing metadata and rebuilding the handler after admission must not
	// change the source, remote identity, or durable continuation bytes.
	f.files.file.UpdatedAt = finalizedAt.Add(5 * time.Second)
	if err := f.pipeline.Register(f.worker); err != nil {
		t.Fatal(err)
	}
	if err := f.admitAt(ctx, f.actor, finalizedAt); err != nil {
		t.Fatal(err)
	}
	if f.client.source != firstURL || f.client.identity != firstIdentity || f.worker.payload != firstTicket {
		t.Fatal("replay changed admission inputs after another metadata update")
	}
}

func TestLegacyAdmissionIgnoresNewTimestamp(t *testing.T) {
	ctx, disk, server := privateDisk(t)
	f := newFixture(t, ctx, disk)
	job := f.pipeline.AfterJob(f.actor)
	legacy := host.NewAfterProcessPayload(f.actor, "admin", f.files.file.ID, resizer.AdmissionJob, job.Meta)
	run := func(envelope host.AfterProcessPayload) error {
		payload, err := host.MarshalAfterProcessPayload(envelope)
		if err != nil {
			return err
		}
		return f.worker.jobs[envelope.EventType].Handle(ctx, payload)
	}
	if err := run(legacy); err != nil {
		t.Fatal(err)
	}
	previousLink, previousTicket := f.client.source, f.worker.payload
	at := f.files.file.CreatedAt.Add(5 * time.Minute)
	legacy.FinalizedAt = &at
	if err := run(legacy); err != nil {
		t.Fatal(err)
	}
	if previousLink != f.client.source || previousTicket != f.worker.payload {
		t.Fatal("legacy data changed on a version-aware worker")
	}
	f.checkSource(t, server)
	legacy.EventType = job.JobName
	legacy.FinalizedAt = nil
	if err := run(legacy); err == nil || f.client.submitted != 2 {
		t.Fatalf("new handler must reject absent time before remote submit: %v", err)
	}
}
