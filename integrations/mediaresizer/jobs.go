package mediaresizer

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
)

// ticket retains the published preview's JSON field names. No temporary URL,
// credential, or worker identity is written to Outbox.
type ticket struct {
	FileID         int64        `json:"fileId"`
	Job            outbox.JobID `json:"jobId"`
	IdempotencyKey string       `json:"idempotencyKey"`
	MediaType      string       `json:"mediaType"`
	Profile        string       `json:"profile"`
	SourceKey      string       `json:"sourceKey"`
	OutputFormat   string       `json:"outputFormat"`
	ReadyAt        time.Time    `json:"readyAt"`
	Deadline       time.Time    `json:"deadline"`
}

type admission struct {
	outbox.DefaultJob
	p      *Pipeline
	worker Worker
}

func (*admission) Name() string { return AdmissionJob }

func (a *admission) Handle(ctx context.Context, payload string) error {
	event, err := host.UnmarshalAfterProcessPayload(payload)
	if err != nil || event.FileID <= 0 || event.UserID.IsZero() || event.EventType != AdmissionJob {
		return errors.New("invalid media after-job")
	}
	if event.Meta["profileVersion"] != a.p.version {
		return errors.New("media processing profile is no longer configured")
	}
	file, err := a.p.deps.Files.GetByID(ctx, event.FileID)
	if err != nil || file.ID == 0 {
		return err
	}
	if file.ID != event.FileID || file.UserID == nil || *file.UserID <= 0 || a.p.deps.ActorID(*file.UserID) != event.UserID {
		return errors.New("media after-job is not bound to the committed file")
	}
	return a.submit(ctx, file)
}

func (a *admission) submit(ctx context.Context, file host.File) error {
	disk, key, err := a.p.original(ctx, file)
	if err != nil || disk == nil {
		return err
	}
	cfg := a.p.config
	created := file.CreatedAt.UTC()
	if created.IsZero() || !created.Before(created.Add(cfg.Window)) {
		return errors.New("invalid media poll schedule")
	}
	identity := a.p.identity(file.ID, key)
	source, err := signedSource(ctx, disk, key, created, min(cfg.Window, 15*time.Minute))
	if err != nil {
		return errors.New("sign private media source")
	}
	job, err := a.p.deps.Client.Submit(ctx, cfg.MediaType, identity, source, cfg.Preset)
	if err != nil {
		return err
	}
	if job.IsZero() {
		return errors.New("missing media job identity")
	}
	t := ticket{
		FileID: file.ID, Job: job, IdempotencyKey: identity, MediaType: cfg.MediaType, Profile: cfg.Preset.Name,
		SourceKey: key, OutputFormat: cfg.Preset.Format, ReadyAt: created, Deadline: created.Add(cfg.Window),
	}
	data, err := json.Marshal(t)
	if err != nil {
		return err
	}
	_, err = a.worker.PutVersionedUnique(ctx, PollJob+":"+identity, PollJob, outbox.DefaultSchemaVersion, string(data), created)
	return err
}

type poll struct {
	outbox.DefaultJob
	p *Pipeline
}

func (*poll) Name() string { return PollJob }

func (*poll) ExecutionTimeout() time.Duration { return 2 * time.Minute }

func (p *poll) Handle(ctx context.Context, payload string) error {
	var t ticket
	cfg := p.p.config
	if err := json.Unmarshal([]byte(payload), &t); err != nil || t.FileID <= 0 || t.Job.IsZero() ||
		t.Deadline.IsZero() || t.IdempotencyKey == "" || t.SourceKey == "" || t.Profile != cfg.Preset.Name ||
		t.MediaType != cfg.MediaType || t.OutputFormat != cfg.Preset.Format || t.IdempotencyKey != p.p.identity(t.FileID, t.SourceKey) {
		return errors.New("invalid media poll ticket")
	}
	now := time.Now()
	if !now.Before(t.Deadline) {
		return noArtifact()
	}
	job, err := p.p.deps.Client.Poll(ctx, t.MediaType, t.Job)
	if err != nil {
		return err
	}
	if job.ID != t.Job || job.IdempotencyKey != t.IdempotencyKey {
		return errors.New("media processing response identity mismatch")
	}
	switch job.Status {
	case "done":
		for _, artifact := range job.Artifacts {
			if artifact.Preset == t.Profile && artifact.URL != "" {
				return p.p.save(ctx, t, artifact)
			}
		}
		return noArtifact()
	case "failed", "cancelled":
		return noArtifact()
	case "queued", "processing", "running":
		next := now.Add(2 * time.Second)
		if t.Deadline.Before(next) {
			next = t.Deadline
		}
		return outbox.DeferAt(errors.New("media job is not ready"), next)
	default:
		return errors.New("unknown media processing status")
	}
}

func noArtifact() error {
	return outbox.Permanent(errors.New("media processing did not produce the configured output"))
}
