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
	// attempt fences a callback-based derivative commit. Legacy tickets leave it empty.
	attempt        string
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
	profiles       map[string]*Pipeline
	worker         Worker
	useFinalizedAt bool
	notified       bool
}

// Enqueue schedules a host-authorized committed file within the current
// Laravel writer transaction. Remote admission is always done by the worker.
func (p *Pipeline) Enqueue(ctx context.Context, fileID int64) error {
	n := p.notifications
	if n == nil || p.deps.TransactionJobs == nil || !n.writer.Within(ctx).InTransaction() {
		return errors.New("media enqueue requires a transaction on the Laravel writer")
	}
	file, err := p.deps.Files.GetByID(ctx, fileID)
	if err != nil {
		return err
	}
	if file.ID != fileID || file.UserID == nil || *file.UserID <= 0 || file.CreatedAt.IsZero() {
		return errors.New("invalid committed media file")
	}
	actor := p.deps.ActorID(*file.UserID)
	if actor.IsZero() {
		return errors.New("invalid committed media owner")
	}
	event := host.NewAfterProcessPayload(actor, host.UserTypeAdmin, fileID, notificationAdmission,
		map[string]any{"profileVersion": p.version})
	// Explicit enqueue starts a new processing window for an already committed file.
	queuedAt := time.Now().UTC()
	event.FinalizedAt = &queuedAt
	payload, err := host.MarshalAfterProcessPayload(event)
	if err != nil {
		return err
	}
	_, err = p.deps.TransactionJobs.Put(ctx, notificationAdmission, payload, queuedAt)
	return err
}

func (a *admission) Name() string {
	if a.notified {
		return notificationAdmission
	}
	if a.useFinalizedAt {
		return finalizedAdmissionJob
	}
	return AdmissionJob
}

func (a *admission) Handle(ctx context.Context, payload string) error {
	event, err := host.UnmarshalAfterProcessPayload(payload)
	if err != nil || event.FileID <= 0 || event.UserID.IsZero() || event.EventType != a.Name() {
		return errors.New("invalid media after-job")
	}
	version, _ := event.Meta["profileVersion"].(string)
	profile := a.profiles[version]
	if profile == nil {
		return errors.New("media processing profile is no longer configured")
	}
	file, err := profile.deps.Files.GetByID(ctx, event.FileID)
	if err != nil || file.ID == 0 {
		return err
	}
	if file.ID != event.FileID || file.UserID == nil || *file.UserID <= 0 || profile.deps.ActorID(*file.UserID) != event.UserID {
		return errors.New("media after-job is not bound to the committed file")
	}
	anchor := file.CreatedAt.UTC()
	if a.useFinalizedAt {
		if event.FinalizedAt == nil || event.FinalizedAt.IsZero() {
			return outbox.Permanent(errors.New("missing or invalid original finalization time"))
		}
		anchor = event.FinalizedAt.UTC()
	}
	if a.notified {
		if profile.notifications == nil {
			return errors.New("media notifications are no longer configured")
		}
		return profile.admitNotification(ctx, file, anchor)
	}
	return a.submit(ctx, profile, file, anchor)
}

func (a *admission) submit(ctx context.Context, profile *Pipeline, file host.File, anchor time.Time) error {
	disk, key, err := profile.original(ctx, file)
	if err != nil || disk == nil {
		return err
	}
	if profile.readyDerivativeForKey(file, key) != "" {
		return nil
	}
	cfg := profile.config
	created := anchor
	deadline := created.Add(cfg.Window)
	if created.IsZero() || !created.Before(deadline) {
		return errors.New("invalid media poll schedule")
	}
	if !time.Now().Before(deadline) {
		return noArtifact()
	}
	identity := profile.identity(file.ID, key)
	source, err := signedSource(ctx, disk, key, created, min(cfg.Window, 15*time.Minute))
	if err != nil {
		return errors.New("sign private media source")
	}
	job, err := profile.deps.Client.Submit(ctx, cfg.MediaType, identity, source, cfg.Preset)
	if err != nil {
		return err
	}
	if job.IsZero() {
		return errors.New("missing media job identity")
	}
	t := ticket{
		FileID: file.ID, Job: job, IdempotencyKey: identity, MediaType: cfg.MediaType, Profile: cfg.Preset.Name,
		SourceKey: key, OutputFormat: cfg.Preset.Format, ReadyAt: created, Deadline: deadline,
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
	profiles map[string]*Pipeline
}

func (*poll) Name() string { return PollJob }

func (*poll) ExecutionTimeout() time.Duration { return 2 * time.Minute }

func (p *poll) Handle(ctx context.Context, payload string) error {
	var t ticket
	if err := json.Unmarshal([]byte(payload), &t); err != nil || t.FileID <= 0 || t.Job.IsZero() ||
		t.Deadline.IsZero() || t.IdempotencyKey == "" || t.SourceKey == "" {
		return errors.New("invalid media poll ticket")
	}
	// Keep the old ticket bytes unchanged: a retry against an already queued
	// continuation must supply exactly the original payload to the Outbox.
	var profile *Pipeline
	for _, candidate := range p.profiles {
		cfg := candidate.config
		if t.Profile == cfg.Preset.Name && t.MediaType == cfg.MediaType && t.OutputFormat == cfg.Preset.Format &&
			t.IdempotencyKey == candidate.identity(t.FileID, t.SourceKey) {
			profile = candidate
			break
		}
	}
	if profile == nil {
		return errors.New("media poll ticket has no configured profile")
	}
	file, err := profile.deps.Files.GetByID(ctx, t.FileID)
	if err != nil {
		return err
	}
	if file.ID == t.FileID {
		key, err := profile.ReadyDerivative(ctx, file, t.SourceKey)
		if err != nil {
			return err
		}
		if key != "" {
			return nil
		}
	}
	now := time.Now()
	if !now.Before(t.Deadline) {
		return noArtifact()
	}
	job, err := profile.deps.Client.Poll(ctx, t.MediaType, t.Job)
	if err != nil {
		return err
	}
	if job.ID != t.Job || job.IdempotencyKey != t.IdempotencyKey {
		return errors.New("media processing response identity mismatch")
	}
	switch job.Status {
	case processorDone:
		for _, artifact := range job.Artifacts {
			if artifact.Preset == t.Profile && artifact.URL != "" {
				return profile.save(ctx, t, artifact)
			}
		}
		return noArtifact()
	case JobFailed, processorCancelled:
		return noArtifact()
	case stateQueued, "processing", stateRunning:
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
