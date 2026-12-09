package probe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
	"go.laravel.com/storage"
)

const (
	checksumTask  = "demo.draft-photo.checksum.v1"
	checksumTable = "demo_photo_checksums"
)

type processingMode string

const (
	viaLaravel processingMode = "laravel"
	viaOutbox  processingMode = "outbox"
)

var checksumMigration = db.Migration{
	Name: "create_demo_photo_checksums",
	Run: func(ctx context.Context) error {
		return schema.Create(ctx, checksumTable, func(b *schema.Blueprint) {
			b.BigInteger("file_id")
			b.Primary("file_id")
			b.String("sha256").Length(64)
		})
	},
}

// The operation knows nothing about queue envelopes. It loads the finalized
// key from durable file metadata, not the job payload, then fingerprints the
// bytes on the application's private Laravel disk. The file ID is the
// idempotency key; concurrent retries store one deterministic checksum.
type checksumOperation struct{ files host.FileRepository }

func (p checksumOperation) Run(ctx context.Context, id int64) error {
	if id <= 0 {
		return errors.New("photo checksum requires a file ID")
	}
	file, err := p.files.GetByID(ctx, id)
	if err != nil {
		return err
	}
	if file.ID != id || file.ObjectType != draftObject || !file.IsUploadCompleted() {
		return errors.New("photo checksum requires a finalized draft photo")
	}
	key := file.GetData().Presets["main"].RelativePath
	if key == "" {
		return errors.New("finalized photo has no original key")
	}
	stream, err := storage.ReadStream(ctx, key)
	if err != nil {
		return err
	}
	sum := sha256.New()
	_, err = io.Copy(sum, stream)
	if err := errors.Join(err, stream.Close()); err != nil {
		return err
	}
	_, err = db.Table(checksumTable).Upsert(ctx, []db.Values{{
		"file_id": id, "sha256": hex.EncodeToString(sum.Sum(nil)),
	}}, []string{"file_id"}, []string{"sha256"})
	return err
}

// Native Laravel recreates a typed job from JSON and injects its app services.
type checksumLaravelJob struct {
	FileID int64 `json:"file_id"` //nolint:tagliatelle // Keep the native job distinct from GoUploads fileId.
}

func (checksumLaravelJob) JobName() string { return checksumTask }

func (j checksumLaravelJob) Handle(ctx context.Context) error {
	if j.FileID <= 0 {
		return errors.New("invalid Laravel checksum job file ID")
	}
	return laravel.ServicesOf[checksumOperation](ctx).Run(ctx, j.FileID)
}

// The GoUploads adapter decodes GoUploads' existing after-process payload.
type checksumOutboxJob struct{ outbox.DefaultJob }

func (checksumOutboxJob) Name() string { return checksumTask }

func (checksumOutboxJob) Handle(ctx context.Context, body string) error {
	payload, err := host.UnmarshalAfterProcessPayload(body)
	if err != nil {
		return err
	}
	if payload.EventType != checksumTask || payload.FileID <= 0 {
		return errors.New("invalid GoUploads checksum job payload")
	}
	return laravel.ServicesOf[checksumOperation](ctx).Run(ctx, payload.FileID)
}

type checksumImageStrategy struct{ imageStrategy }

func (checksumImageStrategy) GetAfterJobs(_ context.Context, actor host.UploadContext) ([]host.FileEventAfterJob, error) {
	return host.NewFileEventAfterJobs(checksumTask, actor.UserUUID), nil
}

// A host selects one adapter. Laravel dispatch belongs to the host's
// publication flow; the Outbox path is staged by GoUploads at finalization.
func configureChecksumExample(opts *laravel.Options, u *uploads, mode processingMode) error {
	opts.Migrations = append(opts.Migrations, checksumMigration)
	opts.Services = func(*config.Env, *laravel.App) any { return checksumOperation{files: u.files} }
	switch mode {
	case viaLaravel:
		opts.Env = opts.Env.With(map[string]string{"QUEUE_CONNECTION": "database"})
		opts.Jobs = append(opts.Jobs, checksumLaravelJob{})
	case viaOutbox:
		u.handler.RegisterStrategy("draft-photo", checksumImageStrategy{})
		if u.openWorker != nil {
			open := u.openWorker
			u.openWorker = func(ctx context.Context) (*outbox.Service, func(), error) {
				worker, closeWorker, err := open(ctx)
				if err != nil {
					return nil, nil, err
				}
				if err := worker.RegisterJobs(checksumOutboxJob{}); err != nil {
					closeWorker()
					return nil, nil, err
				}
				return worker, closeWorker, nil
			}
			return nil
		}
		return u.worker.RegisterJobs(checksumOutboxJob{})
	default:
		return errors.New("unknown checksum queue path")
	}
	return nil
}

func queuePhotoChecksum(ctx context.Context, fileID int64) error {
	_, err := queue.Dispatch(ctx, checksumLaravelJob{FileID: fileID})
	return err
}

func publishDraft(ctx context.Context, d *draft, key string) error {
	return model.Update(ctx, d, db.Values{"photo_key": key, "is_draft": false})
}
