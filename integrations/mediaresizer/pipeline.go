// Package mediaresizer connects a host's GoUploads originals, private Laravel
// disks and existing Outbox worker to an optional media processing client.
package mediaresizer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/storage"
)

// Legacy job names stay unchanged so existing continuations can be replayed.
const (
	AdmissionJob          = "starter.media.admit"
	finalizedAdmissionJob = "starter.media.admit.finalized"
	PollJob               = "starter.media.poll"
)

// Preset is the subset of processor settings used by this pipeline.
type Preset struct {
	Name, Format, Fit      string
	Width, Height, Quality int
}

// Artifact deliberately contains no host disk key.
type Artifact struct {
	Preset string
	URL    string
	Size   int64
}

type Job struct {
	ID                     outbox.JobID
	IdempotencyKey, Status string
	Artifacts              []Artifact
}

type Stream struct {
	Body          io.ReadCloser
	ContentLength int64
}

// Client delegates to the processor's protocol implementation. Implementations
// must reject redirects and cross-origin artifact URLs. Neither the host
// authorization layer nor this module accepts URLs from upload metadata.
type Client interface {
	// CanonicalSpec returns stable bytes for the request with an empty
	// identity and source. A #120 migration must use the exact old encoding.
	CanonicalSpec(mediaType string, preset Preset) ([]byte, error)
	Submit(ctx context.Context, mediaType, identity, signedSource string, preset Preset) (outbox.JobID, error)
	Poll(ctx context.Context, mediaType string, id outbox.JobID) (Job, error)
	Download(ctx context.Context, mediaType string, artifact Artifact) (Stream, error)
}

type Files interface {
	GetByID(ctx context.Context, id int64) (host.File, error)
	GetByIDForUpdate(ctx context.Context, id int64) (host.File, error)
	Update(ctx context.Context, id int64, file host.File) error
}

// Worker represents registration and durable enqueue on the worker already
// owned by the host. The pipeline never starts one.
type Worker interface {
	RegisterJobs(jobs ...outbox.Job) error
	PutVersionedUnique(
		ctx context.Context, key, name string, version outbox.SchemaVersion, payload string, at time.Time,
	) (outbox.UniquePutResult, error)
}

var _ Worker = (*outbox.Service)(nil)

// Config describes one server-selected media profile.
type Config struct {
	// ProcessorIdentity is a stable, non-secret identifier for the endpoint.
	// For an existing #120 deployment use its exact configured endpoint.
	Namespace, ProcessorIdentity, MediaType string
	// Preset and Namespace retain the legacy single-output profile.
	Preset Preset
	// Presets enables token-only callback admission. Each name is unique.
	Presets []Preset
	// Primary names the main result. It defaults to the first configured preset.
	Primary string
	// ProfileID distinguishes host profiles with the same media settings.
	ProfileID        string
	MaxArtifactBytes int64
	Window           time.Duration
}

type Dependencies struct {
	Client      Client
	Files       Files
	Transaction host.TransactionRunner
	// TransactionJobs stages jobs on the same transaction as a host write.
	TransactionJobs outbox.Putter
	// ResolveDisk maps only authoritative finalized files to the correct
	// private Laravel disk. It must check the original's owner/key prefix,
	// allowlisted field, and disk visibility, and must not use the TUS spool.
	// Return the resolved application's disk, e.g. storage.From(ctx).Disk(name),
	// not a lazy storage.Use handle.
	ResolveDisk func(ctx context.Context, file host.File) (*storage.Disk, error)
	// ActorID maps the durable host owner to its upload actor identity.
	ActorID func(int64) host.UserID
	// BeforeReady runs on the same writer transaction, once all variants
	// are committed. Use it to switch a host record and enqueue cleanup.
	BeforeReady func(context.Context, host.File, ReadyResult) error
	// BeforeDiscard stages cleanup of released derivative reservations when
	// a token operation loses its source. It runs on the writer transaction.
	BeforeDiscard func(context.Context, host.File, []string) error
	// OnReady optionally notifies the host after the derivative commits.
	OnReady func(ctx context.Context, file host.File)
}

// ReadyResult contains the complete set of checked files for one original.
type ReadyResult struct {
	SourceKey string
	Primary   string
	Variants  map[string]host.FilePreset
}

type Pipeline struct {
	notifications *notificationRuntime
	config        Config
	deps          Dependencies
	version       string
	spec          []byte
}

// New does not touch remote services, storage, or queues. A host that does not
// need media processing can omit this module entirely.
func New(cfg Config, deps Dependencies) (*Pipeline, error) {
	if deps.Files == nil || deps.Transaction == nil || deps.ResolveDisk == nil || deps.ActorID == nil {
		return nil, errors.New("incomplete media resizer dependencies")
	}
	spec, version, err := cfg.profile(deps.Client)
	if err != nil {
		return nil, err
	}
	cfg.Presets = slices.Clone(cfg.Presets)
	return &Pipeline{config: cfg, deps: deps, spec: append([]byte(nil), spec...), version: version}, nil
}

// ProfileVersion computes the same strategy identity as New without starting
// the worker or requiring a file repository. Use it during host registration.
func (cfg Config) ProfileVersion(client Client) (string, error) {
	_, version, err := cfg.profile(client)
	return version, err
}

func (cfg Config) profile(client Client) ([]byte, string, error) {
	if len(cfg.Presets) != 0 {
		return cfg.tokenProfile(client)
	}
	if cfg.Namespace == "" || cfg.ProcessorIdentity == "" || cfg.Preset.Name == "" ||
		cfg.MaxArtifactBytes <= 0 || cfg.MaxArtifactBytes == math.MaxInt64 || cfg.Window <= 0 ||
		cfg.Preset.Width <= 0 || cfg.Preset.Height <= 0 ||
		!supportedPreset(cfg.MediaType, cfg.Preset.Format) || client == nil {
		return nil, "", errors.New("incomplete media resizer configuration")
	}
	spec, err := client.CanonicalSpec(cfg.MediaType, cfg.Preset)
	if err != nil {
		return nil, "", err
	}
	if len(spec) == 0 {
		return nil, "", errors.New("empty canonical media specification")
	}
	hash := sha256.New()
	_, _ = fmt.Fprintf(hash, "%s\x00%s\x00%d\x00%d\x00", cfg.Namespace, cfg.ProcessorIdentity, cfg.MaxArtifactBytes, cfg.Window)
	_, _ = hash.Write(spec)
	return spec, fmt.Sprintf("starter-%s-process-%x", cfg.MediaType, hash.Sum(nil)[:16]), nil
}

func (cfg Config) tokenProfile(client Client) ([]byte, string, error) {
	if cfg.ProcessorIdentity == "" || cfg.MaxArtifactBytes <= 0 ||
		cfg.MaxArtifactBytes == math.MaxInt64 || cfg.Window <= 0 {
		return nil, "", errors.New("incomplete token media profile")
	}
	profile, ok := client.(profileClient)
	if !ok {
		return nil, "", errors.New("processor client does not support token profiles")
	}
	seen := make(map[string]bool, len(cfg.Presets))
	for _, preset := range cfg.Presets {
		if preset.Name == "" || seen[preset.Name] || preset.Width <= 0 || preset.Height <= 0 ||
			!supportedPreset(cfg.MediaType, preset.Format) || !validFit(cfg.MediaType, preset.Fit) {
			return nil, "", errors.New("invalid or duplicate media preset")
		}
		seen[preset.Name] = true
	}
	primary := cfg.primary()
	if !seen[primary] {
		return nil, "", errors.New("main media preset is not configured")
	}
	spec, err := profile.CanonicalPresets(cfg.MediaType, cfg.Presets)
	if err != nil {
		return nil, "", err
	}
	if len(spec) == 0 {
		return nil, "", errors.New("empty canonical media specification")
	}
	hash := sha256.New()
	_, _ = fmt.Fprintf(hash, "token-profile-v1\x00%s\x00%s\x00%s\x00%d\x00%d\x00",
		cfg.ProfileID, primary, cfg.ProcessorIdentity, cfg.MaxArtifactBytes, cfg.Window)
	_, _ = hash.Write(spec)
	return spec, fmt.Sprintf("flint-%s-process-%x", cfg.MediaType, hash.Sum(nil)[:16]), nil
}

func validFit(mediaType, fit string) bool {
	if fit == "" {
		return true
	}
	return mediaType == "image" && slices.Contains([]string{"cover", "contain", "fill", "inside", "outside"}, fit)
}

func (cfg Config) primary() string {
	if len(cfg.Presets) == 0 {
		return cfg.Preset.Name
	}
	if cfg.Primary != "" {
		return cfg.Primary
	}
	return cfg.Presets[0].Name
}

func (cfg Config) outputs() []Preset {
	if len(cfg.Presets) == 0 {
		return []Preset{cfg.Preset}
	}
	return cfg.Presets
}

func supportedPreset(mediaType, format string) bool {
	return mediaType == "video" && format == "mp4" || mediaType == "image" && format == "png"
}

// ProfileVersion is the stable strategy identity for host wiring.
func (p *Pipeline) ProfileVersion() string { return p.version }

// AfterJob must only be used after host policy authorizes the selected
// upload field and explicitly enables this processing profile.
func (p *Pipeline) AfterJob(actor host.UserID) host.FileEventAfterJob {
	name := finalizedAdmissionJob
	if p.notifications != nil {
		name = notificationAdmission
	}
	return host.FileEventAfterJob{
		JobName: name, UserID: actor, Meta: map[string]any{"profileVersion": p.version},
	}
}

// Register adds the handlers for a single profile. To enable multiple
// profiles, register them together on the same worker with RegisterProfiles.
func (p *Pipeline) Register(worker Worker) error {
	return RegisterProfiles(worker, p)
}

// RegisterProfiles installs one job pair on the existing worker. The host
// chooses exactly one of these profiles when it attaches an AfterJob.
func RegisterProfiles(worker Worker, profiles ...*Pipeline) error {
	if worker == nil || len(profiles) == 0 {
		return errors.New("existing media Outbox worker and at least one profile are required")
	}
	byVersion := make(map[string]*Pipeline, len(profiles))
	strategies := make(map[string]bool, len(profiles))
	for _, profile := range profiles {
		if profile == nil || profile.version == "" || (profile.tokenProfile() && profile.notifications == nil) {
			return errors.New("invalid configured media profile")
		}
		if _, exists := byVersion[profile.version]; exists {
			return errors.New("duplicate configured media profile")
		}
		// Identity (and the durable poll key) deliberately excludes runtime
		// budgets and endpoint details. Don't allow two profiles that would
		// write the same continuation key for the same original.
		strategy := profile.identity(0, "")
		if strategies[strategy] {
			return errors.New("configured media profiles share the same processing identity")
		}
		strategies[strategy] = true
		byVersion[profile.version] = profile
	}
	jobs := []outbox.Job{
		&admission{profiles: byVersion, worker: worker},
		&admission{profiles: byVersion, worker: worker, useFinalizedAt: true},
		&poll{profiles: byVersion},
	}
	for _, p := range profiles {
		if p.notifications != nil {
			jobs = append(jobs, &admission{profiles: byVersion, worker: worker, useFinalizedAt: true, notified: true},
				&notificationReconcile{profiles: byVersion})
			break
		}
	}
	return worker.RegisterJobs(jobs...)
}

// original accepts only the current finalized original on a host-approved
// disk, never a URL or candidate key from the job payload.
func (p *Pipeline) original(ctx context.Context, file host.File) (*storage.Disk, string, error) {
	if file.ID <= 0 || file.DeletedAt.Valid || file.BlockCause != nil || !file.IsUploadCompleted() ||
		host.GetFileType(file.FileType) != p.config.MediaType {
		return nil, "", nil
	}
	main := file.GetData().Presets["main"]
	if main.Size <= 0 || main.RelativePath == "." || !fs.ValidPath(main.RelativePath) {
		return nil, "", nil
	}
	disk, err := p.deps.ResolveDisk(ctx, file)
	if err != nil || disk == nil {
		return nil, "", err
	}
	return disk, main.RelativePath, nil
}

func (p *Pipeline) tokenProfile() bool { return len(p.config.Presets) != 0 }

func (p *Pipeline) identity(id int64, key string) string {
	hash := sha256.New()
	if p.tokenProfile() {
		_, _ = fmt.Fprintf(hash, "token-profile-v1\x00%s\x00%s\x00%d\x00%s\x00", p.config.ProfileID, p.config.primary(), id, key)
	} else {
		_, _ = fmt.Fprintf(hash, "%s\x00%d\x00%s\x00", p.config.Namespace, id, key)
	}
	_, _ = hash.Write(p.spec)
	return fmt.Sprintf("flint-%x", hash.Sum(nil))
}
