package mediaresizer

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
	"go.laravel.com/schema"
)

const (
	stateColumn        = "state"
	remoteIDColumn     = "remote_id"
	stateQueued        = "queued"
	stateRunning       = "running"
	stateNotified      = "notified"
	stateCommitting    = "committing"
	stateReady         = "ready"
	processorDone      = "done"
	processorCancelled = "cancelled"
	expiryColumn       = "expires_at"

	operationTable        = "gouploads_media_operations"
	notificationAdmission = "mediaresizer.admit.notified"
	reconcileJob          = "mediaresizer.reconcile"
)

// NotificationConfig configures the host endpoints mounted for a single profile.
// BaseURL includes the route prefix. SourceKey is a host-owned signing key.
// WebhookSecret is only required for legacy single-preset profiles.
type NotificationConfig struct {
	// PreviousSourceKeys keeps already submitted URLs usable during Laravel APP_KEY rotation.
	PreviousSourceKeys                []string
	BaseURL, SourceKey, WebhookSecret string
	ReconcileEvery, IdleTimeout       time.Duration
}

type notifyingClient interface {
	SubmitWithWebhook(ctx context.Context, kind, identity, source, callback string, preset Preset) (outbox.JobID, error)
}

type notificationRuntime struct {
	NotificationConfig
	writer        *db.DB
	worker        Worker
	client        notifyingClient
	profileClient profileClient
	credentialID  string
}

// EnableNotifications selects durable callback admission for new uploads.
// Call it before Register. Previously queued jobs retain their original handlers.
func (p *Pipeline) EnableNotifications(cfg NotificationConfig, writer *db.DB, worker Worker) error {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || !trustedProcessor(u) || cfg.SourceKey == "" || writer == nil || worker == nil {
		return errors.New("incomplete media notification configuration")
	}
	runtime := &notificationRuntime{writer: writer, worker: worker}
	if p.tokenProfile() {
		if p.deps.TransactionJobs == nil {
			return errors.New("media token profile requires a transaction-bound job producer")
		}
		client, ok := p.deps.Client.(profileClient)
		if !ok || client.CredentialIdentity() == "" || len(client.CredentialIdentity()) > 64 {
			return errors.New("media token profile requires a credential identity")
		}
		runtime.profileClient, runtime.credentialID = client, client.CredentialIdentity()
	} else {
		client, ok := p.deps.Client.(notifyingClient)
		if !ok || cfg.WebhookSecret == "" {
			return errors.New("legacy media profile requires a webhook secret")
		}
		runtime.client = client
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = time.Hour
	}
	if cfg.ReconcileEvery <= 0 {
		cfg.ReconcileEvery = min(5*time.Minute, cfg.IdleTimeout/3, p.config.Window/3)
	}
	if cfg.ReconcileEvery <= 0 || cfg.ReconcileEvery >= min(cfg.IdleTimeout, p.config.Window) {
		return errors.New("reconciliation must run before the queue or idle window expires")
	}
	runtime.NotificationConfig = cfg
	p.notifications = runtime
	return nil
}

// NotificationMigration is registered with the host's normal Laravel migrations.
func NotificationMigration() db.Migration {
	return db.Migration{Name: "2026_12_11_150000_gouploads_media_operations", Run: func(ctx context.Context) error {
		return schema.Create(ctx, operationTable, func(t *schema.Blueprint) {
			t.Char("source_identity").Length(70).Primary()
			t.Char("attempt_id").Length(36).Unique()
			t.BigInteger("file_id").Index()
			t.String("profile_version")
			t.Char("signer_id").Length(64)
			t.Text("source_base")
			t.Text("source_key")
			t.String(remoteIDColumn)
			t.String(stateColumn)
			t.BigInteger(expiryColumn)
		})
	}}
}

// NotificationCredentialMigration is required after NotificationMigration for
// token profiles. It leaves all already-admitted legacy operations untouched.
func NotificationCredentialMigration() db.Migration {
	return db.Migration{Name: "2026_12_11_150010_gouploads_media_credentials", Run: func(ctx context.Context) error {
		return schema.Alter(ctx, operationTable, func(t *schema.Blueprint) {
			t.String("credential_id").Length(64).Default("")
		})
	}}
}

type mediaOperation struct {
	SourceIdentity string `db:"source_identity"`
	AttemptID      string `db:"attempt_id"`
	FileID         int64  `db:"file_id"`
	ProfileVersion string `db:"profile_version"`
	SignerID       string `db:"signer_id"`
	CredentialID   string `db:"-"`
	SourceBase     string `db:"source_base"`
	SourceKey      string `db:"source_key"`
	RemoteID       string `db:"remote_id"`
	State          string `db:"state"`
	ExpiresAt      int64  `db:"expires_at"`
}

type tokenMediaOperation struct {
	mediaOperation
	TokenIdentity string `db:"credential_id"`
}

func (p *Pipeline) readOperation(ctx context.Context, query *db.Query) (mediaOperation, error) {
	if !p.tokenProfile() {
		return query.First[mediaOperation](ctx)
	}
	row, err := query.First[tokenMediaOperation](ctx)
	row.CredentialID = row.TokenIdentity
	return row.mediaOperation, err
}

func (n *notificationRuntime) operations(ctx context.Context) *db.Query {
	return db.Table(operationTable).On(n.writer.Within(ctx).Writer())
}

func (n *notificationRuntime) attempt(ctx context.Context, attempt string) *db.Query {
	return n.operations(ctx).WhereEq("attempt_id", attempt)
}

func (o mediaOperation) remoteKey() string {
	if o.CredentialID != "" {
		return o.AttemptID
	}
	return o.SourceIdentity + "-" + o.AttemptID
}

// A duplicate retry request must produce the same Outbox key and payload.
// The previous attempt has a unique random UUID. Derive its single successor
// as a name-based, application-defined UUID (RFC 9562 version 8).
func (o mediaOperation) nextAttempt() string {
	sum := sha256.Sum256([]byte("media-retry\x00" + o.AttemptID))
	id := outbox.JobID(sum[:16])
	id[6] = id[6]&0x0f | 0x80
	id[8] = id[8]&0x3f | 0x80
	return id.String()
}

func (p *Pipeline) admitNotification(ctx context.Context, file host.File, finalized time.Time) error {
	n := p.notifications
	_, key, err := p.original(ctx, file)
	if err != nil || key == "" || p.readyDerivativeForKey(file, key) != "" {
		return err
	}
	identity := p.identity(file.ID, key)
	query := n.operations(ctx).WhereEq("source_identity", identity)
	o, err := p.readOperation(ctx, query)
	if db.IsNotFound(err) {
		values := db.Values{
			"source_identity": identity, "attempt_id": outbox.NewJobID().String(), "file_id": file.ID,
			"profile_version": p.version, "signer_id": signerID(n.SourceKey), "source_key": key,
			"source_base": n.BaseURL, remoteIDColumn: "", stateColumn: stateQueued,
			expiryColumn: finalized.Add(p.config.Window).UnixMilli(),
		}
		if p.tokenProfile() {
			values["credential_id"] = n.credentialID
		}
		_, err = n.operations(ctx).InsertOrIgnore(ctx, values)
		if err != nil {
			return err
		}
		o, err = p.readOperation(ctx, query)
	}
	if err != nil {
		return err
	}
	return p.submitOperation(ctx, o)
}

func (p *Pipeline) submitOperation(ctx context.Context, o mediaOperation) error {
	// A replayed admission can find a successor installed by another profile.
	if o.ProfileVersion != p.version || o.State == stateReady || o.State == JobFailed {
		return nil
	}
	n := p.notifications
	if p.tokenProfile() && o.CredentialID != n.credentialID {
		return p.rotateCredential(ctx, o)
	}
	if o.RemoteID != "" {
		return n.enqueue(ctx, o, "watch", time.Now().Add(n.ReconcileEvery))
	}
	if time.Now().UnixMilli() >= o.ExpiresAt {
		return n.expire(ctx, o)
	}
	if err := n.enqueue(ctx, o, "watch", time.Now().Add(n.ReconcileEvery)); err != nil {
		return err
	}
	proof, ok := n.proof(o)
	if !ok {
		return errors.New("media original signing key not available")
	}
	remote, err := p.submitRemote(ctx, o, proof)
	if err != nil {
		return outbox.DeferAt(err, time.Now().Add(n.ReconcileEvery))
	}
	if remote.IsZero() {
		return errors.New("processor omitted job identity")
	}
	_, err = n.attempt(ctx, o.AttemptID).WhereEq(remoteIDColumn, "").WhereIn(stateColumn, []string{stateQueued, stateRunning}).
		Update(ctx, db.Values{remoteIDColumn: remote.String()})
	if err != nil {
		return err
	}
	current, err := n.attempt(ctx, o.AttemptID).Select(remoteIDColumn).First[mediaOperation](ctx)
	if db.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.RemoteID != remote.String() {
		return errors.New("processor changed the admitted job identity")
	}
	return nil
}

func (p *Pipeline) submitRemote(ctx context.Context, o mediaOperation, sourceProof string) (outbox.JobID, error) {
	n := p.notifications
	source := o.SourceBase + "/source/" + o.AttemptID
	webhook := o.SourceBase + "/webhook/" + o.AttemptID
	if !p.tokenProfile() {
		return n.client.SubmitWithWebhook(ctx, p.config.MediaType, o.remoteKey(), source+"/"+sourceProof, webhook, p.config.Preset)
	}
	callbackProof, ok := n.proofFor(o, "media-callback")
	if !ok {
		return outbox.JobID{}, errors.New("media callback signing key not available")
	}
	return n.profileClient.SubmitPresets(ctx, p.config.MediaType, o.remoteKey(),
		source+"?proof="+sourceProof, webhook+"?proof="+callbackProof, p.config.Presets)
}

func (p *Pipeline) rotateCredential(ctx context.Context, o mediaOperation) error {
	n := p.notifications
	return p.deps.Transaction.RunInTx(ctx, func(ctx context.Context) error {
		if !n.writer.Within(ctx).InTransaction() {
			return errors.New("media rotation and enqueue must share a Laravel writer transaction")
		}
		successor := o.nextAttempt()
		values := p.attemptValues(successor)
		updated, err := n.attempt(ctx, o.AttemptID).WhereEq("credential_id", o.CredentialID).
			WhereIn(stateColumn, []string{stateQueued, stateRunning, stateNotified, stateCommitting}).
			Update(ctx, values)
		if err != nil || updated == 0 {
			return err
		}
		data, err := p.transitionTicket(o, successor)
		if err != nil {
			return err
		}
		_, err = p.deps.TransactionJobs.Put(ctx, reconcileJob, string(data), time.Now().UTC())
		return err
	})
}

func (p *Pipeline) transitionTicket(previous mediaOperation, successor string) ([]byte, error) {
	// Submission has a separate ticket from the watcher it schedules. Once
	// the remote ID is saved, this ticket can be acknowledged immediately.
	return json.Marshal(reconcilePayload{
		FileID: previous.FileID, Version: p.version,
		Attempt: successor, Previous: previous.AttemptID, Source: previous.SourceIdentity,
	})
}

func (p *Pipeline) attemptValues(attempt string) db.Values {
	n := p.notifications
	values := db.Values{
		"attempt_id": attempt, "profile_version": p.version, remoteIDColumn: "", stateColumn: stateQueued,
		"signer_id": signerID(n.SourceKey), "source_base": n.BaseURL, expiryColumn: time.Now().Add(p.config.Window).UnixMilli(),
	}
	if p.tokenProfile() {
		values["credential_id"] = n.credentialID
	}
	return values
}

func signerID(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func (n *notificationRuntime) proof(o mediaOperation) (string, bool) {
	return n.proofFor(o, "media-original")
}

func (n *notificationRuntime) proofFor(o mediaOperation, purpose string) (string, bool) {
	if signerID(n.SourceKey) == o.SignerID {
		return operationProof(n.SourceKey, purpose, o), true
	}
	for _, key := range n.PreviousSourceKeys {
		if key != "" && signerID(key) == o.SignerID {
			return operationProof(key, purpose, o), true
		}
	}
	return "", false
}

func operationProof(secret, purpose string, o mediaOperation) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(purpose + "\x00" + o.AttemptID + "\x00" + o.SourceIdentity))
	return hex.EncodeToString(mac.Sum(nil))
}

type reconcilePayload struct {
	FileID   int64  `json:"fileId"`
	Version  string `json:"version"`
	Attempt  string `json:"attempt"`
	Previous string `json:"previous,omitempty"`
	Source   string `json:"source,omitempty"`
}

func (n *notificationRuntime) enqueue(ctx context.Context, o mediaOperation, cause string, at time.Time) error {
	data, err := json.Marshal(reconcilePayload{FileID: o.FileID, Version: o.ProfileVersion, Attempt: o.AttemptID})
	if err != nil {
		return err
	}
	_, err = n.worker.PutVersionedUnique(ctx, reconcileJob+":"+cause+":"+o.AttemptID, reconcileJob,
		outbox.DefaultSchemaVersion, string(data), at)
	// The watch or webhook key binds an immutable attempt and payload. Outbox
	// also fingerprints its due time, so a later wake keeps the first schedule.
	if errors.Is(err, outbox.ErrIdempotencyConflict) {
		return nil
	}
	return err
}

func (n *notificationRuntime) expire(ctx context.Context, o mediaOperation) error {
	updated, err := n.attempt(ctx, o.AttemptID).WhereEq(stateColumn, o.State).
		WhereEq(expiryColumn, o.ExpiresAt).Update(ctx, db.Values{stateColumn: JobFailed})
	if err != nil || updated != 0 {
		return err
	}
	// A source read or another observer may have renewed a stale snapshot.
	active, err := n.attempt(ctx, o.AttemptID).
		WhereIn(stateColumn, []string{stateQueued, stateRunning, stateNotified, stateCommitting}).
		Exists(ctx)
	if err != nil || !active {
		return err
	}
	return outbox.DeferAt(errors.New("media operation changed during expiry"), time.Now().Add(n.ReconcileEvery))
}

type notificationReconcile struct {
	outbox.DefaultJob
	profiles map[string]*Pipeline
}

func (*notificationReconcile) Name() string                    { return reconcileJob }
func (*notificationReconcile) ExecutionTimeout() time.Duration { return 2 * time.Minute }

func (r *notificationReconcile) Handle(ctx context.Context, raw string) error {
	var payload reconcilePayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return err
	}
	p := r.profiles[payload.Version]
	if p == nil || p.notifications == nil {
		return errors.New("notification profile unavailable")
	}
	if payload.FileID <= 0 {
		return outbox.Permanent(errors.New("invalid notification file"))
	}
	if id, err := outbox.ParseJobID(payload.Attempt); err != nil || id.IsZero() {
		return outbox.Permanent(errors.New("invalid notification attempt"))
	}
	err := p.reconcile(ctx, payload)
	if err == nil || ctx.Err() != nil || outbox.IsPermanent(err) {
		return err
	}
	if _, deferred := outbox.DeferTime(err); deferred {
		return err
	}
	// Keep the persisted watcher through an unavailable database or storage
	// service. The operation deadline is evaluated when its row is readable.
	return outbox.DeferAt(err, time.Now().Add(p.notifications.ReconcileEvery))
}

func (p *Pipeline) reconcile(ctx context.Context, payload reconcilePayload) error {
	n := p.notifications
	if payload.Previous != "" {
		if err := p.retryOperation(ctx, payload); err != nil {
			return err
		}
	}
	o, err := p.readOperation(ctx, n.attempt(ctx, payload.Attempt))
	if db.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if o.FileID != payload.FileID || (payload.Previous == "" && o.ProfileVersion != p.version) ||
		(payload.Previous != "" && o.SourceIdentity != payload.Source) {
		return outbox.Permanent(errors.New("notification ticket mismatch"))
	}
	// Competing retry tickets can name the same successor. Only the profile
	// stored by the successful transition can act on that attempt.
	if o.ProfileVersion != p.version || o.State == stateReady || o.State == JobFailed {
		return nil
	}
	file, err := p.deps.Files.GetByID(ctx, o.FileID)
	if err != nil {
		return err
	}
	_, source, err := p.original(ctx, file)
	if err != nil {
		return err
	}
	if source == "" || source != o.SourceKey || o.SourceIdentity != p.identity(o.FileID, source) {
		return p.failDetached(ctx, o)
	}
	if p.readyDerivativeForKey(file, source) != "" {
		_, err = n.attempt(ctx, o.AttemptID).WhereEq(stateColumn, o.State).Update(ctx, db.Values{stateColumn: stateReady})
		return err
	}
	if p.tokenProfile() && o.CredentialID != n.credentialID {
		return p.rotateCredential(ctx, o)
	}
	if o.RemoteID == "" {
		if err := p.submitOperation(ctx, o); err != nil || payload.Previous != "" {
			return err
		}
		// This may be the watcher itself recovering a lost admission. Retain
		// its reservation even if enqueuing the same key only found this job.
		return outbox.DeferAt(errors.New("media admission recovered"), time.Now().Add(n.ReconcileEvery))
	}
	return p.reconcileRemote(ctx, o)
}

func (p *Pipeline) failDetached(ctx context.Context, o mediaOperation) error {
	n := p.notifications
	fail := func(ctx context.Context) (int64, error) {
		return n.attempt(ctx, o.AttemptID).WhereEq(stateColumn, o.State).Update(ctx, db.Values{stateColumn: JobFailed})
	}
	if !p.tokenProfile() || p.deps.BeforeDiscard == nil {
		_, err := fail(ctx)
		return err
	}
	return p.deps.Transaction.RunInTx(ctx, func(ctx context.Context) error {
		if !n.writer.Within(ctx).InTransaction() {
			return errors.New("media detachment and cleanup must share a Laravel writer transaction")
		}
		if updated, err := fail(ctx); err != nil || updated == 0 {
			return err
		}
		return p.resetArtifacts(ctx, o, true)
	})
}

func (p *Pipeline) retryOperation(ctx context.Context, payload reconcilePayload) error {
	n := p.notifications
	previous := n.attempt(ctx, payload.Previous)
	// The unique predecessor identifies a fixed profile until this transition
	// replaces both the attempt and the profile version in one update.
	updated, err := previous.WhereEq("file_id", payload.FileID).WhereEq("source_identity", payload.Source).
		WhereEq(stateColumn, JobFailed).Update(ctx, p.attemptValues(payload.Attempt))
	if err != nil || updated != 0 {
		return err
	}
	old, err := previous.First[mediaOperation](ctx)
	if db.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if old.FileID != payload.FileID || old.SourceIdentity != payload.Source {
		return outbox.Permanent(errors.New("notification retry ticket mismatch"))
	}
	if old.State == JobFailed {
		return errors.New("failed media operation was not restarted")
	}
	return nil
}

func (p *Pipeline) reconcileRemote(ctx context.Context, o mediaOperation) error {
	n := p.notifications
	if time.Now().UnixMilli() >= o.ExpiresAt {
		return n.expire(ctx, o)
	}
	id, err := outbox.ParseJobID(o.RemoteID)
	if err != nil {
		return err
	}
	job, err := p.pollNotification(ctx, id)
	if time.Now().UnixMilli() >= o.ExpiresAt {
		return n.expire(ctx, o)
	}
	if err != nil {
		return outbox.DeferAt(err, time.Now().Add(n.ReconcileEvery))
	}
	if job.ID != id || job.IdempotencyKey != o.remoteKey() {
		return outbox.DeferAt(errors.New("unexpected remote media job"), time.Now().Add(n.ReconcileEvery))
	}
	switch job.Status {
	case stateQueued:
		if time.Now().UnixMilli() >= o.ExpiresAt {
			return n.expire(ctx, o)
		}
	case stateRunning, "processing":
		now := time.Now()
		_, err = n.attempt(ctx, o.AttemptID).WhereIn(stateColumn, []string{stateQueued, stateRunning}).
			WhereGt(expiryColumn, now.UnixMilli()).
			Update(ctx, db.Values{stateColumn: stateRunning, expiryColumn: now.Add(n.IdleTimeout).UnixMilli()})
	case processorDone:
		return p.finishOperation(ctx, o, job)
	case JobFailed, processorCancelled:
		_, err = n.attempt(ctx, o.AttemptID).WhereIn(stateColumn, []string{stateQueued, stateRunning, stateNotified}).
			Update(ctx, db.Values{stateColumn: JobFailed})
		return err
	default:
		return outbox.DeferAt(errors.New("unknown processor status"), time.Now().Add(n.ReconcileEvery))
	}
	if err != nil {
		return err
	}
	return outbox.DeferAt(errors.New("waiting for media callback"), time.Now().Add(n.ReconcileEvery))
}

func (p *Pipeline) pollNotification(ctx context.Context, id outbox.JobID) (Job, error) {
	if p.tokenProfile() {
		return p.notifications.profileClient.PollPresets(ctx, p.config.MediaType, id)
	}
	return p.deps.Client.Poll(ctx, p.config.MediaType, id)
}

// RetryNotification schedules another attempt for an already-authorized, saved
// original. Each retry is fenced by the failed attempt and runs on the host worker.
func (p *Pipeline) RetryNotification(ctx context.Context, file host.File, original string) error {
	n := p.notifications
	if n == nil {
		return errors.New("media notification retries are disabled")
	}
	_, key, err := p.original(ctx, file)
	if err != nil {
		return err
	}
	if key == "" || key != original {
		return errors.New("invalid media retry target")
	}
	o, err := n.operations(ctx).WhereEq("source_identity", p.identity(file.ID, key)).First[mediaOperation](ctx)
	if err != nil {
		return err
	}
	if o.State != JobFailed {
		return nil
	}
	if p.tokenProfile() {
		return p.retryTokenNotification(ctx, o)
	}
	payload := reconcilePayload{
		FileID: o.FileID, Version: p.version,
		Attempt: o.nextAttempt(), Previous: o.AttemptID, Source: o.SourceIdentity,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	// A new key bypasses previously acknowledged retry tickets that left the
	// failed row in place. Outbox also fingerprints the scheduled time.
	deduplicationKey := reconcileJob + ":retry-v2:" + o.AttemptID + ":" + p.version
	_, err = n.worker.PutVersionedUnique(ctx, deduplicationKey, reconcileJob,
		outbox.DefaultSchemaVersion, string(data), time.Unix(0, 0).UTC())
	return err
}

func (p *Pipeline) retryTokenNotification(ctx context.Context, failed mediaOperation) error {
	n := p.notifications
	successor := failed.nextAttempt()
	data, err := p.transitionTicket(failed, successor)
	if err != nil {
		return err
	}
	return p.deps.Transaction.RunInTx(ctx, func(ctx context.Context) error {
		if !n.writer.Within(ctx).InTransaction() {
			return errors.New("media retry and enqueue must share a Laravel writer transaction")
		}
		updated, err := n.attempt(ctx, failed.AttemptID).WhereEq(stateColumn, JobFailed).Update(ctx, p.attemptValues(successor))
		if err != nil || updated == 0 {
			return err
		}
		_, err = p.deps.TransactionJobs.Put(ctx, reconcileJob, string(data), time.Now().UTC())
		return err
	})
}

func (p *Pipeline) finishOperation(ctx context.Context, o mediaOperation, job Job) error {
	n := p.notifications
	if o.State != stateCommitting {
		started, err := p.beginCommit(ctx, o)
		if err != nil {
			return err
		}
		if !started {
			return n.recoverCommitMiss(ctx, o.AttemptID)
		}
	} else if time.Now().UnixMilli() >= o.ExpiresAt {
		return n.expire(ctx, o)
	}
	outputs := p.config.outputs()
	results := make(map[string]Artifact, len(outputs))
	for _, result := range job.Artifacts {
		if _, duplicate := results[result.Preset]; duplicate {
			return errors.New("processor returned duplicate artifact")
		}
		results[result.Preset] = result
	}
	for _, preset := range outputs {
		if results[preset.Name].URL == "" {
			_, err := n.attempt(ctx, o.AttemptID).WhereEq(stateColumn, stateCommitting).Update(ctx, db.Values{stateColumn: JobFailed})
			return err
		}
	}
	for _, preset := range outputs {
		t := ticket{
			attempt: o.AttemptID, FileID: o.FileID, Job: job.ID, IdempotencyKey: o.SourceIdentity, MediaType: p.config.MediaType,
			Profile: preset.Name, SourceKey: o.SourceKey, OutputFormat: preset.Format,
		}
		if err := p.save(ctx, t, results[preset.Name]); err != nil {
			return outbox.DeferAt(err, time.Now().Add(n.ReconcileEvery))
		}
	}
	return p.waitForPublication(ctx, o)
}

// A lost commit transition is not proof of a terminal operation. The
// authoritative deadline may have elapsed since the worker read its snapshot,
// or another worker may have moved the same attempt into committing.
func (n *notificationRuntime) recoverCommitMiss(ctx context.Context, attempt string) error {
	current, err := n.attempt(ctx, attempt).
		WhereIn(stateColumn, []string{stateQueued, stateRunning, stateNotified, stateCommitting}).
		Select("attempt_id", stateColumn, expiryColumn).First[mediaOperation](ctx)
	if db.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if time.Now().UnixMilli() >= current.ExpiresAt {
		return n.expire(ctx, current)
	}
	return outbox.DeferAt(errors.New("media operation changed before commit"), time.Now().Add(n.ReconcileEvery))
}

func (p *Pipeline) beginCommit(ctx context.Context, o mediaOperation) (bool, error) {
	n := p.notifications
	start := func(ctx context.Context) (bool, error) {
		now := time.Now()
		rows, err := n.attempt(ctx, o.AttemptID).WhereIn(stateColumn, []string{stateQueued, stateRunning, stateNotified}).
			WhereGt(expiryColumn, now.UnixMilli()).
			Update(ctx, db.Values{stateColumn: stateCommitting, expiryColumn: now.Add(n.IdleTimeout).UnixMilli()})
		return rows != 0, err
	}
	if !p.tokenProfile() {
		return start(ctx)
	}
	var started bool
	err := p.deps.Transaction.RunInTx(ctx, func(ctx context.Context) error {
		if !n.writer.Within(ctx).InTransaction() {
			return errors.New("media operation and file must share a Laravel writer transaction")
		}
		var err error
		started, err = start(ctx)
		if err != nil || !started {
			return err
		}
		return p.resetArtifacts(ctx, o, false)
	})
	return started, err
}

func (p *Pipeline) waitForPublication(ctx context.Context, o mediaOperation) error {
	n := p.notifications
	// A file can disappear or change while its derivative downloads. save
	// skips that write. Keep the watcher until a terminal state is durable.
	pending, err := n.attempt(ctx, o.AttemptID).WhereEq(stateColumn, stateCommitting).Exists(ctx)
	if err != nil || !pending {
		return err
	}
	if p.tokenProfile() && p.deps.BeforeDiscard != nil {
		file, err := p.deps.Files.GetByID(ctx, o.FileID)
		if err != nil {
			return err
		}
		_, source, err := p.original(ctx, file)
		if err != nil {
			return err
		}
		if source != o.SourceKey {
			o.State = stateCommitting
			return p.failDetached(ctx, o)
		}
	}
	return outbox.DeferAt(errors.New("media artifact still pending"), time.Now().Add(n.ReconcileEvery))
}

// Keep the attempt lock through the host file transaction. An expired worker
// may finish downloading, but cannot reserve or publish after another retry.
func (p *Pipeline) lockCommit(ctx context.Context, t ticket) (bool, error) {
	if t.attempt == "" {
		return true, nil
	}
	if !p.notifications.writer.Within(ctx).InTransaction() {
		return false, errors.New("media operation and file must share a Laravel writer transaction")
	}
	o, err := p.readOperation(ctx, p.notifications.attempt(ctx, t.attempt).LockForUpdate())
	if db.IsNotFound(err) {
		return false, nil
	}
	return o.State == stateCommitting && o.ExpiresAt > time.Now().UnixMilli() &&
		(!p.tokenProfile() || o.CredentialID == p.notifications.credentialID), err
}

func (p *Pipeline) completeCommit(ctx context.Context, t ticket) error {
	if t.attempt == "" {
		return nil
	}
	_, err := p.notifications.attempt(ctx, t.attempt).WhereEq(stateColumn, stateCommitting).
		Update(ctx, db.Values{stateColumn: stateReady})
	return err
}
