package mediaresizer

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
	"go.laravel.com/db"
)

const MaxWebhookBytes = 256 << 10

// ServeSource streams only the active attempt's original. Mount as GET/HEAD
// with path parameter "attempt". Legacy profiles also use "proof" in the path.
func (p *Pipeline) ServeSource(w http.ResponseWriter, r *http.Request) {
	ServeNotificationSource([]*Pipeline{p}, w, r)
}

// ServeNotificationSource selects a profile using the operation's stored version.
func ServeNotificationSource(profiles []*Pipeline, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	attempt := r.PathValue("attempt")
	if id, err := outbox.ParseJobID(attempt); err != nil || id.IsZero() {
		http.NotFound(w, r)
		return
	}
	p, o, err := notificationOperation(r.Context(), profiles, attempt)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if p == nil {
		http.NotFound(w, r)
		return
	}
	p.serveSource(w, r, o)
}

func notificationOperation(ctx context.Context, profiles []*Pipeline, attempt string) (*Pipeline, mediaOperation, error) {
	for _, p := range profiles {
		if p == nil || p.notifications == nil {
			continue
		}
		operation, err := p.notifications.attempt(ctx, attempt).First[mediaOperation](ctx)
		if db.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, mediaOperation{}, err
		}
		for _, candidate := range profiles {
			if candidate == nil || candidate.notifications == nil || candidate.version != operation.ProfileVersion ||
				candidate.notifications.writer != p.notifications.writer {
				continue
			}
			if candidate.tokenProfile() {
				operation, err = candidate.readOperation(ctx, candidate.notifications.attempt(ctx, attempt))
				if db.IsNotFound(err) {
					return nil, mediaOperation{}, nil
				}
			}
			return candidate, operation, err
		}
	}
	return nil, mediaOperation{}, nil
}

func (p *Pipeline) serveSource(w http.ResponseWriter, r *http.Request, o mediaOperation) {
	n := p.notifications
	signed := r.PathValue("proof")
	if p.tokenProfile() {
		signed = r.URL.Query().Get("proof")
	}
	signature, err := hex.DecodeString(signed)
	if err != nil || len(signature) != sha256.Size {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	proof, valid := n.proof(o)
	expected, _ := hex.DecodeString(proof)
	now := time.Now()
	if !valid || !hmac.Equal(expected, signature) || (p.tokenProfile() && o.CredentialID != n.credentialID) ||
		(o.State != stateQueued && o.State != stateRunning) ||
		now.UnixMilli() >= o.ExpiresAt {
		http.NotFound(w, r)
		return
	}
	file, err := p.deps.Files.GetByID(ctx, o.FileID)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	disk, key, err := p.original(ctx, file)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if disk == nil || key != o.SourceKey || p.identity(file.ID, key) != o.SourceIdentity {
		http.NotFound(w, r)
		return
	}
	// A host can mount this handler on a server with a global WriteTimeout.
	// Large authenticated transfers may need longer than ordinary responses.
	if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	content, err := disk.ReadStream(ctx, key)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer func() { _ = content.Close() }()
	// Record the first read even if the submit response has not reached the worker.
	// Check state again so a concurrent terminal transition cannot renew the grant.
	now = time.Now()
	updated, err := n.attempt(ctx, o.AttemptID).WhereIn(stateColumn, []string{stateQueued, stateRunning}).
		Where(expiryColumn, ">", now.UnixMilli()).
		Update(ctx, db.Values{stateColumn: stateRunning, expiryColumn: now.Add(n.IdleTimeout).UnixMilli()})
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if updated == 0 {
		// MySQL may report an unchanged row for simultaneous probe requests within one millisecond.
		allowed, err := n.attempt(ctx, o.AttemptID).WhereEq(stateColumn, stateRunning).
			Where(expiryColumn, ">", now.UnixMilli()).Exists(ctx)
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !allowed {
			http.NotFound(w, r)
			return
		}
	}
	w.Header().Set("Content-Type", file.MimeType)
	http.ServeContent(w, r, "original", time.Time{}, content)
}

// ServeWebhook durably wakes reconciliation. Artifact URLs and state from a
// token-profile callback are never accepted as authority.
func (p *Pipeline) ServeWebhook(w http.ResponseWriter, r *http.Request) {
	ServeNotificationWebhook([]*Pipeline{p}, w, r)
}

// ServeNotificationWebhook dispatches the callback to the persisted profile.
func ServeNotificationWebhook(profiles []*Pipeline, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if id, err := outbox.ParseJobID(r.PathValue("attempt")); err != nil || id.IsZero() {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p, o, err := notificationOperation(r.Context(), profiles, r.PathValue("attempt"))
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if p == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if p.tokenProfile() {
		p.wakeTokenOperation(w, r, o)
		return
	}
	p.serveSignedWebhook(w, r, o)
}

func (p *Pipeline) wakeTokenOperation(w http.ResponseWriter, r *http.Request, o mediaOperation) {
	n := p.notifications
	proof, ok := n.proofFor(o, "media-callback")
	provided, err := hex.DecodeString(r.URL.Query().Get("proof"))
	expected, _ := hex.DecodeString(proof)
	if err != nil || !ok || !hmac.Equal(provided, expected) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if o.CredentialID != n.credentialID || o.State == stateReady || o.State == JobFailed || time.Now().UnixMilli() >= o.ExpiresAt {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if _, err := io.Copy(io.Discard, http.MaxBytesReader(w, r.Body, MaxWebhookBytes)); err != nil {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	// The callback never changes state or binds a remote ID. The existing
	// watcher can recover an early callback and a lost POST response.
	if err := n.enqueue(r.Context(), o, "webhook", time.Now()); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (p *Pipeline) serveSignedWebhook(w http.ResponseWriter, r *http.Request, o mediaOperation) {
	n := p.notifications
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxWebhookBytes))
	if err != nil {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	sig, err := hex.DecodeString(r.Header.Get("X-Signature"))
	mac := hmac.New(sha256.New, []byte(n.WebhookSecret))
	_, _ = mac.Write(body)
	if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	//nolint:tagliatelle // Media Resizer signs snake_case webhook fields.
	var event struct {
		JobID          string `json:"job_id"`
		IdempotencyKey string `json:"idempotency_key"`
		Status         string `json:"status"`
	}
	if err := json.Unmarshal(body, &event); err != nil || event.JobID == "" || event.IdempotencyKey == "" ||
		(event.Status != processorDone && event.Status != JobFailed && event.Status != processorCancelled) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if id, err := outbox.ParseJobID(event.JobID); err != nil || id.IsZero() {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	attempt := o.AttemptID
	switch {
	case event.IdempotencyKey != o.remoteKey():
		w.WriteHeader(http.StatusConflict)
	case o.State == stateReady || o.State == JobFailed || time.Now().UnixMilli() >= o.ExpiresAt:
		w.WriteHeader(http.StatusNoContent)
	case o.RemoteID != "" && o.RemoteID != event.JobID:
		w.WriteHeader(http.StatusConflict)
	default:
		// Stop new source reads as soon as a terminal callback authenticates.
		// The durable watcher also recovers a crash before the wake is queued.
		// A fast job may finish before the submitter receives the remote ID.
		// Bind the authenticated callback to the already-persisted operation.
		now := time.Now()
		values := db.Values{remoteIDColumn: event.JobID, stateColumn: stateNotified, expiryColumn: now.Add(n.IdleTimeout).UnixMilli()}
		if _, err := n.attempt(r.Context(), attempt).WhereIn(remoteIDColumn, []string{"", event.JobID}).
			WhereIn(stateColumn, []string{stateQueued, stateRunning}).WhereGt(expiryColumn, now.UnixMilli()).
			Update(r.Context(), values); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if o.RemoteID == "" {
			matches, err := n.attempt(r.Context(), attempt).WhereEq(remoteIDColumn, event.JobID).Exists(r.Context())
			if err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if !matches {
				w.WriteHeader(http.StatusConflict)
				return
			}
		}
		if err := n.enqueue(r.Context(), o, "webhook", time.Now()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// NotificationState is read only after the caller authorizes access to the file.
func (p *Pipeline) NotificationState(ctx context.Context, file host.File, original string) (string, error) {
	if p.notifications == nil {
		return "", nil
	}
	op, err := p.notifications.operations(ctx).WhereEq("source_identity", p.identity(file.ID, original)).First[mediaOperation](ctx)
	if db.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	switch op.State {
	case stateReady:
		return "", nil
	case JobFailed:
		return JobFailed, nil
	case stateQueued, stateRunning, stateCommitting, stateNotified:
		return JobPending, nil
	default:
		return "", errors.New("unknown durable media operation state")
	}
}
