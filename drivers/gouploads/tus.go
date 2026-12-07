// Package gouploads mounts GoUploads TUS routes in Laravel Go.
package gouploads

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"strings"

	"github.com/assurrussa/gouploads/host"
	laravel "go.laravel.com"
	"go.laravel.com/auth"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// TUSOptions configure HTTP routing, not the storage and worker lifecycle.
type TUSOptions struct {
	// Prefix defaults to /uploads. It is an absolute literal path without a trailing slash.
	Prefix string
	// BodyLimit is the per-request limit in bytes. Zero uses GoUploads' default.
	// The value must accommodate the configured TUS chunk size.
	BodyLimit int
}

// TUS registers only resumable upload endpoints. It does not expose file listing,
// delivery, deletion or multipart endpoints.
type TUS struct {
	prefix    string
	bodyLimit int
	handler   *host.StandardUploadHandler
}

var _ laravel.Package = (*TUS)(nil)

// NewTUS constructs a Laravel package with no migration or worker side effects.
// Configure the GoUploads handler with object-level authorization; an authenticated
// Laravel session does not grant access to individual objects.
func NewTUS(handler *host.UploadHandler, opts TUSOptions) (*TUS, error) {
	prefix := opts.Prefix
	if prefix == "" {
		prefix = "/uploads"
	}
	if !validPrefix(prefix) {
		return nil, fmt.Errorf("laraveluploads: invalid TUS prefix %q", prefix)
	}
	limit := opts.BodyLimit
	if limit < 0 {
		return nil, errors.New("laraveluploads: TUS body limit cannot be negative")
	}
	if limit == 0 {
		limit = host.DefaultBodyLimit
	}
	if int64(limit) == math.MaxInt64 {
		return nil, errors.New("laraveluploads: TUS body limit leaves no room for the overflow check")
	}
	transport, err := host.NewStandardUploadHandler(handler, prefix, host.StandardUploadHandlerConfig{BodyLimit: limit})
	if err != nil {
		return nil, fmt.Errorf("laraveluploads: configure TUS: %w", err)
	}
	return &TUS{prefix: prefix, bodyLimit: limit, handler: transport}, nil
}

// Register mounts TUS on Laravel's Web router, retaining the host's session,
// CSRF and other Web middleware. Laravel may collect these routes more than once.
func (p *TUS) Register(r *laravel.Registrar) error {
	if p == nil || p.handler == nil {
		return errors.New("laraveluploads: construct the TUS package with NewTUS")
	}
	r.Web(func(rt *routing.Router, _ *config.Config) {
		base := p.prefix + "/tus"
		for _, pattern := range []string{
			"OPTIONS " + base, "POST " + base, "HEAD " + base + "/{id}",
			"PATCH " + base + "/{id}", "POST " + base + "/{id}/complete",
		} {
			// The transport reads one extra byte to detect an oversized
			// chunked body and return 413. Let that byte reach it.
			rt.Handle(pattern, p.handler).Limits(web.Limits{Body: int64(p.bodyLimit) + 1})
		}
	})
	return nil
}

// SessionActor adapts the host's native Laravel session user. resolve must return
// an existing stable UUID for that account, not a value generated per request,
// process or login. Metadata supplied by the client never sets identity.
// T must match the host's Laravel auth.Session model type.
// Ownership and authorization for a particular upload remain GoUploads policy.
func SessionActor[T any](resolve func(context.Context, *T) (host.UploadContext, error)) host.ContextBuilder {
	return func(ctx context.Context, _ map[string]string) (host.UploadContext, error) {
		if resolve == nil {
			return host.UploadContext{}, errors.New("laraveluploads: session actor resolver is required")
		}
		if auth.ID(ctx) == "" {
			return host.UploadContext{}, errors.New("laraveluploads: no authenticated user")
		}
		user := auth.User[T](ctx)
		if user == nil {
			return host.UploadContext{}, errors.New("laraveluploads: no authenticated user")
		}
		actor, err := resolve(ctx, user)
		if err != nil {
			return host.UploadContext{}, err
		}
		if actor.UserUUID.IsZero() {
			return host.UploadContext{}, errors.New("laraveluploads: authenticated account has no stable upload UUID")
		}
		return actor, nil
	}
}

func validPrefix(prefix string) bool {
	if prefix == "/" || !strings.HasPrefix(prefix, "/") || path.Clean(prefix) != prefix {
		return false
	}
	for _, r := range prefix {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("/-_.~", r) {
			return false
		}
	}
	return true
}
