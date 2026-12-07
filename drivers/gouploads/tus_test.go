package gouploads //nolint:testpackage // The test calls the unexported validPrefix function.

import (
	"context"
	"errors"
	"testing"

	"github.com/assurrussa/gouploads/host"
)

func TestTUSPrefix(t *testing.T) {
	for _, prefix := range []string{"/uploads", "/admin/media-v1/assets_2.0"} {
		if !validPrefix(prefix) {
			t.Errorf("valid literal prefix rejected: %q", prefix)
		}
	}
	invalidPrefixes := []string{
		"/", "uploads", "/uploads/", "/assets//uploads", "/a/../uploads", "/a/./uploads",
		"/a/{id}", "/a%2Fb", "/a?q=b", "/a#b", "/a b",
	}
	for _, prefix := range invalidPrefixes {
		if _, err := NewTUS(nil, TUSOptions{Prefix: prefix}); err == nil || errors.Is(err, host.ErrNilUploadHandler) {
			t.Errorf("invalid prefix %q did not fail before handler configuration: %v", prefix, err)
		}
	}
}

func TestInvalidTUSConfiguration(t *testing.T) {
	if _, err := NewTUS(nil, TUSOptions{BodyLimit: -1}); err == nil || errors.Is(err, host.ErrNilUploadHandler) {
		t.Fatalf("negative limit did not fail before handler configuration: %v", err)
	}
	if _, err := NewTUS(nil, TUSOptions{}); !errors.Is(err, host.ErrNilUploadHandler) {
		t.Fatalf("nil handler error: %v", err)
	}
	if err := new(TUS).Register(nil); err == nil {
		t.Fatal("zero TUS package unexpectedly registered")
	}
}

func TestSessionActorWithoutLaravelGuard(t *testing.T) {
	build := SessionActor(func(context.Context, *struct{}) (host.UploadContext, error) {
		t.Fatal("must not resolve an unauthenticated actor")
		return host.UploadContext{}, nil
	})
	if a, err := build(t.Context(), map[string]string{"user_id": "1"}); err == nil || a.UserID != 0 {
		t.Fatalf("metadata created an unauthenticated actor: %#v (%v)", a, err)
	}
}
