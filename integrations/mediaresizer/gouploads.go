package mediaresizer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
)

type goUploadsClient struct {
	client       *host.MediaResizerClient
	tokenClient  *host.MediaResizerClient
	credentialID string
}

func NewGoUploadsClient(endpoint, token string) (Client, error) {
	api, artifacts, err := HTTPClients(endpoint)
	if err != nil {
		return nil, err
	}
	options := host.MediaResizerClientOptions{
		HTTP: api, Artifacts: artifacts, ImageURL: endpoint, VideoURL: endpoint, ImageToken: token, VideoToken: token,
	}
	client, err := host.NewMediaResizerClient(options)
	if err != nil {
		return nil, err
	}
	tokenAPI := *api
	next := api.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	tokenAPI.Transport = bearerTransport{next: next}
	options.HTTP = &tokenAPI
	tokenClient, err := host.NewMediaResizerClient(options)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte("flint-resizer-credential\x00" + token))
	return goUploadsClient{client: client, tokenClient: tokenClient, credentialID: hex.EncodeToString(sum[:])}, nil
}

type bearerTransport struct{ next http.RoundTripper }

func (t bearerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	r := request.Clone(request.Context())
	if token := r.Header.Get("X-API-Token"); token != "" {
		r.Header.Del("X-API-Token")
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return t.next.RoundTrip(r)
}

func encodeRequest(kind, identity, source string, preset Preset) ([]byte, error) {
	return host.MarshalMediaResizerPayload(host.MediaResizerPayload{
		IdempotencyKey: identity, Type: kind, Source: host.MediaResizerSource{URL: source},
		Presets: []host.MediaResizerPreset{{
			Name: preset.Name, Width: preset.Width, Height: preset.Height, Format: preset.Format, Quality: preset.Quality,
		}},
	})
}

func (c goUploadsClient) CanonicalSpec(kind string, preset Preset) ([]byte, error) {
	return encodeRequest(kind, "", "", preset)
}

func (c goUploadsClient) Submit(ctx context.Context, kind, identity, source string, preset Preset) (outbox.JobID, error) {
	body, err := encodeRequest(kind, identity, source, preset)
	if err != nil {
		return outbox.JobID{}, err
	}
	response, err := c.client.SendResize(ctx, host.MediaResizerRequest{TypeMedia: kind, Data: body})
	return response.JobID, err
}

func (c goUploadsClient) SubmitWithWebhook(
	ctx context.Context, kind, identity, source, webhook string, preset Preset,
) (outbox.JobID, error) {
	body, err := host.MarshalMediaResizerPayload(host.MediaResizerPayload{
		IdempotencyKey: identity, Type: kind, Source: host.MediaResizerSource{URL: source}, NotifyWebhookURL: webhook,
		Presets: []host.MediaResizerPreset{{
			Name: preset.Name, Width: preset.Width, Height: preset.Height, Format: preset.Format, Quality: preset.Quality,
		}},
	})
	if err != nil {
		return outbox.JobID{}, err
	}
	response, err := c.client.SendResize(ctx, host.MediaResizerRequest{TypeMedia: kind, Data: body})
	return response.JobID, err
}

type profileClient interface {
	CanonicalPresets(kind string, presets []Preset) ([]byte, error)
	SubmitPresets(ctx context.Context, kind, identity, source, callback string, presets []Preset) (outbox.JobID, error)
	PollPresets(ctx context.Context, kind string, id outbox.JobID) (Job, error)
	CredentialIdentity() string
}

func (c goUploadsClient) CredentialIdentity() string { return c.credentialID }

func encodePresets(kind, identity, source, webhook string, presets []Preset) ([]byte, error) {
	targets := make([]host.MediaResizerPreset, 0, len(presets))
	for _, preset := range presets {
		targets = append(targets, host.MediaResizerPreset{
			Name: preset.Name, Width: preset.Width, Height: preset.Height, Format: preset.Format,
			Quality: preset.Quality, Fit: preset.Fit,
		})
	}
	return host.MarshalMediaResizerPayload(host.MediaResizerPayload{
		IdempotencyKey: identity, Type: kind, Source: host.MediaResizerSource{URL: source},
		NotifyWebhookURL: webhook, Presets: targets,
	})
}

func (c goUploadsClient) CanonicalPresets(kind string, presets []Preset) ([]byte, error) {
	return encodePresets(kind, "", "", "", presets)
}

func (c goUploadsClient) SubmitPresets(
	ctx context.Context, kind, identity, source, webhook string, presets []Preset,
) (outbox.JobID, error) {
	body, err := encodePresets(kind, identity, source, webhook, presets)
	if err != nil {
		return outbox.JobID{}, err
	}
	response, err := c.tokenClient.SendResize(ctx, host.MediaResizerRequest{TypeMedia: kind, Data: body})
	return response.JobID, err
}

func (c goUploadsClient) Poll(ctx context.Context, kind string, id outbox.JobID) (Job, error) {
	return pollJob(ctx, c.client, kind, id)
}

func (c goUploadsClient) PollPresets(ctx context.Context, kind string, id outbox.JobID) (Job, error) {
	return pollJob(ctx, c.tokenClient, kind, id)
}

func pollJob(ctx context.Context, client *host.MediaResizerClient, kind string, id outbox.JobID) (Job, error) {
	response, err := client.GetJob(ctx, host.MediaResizerJobRequest{JobID: id, TypeMedia: kind})
	if err != nil {
		return Job{}, err
	}
	artifacts := make([]Artifact, 0, len(response.Artifacts))
	for _, item := range response.Artifacts {
		artifacts = append(artifacts, Artifact{Preset: item.Preset, URL: item.URL, Size: item.Size})
	}
	return Job{ID: response.JobID, IdempotencyKey: response.IdempotencyKey, Status: response.Status, Artifacts: artifacts}, nil
}

func (c goUploadsClient) Download(ctx context.Context, kind string, artifact Artifact) (Stream, error) {
	result, err := c.client.DownloadFile(ctx, host.MediaResizerDownload{TypeMedia: kind, URL: artifact.URL, Preset: artifact.Preset})
	return Stream{Body: result.Body, ContentLength: result.ContentLength}, err
}
