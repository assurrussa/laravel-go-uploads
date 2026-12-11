package mediaresizer

import (
	"context"

	"github.com/assurrussa/gouploads/host"
	"github.com/assurrussa/outbox/outbox"
)

type goUploadsClient struct {
	client *host.MediaResizerClient
}

func NewGoUploadsClient(endpoint, token string) (Client, error) {
	api, artifacts, err := HTTPClients(endpoint)
	if err != nil {
		return nil, err
	}
	client, err := host.NewMediaResizerClient(host.MediaResizerClientOptions{
		HTTP: api, Artifacts: artifacts, ImageURL: endpoint, VideoURL: endpoint, ImageToken: token, VideoToken: token,
	})
	if err != nil {
		return nil, err
	}
	return goUploadsClient{client}, nil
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

func (c goUploadsClient) Poll(ctx context.Context, kind string, id outbox.JobID) (Job, error) {
	response, err := c.client.GetJob(ctx, host.MediaResizerJobRequest{JobID: id, TypeMedia: kind})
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
