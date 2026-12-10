package mediaresizer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HTTPClients validates a worker-configured endpoint and builds the two
// bounded clients for the underlying wire implementation. The wire client
// must still check each artifact's origin before sending the request.
func HTTPClients(endpoint string) (api, artifacts *http.Client, err error) {
	u, err := url.Parse(endpoint)
	if err != nil || !trustedProcessor(u) {
		return nil, nil, errors.New("invalid Media Resizer endpoint")
	}
	return &http.Client{Timeout: 15 * time.Second, CheckRedirect: rejectResizeRedirect},
		&http.Client{Timeout: 90 * time.Second, CheckRedirect: rejectResizeRedirect, Transport: resizeArtifactTransport{}}, nil
}

func trustedProcessor(u *url.URL) bool {
	if u == nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" ||
		u.ForceQuery || u.Fragment != "" || u.Opaque != "" || u.Path == "" || u.Path == "/" {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	if u.Scheme != "http" {
		return false
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate()
	}
	return host != "" &&
		(!strings.Contains(host, ".") || strings.HasSuffix(host, ".internal") || strings.HasSuffix(host, ".localhost"))
}

func rejectResizeRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

const resizeArtifactIdle = 15 * time.Second

// Bound time without transfer progress as well as total download time. A slow
// but active body must not share the job API's short request deadline.
type resizeArtifactTransport struct{}

func (resizeArtifactTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(req.Context())
	timer := time.AfterFunc(resizeArtifactIdle, func() { cancel(context.DeadlineExceeded) })
	closeStream := func() {
		timer.Stop()
		cancel(nil)
	}
	resp, err := http.DefaultTransport.RoundTrip(req.WithContext(ctx))
	if err != nil {
		closeStream()
		return nil, err
	}
	timer.Reset(resizeArtifactIdle)
	resp.Body = &resizeArtifactBody{ReadCloser: resp.Body, idle: timer, stop: closeStream}
	return resp, nil
}

type resizeArtifactBody struct {
	io.ReadCloser
	idle *time.Timer
	stop func()
}

func (b *resizeArtifactBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	if n > 0 && err == nil {
		b.idle.Reset(resizeArtifactIdle)
	}
	return n, err
}

func (b *resizeArtifactBody) Close() error {
	b.stop()
	return b.ReadCloser.Close()
}
