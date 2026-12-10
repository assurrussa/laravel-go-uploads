package mediaresizer

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/storage"
	"go.laravel.com/urls"
)

// The processor treats Laravel local URLs byte-for-byte when replaying an
// admission. Anchor the framework URL generator to committed file time; S3
// keeps its native presign and the processor already recognizes SigV4 GET.
func signedSource(
	ctx context.Context, disk *storage.Disk, key string, created time.Time, lifetime time.Duration,
) (string, error) {
	app := config.From(ctx).App
	generator := &urls.Generator{
		Root: app.URL, Key: app.Key, Now: func() time.Time { return created },
	}
	link, err := disk.WithURLs(generator).TemporaryURL(ctx, key, lifetime)
	if err != nil {
		return "", err
	}
	parsed, err := url.Parse(link)
	if err != nil {
		return "", err
	}
	query := parsed.Query()
	if query.Has("expires") && query.Get("operation") == "download" &&
		query.Get("expires") != strconv.FormatInt(created.Add(lifetime).Unix(), 10) {
		return "", errors.New("local media source requires a resolved Laravel disk")
	}
	return link, nil
}
