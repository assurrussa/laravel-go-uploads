package probe

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/url"
	"strconv"
	"time"

	"github.com/assurrussa/gouploads/backends/sqluploads"
	"github.com/assurrussa/gouploads/host"
	outboxmigrations "github.com/assurrussa/outbox/backends/pgsql/migrations"
	"github.com/assurrussa/outbox/backends/pgsql/repositories/jobsfailedrepo"
	"github.com/assurrussa/outbox/backends/pgsql/repositories/jobsrepo"
	"github.com/assurrussa/outbox/backends/pgsql/storage/pgsqlclient"
	"github.com/assurrussa/outbox/backends/pgsql/storage/pgsqlinit"
	"github.com/assurrussa/outbox/backends/pgsql/storage/transaction"
	"github.com/assurrussa/outbox/outbox"
	outboxlogger "github.com/assurrussa/outbox/outbox/logger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"go.laravel.com/auth"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/model"
	"go.laravel.com/storage"
	"go.laravel.com/web"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
)

const draftObject = host.ObjectType("laravel_draft_photo")

type user struct {
	ID                           int64
	Email, Password, UploadActor string
	RememberToken                *string
}

// Keep the same session identity when the fixture uses Laravel's typed authentication.
func (u user) AuthIdentifier() string { return strconv.FormatInt(u.ID, 10) }
func (u user) AuthPassword() string   { return u.Password }

func (u user) AuthRememberToken() string {
	if u.RememberToken == nil {
		return ""
	}
	return *u.RememberToken
}

type draft struct {
	ID, OwnerID int64
	IsDraft     bool
	PhotoKey    string
}

type uploads struct {
	handler    *host.UploadHandler
	files      host.FileRepository
	worker     *outbox.Service
	openWorker func(context.Context) (*outbox.Service, func(), error)
	store      host.TusStore
	tus        *laraveluploads.TUS
}

func newUploads(
	ctx context.Context, dialect, dsn, prefix string, storageCfg host.StorageConfig, migrate bool, finalStorage host.Storage,
) (*uploads, func(), error) {
	if dialect != "postgres" {
		return newSQLUploads(ctx, dialect, dsn, prefix, storageCfg, migrate, finalStorage)
	}
	// Older PostgreSQL installations retain the same migrations and tables.
	// This example places the unchanged runtime in an isolated schema in the same
	// physical database as Laravel, so both job infrastructures can coexist.
	if migrate {
		c, err := pgx.Connect(ctx, dsn)
		if err != nil {
			return nil, nil, err
		}
		_, err = c.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS gouploads")
		_ = c.Close(ctx)
		if err != nil {
			return nil, nil, err
		}
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, nil, err
	}
	q := u.Query()
	q.Set("search_path", "gouploads")
	u.RawQuery = q.Encode()
	client, err := pgsqlinit.Create(ctx, u.String())
	if err != nil {
		return nil, nil, err
	}
	closePool := func() { _ = client.Close() }
	result, err := configureUploads(ctx, client, prefix, storageCfg, migrate, finalStorage)
	if err != nil {
		closePool()
		return nil, nil, err
	}
	return result, closePool, nil
}

func newSQLUploads(
	ctx context.Context, dialect, dsn, prefix string, storageCfg host.StorageConfig, migrate bool, finalStorage host.Storage,
) (*uploads, func(), error) {
	driver := sqlite.Driver
	if dialect == "mysql" {
		driver = mysql.Driver
	}
	pool, _, err := driver.Open(db.Config{URL: dsn})
	if err != nil {
		return nil, nil, err
	}
	closePool := func() { _ = pool.Close() }
	if migrate {
		// Run migrations twice to exercise idempotency in the example.
		for range 2 {
			if err := sqluploads.Migrate(ctx, dialect, pool); err != nil {
				closePool()
				return nil, nil, err
			}
		}
	}
	log := host.NewSlogLogger(slog.Default())
	r, err := sqluploads.New(sqluploads.Options{
		Dialect: dialect, Pool: pool, Storage: storageCfg, Logger: log, LocalStorage: finalStorage,
	})
	if err != nil {
		closePool()
		return nil, nil, err
	}
	result, err := mountUploads(r.Uploader, r.Files, r.TusStore, r.Worker, log, prefix)
	if err != nil {
		closePool()
		return nil, nil, err
	}
	return result, closePool, nil
}

func configureUploads(
	ctx context.Context, client *pgsqlclient.Client, prefix string, storageCfg host.StorageConfig,
	migrate bool, finalStorage host.Storage,
) (*uploads, error) {
	if migrate {
		sqlDB := stdlib.OpenDBFromPool(client.DB().Pool())
		defer sqlDB.Close()
		files, err := host.MigrationsFS()
		if err != nil {
			return nil, err
		}
		for _, item := range []struct {
			name  string
			files fs.FS
		}{
			{"outbox_schema_versions", outboxmigrations.FS}, {"gouploads_schema_versions", files},
		} {
			provider, err := goose.NewProvider(
				goose.DialectPostgres, sqlDB, item.files,
				goose.WithTableName(item.name), goose.WithDisableGlobalRegistry(true),
			)
			if err != nil {
				return nil, err
			}
			if _, err := provider.Up(ctx); err != nil {
				return nil, err
			}
		}
	}
	tx := transaction.New(client.DB())
	jobs := jobsrepo.Must(jobsrepo.NewOptions(client))
	worker, err := outbox.New(outbox.WithJobsRepo(jobs), outbox.WithJobsStatRepo(jobs),
		outbox.WithJobsFailedRepo(jobsfailedrepo.Must(jobsfailedrepo.NewOptions(client))),
		outbox.WithTransactor(tx), outbox.WithWorkers(1), outbox.WithIdleTime(100*time.Millisecond),
		outbox.WithReserveFor(time.Minute), outbox.WithLogger(outboxlogger.Discard()))
	if err != nil {
		return nil, err
	}
	logger := host.NewSlogLogger(slog.Default())
	runtime, err := host.NewOriginalRuntime(storageCfg, host.OriginalRuntimeDeps{
		Database: client, Transaction: tx, Outbox: worker, Logger: logger, Storage: finalStorage,
	})
	if err != nil {
		return nil, err
	}
	if err := worker.RegisterJobs(runtime.Jobs...); err != nil {
		return nil, err
	}
	return mountUploads(runtime.Uploader, runtime.Files, runtime.TusStore, worker, logger, prefix)
}

func localStorage(root string) host.StorageConfig {
	return host.StorageConfig{
		Driver: host.StorageDriverLocal,
		Local:  host.StorageLocalConfig{Root: root},
		Public: host.StoragePublicConfig{Prefix: "media/v1"},
	}
}

func mountUploads(
	uploader *host.UploadService, files host.FileRepository, store host.TusStore,
	worker *outbox.Service, logger host.Logger, prefix string,
) (*uploads, error) {
	handler := host.NewUploadHandlerWithPolicy(uploader, files, store, logger,
		laraveluploads.SessionActor(func(_ context.Context, u *user) (host.UploadContext, error) {
			var actor host.UserID
			if err := actor.UnmarshalText([]byte(u.UploadActor)); err != nil {
				return host.UploadContext{}, errors.New("invalid upload actor")
			}
			return host.UploadContext{UserID: u.ID, UserUUID: actor}, nil
		}), func(string) string { return "" }, host.UploadHandlerPolicy{
			Authorize: func(ctx context.Context, actor host.UploadContext, action string, file host.File) error {
				if (action != "upload" && action != "resume") || file.ObjectType != draftObject {
					return errors.New("denied")
				}
				d, err := model.Query[draft]().Find(ctx, file.ObjectID.Int64())
				if err != nil || d.ID == 0 || d.OwnerID != actor.UserID || !d.IsDraft {
					return errors.New("denied")
				}
				return nil
			},
			ResolveActor: func(_ context.Context, actor host.UploadContext) (int64, int64, error) { return 0, actor.UserID, nil },
		})
	handler.RegisterStrategy("draft-photo", imageStrategy{})
	tus, err := laraveluploads.NewTUS(handler, laraveluploads.TUSOptions{Prefix: prefix, BodyLimit: 8 << 20})
	if err != nil {
		return nil, err
	}
	return &uploads{handler: handler, files: files, worker: worker, tus: tus, store: store}, nil
}

type imageStrategy struct{}

func (imageStrategy) CanUpload(context.Context, host.UploadContext) error { return nil }
func (imageStrategy) GetConfig(context.Context, host.UploadContext) *host.FileUploadConfig {
	return &host.FileUploadConfig{
		MaxFileSize: 7 << 20, AllowedExtensions: []string{".png"}, AllowedMimeTypes: map[string][]string{".png": {"image/png"}},
	}
}

func (imageStrategy) GetAfterJobs(context.Context, host.UploadContext) ([]host.FileEventAfterJob, error) {
	return nil, nil
}

func readPhoto(r *web.Request) *web.Response {
	u := auth.User[user](r.Context())
	if u == nil {
		return web.Abort(401)
	}
	d, err := model.Query[draft]().Find(r.Context(), r.PathValue("id"))
	if err != nil || d.ID == 0 || d.OwnerID != u.ID || d.PhotoKey == "" {
		return web.Abort(404)
	}
	return web.DiskFile(storage.From(r.Context()), d.PhotoKey).WithHeader("Cache-Control", "private, no-store")
}
