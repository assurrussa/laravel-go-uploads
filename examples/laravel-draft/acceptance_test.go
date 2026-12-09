package probe //nolint:testpackage // The acceptance suite exercises the unexported example runtime.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/gouploads/host"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	laravel "go.laravel.com"
	"go.laravel.com/auth"
	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/hash"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/schema"
	"go.laravel.com/session"
	"go.laravel.com/storage"
	"go.laravel.com/web"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
)

func TestStandaloneLaravelTUS(t *testing.T) {
	for _, hostDB := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(hostDB, func(t *testing.T) {
			for _, sessions := range []string{"cookie", "database"} {
				t.Run(sessions, func(t *testing.T) { standaloneLaravelTUS(t, hostDB, sessions, false) })
			}
		})
	}
}

func TestStandaloneLaravelTUSOnS3(t *testing.T) {
	if os.Getenv("LARAVEL_UPLOAD_TEST_S3_ENDPOINT") == "" {
		if os.Getenv("LARAVEL_UPLOAD_TEST_REQUIRE_S3") == "1" {
			t.Fatal("missing S3 fixture configuration")
		}
		t.Skip("requires local S3 fixture")
	}
	for _, hostDB := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(hostDB, func(t *testing.T) { standaloneLaravelTUS(t, hostDB, "database", true) })
	}
}

func TestLaravelFinalDisk(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			t.Run("local", func(t *testing.T) { runLaravelTUS(t, engine, "database", false, true) })
			t.Run("s3", func(t *testing.T) {
				if os.Getenv("LARAVEL_UPLOAD_TEST_S3_ENDPOINT") == "" {
					if os.Getenv("LARAVEL_UPLOAD_TEST_REQUIRE_S3") == "1" {
						t.Fatal("requires S3 fixture")
					}
					t.Skip("requires S3 fixture")
				}
				runLaravelTUS(t, engine, "database", true, true)
			})
		})
	}
}

func standaloneLaravelTUS(t *testing.T, hostDB, driver string, onS3 bool) {
	t.Helper()
	runLaravelTUS(t, hostDB, driver, onS3, false)
}

func runLaravelTUS(t *testing.T, hostDB, driver string, onS3, nativeFinalDisk bool) {
	t.Helper()
	runLaravelTUSWithProcessing(t, hostDB, driver, onS3, nativeFinalDisk, "")
}

func runLaravelTUSWithProcessing(t *testing.T, hostDB, driver string, onS3, nativeFinalDisk bool, mode processingMode) {
	t.Helper()
	hostDSN := isolatedHostDB(t, hostDB)
	if nativeFinalDisk {
		hostDSN = nativeHostDSN(t, hostDB, hostDSN)
	}
	root, key := t.TempDir(), crypt.GenerateKey(crypt.AES256CBC)
	ctx := t.Context()
	storageCfg, primaryDisk, startBytes := uploadStorageFixture(t, root, onS3)
	var finalStorage host.Storage
	if nativeFinalDisk {
		storageCfg, primaryDisk, finalStorage = nativeFinalStorageFixture(t, root, storageCfg, primaryDisk, onS3)
	}

	password := uuid.NewString()

	// One variant uses the package default, the other checks a nested project prefix.
	prefix, mounted := "", "/uploads"
	if driver == "database" {
		prefix, mounted = "/demo/uploads", "/demo/uploads"
	}
	tusPath := mounted + "/tus"
	var processingRollback *checksumRollback
	if mode == viaOutbox {
		processingRollback = newChecksumRollback()
	}
	newHost := func(migrate bool) (*uploads, *laravel.App, *httptest.Server, func()) {
		u, conn, closeUploads := openUploadFixture(t, ctx, uploadFixtureOptions{
			dsn: hostDSN, dialect: hostDB, prefix: prefix, config: storageCfg, storage: finalStorage,
			native: nativeFinalDisk, checksumRollback: processingRollback,
		}, migrate)
		appOpts := options(root, key, hostDSN, driver, primaryDisk, u)
		app := startDraftFixtureApp(t, appOpts, u, conn, closeUploads, mode)
		srv := httptest.NewServer(app)
		return u, app, srv, func() { srv.Close(); _ = app.Close(); closeUploads() }
	}
	first, app, srv, closeHost := newHost(true)
	defer func() { closeHost() }()
	hostOptions := options(root, key, hostDSN, driver, primaryDisk, first)
	if mode != "" {
		hostOptions.Migrations = append(hostOptions.Migrations, checksumMigration)
	}
	product := prepareDraft(t, app.Context(ctx), hostDB, password, hostOptions)

	owner, other, guest := newClient(t), newClient(t), newClient(t)
	owner.login(t, srv.URL, "owner@example.test", password)
	other.login(t, srv.URL, "other@example.test", password)
	guest.csrf(t, srv.URL)

	data, err := base64.StdEncoding.DecodeString(
		"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAACklEQVR4nGNgAAAAAgABSK+kcQAAAABJRU5ErkJggg==",
	)
	if err != nil {
		t.Fatal(err)
	}
	if onS3 {
		data = append(data, make([]byte, (6<<20)-len(data))...)
	}
	metadata := encodeMetadata([][2]string{
		{"filename", "product.png"},
		{"entity_type", string(draftObject)},
		{"entity_id", strconv.FormatInt(product.ID, 10)},
		{"context", "draft-photo"},
		{"file_type", "image"},
		{"skip_resize", "true"},
	})
	head := http.Header{"Upload-Length": {strconv.Itoa(len(data))}, "Upload-Metadata": {metadata}}
	owner.call(t, srv.URL, "GET", mounted, nil, nil, 404)
	owner.call(t, srv.URL, "POST", mounted+"/upload", nil, nil, 404)
	owner.call(t, srv.URL, "OPTIONS", tusPath, nil, nil, 204)
	guest.call(t, srv.URL, "POST", tusPath, head, nil, 401)
	unmapped := newClient(t)
	unmapped.login(t, srv.URL, "unmapped@example.test", password)
	unmapped.call(t, srv.URL, "POST", tusPath, head, nil, 401)
	other.call(t, srv.URL, "POST", tusPath, head, nil, 403)
	badToken := owner
	badToken.token = ""
	badToken.call(t, srv.URL, "POST", tusPath, head, nil, 419)
	location := owner.call(t, srv.URL, "POST", tusPath, head, nil, 201).header.Get("Location")
	p, err := url.Parse(location)
	if err != nil || !strings.HasPrefix(p.Path, tusPath+"/") {
		t.Fatalf("unexpected location %q (%v)", location, err)
	}
	upload := p.Path
	chunk := func(offset int) http.Header {
		return http.Header{"Content-Type": {"application/offset+octet-stream"}, "Upload-Offset": {strconv.Itoa(offset)}}
	}
	oversize := make([]byte, (8<<20)+1)
	owner.call(t, srv.URL, "PATCH", upload, chunk(0), oversize, 413)
	owner.callReader(t, srv.URL, "PATCH", upload, chunk(0), &streamBody{bytes.NewReader(oversize)}, 413)
	owner.requireUploadOffset(t, srv.URL, upload, 0)
	owner.callReader(t, srv.URL, "PATCH", upload, chunk(0), &streamBody{bytes.NewReader(data[:startBytes])}, 204)

	closeHost()
	adapter, app, srv, closeNext := newHost(true) // Same durable DB, disk and cookie key. No worker.
	closeHost = closeNext
	other.call(t, srv.URL, "HEAD", upload, nil, nil, 403)
	other.call(t, srv.URL, "PATCH", upload, chunk(startBytes), data[startBytes:], 403)
	appCtx := app.Context(ctx)
	if err := model.Update(appCtx, &product, db.Values{"is_draft": false}); err != nil {
		t.Fatal(err)
	}
	owner.call(t, srv.URL, "HEAD", upload, nil, nil, 403)
	if err := model.Update(appCtx, &product, db.Values{"is_draft": true}); err != nil {
		t.Fatal(err)
	}
	owner.requireUploadOffset(t, srv.URL, upload, startBytes)
	if driver == "database" {
		owner = renewOwnerSession(t, owner, srv.URL, upload, password, startBytes)
	}
	owner.call(t, srv.URL, "PATCH", upload, chunk(startBytes), data[startBytes:], 204)
	fileID := completeUpload(t, owner, other, srv.URL, upload)
	if onS3 && !nativeFinalDisk {
		expireHandedOffS3Upload(t, adapter.store)
	}
	requireQueuedUpload(t, appCtx, adapter, hostDB, fileID, product.ID, nativeFinalDisk)
	photoPath := fmt.Sprintf("/drafts/%d/photo", product.ID)
	owner.call(t, srv.URL, "GET", photoPath, nil, nil, 404)

	closeHost()
	adapter, app, srv, closeNext = newHost(false) // Restart after enqueue; worker starts explicitly.
	closeHost = closeNext
	appCtx = app.Context(ctx)
	stopWorker := startUploadWorker(t, appCtx, adapter)
	defer stopWorker()
	if processingRollback != nil {
		processingRollback.verify(t, appCtx, adapter.files, fileID)
	}
	keyOnDisk := waitForFinalizedKey(t, adapter.files, fileID, storageCfg.Public.Prefix)
	if nativeFinalDisk {
		if _, err := os.Stat(filepath.Join(storageCfg.Local.Root, keyOnDisk)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("final object unexpectedly written to the GoUploads stage: %v", err)
		}
	}
	// The test host controls attachment and publication of the same row.
	if mode == viaLaravel {
		publishChecksumDraft(t, appCtx, &product, fileID, keyOnDisk)
	} else if err := publishDraft(appCtx, &product, keyOnDisk); err != nil {
		t.Fatal(err)
	}
	got, err := model.Query[draft]().Find(appCtx, product.ID)
	if err != nil || got.IsDraft || got.PhotoKey != keyOnDisk || got.ID != product.ID {
		t.Fatalf("publish changed row/key: %#v %v", got, err)
	}
	guest.call(t, srv.URL, "GET", photoPath, nil, nil, 401)
	other.call(t, srv.URL, "GET", photoPath, nil, nil, 404)
	if got := owner.call(t, srv.URL, "GET", photoPath, nil, nil, 200).body; !bytes.Equal(got, data) {
		t.Fatal("file mismatch")
	}
	rangeHeader := http.Header{"Range": {"bytes=0-7"}}
	if got := owner.call(t, srv.URL, "GET", photoPath, rangeHeader, nil, 206).body; !bytes.Equal(got, data[:8]) {
		t.Fatal("file range mismatch")
	}
	if mode != "" {
		verifyChecksumExample(t, appCtx, mode, fileID, data)
	}
	if onS3 {
		if err := storage.Delete(appCtx, keyOnDisk); err != nil {
			t.Fatal(err)
		}
	}
	owner.call(t, srv.URL, "POST", tusPath, head, nil, 403) // Former draft can no longer upload.
	t.Log("resumed upload, finalized after restart, and verified private reads and publication")
}

func startDraftFixtureApp(
	t *testing.T, opts laravel.Options, u *uploads, conn *db.DB, closeUploads func(), mode processingMode,
) *laravel.App {
	t.Helper()
	opts.DB = conn
	closeFailed := func() {
		closeUploads()
		closeLaravelFixtureDB(conn)
	}
	if mode != "" {
		if err := configureChecksumExample(&opts, u, mode); err != nil {
			closeFailed()
			t.Fatal(err)
		}
	}
	app, err := laravel.New(opts)
	if err != nil {
		closeFailed()
		t.Fatal(err)
	}
	return app
}

type uploadFixtureOptions struct {
	dsn, dialect, prefix string
	config               host.StorageConfig
	storage              host.Storage
	native               bool
	checksumRollback     *checksumRollback
}

func openUploadFixture(t *testing.T, ctx context.Context, opts uploadFixtureOptions, migrate bool) (*uploads, *db.DB, func()) {
	t.Helper()
	if !opts.native {
		u, closeUploads, err := newUploads(ctx, opts.dialect, opts.dsn, opts.prefix, opts.config, migrate, opts.storage)
		if err != nil {
			t.Fatal(err)
		}
		return u, nil, closeUploads
	}
	conn, err := db.Open(nativeDBConfig(opts.dialect, opts.dsn), postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	u, closeUploads, err := openNativeUploadFixture(ctx, conn, opts, migrate)
	if err != nil {
		closeLaravelFixtureDB(conn)
		t.Fatal(err)
	}
	return u, conn, closeUploads
}

func openNativeUploadFixture(
	ctx context.Context, conn *db.DB, opts uploadFixtureOptions, migrate bool,
) (*uploads, func(), error) {
	if opts.checksumRollback == nil {
		u, _, closeUploads, err := newLaravelOwnedUploads(
			ctx, conn, opts.dsn, opts.dialect, opts.prefix, opts.config, opts.storage, migrate,
		)
		return u, closeUploads, err
	}
	writer := nativeUploadWriter{conn: conn, transaction: opts.checksumRollback.wrap(laraveluploads.HostTransaction(conn))}
	u, _, closeUploads, err := newLaravelOwnedUploadsWithWriter(
		ctx, writer, opts.dsn, opts.dialect, opts.prefix, opts.config, opts.storage, migrate,
	)
	return u, closeUploads, err
}

func closeLaravelFixtureDB(conn *db.DB) {
	if conn != nil {
		_ = conn.Close()
	}
}

func nativeFinalStorageFixture(t *testing.T, root string, previous host.StorageConfig, disk config.Disk, onS3 bool,
) (host.StorageConfig, config.Disk, host.Storage) {
	t.Helper()
	cfg := localStorage(filepath.Join(root, "gouploads-stage"))
	cfg.Public.Prefix = "native-final/" + previous.Public.Prefix
	staging, err := host.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	finalStorage, err := laraveluploads.NewFinalDisk(staging, storage.Use("local"), cfg.Public.Prefix)
	if err != nil {
		t.Fatal(err)
	}
	if !onS3 {
		disk = config.LocalDisk{Root: filepath.Join(root, "laravel-final")}
	}
	return cfg, disk, finalStorage
}

func uploadStorageFixture(t *testing.T, root string, onS3 bool) (host.StorageConfig, config.Disk, int) {
	t.Helper()
	storageCfg := localStorage(root)
	if !onS3 {
		return storageCfg, config.LocalDisk{Root: root}, 32
	}

	endpoint := os.Getenv("LARAVEL_UPLOAD_TEST_S3_ENDPOINT")
	addr, err := url.Parse(endpoint)
	if err != nil || (addr.Scheme != "http" && addr.Scheme != "https") || addr.Hostname() != "127.0.0.1" {
		t.Fatal("requires isolated loopback S3 fixture")
	}
	bucket := os.Getenv("LARAVEL_UPLOAD_TEST_S3_BUCKET")
	access := os.Getenv("LARAVEL_UPLOAD_TEST_S3_ACCESS_KEY")
	secret := os.Getenv("LARAVEL_UPLOAD_TEST_S3_SECRET_KEY")
	if bucket == "" || access == "" || secret == "" {
		t.Fatal("missing local S3 fixture fields")
	}
	tag := uuid.NewString()
	storageCfg.Driver = host.StorageDriverS3
	storageCfg.S3 = host.StorageS3Config{
		Endpoint: endpoint, Bucket: bucket, StagingBucket: bucket, Region: "us-east-1",
		AccessKey: access, SecretKey: secret, ForcePathStyle: true,
	}
	storageCfg.Public.Prefix = "media/v1/" + tag
	storageCfg.Public.BaseURL = endpoint
	storageCfg.Tus.StagingPrefix = "staging/v1/tus/" + tag
	disk := config.S3Disk{
		Endpoint: endpoint, Bucket: bucket, Region: "us-east-1", PathStyle: true,
		Credentials: config.AWSCredentials{AccessKeyID: access, SecretAccessKey: secret},
	}
	return storageCfg, disk, 5 << 20
}

func prepareDraft(t *testing.T, appCtx context.Context, hostDB, password string, opts laravel.Options) draft {
	t.Helper()
	wantDialect := map[string]db.Dialect{"postgres": db.Postgres, "mysql": db.MySQL, "sqlite": db.SQLite}[hostDB]
	if got := db.From(appCtx).Dialect(); got != wantDialect {
		t.Fatalf("Laravel database dialect: %v, want %v", got, wantDialect)
	}
	t.Logf("Laravel application DB and GoUploads share one %s database", hostDB)
	// The same stateless registration can participate in migration collection even while serving.
	m, err := laravel.Migrations(opts)
	if err != nil {
		t.Fatal(err)
	}
	migrator := db.Migrator{DB: db.From(appCtx), Migrations: m}
	if ran, err := migrator.Migrate(appCtx); err != nil || ran < 1 {
		t.Fatalf("host migration: %d %v", ran, err)
	}
	if ran, err := migrator.Migrate(appCtx); err != nil || ran != 0 {
		t.Fatalf("repeat host migration: %d %v", ran, err)
	}
	hashed, err := hash.Make(appCtx, password)
	if err != nil {
		t.Fatal(err)
	}
	for _, email := range []string{"owner@example.test", "other@example.test", "unmapped@example.test"} {
		actorKey := host.NewUserID().String()
		if email == "unmapped@example.test" {
			actorKey = (host.UserID{}).String()
		}
		if err := model.Create(appCtx, &user{Email: email, Password: hashed, UploadActor: actorKey}); err != nil {
			t.Fatal(err)
		}
	}
	product := draft{OwnerID: 1, IsDraft: true}
	if err := model.Create(appCtx, &product); err != nil {
		t.Fatal(err)
	}
	return product
}

func renewOwnerSession(t *testing.T, owner client, base, upload, password string, offset int) client {
	t.Helper()
	// Capture the actual signed-in cookie to prove the server rejects it after logout.
	parsed, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	old := newClient(t)
	cookies := owner.http.Jar.Cookies(parsed)
	if len(cookies) == 0 {
		t.Fatal("no authenticated cookie to test")
	}
	old.http.Jar.SetCookies(parsed, cookies)
	owner.call(t, base, "POST", "/logout", nil, nil, 204)
	old.call(t, base, "HEAD", upload, nil, nil, 401)
	owner.call(t, base, "HEAD", upload, nil, nil, 401)
	owner = newClient(t)
	owner.login(t, base, "owner@example.test", password)
	owner.requireUploadOffset(t, base, upload, offset)
	t.Log("server invalidated the previous session and the same account resumed from its prior offset")
	return owner
}

func completeUpload(t *testing.T, owner, other client, base, upload string) int64 {
	t.Helper()
	type receipt struct {
		File struct {
			ID int64 `json:"id"`
		} `json:"file"`
	}
	other.call(t, base, "POST", upload+"/complete", nil, nil, 403)
	res := owner.call(t, base, "POST", upload+"/complete", nil, nil, 202)
	var accept receipt
	if err := json.Unmarshal(res.body, &accept); err != nil || accept.File.ID == 0 {
		t.Fatalf("invalid receipt: %s (%v)", res.body, err)
	}

	// Repeat the same completion while the worker is stopped: no duplicate file or job.
	repeated := owner.call(t, base, "POST", upload+"/complete", nil, nil, 202)
	var replay receipt
	if err := json.Unmarshal(repeated.body, &replay); err != nil || replay.File.ID != accept.File.ID {
		t.Fatalf("completion replay changed file ID: %s (%v)", repeated.body, err)
	}
	return accept.File.ID
}

func expireHandedOffS3Upload(t *testing.T, store host.TusStore) {
	t.Helper()
	// Cleanup must retain the staging object already owned by the worker.
	cleaner, ok := store.(interface {
		Cleanup(ctx context.Context, cutoff time.Time) (int, error)
	})
	if !ok {
		t.Fatal("S3 store has no cleanup")
	}
	cutoff := time.Now().Add(48 * time.Hour)
	if n, err := cleaner.Cleanup(t.Context(), cutoff); err != nil || n != 1 {
		t.Fatalf("expire handed-off S3 session: %d (%v)", n, err)
	}
}

func requireQueuedUpload(
	t *testing.T, appCtx context.Context, adapter *uploads, hostDB string, fileID, draftID int64, native bool,
) {
	t.Helper()
	nativeJobs, err := db.Table("jobs").Count(appCtx)
	if err != nil || nativeJobs != 0 {
		t.Fatalf("GoUploads touched Laravel queue: %d (%v)", nativeJobs, err)
	}
	jobsTable := "gouploads_jobs"
	if hostDB == "postgres" && !native {
		jobsTable = "gouploads.jobs"
	}
	privateJobs, err := db.Table(jobsTable).Count(appCtx)
	if err != nil || privateJobs != 1 {
		t.Fatalf("expected one private finalization job: %d (%v)", privateJobs, err)
	}
	queued, err := adapter.files.GetByID(appCtx, fileID)
	if err != nil || queued.IsUploadCompleted() || queued.ObjectID.Int64() != draftID ||
		queued.GetData().Uploader.Status != host.FileUploadTaskStatusQueued {
		t.Fatalf("expected durable queued file for draft %d: %#v (%v)", draftID, queued, err)
	}
}

func startUploadWorker(t *testing.T, ctx context.Context, adapter *uploads) func() {
	t.Helper()
	worker := adapter.worker
	closeWorker := func() {}
	if adapter.openWorker != nil {
		var err error
		worker, closeWorker, err = adapter.openWorker(ctx)
		if err != nil {
			t.Fatal(err)
		}
	}
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(workerCtx) }()
	return func() {
		defer closeWorker()
		stop()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	}
}

func waitForFinalizedKey(t *testing.T, files host.FileRepository, fileID int64, prefix string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var keyOnDisk string
	for time.Now().Before(deadline) {
		f, err := files.GetByID(t.Context(), fileID)
		if err != nil {
			t.Fatal(err)
		}
		if f.IsUploadCompleted() {
			keyOnDisk = f.GetData().Presets["main"].RelativePath
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.HasPrefix(keyOnDisk, prefix+"/") {
		t.Fatalf("no finalized private object: %q", keyOnDisk)
	}
	return keyOnDisk
}

func options(root, key, dsn, driver string, primaryDisk config.Disk, u *uploads) laravel.Options {
	var packages []laravel.Package
	if u != nil {
		packages = append(packages, u.tus)
	}
	return laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "APP_KEY": key, "APP_BASE_PATH": root, "APP_URL": "http://127.0.0.1",
			"DATABASE_URL": dsn, "SESSION_DRIVER": driver,
		}),
		Drivers: []db.Driver{postgres.Driver, mysql.Driver, sqlite.Driver}, Packages: packages,
		Configure: func(c *config.Config, _ *config.Env) {
			c.Filesystems = config.Filesystems{Default: "local", Disks: map[string]config.Disk{"local": primaryDisk}}
		},
		Migrations: []db.Migration{
			{Name: "create_laravel_queue_tables", Run: queue.CreateTables},
			{Name: "create_sessions_table", Run: session.CreateTable},
			{Name: "create_probe_tables", Run: func(ctx context.Context) error {
				if err := schema.Create(ctx, "users", func(b *schema.Blueprint) {
					b.ID()
					b.String("email")
					b.String("password")
					b.String("remember_token").Nullable()
					b.String("upload_actor").Unique()
				}); err != nil {
					return err
				}
				return schema.Create(ctx, "drafts", func(b *schema.Blueprint) {
					b.ID()
					b.BigInteger("owner_id")
					b.Boolean("is_draft")
					b.String("photo_key")
				})
			}},
		},
		Middleware: func(m *laravel.Middleware, _ *config.Config) { m.Web.Append(auth.Session[user]{}) },
		Routes: laravel.Routes{Web: func(r *routing.Router, _ *config.Config) {
			r.Get("/csrf", func(req *web.Request) *web.Response { return web.Text(req.Session().Token()) })
			r.Post("/login", func(req *web.Request) *web.Response {
				u, err := auth.Validate[user](req, req.FormValue("email"), req.FormValue("password"))
				if err != nil {
					return web.Fail(err)
				}
				if u == nil {
					return web.Abort(401)
				}
				if err := auth.Login(req, u, false); err != nil {
					return web.Fail(err)
				}
				return web.NoContent()
			})
			r.Post("/logout", func(req *web.Request) *web.Response {
				if err := auth.Logout(req); err != nil {
					return web.Fail(err)
				}
				return web.NoContent()
			})
			r.Get("/drafts/{id}/photo", readPhoto)
		}},
	}
}

type client struct {
	http  *http.Client
	token string
}

// streamBody hides the concrete reader length from net/http.
type streamBody struct{ io.Reader }

type response struct {
	header http.Header
	body   []byte
}

func newClient(t *testing.T) client {
	t.Helper()
	j, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return client{http: &http.Client{Jar: j, Timeout: 10 * time.Second}}
}

func (c *client) csrf(t *testing.T, base string) {
	t.Helper()
	c.token = string(c.call(t, base, "GET", "/csrf", nil, nil, 200).body)
}

func (c *client) login(t *testing.T, base, id, password string) {
	t.Helper()
	c.csrf(t, base)
	header := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}
	form := url.Values{"email": {id}, "password": {password}}
	c.call(t, base, "POST", "/login", header, []byte(form.Encode()), 204)
	c.csrf(t, base)
}

func (c client) requireUploadOffset(t *testing.T, base, upload string, want int) {
	t.Helper()
	if got := c.call(t, base, "HEAD", upload, nil, nil, 200).header.Get("Upload-Offset"); got != strconv.Itoa(want) {
		t.Fatalf("upload offset: got %q, want %d", got, want)
	}
}

func (c client) call(t *testing.T, base, method, path string, header http.Header, raw []byte, want int) response {
	t.Helper()
	return c.callReader(t, base, method, path, header, bytes.NewReader(raw), want)
}

func (c client) callReader(t *testing.T, base, method, path string, header http.Header, bodyReader io.Reader, want int) response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, base+path, bodyReader)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	req.Header.Set("Tus-Resumable", "1.0.0")
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("X-CSRF-Token", c.token)
	}
	res, err := c.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != want {
		t.Fatalf("%s %s: want %d got %d %s", method, path, want, res.StatusCode, body)
	}
	return response{res.Header, body}
}

func encodeMetadata(fields [][2]string) string {
	parts := make([]string, 0, len(fields))
	for _, field := range fields {
		parts = append(parts, field[0]+" "+base64.StdEncoding.EncodeToString([]byte(field[1])))
	}
	return strings.Join(parts, ",")
}

func nativeHostDSN(t *testing.T, dialect, dsn string) string {
	t.Helper()
	if dialect != "postgres" {
		return dsn
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", "public")
	u.RawQuery = q.Encode()
	return u.String()
}

func nativeDBConfig(dialect, dsn string) db.Config {
	cfg := db.Config{URL: dsn}
	if dialect == "mysql" {
		cfg.Init = []string{"SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED"}
	}
	return cfg
}

func isolatedHostDB(t *testing.T, driver string) string {
	t.Helper()
	switch driver {
	case "postgres":
		return isolatedPostgres(t, "host")
	case "sqlite":
		// Runtime restarts must see the same application database.
		return "sqlite://" + filepath.Join(t.TempDir(), "laravel.sqlite")
	case "mysql":
		return isolatedMySQL(t)
	default:
		t.Fatalf("unknown application driver: %q", driver)
		return ""
	}
}

func isolatedMySQL(t *testing.T) string {
	t.Helper()
	admin := os.Getenv("LARAVEL_UPLOAD_TEST_MYSQL")
	if admin == "" {
		if os.Getenv("LARAVEL_UPLOAD_TEST_REQUIRE_ALL") == "1" {
			t.Fatal("matrix requires LARAVEL_UPLOAD_TEST_MYSQL")
		}
		t.Skip("set LARAVEL_UPLOAD_TEST_MYSQL to a disposable MySQL admin URL")
	}
	u, err := url.Parse(admin)
	if err != nil || u.Scheme != "mysql" || u.Hostname() != "127.0.0.1" || u.Path != "/mysql" {
		t.Fatal("requires loopback administrative MySQL fixture")
	}
	pool, _, err := mysql.Driver.Open(db.Config{URL: admin})
	if err != nil {
		t.Fatal(err)
	}
	name := "laravel_upload_host_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if _, err := pool.ExecContext(t.Context(), "CREATE DATABASE "+name); err != nil {
		_ = pool.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.ExecContext(ctx, "DROP DATABASE "+name); err != nil {
			t.Error(err)
		}
		_ = pool.Close()
	})
	u.Path = "/" + name
	return u.String()
}

func isolatedPostgres(t *testing.T, purpose string) string {
	t.Helper()
	admin := os.Getenv("LARAVEL_UPLOAD_TEST_POSTGRES")
	if admin == "" {
		if os.Getenv("LARAVEL_UPLOAD_TEST_REQUIRE_ALL") == "1" {
			t.Fatal("matrix requires LARAVEL_UPLOAD_TEST_POSTGRES")
		}
		t.Skip("set LARAVEL_UPLOAD_TEST_POSTGRES to a disposable PostgreSQL admin DSN")
	}
	u, err := url.Parse(admin)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() != "127.0.0.1" || u.Path != "/postgres" {
		t.Fatal("requires loopback administrative PostgreSQL fixture")
	}
	conn, err := pgx.Connect(t.Context(), admin)
	if err != nil {
		t.Fatal(err)
	}
	name := "laravel_upload_" + purpose + "_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := conn.Exec(t.Context(), "CREATE DATABASE "+identifier); err != nil {
		_ = conn.Close(t.Context())
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(ctx, "DROP DATABASE "+identifier); err != nil {
			t.Error(err)
		}
		_ = conn.Close(ctx)
	})
	u.Path = "/" + name
	return u.String()
}
