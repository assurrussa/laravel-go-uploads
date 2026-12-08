package probe //nolint:testpackage // Reuses the integration fixture and runtime.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/assurrussa/gouploads/host"
	"github.com/google/uuid"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"

	laraveluploads "github.com/assurrussa/laravel-go-uploads/drivers/gouploads"
)

func TestNativeTUSCompleteRollbackAndRetry(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "sqlite"} {
		t.Run(engine, func(t *testing.T) { testNativeTUSCompleteRollback(t, engine) })
	}
}

func testNativeTUSCompleteRollback(t *testing.T, engine string) {
	t.Helper()
	dsn := nativeHostDSN(t, engine, isolatedHostDB(t, engine))
	conn, err := db.Open(nativeDBConfig(engine, dsn), postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}

	var armed atomic.Bool
	probe := make(chan error, 1)
	rollback := errors.New("cancel native TUS completion immediately before commit")
	native := laraveluploads.HostTransaction(conn)
	inject := func(ctx context.Context, callback func(context.Context, host.SQLExecutor) error) error {
		return native(ctx, func(ctx context.Context, exec host.SQLExecutor) error {
			if err := callback(ctx, exec); err != nil || !armed.CompareAndSwap(true, false) {
				return err
			}
			// Real HTTP finalization already wrote both rows; fail while the transaction can still roll back.
			_, err := nativeCompletionPair(ctx)
			probe <- err
			return rollback
		})
	}
	ctx := t.Context()
	root := t.TempDir()
	writer := nativeUploadWriter{conn: conn, transaction: inject}
	u, _, closeUploads, err := newLaravelOwnedUploadsWithWriter(ctx, writer, dsn, engine, "", localStorage(root), nil, true)
	if err != nil {
		closeLaravelFixtureDB(conn)
		t.Fatal(err)
	}
	defer closeUploads()
	opts := options(root, crypt.GenerateKey(crypt.AES256CBC), dsn, "cookie", config.LocalDisk{Root: root}, u)
	opts.DB = conn
	app, err := laravel.New(opts)
	if err != nil {
		closeLaravelFixtureDB(conn)
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(app)
	defer server.Close()

	appCtx := app.Context(ctx)
	password := uuid.NewString()
	product := prepareDraft(t, appCtx, engine, password, opts)
	owner, other := newClient(t), newClient(t)
	owner.login(t, server.URL, "owner@example.test", password)
	other.login(t, server.URL, "other@example.test", password)
	upload, length := readyNativeCompletion(t, owner, server.URL, product.ID)

	requireNativeCount(t, appCtx, "gouploads_files", 0)
	requireNativeCount(t, appCtx, nativeUploadJobs, 0)
	armed.Store(true)
	owner.call(t, server.URL, "POST", upload+"/complete", nil, nil, http.StatusInternalServerError)
	select {
	case err := <-probe:
		if err != nil {
			t.Fatalf("expected real file and matching finalization job before rollback: %v", err)
		}
	default:
		t.Fatal("request did not reach the pre-commit rollback point")
	}
	requireNativeCount(t, appCtx, "gouploads_files", 0)
	requireNativeCount(t, appCtx, nativeUploadJobs, 0)
	owner.requireUploadOffset(t, server.URL, upload, length)

	fileID := completeUpload(t, owner, other, server.URL, upload)
	requireNativeCount(t, appCtx, "gouploads_files", 1)
	requireQueuedUpload(t, appCtx, u, engine, fileID, product.ID, true)
	if actual, err := nativeCompletionPair(appCtx); err != nil || actual != fileID {
		t.Fatalf("retry and replay: receipt file %d, queued file %d (%v)", fileID, actual, err)
	}
}

func readyNativeCompletion(t *testing.T, owner client, base string, draftID int64) (string, int) {
	t.Helper()
	data, err := base64.StdEncoding.DecodeString(
		"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAACklEQVR4nGNgAAAAAgABSK+kcQAAAABJRU5ErkJggg==",
	)
	if err != nil {
		t.Fatal(err)
	}
	metadata := encodeMetadata([][2]string{
		{"filename", "product.png"},
		{"entity_type", string(draftObject)},
		{"entity_id", strconv.FormatInt(draftID, 10)},
		{"context", "draft-photo"},
		{"file_type", "image"},
		{"skip_resize", "true"},
	})
	const tusPath = "/uploads/tus"
	header := http.Header{"Upload-Length": {strconv.Itoa(len(data))}, "Upload-Metadata": {metadata}}
	location := owner.call(t, base, "POST", tusPath, header, nil, http.StatusCreated).header.Get("Location")
	upload, err := url.Parse(location)
	if err != nil || !strings.HasPrefix(upload.Path, tusPath+"/") {
		t.Fatalf("unexpected upload location %q (%v)", location, err)
	}
	chunk := http.Header{"Content-Type": {"application/offset+octet-stream"}, "Upload-Offset": {"0"}}
	owner.call(t, base, "PATCH", upload.Path, chunk, data, http.StatusNoContent)
	return upload.Path, len(data)
}

func nativeCompletionPair(ctx context.Context) (int64, error) {
	var name, payload string
	conn := db.From(ctx)
	if err := conn.QueryRowContext(ctx, "SELECT name, payload FROM gouploads_jobs").Scan(&name, &payload); err != nil {
		return 0, err
	}
	var job struct {
		FileID int64 `json:"fileId"`
	}
	if name != "finalize_original_file" {
		return 0, fmt.Errorf("unexpected Outbox job %q", name)
	}
	if err := json.Unmarshal([]byte(payload), &job); err != nil {
		return 0, fmt.Errorf("decode finalization job: %w", err)
	}
	var file int64
	if err := conn.QueryRowContext(ctx, "SELECT id FROM gouploads_files").Scan(&file); err != nil {
		return 0, err
	}
	if file <= 0 || file != job.FileID {
		return 0, fmt.Errorf("mismatched file %d and finalization job file %d", file, job.FileID)
	}
	return file, nil
}
