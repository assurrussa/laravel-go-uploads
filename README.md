# Laravel Go Uploads

File uploads for Laravel Go. The first driver, [GoUploads](drivers/gouploads),
mounts resumable TUS uploads. It uses Laravel Go v0.2.0 and separate,
pinned GoUploads core and SQL-backend modules, with no dependency on Flint.
This repository does not yet have a tagged release.

## Connect to an existing host

1. Add the usual Laravel `auth.Session[models.User]{}` to Web middleware.
2. Import `github.com/assurrussa/laravel-go-uploads/drivers/gouploads`
   (aliased to `laraveluploads` below). Wrap your user's upload identity in `laraveluploads.SessionActor` and pass
   it as the context builder to `host.NewUploadHandlerWithPolicy`. The
   resolver returns a stable `host.UploadContext.UserUUID` from a trusted
   host record; also pass the existing numeric `UserID` when you use one.
   Use the same UUID already used for that account if there are existing uploads.
   A missing UUID is rejected before bytes are accepted. No identity is read
   from client fields. Keep upload and resume authorization in the GoUploads
   object policy: use `NewUploadHandlerWithPolicy` and check the current user,
   owning scope and draft status on every upload and resume. Mounting routes
   alone does not authenticate arbitrary custom handlers; leave anonymous TUS
   disabled for private uploads.
3. Register the existing GoUploads handler once in your Laravel options:

   ```go
   tus, err := laraveluploads.NewTUS(uploadHandler, laraveluploads.TUSOptions{})
   if err != nil {
       return err
   }
   opts.Packages = append(opts.Packages, tus)
   ```

   By default, TUS is mounted under `/uploads/tus`. Set `Prefix` to choose
   another literal route prefix and `BodyLimit` for the per-request limit.
   Laravel Web middleware (including CSRF) stays in place. A browser client
   sends the native CSRF token on state-changing requests and retains the
   upload URL to resume with HEAD and PATCH after login. The package does
   not mount file listing, reads, deletion or multipart routes.

Migration execution, persistent storage, and startup/shutdown of the Outbox
worker remain explicit. Keep GoUploads' transactional Outbox for finalization:
Laravel Go v0.2.0 queue dispatch after commit is not a replacement for adding
the file and its job in the same transaction. Draft creation, publishing and
private file delivery are owned by the application. The demo's test-only
login is not a production endpoint.

## One database for Laravel Go and GoUploads

| Laravel database | GoUploads data and worker |
| --- | --- |
| PostgreSQL | The existing GoUploads PostgreSQL runtime. For a fresh Laravel deployment, the example uses a separate `gouploads` schema in the same database. |
| MySQL 8.4 | Optional `github.com/assurrussa/gouploads/backends/sqluploads`; namespaced tables in the same database. |
| File-backed SQLite | Same optional backend and namespaced tables; enable WAL and a nonzero busy timeout. |

For MySQL or SQLite, take the host's writer pool (`db.From(ctx).Pool()`).
Run `sqluploads.Migrate(ctx, dialect, pool)` from the deployment's migration step;
then construct `sqluploads.New(sqluploads.Options{Dialect: dialect, Pool: pool,
Storage: storage})`. The runtime prepares GoUploads and its Outbox but does not
start the worker automatically. Use the returned uploader, file repository, and
TUS store to build the handler above; start `Worker.Run` in its own lifecycle.
This does not join existing Eloquent transactions. Do not run migrations or
open a second storage runtime per request.

Use the existing PostgreSQL API for installed PostgreSQL backends. This change
does not migrate existing data to a new schema, change the core version of
Outbox, or replace Laravel's own queue. Application users still choose their
own policy for creating and publishing drafts.

## Acceptance example

`examples/laravel-draft` uses a real loopback HTTP server and Outbox worker.
Each case creates and drops only its own disposable database. Laravel models,
sessions, and GoUploads run on the **same engine and database** per test.
For local uploads, SQLite uses a file so it survives a runtime restart.
Never point these commands at a production database.

```sh
export LARAVEL_UPLOAD_TEST_POSTGRES='postgres://test:test@127.0.0.1:5432/postgres?sslmode=disable'
export LARAVEL_UPLOAD_TEST_MYSQL='mysql://test:test@127.0.0.1:3306/mysql'
export LARAVEL_UPLOAD_TEST_REQUIRE_ALL=1
go test -v -count=1 ./...
```

For S3 coverage, also set `LARAVEL_UPLOAD_TEST_S3_ENDPOINT` (a loopback
endpoint), `LARAVEL_UPLOAD_TEST_S3_BUCKET`, `LARAVEL_UPLOAD_TEST_S3_ACCESS_KEY`,
`LARAVEL_UPLOAD_TEST_S3_SECRET_KEY`, and `LARAVEL_UPLOAD_TEST_REQUIRE_S3=1` for
a disposable private S3-compatible fixture.

The matrix covers native login and CSRF, current draft permissions, resumed
uploads on a new session and runtime, repeated finalization, distinct native
Laravel jobs, a real worker, and authorized private range reads. On S3,
cleanup runs before the worker and must preserve the staging object after
handoff. MySQL and SQLite also exercise concurrent completion and atomic
rollback. The example does not promise browser-managed retries, an existing
database migration, distributed SQLite, or production AWS acceptance.
