# Laravel Go Uploads

File uploads for Laravel Go. The first driver, [GoUploads](drivers/gouploads),
mounts resumable TUS uploads. It uses Laravel Go v0.2.0 and separate,
pinned GoUploads core and SQL-backend modules, with no dependency on Flint.
[v0.1.0](https://github.com/assurrussa/laravel-go-uploads/tree/v0.1.0) is the first published version. Install the driver from your Laravel Go application:

```sh
go get github.com/assurrussa/laravel-go-uploads/drivers/gouploads@v0.1.0
```

## Optional Media Resizer integration

Use the separate [Laravel Go Media Resizer module](integrations/mediaresizer)
to produce derivatives on the host's private disks with its existing Outbox
worker. Ordinary uploads do not import the module. Flint is not required.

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
4. After the last successful PATCH (the offset equals the upload length),
   send `POST <upload-url>/complete` to that same upload URL plus `/complete`,
   with the same session and CSRF protection. This GoUploads endpoint is
   separate from the TUS PATCH: PATCH stores bytes but does not enqueue
   finalization. The first successful completion returns `202 Accepted`
   with the file ID. This acknowledges the queued work, not a file ready to
   serve; the Outbox worker must finish before the application delivers it.
   If you lose the completion response, retry the same completion URL
   instead of uploading the file again.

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

### Host-owned Laravel transactions and final disks (opt-in)

The opt-in final-disk bridge is for GoUploads OriginalOnly with a **local TUS
spool**. Allow GoUploads to own private staging and point the final adapter
to a Laravel disk. Pass the same resolved prefix (for example,
`uploadConfig.Public.Prefix`) to `NewFinalDisk`; do not configure a second
prefix for the disk adapter. Use a canonical prefix such as
`media/product-photos` (lowercase, no spaces or repeated or edge hyphens).
The adapter rejects a noncanonical prefix at startup and refuses any final
write outside the configured namespace rather than sending it to the spool.
A private disk's
URL should be issued by the Laravel application, not persisted by the adapter.
The bridge does not replace distributed S3 TUS sessions or their multipart
coordination; an S3 final disk does not imply S3 staging.

The Laravel transaction producer stages a normal Outbox job via the existing
backend's insert logic. It needs an explicit Outbox table, distinct from native
Laravel `jobs`, and refuses writes without the configured connection's current
transaction. Its job ID is provisional until the application commits. The
producer never starts a worker. The native example wires it to the existing
GoUploads metadata repository through `HostTransaction` and `HostReader`.
`HostReader` uses this connection's primary for current upload metadata even
when the host configures read replicas.

For MySQL, set READ COMMITTED on the selected Laravel connection using
`config.Connection.Init` instead of changing the database server default:

```go
config.Connection{
    URL: mysqlURL,
    Init: []string{"SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED"},
}
```

Laravel applies the initializer on each physical connection in this named
pool, including any configured read replicas. Use its writer for all business
writes that must commit together with the file metadata and Outbox job; review
other consumers of that configured connection before changing its default
isolation level.

The local TUS spool and the worker keep their
existing lifecycle. The PostgreSQL example opens its pgx worker only when the
consumer is started, not on the request-only path. S3 multipart staging and
per-file diagnostic job associations are not part of this integration.

Mount persistent private storage for GoUploads' local staging, including
`<Local.Root>/tmp/tus`, and make the staging files readable by the upload
worker. Keep that volume when replacing a web process. A final disk on S3
does not make the local spool durable or shared across independent replicas.

### One photo checksum, two queue entry points

The draft example can compute a SHA-256 checksum of the finalized original on
the private Laravel disk. The operation reads the file record and stores one
row keyed by file ID. Redelivery through either queue converges on the same
row without creating duplicate metadata. There is no external image tool or
transcoding dependency. Choose **one** route for this operation:

- **Laravel Queue:** register the typed job in `laravel.Options.Jobs`. The
  application dispatches it when it publishes the draft with the finalized
  photo. The typed Laravel job serializes `file_id` inside Laravel's queue
  envelope. On Laravel Go v0.2.0, dispatch inside that transaction runs after
  commit and is skipped on rollback. This is not an atomic database outbox:
  a queue publish failure after commit does not undo publication.
- **GoUploads AfterJobs:** return the job from the upload strategy's
  `GetAfterJobs` and register the matching adapter on the existing Outbox
  worker. Its native after-process payload carries `fileId` and optional
  `meta`; the adapter checks the event and reads the authoritative file
  key from the repository, not from metadata. GoUploads inserts the
  after-job in the same writer transaction as
  file finalization. No separate Laravel Queue dispatch is needed. This runs
  on upload finalization, so it does not wait for the draft to be published.

See [the operation and adapters](examples/laravel-draft/after_jobs.go) and
[the end-to-end example](examples/laravel-draft/after_jobs_test.go). Run
`go test -count=1 -v ./examples/laravel-draft -run '^TestDraftPhotoChecksum$'`
against SQLite, or set the disposable PostgreSQL and MySQL fixture URLs listed
above for the full matrix. The example uses the existing local TUS spool and
final local disk; the operation addresses Laravel's configured disk, not the
spool. It does not register jobs or change configuration for library users.
This is an OriginalOnly example; it neither enables nor changes the existing
Media Resizer pipeline.

#### A Laravel job can conditionally dispatch another Laravel job

A typed Laravel job can persist optional application settings as job fields.
In the [worker example](examples/laravel-draft/queue_followup_test.go), the
parent's `Handle` validates those settings, completes its business operation,
and calls `queue.Dispatch` for a registered child only when enabled. The same
native worker processes both jobs. Missing, disabled, or invalid settings
and failed operations never enqueue a child.

```sh
go test -count=1 -v ./examples/laravel-draft -run '^TestLaravelWorkerDispatchesMetadataFollowup$'
```

This is application logic, independent of the GoUploads `GetAfterJobs` hook.
It does not make the business write and child dispatch atomic. If they must
survive a process failure together, record the follow-up in a transactional
outbox and make processing idempotent.
