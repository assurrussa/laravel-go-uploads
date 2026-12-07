# Laravel Go Uploads

File uploads for Laravel Go. The first driver, [GoUploads](drivers/gouploads),
mounts resumable TUS uploads. It uses Laravel Go v0.2.0 and GoUploads v0.15.2,
with no dependency on Flint. This repository does not yet have a tagged release.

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

## Database boundaries

| Storage | Where it lives |
| --- | --- |
| Laravel app models and database sessions | PostgreSQL, MySQL or SQLite |
| GoUploads TUS state, metadata and transactional Outbox | PostgreSQL, independent of the Laravel application database |
| File bytes | GoUploads storage; the example uses a private local disk |

Outbox itself has MySQL, SQLite and PostgreSQL backends. The existing
GoUploads runtime uses PostgreSQL for its own storage and transaction boundary.
Changing the Laravel database or choosing another Outbox backend elsewhere in
the app does not switch the GoUploads backend.

## Acceptance example

`examples/laravel-draft` uses a real loopback HTTP server and the genuine
Outbox worker. Each test creates and drops only its own disposable databases,
with distinct databases even when Laravel and GoUploads both use PostgreSQL.
SQLite uses a file so it survives a runtime restart. Use Go 1.27.4 with isolated
PostgreSQL and MySQL roles permitted to create and drop fixture databases.
Do not point the tests at a production database.

```sh
export LARAVEL_UPLOAD_TEST_POSTGRES='postgres://test:test@127.0.0.1:5432/postgres?sslmode=disable'
export LARAVEL_UPLOAD_TEST_MYSQL='mysql://test:test@127.0.0.1:3306/mysql'
export LARAVEL_UPLOAD_TEST_REQUIRE_ALL=1
go test -v -count=1 ./...
go test -v -count=1 -modfile=outbox17.mod ./...
```

Both dependency graphs exercise each Laravel database with cookie and
database-backed sessions. In the database-session variant Laravel invalidates
a live session and rejects its old cookie. A fresh login as the same user
resumes the same upload URL from the stored offset; another account or an
owner who no longer has draft access cannot resume. After enqueue and runtime
rebuild the real Outbox worker finalizes the upload. Laravel serves the
authorized file, including byte ranges, and publication keeps the same row ID
and attachment key. This does not assert S3, browser-side retries, clustered
deployment or an in-place Outbox upgrade.
