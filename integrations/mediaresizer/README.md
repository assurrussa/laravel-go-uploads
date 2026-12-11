# Optional Laravel Go Media Resizer integration

This nested module is for GoUploads applications that want optional derivatives.
It does not import Flint, mount routes, migrate tables, or start another worker.
Applications that keep only originals do not import this module.

1. Use `NewGoUploadsClient(endpoint, token)` for Media Resizer. It reuses
   the GoUploads protocol, rejects redirects and other artifact origins, and
   does not send credentials with artifact downloads. A host can alternatively
   supply its own `Client`. Keep tokens in memory, never in job metadata.
2. Construct a `Pipeline` with a server-selected preset and the existing
   GoUploads file repository and its paired transaction runner so file updates
   and Outbox jobs share the Laravel writer transaction. In the Laravel draft
   runtime the file repository implements `host.TransactionRunner`. Supply a
   `ResolveDisk` callback that checks the file's owner and canonical key,
   resolves the configured **private Laravel disk**, and rejects obsolete mappings.
3. Call `Register` on the existing Outbox worker before starting it. Only attach
   `AfterJob(actor)` to a host-authorized opt-in upload strategy. Always serve
   the original independently of optional derivative processing. The worker
   must run with Laravel application scope (see the example below).
4. Return `ReadyDerivative` only after independently authorizing the request
   against the current record. Use the same private disk for delivery. After
   disabling processing, `FindReadyDerivative` still finds a previously committed
   derivative on an authorized file. Use `JobState` with existing Outbox tables.

## Token-only profiles

For a new host integration use `Config.Presets` with unique names and one
`Primary` variant. For example an image can have PNG `preview` and `display`
variants with `Fit: "inside"`, and a video can have an MP4 `compressed` variant.
Configure the Media Resizer jobs URL and API token. New profiles use Bearer
authorization for submission and status reads. Derivative downloads use the
processor's temporary artifact links without attaching the API token.

Register `NotificationMigration()` and `NotificationCredentialMigration()`
with Laravel. Call `EnableNotifications` with the existing Laravel signing key
and available previous signing keys. Mount `ServeNotificationSource` on
GET/HEAD `{base}/source/{attempt}` and `ServeNotificationWebhook` on
POST `{base}/webhook/{attempt}`. The host-generated URLs include scoped proofs.
A callback only schedules a status read. The worker accepts identity and
artifacts from the API and independently polls when the callback is missed.

The persisted attempt UUID is the remote idempotency key. Resizer needs its
durable admission store enabled for authenticated requests. When rotating an
API token, restart the host workers with the same new credential. Active jobs
rotate to a new attempt, while committed files stay available. A late callback
or download cannot publish against a retired attempt.

The host may enqueue an already-authorized file through `Pipeline.Enqueue`
inside its Laravel writer transaction. `ReadyVariants` reads the complete set
from the host file metadata. `BeforeReady` can update a host record in the same
transaction once every configured variant is verified. If the host removes an
original, enqueue its cleanup there and delete it only after commit.

## Legacy single-preset wiring

The pipeline signs only the canonical final Laravel disk key and submits a
stable idempotency key. The processor, not the local Outbox, must deduplicate
repeated submissions. Before enabling this integration, configure every Media
Resizer instance with `MEDIA_ADMISSION_ENABLED=true`, a shared durable admission
store, and authentication with a stable token ID. Retain admission records at
least through the retry horizon and keep the token ID stable while jobs are
pending. Without these conditions, a lost response can result in duplicate
remote work even though the local continuation key is unique. For new uploads, the finalizer supplies an immutable completion
time in its generated after-job. Laravel local URLs are anchored to that time,
not the start of the upload: retries preserve the same signed URL without
persisting it. The local source window is capped at 15 minutes from
finalization; a worker delayed beyond that window cannot read the source, but
the original remains available. Private S3 disks keep native SigV4 presigning.

The same worker registers a distinct admission job for this finalization
contract. Stop or upgrade every original-finalization worker before
activating the updated field strategy, then register the new handler before
creating its jobs. An older original finalizer can enqueue the new admission name without the required time, so a rolling start alone is not safe. Legacy admission
jobs use the previous signing and continuation bytes even if their envelopes
have an additional timestamp, and previously queued poll jobs still run.
Do not regenerate an existing upload's follow-up under the new job name.
Drain in-flight jobs before changing signing configuration. It polls in bounded Outbox continuations, verifies
and spools artifacts before taking a row lock, then reserves and commits the
derivative on the same disk without overwriting the original. Publication
hooks receive metadata only after commit. The application owns permissions,
field bindings, original/derivative download routes and status presentation.

### Wiring at application startup

```go
client, err := mediaresizer.NewGoUploadsClient(endpoint, token)
if err != nil {
    return err
}
pipeline, err := mediaresizer.New(mediaresizer.Config{
    Namespace: "my-application", ProcessorIdentity: endpoint, MediaType: "video",
    Preset: mediaresizer.Preset{
        Name: "compressed", Format: "mp4", Width: 1280, Height: 720, Quality: 82,
    },
    MaxArtifactBytes: 100 << 20, Window: time.Hour,
}, mediaresizer.Dependencies{
    Client: client, Files: files, Transaction: transaction,
    ResolveDisk: resolvePrivateOriginalDisk, ActorID: mapUploadActor,
})
if err != nil {
    return err
}
return pipeline.Register(existingOutboxWorker)
```

Pass `pipeline.AfterJob(actor)` through the selected GoUploads strategy only
after the host authorizes the field and the actor opts in. In the host’s
existing worker entry point, pass the application context instead of starting a
second worker or passing a bare `context.Background()`:

```go
return existingOutboxWorker.Run(app.Context(workerContext))
```

### Durable completion callbacks

Hosts enabling callback delivery register `NotificationMigration()` with their normal Laravel migrations. Before registering the existing worker, call `pipeline.EnableNotifications` with its Laravel writer, that worker and a `NotificationConfig`. Set a stable external base URL, the Laravel signing key (including available previous keys during rotation), and the processor's webhook secret. Mount `pipeline.ServeSource` at GET/HEAD `{base}/source/{attempt}/{proof}` and `pipeline.ServeWebhook` at POST `{base}/webhook/{attempt}`. Raw request bytes are required for HMAC verification. Apply `MaxWebhookBytes` to the webhook route and permit streaming responses on the source route.

New admissions store an operation and its remote idempotency key before submitting. Keep durable admission enabled on every processor. A verified callback enqueues a worker reconciliation. The worker checks the remote job identity and obtains its current artifact. A slower scheduled reconciliation recovers missed callbacks. The queue window applies before processing and the idle window renews on active source reads or observed processing. On a failed operation the host may call `RetryNotification` after authorizing the saved original. The new attempt invalidates the old source and callback. Existing admissions and poll tickets continue to use their published contracts.

The processor must generate signed artifact links with the same origin as its configured jobs API. A callback delivery can succeed while the application correctly refuses a mismatched artifact origin. If artifact delivery remains unavailable throughout the persistence window, a later authorized retry can request a fresh job.

## Verify admission retries

The root `make check` runs `test-mediaresizer-sql`, including callback retry
after an artifact limit change. Run `make test-mediaresizer-sql` from the
repository root to repeat the SQLite tests. Set `MEDIARESIZER_TEST_POSTGRES`
and `MEDIARESIZER_TEST_MYSQL` to disposable databases on `127.0.0.1` to
exercise those engines in the same run.

With a disposable Media Resizer configured as above and listening on loopback,
run from this module:

```sh
go test -tags integration -run '^TestLiveAdmissionResponseAndAckLoss$' -count=1 -v
```

Supply the service's full jobs endpoint as `TEST_MEDIA_RESIZER_ENDPOINT` and
a fixture token as `TEST_MEDIA_RESIZER_TOKEN`. The test drops the first reply
after the processor returns a job ID, then submits twice more to check that
the remote ID is stable and only one continuation is written to the test
registry. This is not a replacement for an end-to-end run with the host’s
real Outbox and storage configuration.

## Migrating an existing Flint #120 configuration

Keep the existing namespace, exact endpoint as `ProcessorIdentity`, preset,
limits, window, and actor ID mapping. The client adapter's `CanonicalSpec` must
return the original GoUploads serialized media payload for the given preset and
media kind with a blank identity and source URL. Legacy Outbox job names,
ticket JSON, strategy version and derivative key format are preserved. For photo and video together, call
`mediaresizer.RegisterProfiles(existingOutboxWorker, photo, video)` once and
select one profile per original through that profile’s `AfterJob`. Do not
register the old handlers alongside these handlers.

This module uses the public host API from GoUploads v0.17.0. It does
not import Flint or require a logging driver.
