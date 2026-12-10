# Optional Laravel Go Media Resizer integration

This nested module is for GoUploads applications that want optional derivatives.
It does not import Flint, mount routes, migrate tables, or start another worker.
Applications that keep only originals do not import this module.

1. Use `NewGoUploadsClient(endpoint, token)` for Media Resizer. It reuses
   the GoUploads protocol, rejects redirects and other artifact origins, and
   does not send credentials with artifact downloads. A host can alternatively
   supply its own `Client`. Keep tokens in memory, never in job metadata.
2. Construct a `Pipeline` with a server-selected preset and the existing
   GoUploads file repository and transaction runner. Supply a `ResolveDisk`
   callback that checks the file's owner and canonical key, resolves the
   configured **private Laravel disk**, and rejects obsolete mappings.
3. Call `Register` on the existing Outbox worker before starting it. Only attach
   `AfterJob(actor)` to a host-authorized opt-in upload strategy. Always serve
   the original independently of optional derivative processing.
4. Return `ReadyDerivative` only after independently authorizing the request
   against the current record. Use the same private disk for delivery. After
   disabling processing, `FindReadyDerivative` still finds a previously committed
   derivative on an authorized file. Use `JobState` with existing Outbox tables.

The pipeline signs only the canonical final Laravel disk key and submits a
stable idempotency identity. Laravel local URLs use an expiry anchored to
the original file's creation time, so a retry reproduces the same signed URL
without putting it in Outbox. A delayed first admission can miss this bounded
source window; the original is still available. Private S3 disks keep native
SigV4 presigning. Drain any already-submitted jobs before changing signing
configuration or replacing a previous implementation. It polls in bounded Outbox continuations, verifies
and spools artifacts before taking a row lock, then reserves and commits the
derivative on the same disk without overwriting the original. Publication
hooks receive metadata only after commit. The application owns permissions,
field bindings, original/derivative download routes and status presentation.

## Wiring at application startup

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
after the host authorizes the field and the actor opts in.

## Migrating an existing Flint #120 configuration

Keep the existing namespace, exact endpoint as `ProcessorIdentity`, preset,
limits, window, and actor ID mapping. The client adapter's `CanonicalSpec` must
return the original GoUploads serialized media payload for the given preset and
media kind with a blank identity and source URL. Legacy Outbox job names,
ticket JSON, strategy version and derivative key format are preserved. Register
one pipeline per worker registry; do not register the old handlers alongside it.

This module uses the public GoUploads host API after #35 and #36. It does
not import Flint or require a logging driver. The GoUploads dependency uses a
public commit until the next stable GoUploads tag is available.
