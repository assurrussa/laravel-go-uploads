# Laravel Go Uploads

- Mission: provide reusable file uploads for Laravel Go without Flint; GoUploads is the first driver.
- Primary scenario: authenticate in Laravel, start an upload to an authorized draft, renew the
  session, resume the same upload URL, and let the existing Outbox worker finalize it.
- Laravel owns sessions, CSRF, authorization policy, file delivery, and draft publication.
  GoUploads owns TUS storage and durable finalization. The adapter only wires routes and actors.
- No implicit migrations, workers, queue replacement, UUID allocation, or draft creation.
- Run the example on PostgreSQL, MySQL and SQLite with one database per case,
  and exercise both original storage providers before reporting
  readiness. Exercise authorization, session renewal, restored offsets, and real finalization.
- Do not change the GoUploads core or Flint, publish tags, or add automatic CI under this scope.

## Native-driver follow-up

- A configured Laravel writer connection and transaction own application writes;
  the Outbox producer must reject pool fallback and mismatched connections.
- Keep GoUploads resumable session handling and durable worker recovery. Let
  Laravel's named disk own the final file, including private delivery.
- An isolated proof is not the production integration. To call the combined
  adapter ready, verify real upload metadata and the actual job commit or roll
  back together, resume on restart, and test the native disk on all three SQL
  engines. Keep the previous PR and dependency pins separate.

## Optional Media Resizer integration

- Keep media orchestration in the separate Go module under `integrations/mediaresizer`.
  The upload adapter and examples in original-only mode must not depend on it.
  The integration must not import Flint, start a worker, register routes, or migrate tables.
- The host owns record and actor authorization, profile selection, disk mapping, and file
  delivery. Reuse the host's private Laravel disk and existing Outbox worker. A failure or
  opt-out must not hide or replace the original.
- Repeat admission from the same committed source after its signing clock has advanced.
  Preserve the remote job identity without storing signed URLs or credentials in Outbox.
  Verify committed derivatives remain accessible to authorized readers after disabling processing.
- Before claiming readiness, exercise the existing Laravel draft without Flint in both
  original-only and opt-in modes, and verify the consuming Flint starter on React/Vue,
  SQLite/PostgreSQL/MySQL, and the private local/S3 disks. A final dependency check must
  resolve the published module without a local replace; a scratch test is not a release.
- The same worker must support host-selected image and video profiles while
  original-only uploads remain independent. Test interleaved jobs across a
  restart without changing previously queued ticket bytes or derivative keys.
- Test retry of the transaction callback, replay after a successful commit
  with the processor unavailable, no remote submit after the processing window,
  and malformed Outbox rows on SQLite, PostgreSQL and MySQL. The real processor
  must use durable admission with stable token identity. Verify lost POST reply
  and lost admission ACK separately before calling the integration ready.
