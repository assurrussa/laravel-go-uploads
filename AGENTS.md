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
