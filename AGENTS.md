# Laravel Go Uploads

- Mission: provide reusable file uploads for Laravel Go without Flint; GoUploads is the first driver.
- Primary scenario: authenticate in Laravel, start an upload to an authorized draft, renew the
  session, resume the same upload URL, and let the existing Outbox worker finalize it.
- Laravel owns sessions, CSRF, authorization policy, file delivery, and draft publication.
  GoUploads owns TUS storage and durable finalization. The adapter only wires routes and actors.
- No implicit migrations, workers, queue replacement, UUID allocation, or draft creation.
- Run the example on Laravel PostgreSQL, MySQL and SQLite, with a separate PostgreSQL
  GoUploads database, on both supported dependency graphs before reporting
  readiness. Exercise authorization, session renewal, restored offsets, and real finalization.
- Do not change the GoUploads core or Flint, publish tags, or add automatic CI under this scope.
