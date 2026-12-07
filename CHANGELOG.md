## 0.2.2 (unreleased)

- Update the PowerSync core extension to [0.5.5](https://github.com/powersync-ja/powersync-sqlite-core/releases/tag/v0.5.5).
  Synced changes to existing rows are now applied as an `UPDATE` instead of a `DELETE` followed by an
  `INSERT`, so they run `UPDATE` triggers on internal `ps_data__` tables and keep their rowid.

## 0.2.1

- Enable `PRAGMA recursive_triggers` on all connections, matching the other PowerSync SDKs.
  `REPLACE` statements now run `DELETE` triggers for the rows they replace.
- Managed tables (the `direct` table option) are now in [beta](https://docs.powersync.com/resources/feature-status).

## 0.2.0

- Update PowerSync SQLite core extension to 0.5.4 ([release notes](https://github.com/powersync-ja/powersync-sqlite-core/releases/tag/v0.5.4)).
- Support [direct tables](https://docs.powersync.com/client-sdks/advanced/performance-optimization#managed-views-vs-managed-tables).
- __Breaking__: Split `BackendConnector` trait into `Authenticator` and `MutationUploader`.
  - `Authenticator` is allowed to cache tokens now, and is informed when a token has expired.
  - Add `SyncOptions::download_only` and `SyncOptions::upload_only` for unidirectional sync.

## 0.1.1

- Add `PriorityStatus`, exposing sync status grouped by priority groups of Sync Streams.

## 0.1.0

- __Breaking__: `PowerSyncEnvironment::custom` now needs a way to spawn async
  tasks. Replace `tokio_timer()` or `async_io_timer()` timers with
  `tokio()` or `async_io()`, respectively.
- Don't mark sync status as connected when connection fails.
- Fix sync client blocking writer for longer than necessary.
- Set cache size and busy timeout on all connections instead of just the writer.
- Add `PowerSyncDatabase::request_checkpoint`, which can be used to "sync now": The checkpoint completes once all source data created before the checkpoint has synced.
- Add `PowerSyncDatabase::disconnect_and_clear` to remove PowerSync data from a database.

## 0.0.7

- Update PowerSync core extension to version 0.5.2.

## 0.0.6

- Skip creating `ps_crud` entries when clearing raw tables.
- Call `upload_data` repeatedly if an upload fails.
- Add `PowerSyncError::upload_error`, which can be used to convert any error into PowerSync errors for
  `upload_data` callbacks.

## 0.0.5

- __Breaking__: Remove the `http-client` crate dependency. Instead, implement the `HttpClient` trait
  from the `powersync` crate directly.
- __Breaking__: The `Timer` passed to `PowerSyncEnvironment` is now a `&'static` reference instead of a `Box`.
- __Breaking__: `LeasedConnection` is a struct instead of a trait now.
- Add `PowerSyncDatabase::watch_all_updates` to emit updates of all changed tables.

## 0.0.4

- Update PowerSync core extension to version 0.4.11.
- Improvements for raw tables:
  - The `put` and `delete` statements are optional now.
  - The `RawTableSchema` struct represents a raw table in the local database, and can be used
    to create triggers forwarding writes to the CRUD upload queue and to infer statements used
    to sync data into raw tables.

## 0.0.3

- Add `PowerSyncDatabase::watch_statement` to get an auto-updating stream of query results.

## 0.0.2

- Configure automated publishing to crates.io.

## 0.0.1

- Initial release.
