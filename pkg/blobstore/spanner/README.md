# Cloud Spanner Storage Backend (`SpannerBlobAccess`)

`SpannerBlobAccess` is a generic `blobstore.BlobAccess[T]` implementation backed by Google Cloud Spanner. It can be used for any Buildbarn storage type (`CS`, `CMS`, `AC`, `ICAS`, `ISCC`, `FSAC`).

## Schema Setup

Buildbarn does **not** automatically create or migrate Spanner tables at startup, so workloads only need data-plane IAM permissions (e.g., `roles/spanner.databaseUser`) rather than Database Admin permissions.

Create one table per store using [`schema.sql`](schema.sql) as a template (for example, `CS_Blobs`, `CMS_Blobs`, `AC_Blobs`):

```sql
CREATE TABLE CS_Blobs (
  Key STRING(MAX) NOT NULL,
  LastAccessTime TIMESTAMP NOT NULL,
  Data BYTES(MAX) NOT NULL,
) PRIMARY KEY (Key),
ROW DELETION POLICY (OLDER_THAN(LastAccessTime, INTERVAL 14 DAY));
```

### Schema Guidelines

- **No secondary index on `LastAccessTime`:** Indexing monotonically increasing timestamps creates write hotspots in Cloud Spanner. Spanner's native `ROW DELETION POLICY` reaps expired rows asynchronously during distributed compaction without needing an index.
- **Logical expiration vs. TTL interval:** Because Spanner's `ROW DELETION POLICY` deletes expired rows asynchronously (with up to ~72 hours of compaction lag), `SpannerBlobAccess` enforces `expiration_time` logically on `Get()` and `FindMissing()`. Configure `expiration_time <=` the table's `ROW DELETION POLICY` interval.
- **Refresh interval:** Configure `minimum_refresh_interval` (recommended: `expiration_time / 2`) to achieve two-arena LRU retention without refreshing `LastAccessTime` on every hot read.

## Chunk Size Limit (10 MiB)

Cloud Spanner limits `BYTES(MAX)` columns to **10 MiB** (`10,485,760` bytes) per column value. When using `SpannerBlobAccess` for Chunk Storage (`CS`), configure `chunking_parameters` with `2 * min_chunk_size_bytes - 1 <= 10 MiB` (recommended: `min_chunk_size_bytes` of 1–2 MiB) so that every RepMaxCDC chunk fits inside Spanner natively.

## IAM & Metrics

- Grant the workload `roles/spanner.databaseUser` on the target Spanner database.
- Set `disable_native_metrics: true` if the workload IAM role does not grant `monitoring.timeSeries.create` for Cloud Spanner's client-side OpenTelemetry metrics export.
