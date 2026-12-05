-- Reference Cloud Spanner DDL for Buildbarn's SpannerBlobAccess backend.
--
-- Buildbarn does not create or alter Spanner tables at startup. Apply this
-- schema (adjusting table names and ROW DELETION POLICY intervals as needed)
-- using gcloud, Terraform, or your preferred migration tooling before starting
-- bb_storage.
--
-- Notes:
--   - Configure expiration_time in SpannerBlobAccessConfiguration to be <=
--     the table's ROW DELETION POLICY interval (accounting for Spanner's
--     asynchronous TTL compaction lag of up to ~72 hours).
--   - Do NOT add a secondary index on LastAccessTime: indexing monotonically
--     increasing timestamps creates write hotspots in Cloud Spanner, and
--     Spanner's native ROW DELETION POLICY does not require one.
--   - Additional Buildbarn storage types (ICAS, ISCC, FSAC) use the exact same
--     three-column schema with their own table names (e.g., ICAS_Blobs,
--     ISCC_Blobs, FSAC_Blobs).

-- Chunk Storage (CS)
CREATE TABLE CS_Blobs (
  Key STRING(MAX) NOT NULL,
  LastAccessTime TIMESTAMP NOT NULL,
  Data BYTES(MAX) NOT NULL,
) PRIMARY KEY (Key),
ROW DELETION POLICY (OLDER_THAN(LastAccessTime, INTERVAL 14 DAY));

-- Chunk Mapping Storage (CMS)
CREATE TABLE CMS_Blobs (
  Key STRING(MAX) NOT NULL,
  LastAccessTime TIMESTAMP NOT NULL,
  Data BYTES(MAX) NOT NULL,
) PRIMARY KEY (Key),
ROW DELETION POLICY (OLDER_THAN(LastAccessTime, INTERVAL 14 DAY));

-- Action Cache (AC)
CREATE TABLE AC_Blobs (
  Key STRING(MAX) NOT NULL,
  LastAccessTime TIMESTAMP NOT NULL,
  Data BYTES(MAX) NOT NULL,
) PRIMARY KEY (Key),
ROW DELETION POLICY (OLDER_THAN(LastAccessTime, INTERVAL 14 DAY));
