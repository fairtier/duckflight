-- Cheap first filter for detect-partition-evolved-deletes.sql: the partition
-- specs the table's current snapshot uses, and whether it has delete manifests.
-- Only a table with more than one spec AND a delete manifest can be affected.
--
-- Set the table on the first line and send the whole file as one statement
-- (variables are per connection). Runs on DuckDB 1.5 and 2.0, with the avro
-- extension loaded (DuckFlight's image bakes it in). Reads the manifest list of
-- the current snapshot and nothing else.
SET VARIABLE tbl = 'lake.default.my_table';
SET VARIABLE manifest_list = (
  SELECT s.manifest_list FROM iceberg_snapshots(getvariable('tbl')) s
  WHERE s.snapshot_id = (
    SELECT metadata."current-snapshot-id"::BIGINT
    FROM iceberg_load_table_response(getvariable('tbl'))));
-- A table with no snapshot has no manifest list, and read_avro needs a file.
SET VARIABLE manifests_sql = CASE WHEN getvariable('manifest_list') IS NULL
  THEN 'SELECT NULL::INTEGER AS partition_spec_id, NULL::INTEGER AS content WHERE false'
  ELSE 'SELECT partition_spec_id, content FROM read_avro(getvariable(''manifest_list''))' END;
SELECT getvariable('tbl') AS table_name,
       count(DISTINCT partition_spec_id) AS partition_specs,
       count(*) FILTER (WHERE content = 1) AS delete_manifests,
       count(DISTINCT partition_spec_id) > 1
         AND count(*) FILTER (WHERE content = 1) > 0 AS check_further
FROM query(getvariable('manifests_sql'));
