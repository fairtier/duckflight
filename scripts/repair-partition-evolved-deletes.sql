-- Deletes again, through DuckDB 2.0, exactly the rows that
-- detect-partition-evolved-deletes.sql lists: by data file and position, so
-- no row written after the original DELETE can match. See README, "Upgrading
-- from DuckDB 1.5: partition-evolved tables".
--
-- Set the table on the first line AND in the DELETE at the end (a DELETE takes
-- no variable), and send the whole file as one statement. Runs only on DuckDB
-- 2.0 or later: there the rows are live and the new delete is filed under the
-- data file's own spec. On 1.5 the guard below makes it delete nothing.
--
-- Running it again deletes nothing: the repaired rows are no longer live.
-- The stale 1.5 records stay in the table; detect then shows live_now = false.
SET VARIABLE tbl = 'lake.default.my_table';
SET VARIABLE manifest_list = (
  SELECT s.manifest_list FROM iceberg_snapshots(getvariable('tbl')) s
  WHERE s.snapshot_id = (
    SELECT metadata."current-snapshot-id"::BIGINT
    FROM iceberg_load_table_response(getvariable('tbl'))));
-- A table with no snapshot has no manifest list, and read_avro needs a file.
SET VARIABLE manifests_sql = CASE WHEN getvariable('manifest_list') IS NULL
  THEN 'SELECT NULL::VARCHAR AS manifest_path, NULL::INTEGER AS partition_spec_id WHERE false'
  ELSE 'SELECT manifest_path, partition_spec_id FROM read_avro(getvariable(''manifest_list''))' END;
-- Every live file of the current snapshot, with the spec of its manifest.
SET VARIABLE files = (
  SELECT list({'path': m.file_path, 'content': m.content, 'spec': l.partition_spec_id})
  FROM iceberg_metadata(getvariable('tbl')) m
  JOIN query(getvariable('manifests_sql')) l USING (manifest_path)
  WHERE m.status <> 'DELETED');
SET VARIABLE delete_files = (
  SELECT coalesce(list(f.path), [])
  FROM (SELECT unnest(getvariable('files')) AS f)
  WHERE f.content = 'POSITION_DELETES');
-- read_parquet needs at least one file.
SET VARIABLE deletes_sql = CASE WHEN len(getvariable('delete_files')) = 0
  THEN 'SELECT NULL::VARCHAR AS delete_file, NULL::VARCHAR AS file_path, NULL::BIGINT AS pos WHERE false'
  ELSE 'SELECT filename AS delete_file, file_path, pos FROM read_parquet(getvariable(''delete_files''), filename = true)' END;
-- The stale delete records: filed under another spec than the data file they
-- name, so DuckDB 2.0 no longer applies them.
SET VARIABLE stale = (
  WITH f AS (SELECT unnest(getvariable('files'), recursive := true))
  SELECT coalesce(list({'data_file': d.file_path, 'pos': d.pos, 'delete_file': d.delete_file,
                        'data_spec': tf.spec, 'delete_spec': df.spec}), [])
  FROM query(getvariable('deletes_sql')) d
  JOIN f df ON df.path = d.delete_file
  JOIN f tf ON tf.path = d.file_path
  WHERE df.spec <> tf.spec);
DELETE FROM lake.default.my_table
WHERE version() NOT LIKE 'v1.%'
  AND (filename, file_row_number) IN (
    SELECT s.data_file, s.pos FROM (SELECT unnest(getvariable('stale'), recursive := true)) s);
