-- Lists the rows that a DuckDB 1.5.x DELETE removed from a partition-evolved
-- Iceberg table and that DuckDB 2.0 shows again: one row per stale delete
-- record. See README, "Upgrading from DuckDB 1.5: partition-evolved tables".
--
-- DuckDB 1.5.x filed every position delete under the partition spec current
-- at the time of the DELETE. Iceberg applies a position delete only to data
-- files of its own spec, which DuckDB 2.0 does, so a delete aimed at a data
-- file written under an earlier spec no longer applies.
--
-- Set the table on the first line and send the whole file as one statement
-- (variables are per connection). Runs on DuckDB 1.5 and 2.0 with the avro
-- extension loaded. Reads the current snapshot's manifest list and delete
-- files, and the data files that stale records name.
--
-- Columns:
--   data_file, pos  the row: its data file and 0-based position in it
--   delete_file     the delete file holding the stale record
--   data_spec, delete_spec  the partition specs that do not match
--   live_now        whether the reader running this script returns the row.
--                   Always false on DuckDB 1.5, which still applies the
--                   record. On 2.0: true until the row is repaired.
--   row_values      the row as the reader returns it, when live_now
--
-- An empty result means the table is not affected.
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
SET VARIABLE stale_files = (
  SELECT coalesce(list(DISTINCT s.data_file), []) FROM (SELECT unnest(getvariable('stale'), recursive := true)) s);
WITH s AS (SELECT unnest(getvariable('stale'), recursive := true)),
live AS (
  FROM query('SELECT filename, file_row_number, t AS row_values FROM ' || getvariable('tbl') || ' t '
             || 'WHERE filename IN (SELECT unnest(getvariable(''stale_files'')))'))
SELECT s.data_file, s.pos, s.delete_file, s.data_spec, s.delete_spec,
       l.filename IS NOT NULL AS live_now, l.row_values
FROM s
LEFT JOIN live l ON l.filename = s.data_file AND l.file_row_number = s.pos
ORDER BY s.data_file, s.pos;
