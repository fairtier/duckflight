-- Rows that a DuckDB 1.5.x DELETE removed from a partition-evolved Iceberg table
-- and that DuckDB 2.0 shows again. See README, "Partition-evolved tables with
-- DuckDB 1.5 deletes".
--
-- DuckDB 1.5.x recorded every position-delete file under the partition spec
-- current at the time of the DELETE. Iceberg applies a position delete only to
-- data files of its own spec, which DuckDB 2.0 does, so a delete aimed at a data
-- file written under an earlier spec no longer applies.
--
-- Replace lake.default.my_table (three places), and send the whole file as one
-- statement (SET VARIABLE is per connection). Runs on DuckDB 1.5 and 2.0. Reads
-- the manifest list and the delete files, never the data files.
--
-- rows_that_come_back counts delete records whose spec differs from the spec of
-- the data file they name. A table repaired by deleting the rows again through
-- DuckDB 2.0 still counts them: the stale records stay in the table.
SET VARIABLE manifest_list = (
  SELECT manifest_list FROM iceberg_snapshots('lake.default.my_table')
  ORDER BY sequence_number DESC LIMIT 1);
SET VARIABLE files = (
  SELECT list({'path': m.file_path, 'content': m.content, 'spec': l.partition_spec_id})
  FROM iceberg_metadata('lake.default.my_table') m
  JOIN read_avro(getvariable('manifest_list')) l USING (manifest_path)
  WHERE m.status <> 'DELETED');
SET VARIABLE delete_files = (
  SELECT coalesce(list(f.path), [])
  FROM (SELECT unnest(getvariable('files')) AS f)
  WHERE f.content = 'POSITION_DELETES');
WITH f AS (SELECT unnest(getvariable('files'), recursive := true)),
d AS (
  SELECT filename AS delete_file, file_path AS target
  FROM read_parquet(getvariable('delete_files'), filename = true))
SELECT 'lake.default.my_table' AS table_name,
       count(*) FILTER (WHERE df.spec <> tf.spec) AS rows_that_come_back,
       count(*) AS delete_records,
       count(DISTINCT d.delete_file) FILTER (WHERE df.spec <> tf.spec) AS mismatched_delete_files
FROM d
JOIN f df ON df.path = d.delete_file
JOIN f tf ON tf.path = d.target;
