-- Cheap first filter for detect-partition-evolved-deletes.sql: the partition
-- specs a table's current snapshot uses, and whether it has delete manifests.
-- Only a table with more than one spec AND a delete manifest can be affected.
--
-- Replace lake.default.my_table with the table to check, and send the whole file
-- as one statement (SET VARIABLE is per connection). Needs the avro extension,
-- which DuckFlight's image bakes in. Reads metadata only.
SET VARIABLE manifest_list = (
  SELECT manifest_list FROM iceberg_snapshots('lake.default.my_table')
  ORDER BY sequence_number DESC LIMIT 1);
SELECT count(DISTINCT partition_spec_id) AS partition_specs,
       count(*) FILTER (WHERE content = 1) AS delete_manifests,
       count(DISTINCT partition_spec_id) > 1
         AND count(*) FILTER (WHERE content = 1) > 0 AS check_further
FROM read_avro(getvariable('manifest_list'));
