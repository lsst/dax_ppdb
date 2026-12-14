-- This SQL script exports the changes made to a table since a start time to
-- Parquet files. CHANGES() already returns the _CHANGE_TYPE,
-- _CHANGE_TIMESTAMP and _CHANGE_IS_FOR_UPDATE columns, so they aren't
-- selected again. BigQuery requires overwrite to be true when the folder
-- holds other files, and it keeps the files that don't match the URI.
EXPORT DATA OPTIONS (
  uri = '{uri}',
  format = 'PARQUET',
  compression = 'SNAPPY',
  overwrite = true
) AS
SELECT * EXCEPT (geo_point)
FROM CHANGES(TABLE `{table}`, @start_time, NULL);
