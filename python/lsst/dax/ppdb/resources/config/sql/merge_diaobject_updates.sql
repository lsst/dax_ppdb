-- Apply DiaObject updates from the latest-only updates table. Each update
-- names the DiaObject version by diaObjectId and validityStartMjdTai, so it
-- is applied only to that version. An update that matches no version is an
-- error: the INSERT clause only evaluates ERROR(), which fails the statement
-- before anything is written.
MERGE `{target_dataset}.{target_table}` T
USING (
  WITH patch AS (
    SELECT
      INT64(record_id.diaObjectId) AS diaObjectId,
      FLOAT64(record_id.validityStartMjdTai) AS validityStartMjdTai,

      ANY_VALUE(
        CASE WHEN field_name = 'validityEndMjdTai'
             THEN CAST(JSON_VALUE(value_json) AS FLOAT64)
        END
      ) AS validityEndMjdTai_value,
      COUNTIF(field_name = 'validityEndMjdTai') > 0 AS validityEndMjdTai_present,

      ANY_VALUE(
        CASE WHEN field_name = 'nDiaSources'
             THEN CAST(JSON_VALUE(value_json) AS INT64)
        END
      ) AS nDiaSources_value,
      COUNTIF(field_name = 'nDiaSources') > 0 AS nDiaSources_present

    FROM `{updates_table}`
    WHERE table_name = 'DiaObject'
      AND field_name IN ('validityEndMjdTai', 'nDiaSources')
    GROUP BY diaObjectId, validityStartMjdTai
  )
  SELECT * FROM patch
) P
ON T.diaObjectId = P.diaObjectId
   AND T.validityStartMjdTai = P.validityStartMjdTai
WHEN MATCHED THEN
UPDATE SET
  validityEndMjdTai = IF(P.validityEndMjdTai_present, P.validityEndMjdTai_value, T.validityEndMjdTai),
  nDiaSources       = IF(P.nDiaSources_present AND P.nDiaSources_value IS NOT NULL, P.nDiaSources_value, T.nDiaSources)
WHEN NOT MATCHED BY TARGET THEN
INSERT (diaObjectId) VALUES (
  ERROR(FORMAT(
    'DiaObject update matches no row: diaObjectId=%d, validityStartMjdTai=%t',
    P.diaObjectId, P.validityStartMjdTai
  ))
);
