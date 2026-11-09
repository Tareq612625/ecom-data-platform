-- Freshness per CDC table: how far behind the store the warehouse is (SLO: p95 < 10 s).
-- Built on bronze so it also works before dbt runs.
CREATE VIEW IF NOT EXISTS dq.cdc_freshness AS
SELECT
    replaceRegexpOne(_table, '_cdc$', '') AS source_table,
    max(fromUnixTimestamp64Milli(ifNull(__source_ts_ms, 0))) AS last_source_change,
    max(_ingested_at) AS last_ingested,
    dateDiff('second', last_source_change, now64(3)) AS seconds_behind_source,
    count() AS change_rows
FROM merge('bronze', '_cdc$')
GROUP BY source_table;
