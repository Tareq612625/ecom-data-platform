-- Warehouse layers (docs/02-data-model.md §8)
CREATE DATABASE IF NOT EXISTS bronze       COMMENT 'Every change row from CDC and every click event, append-only';
CREATE DATABASE IF NOT EXISTS silver       COMMENT 'Current row per primary key (ReplacingMergeTree)';
CREATE DATABASE IF NOT EXISTS gold         COMMENT 'Star schema and business marts (dbt)';
CREATE DATABASE IF NOT EXISTS gold_staging COMMENT 'Write-audit-publish staging for finance tables';
CREATE DATABASE IF NOT EXISTS ext          COMMENT 'Loaded partner files: gateway settlements, courier remittances';
CREATE DATABASE IF NOT EXISTS dq           COMMENT 'Data-quality results, violations and exceptions';
CREATE DATABASE IF NOT EXISTS ml           COMMENT 'Forecasts, scores and model metrics';
