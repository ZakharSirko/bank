-- Пошук вузьких місць на боці PostgreSQL.
-- Потрібен docker-compose.perf.yml. Один раз: CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
-- Перед навантаженням: SELECT pg_stat_statements_reset();

-- 1. Top queries by total time
SELECT calls,
       round(total_exec_time::numeric, 1) AS total_ms,
       round(mean_exec_time::numeric, 2)  AS mean_ms,
       round(max_exec_time::numeric, 1)   AS max_ms,
       rows,
       left(query, 100)                   AS query
FROM pg_stat_statements
ORDER BY total_exec_time DESC
LIMIT 10;

-- 2. Cache hit ratio: should be > 99% for hot data.
SELECT relname, heap_blks_hit, heap_blks_read,
       round(100.0 * heap_blks_hit / nullif(heap_blks_hit + heap_blks_read, 0), 2) AS hit_pct
FROM pg_statio_user_tables
WHERE relname = 'accounts';

-- 3. Seq Scan vs. Index Scan: if seq_scan increases under load, an index is missing.
SELECT relname, seq_scan, seq_tup_read, idx_scan, idx_tup_fetch, n_live_tup, n_dead_tup
FROM pg_stat_user_tables
WHERE relname = 'accounts';

-- 4. What connections are waiting for (perform under load)
SELECT state, wait_event_type, wait_event, count(*)
FROM pg_stat_activity
WHERE datname = 'account_db'
GROUP BY 1, 2, 3
ORDER BY count(*) DESC;

-- 5. Unused indexes
SELECT indexrelname, idx_scan, pg_size_pretty(pg_relation_size(indexrelid)) AS size
FROM pg_stat_user_indexes
WHERE schemaname = 'public' AND idx_scan = 0 AND indexrelname NOT LIKE '%_pkey';
