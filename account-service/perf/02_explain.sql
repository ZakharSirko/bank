-- Експерименти з планами виконання (psql, потрібні \gset і \echo):
--   psql -h localhost -U postgres -d account_db -f perf/02_explain.sql > perf/explain_output.txt
-- Для кожного блоку зафіксуйте: тип вузла, estimated vs actual rows, Buffers, Execution Time.
-- EXPLAIN ANALYZE ВИКОНУЄ запит. Для INSERT/UPDATE/DELETE загортайте в BEGIN ... ROLLBACK.

SELECT id AS some_id FROM accounts OFFSET 500000 LIMIT 1 \gset
SELECT iban AS some_iban FROM accounts OFFSET 400000 LIMIT 1 \gset

\echo '=== Q1. Search by PK (expecting Index Scan using accounts_pkey) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM accounts WHERE id = :'some_id';

\echo '=== Q2. IBAN search via UNIQUE index ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM accounts WHERE iban = :'some_iban';

\echo '=== Q3a. owner_id WITHOUT an index (expecting Parallel Seq Scan) ==='
DROP INDEX idx_accounts_owner_id;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM accounts WHERE owner_id = md5('42')::uuid;

\echo '=== Q3b. The same query with an index (Bitmap Heap Scan or Index Scan) ==='
CREATE INDEX idx_accounts_owner_id ON accounts (owner_id);
ANALYZE accounts;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM accounts WHERE owner_id = md5('42')::uuid;

\echo '=== Q4a. Sorted list without a suitable index (Seq Scan + top-N sort) ==='
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts WHERE status = 'ACTIVE' ORDER BY created_at DESC LIMIT 20;

\echo '=== Q4b. With index (status, created_at DESC): Index Scan without Sort ==='
CREATE INDEX idx_accounts_status_created ON accounts (status, created_at DESC);
ANALYZE accounts;
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts WHERE status = 'ACTIVE' ORDER BY created_at DESC LIMIT 20;

\echo '=== Q5. Typical API query: ownerId + status + sort (before and after the composite index) ==='
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts
WHERE owner_id = md5('42')::uuid AND status = 'ACTIVE'
ORDER BY created_at DESC LIMIT 20;

CREATE INDEX idx_accounts_owner_status_created ON accounts (owner_id, status, created_at DESC);
ANALYZE accounts;
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts
WHERE owner_id = md5('42')::uuid AND status = 'ACTIVE'
ORDER BY created_at DESC LIMIT 20;

\echo '=== Q6. Deep OFFSET pagination: cost increases with the offset. ==='
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts WHERE status = 'ACTIVE' ORDER BY created_at DESC OFFSET 0      LIMIT 20;
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts WHERE status = 'ACTIVE' ORDER BY created_at DESC OFFSET 400000 LIMIT 20;

\echo '=== Q6b. Keyset pagination: time is independent of depth (not yet implemented in the API). ==='
SELECT created_at AS last_created
FROM accounts WHERE status = 'ACTIVE' ORDER BY created_at DESC OFFSET 400000 LIMIT 1 \gset
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM accounts
WHERE status = 'ACTIVE' AND created_at < :'last_created'
ORDER BY created_at DESC LIMIT 20;

\echo '===  Q7. count(*) for totalElements: separate cost for each list query ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT count(*) FROM accounts WHERE status = 'ACTIVE';
EXPLAIN (ANALYZE, BUFFERS) SELECT count(*) FROM accounts WHERE owner_id = md5('42')::uuid;

\echo '=== Q8. Range based on balance: narrow (~0.1%) vs. almost the entire table (~50%) ==='
CREATE INDEX idx_accounts_balance ON accounts (balance);
ANALYZE accounts;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM accounts WHERE balance BETWEEN 100 AND 200;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM accounts WHERE balance BETWEEN 0 AND 50000;

\echo '=== Q9. B-tree vs. BRIN for created_at (data inserted in order): size and plan ==='
CREATE INDEX idx_accounts_created_btree ON accounts USING btree (created_at);
CREATE INDEX idx_accounts_created_brin  ON accounts USING brin  (created_at);
SELECT indexrelid::regclass AS index_name,
       pg_size_pretty(pg_relation_size(indexrelid)) AS size
FROM pg_index WHERE indrelid = 'accounts'::regclass
ORDER BY pg_relation_size(indexrelid) DESC;

\echo '=== Q10. Use of indexes ==='
SELECT indexrelname, idx_scan, pg_size_pretty(pg_relation_size(indexrelid)) AS size
FROM pg_stat_user_indexes WHERE relname = 'accounts'
ORDER BY idx_scan;

\echo '=== Cleaning up experimental indices (indices starting with V1 remain) ==='
DROP INDEX IF EXISTS idx_accounts_status_created,
                     idx_accounts_owner_status_created,
                     idx_accounts_balance,
                     idx_accounts_created_btree,
                     idx_accounts_created_brin;
