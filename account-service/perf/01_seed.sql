-- 1 000 000 accounts: ~100 000 owners (~10 accounts each), currencies 80/10/10,
-- statuses ~90% ACTIVE / ~8% BLOCKED / 2% CLOSED.
-- Run: psql -h localhost -U postgres -d account_db -f perf/01_seed.sql
-- WARNING: empties the accounts table.
TRUNCATE TABLE accounts;

INSERT INTO accounts (id, owner_id, iban, currency, name, balance, daily_limit,
                      status, created_at, updated_at, version)
SELECT gen_random_uuid(),
       md5((i % 100000)::text)::uuid,
       'UA' || lpad(i::text, 27, '0'),
       CASE WHEN i % 10 < 8 THEN 'UAH' WHEN i % 10 = 8 THEN 'USD' ELSE 'EUR' END,
       'acc-' || i,
       round((random() * 100000)::numeric, 4),
       NULL,
       CASE WHEN i % 50 = 0 THEN 'CLOSED' WHEN i % 12 = 0 THEN 'BLOCKED' ELSE 'ACTIVE' END,
       now() - make_interval(secs => i),
       now() - make_interval(secs => i),
       0
FROM generate_series(1, 1000000) AS i;

ANALYZE accounts;



SELECT count(*) AS total,
       count(DISTINCT owner_id) AS owners,
       pg_size_pretty(pg_table_size('accounts'))   AS table_size,
       pg_size_pretty(pg_indexes_size('accounts')) AS indexes_size
FROM accounts;
