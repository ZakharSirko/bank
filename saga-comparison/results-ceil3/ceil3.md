## Стеля пропускної здатності, переказів/с

| Версія | R3: середнє (повт. 1 / 2) | R4 | Зміна |
|---|---|---|---|
| v1 | 377.7 (385.3 / 370.0) | **449.9** (при 600/с) | +19 % |
| v2 | 380.6 (385.8 / 375.5) | **425.6** (при 600/с) | +12 % |
| v3 RASS-TS | 423.9 (400.1 / 447.6) | **545.0** (при 600/с) | +29 % |

**За рівнями навантаження** (R3 - середнє двох повторень; завершено/с; p50 / p95, мс; 429; CPU сума, %):

| Версія | Навантаження/с | Завершено/с | p50 / p95, мс | 429 | CPU сума, % |
|---|---|---|---|---|---|
| v1 | 400 | 365.4 → 373.1 | 836 / 1538 → 612 / 1577 | 4 → 5 % | 938 → 1200 |
| v1 | 500 | 377.7 → 413.6 | 982 / 1822 → 884 / 1404 | 22 → 15 % | 1040 → 861 |
| v1 | 600 | 341.0 → 449.9 | 1278 / 2378 → 796 / 1184 | 40 → 23 % | 949 → 1171 |
| v1 | 700 | — → 411.3 | — / — → 1029 / 1752 | — → 39 % | — → 1203 |
| v2 | 400 | 380.6 → 384.6 | 606 / 1540 → 493 / 1610 | 1 → 3 % | 1062 → 1186 |
| v2 | 500 | 368.8 → 401.8 | 1117 / 2017 → 981 / 1731 | 23 → 16 % | 940 → 788 |
| v2 | 600 | 359.8 → 425.6 | 1251 / 2147 → 933 / 1863 | 37 → 25 % | 934 → 989 |
| v2 | 700 | — → 386.3 | — / — → 1076 / 2391 | — → 42 % | — → 966 |
| v3 RASS-TS | 400 | 394.4 → 397.5 | 303 / 899 → 213 / 406 | 0 → 0 % | 990 → 1127 |
| v3 RASS-TS | 500 | 403.9 → 493.5 | 793 / 1596 → 305 / 495 | 17 → 0 % | 948 → 746 |
| v3 RASS-TS | 600 | 423.9 → 545.0 | 861 / 1583 → 528 / 1296 | 27 → 8 % | 947 → 1039 |
| v3 RASS-TS | 700 | — → 544.7 | — / — → 628 / 1207 | — → 21 % | — → 996 |

**CPU усіх контейнерів на один завершений переказ, мс** (R3 → R4):

| Версія | Навантаження/с | CPU-мс на переказ |
|---|---|---|
| v1 | 400 | 25.7 → 32.2 |
| v1 | 500 | 27.5 → 20.8 |
| v2 | 400 | 27.9 → 30.8 |
| v2 | 500 | 25.5 → 19.6 |
| v3 RASS-TS | 400 | 25.1 → 28.3 |
| v3 RASS-TS | 500 | 23.5 → 15.1 |

**Інваріант грошей R4** (баланси + незгорнуті − депозити; активних резервів):

| Версія | Різниця | Резервів | ERROR у логах |
|---|---|---|---|
| v1 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| v2 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| v3 RASS-TS | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |

## A/B трасування (v3 RASS-TS, та сама збірка, 1 повторення)

| Трасування | Навантаження/с | Завершено/с | p50 / p95, мс | 429 | CPU сума, % | CPU-мс на переказ |
|---|---|---|---|---|---|---|
| 100 % | 500 | 464.5 | 586 / 1499 | 5.2 % | 805 | 17.3 |
| 100 % | 600 | 424.3 | 820 / 2205 | 26.5 % | 1058 | 24.9 |
| 10 % | 500 | 466.6 | 428 / 1107 | 5.2 % | 783 | 16.8 |
| 10 % | 600 | 510.6 | 608 / 1390 | 8.0 % | 963 | 18.9 |

**WAL на виклик запиту, байт (transfer-db, v3 при 500/с)**:

| Запит | до | fillfactor 70 |
|---|---|---|
| `insert into transfers (amount,attempts,command_round,completed_at,crea` | 1160 | 1176 |
| `SELECT * FROM outbox_events WHERE published_at IS NULL AND mod(hashtex` | 1048 | 1236 |
| `insert into outbox_events (created_at,event_id,event_type,message_key,` | 889 | 890 |
| `SELECT id FROM transfers WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$` | 846 | 789 |
| `update transfers set attempts=$1,command_round=$2,completed_at=$3,deci` | 748 | 707 |
| `SELECT id FROM transfers WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ` | 629 | 599 |

**WAL на виклик запиту, байт (account-db, v3 при 500/с)**:

| Запит | до | fillfactor 70 |
|---|---|---|
| `insert into outbox_events (aggregate_id,aggregate_type,created_at,even` | 751 | 749 |
| `SELECT * FROM outbox_events WHERE published_at IS NULL AND (not_before` | 581 | 695 |
| `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8) ORDER BY` | 577 | 626 |
| `update outbox_events set published_at=$1,traceparent=$2 where id=$3` | 521 | 350 |
| `insert into ledger_entries (account_id,amount,applied_at,balance_after` | 520 | 520 |
| `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6) ORDER BY id FO` | 429 | 480 |

**Витрати БД на переказ при 500/с** (різниця лічильників pg_stat_database і pg_stat_wal за фазу / переказів):

| Серія | Версія | БД | Коміти | Вставлено рядків | Оновлено рядків | WAL, КБ | fsync WAL |
|---|---|---|---|---|---|---|---|
| до fillfactor | v3 RASS-TS | transfer-db | 3.40 | 11.9 | 8.0 | 12.5 | 0.32 |
| до fillfactor | v3 RASS-TS | account-db | 1.01 | 8.8 | 8.8 | 8.3 | 0.33 |
| до fillfactor | v3 RASS-TS | fraud-db | 2.10 | 3.4 | 1.0 | 2.0 | 0.35 |
| fillfactor 70 | v3 RASS-TS | transfer-db | 3.23 | 11.8 | 8.0 | 11.5 | 0.28 |
| fillfactor 70 | v3 RASS-TS | account-db | 0.91 | 8.8 | 8.8 | 7.6 | 0.28 |
| fillfactor 70 | v3 RASS-TS | fraud-db | 2.00 | 3.4 | 1.0 | 1.9 | 0.32 |
| R4 (усі зміни) | v1 | transfer-db | 3.92 | 16.0 | 10.0 | 15.1 | 0.36 |
| R4 (усі зміни) | v1 | account-db | 1.20 | 10.8 | 9.8 | 9.0 | 0.36 |
| R4 (усі зміни) | v1 | fraud-db | 2.21 | 3.4 | 1.0 | 2.0 | 0.37 |
| R4 (усі зміни) | v2 | transfer-db | 3.41 | 13.1 | 7.0 | 11.5 | 0.37 |
| R4 (усі зміни) | v2 | account-db | 1.09 | 11.1 | 9.9 | 9.9 | 0.36 |
| R4 (усі зміни) | v2 | fraud-db | 2.12 | 3.4 | 1.0 | 2.2 | 0.37 |
| R4 (усі зміни) | v3 RASS-TS | transfer-db | 3.79 | 12.1 | 8.1 | 11.5 | 0.30 |
| R4 (усі зміни) | v3 RASS-TS | account-db | 1.17 | 8.9 | 8.8 | 7.6 | 0.31 |
| R4 (усі зміни) | v3 RASS-TS | fraud-db | 2.30 | 3.4 | 1.0 | 2.0 | 0.31 |

## Чого чекають з'єднання БД у R4 (500/с; середнє за зразок)

| Стан / очікування | transfer-db, v1 | transfer-db, v2 | transfer-db, v3 RASS-TS | account-db, v1 | account-db, v2 | account-db, v3 RASS-TS |
|---|---|---|---|---|---|---|
| Client: ClientRead | 0.6 | 0.5 | 0.5 | 0.2 | 0.8 | 0.5 |
| IO: WALInitSync | 0.0 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 |
| IO: WALInitWrite | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 |
| LWLock: BufferContent | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 |
| Lock (замок рядка) | 0.0 | 0.0 | 0.2 | 0.0 | 0.5 | 0.0 |
| WALWrite / WALSync | 10.2 | 8.2 | 11.2 | 6.0 | 5.5 | 5.5 |
| active: виконання (CPU) | 1.2 | 0.5 | 1.6 | 0.6 | 0.6 | 1.2 |
| idle in transaction | 4.9 | 2.6 | 4.9 | 2.8 | 3.0 | 2.9 |

**CPU за контейнерами при 500/с, % одного ядра** (R3 → R4):

| Контейнер | v1 | v2 | v3 RASS-TS |
|---|---|---|---|
| transfer-service | 181 → 151 | 146 → 123 | 177 → 123 |
| transfer-db | 181 → 163 | 151 → 135 | 155 → 131 |
| account-service | 145 → 111 | 133 → 110 | 109 → 93 |
| account-db | 152 → 131 | 139 → 121 | 125 → 108 |
| fraud-service | 73 → 56 | 77 → 75 | 69 → 61 |
| fraud-db | 56 → 53 | 58 → 55 | 59 → 52 |
| kafka | 69 → 60 | 65 → 56 | 61 → 59 |
| api-gateway | 77 → 59 | 72 → 54 | 71 → 50 |
| transaction-service | 43 → 32 | 39 → 31 | 43 → 33 |
| jaeger | 17 → 3 | 13 → 1 | 32 → 1 |
