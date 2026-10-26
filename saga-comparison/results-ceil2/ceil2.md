## Стеля пропускної здатності, переказів/с (найбільше «завершено/с» серед рівнів)

| Версія | R0: попередній профіль | R1: реалістичний, DIRECT | R2: + бюджет пачки | R3: + DEFERRED |
|---|---|---|---|---|
| v1 | **399.9** (при 500/с) | **390.6** (при 400/с) | — | **385.3** (при 500/с) |
| v2 | **296.9** (при 300/с) | **270.2** (при 300/с) | **327.6** (при 400/с) | **385.8** (при 400/с) |
| v3 RASS-TS | **297.9** (при 300/с) | **280.1** (при 400/с) | **376.9** (при 400/с) | **400.1** (при 600/с) |

**За рівнями навантаження** (завершено/с; p50 / p95, мс; частка 429):

| Версія | Серія | Навантаження/с | Завершено/с | p50 / p95, мс | 429 | CPU сума, % |
|---|---|---|---|---|---|---|
| v1 | R0 | 300 | 297.2 | 318 / 448 | 0.0 % | 953 |
| v1 | R0 | 400 | 315.2 | 1149 / 2056 | 19.3 % | 1297 |
| v1 | R0 | 500 | 399.9 | 859 / 1304 | 18.0 % | 1103 |
| v1 | R0 | 600 | 370.3 | 1183 / 1882 | 35.4 % | 1291 |
| v1 | R1 | 300 | 295.9 | 365 / 671 | 0.0 % | 1071 |
| v1 | R1 | 400 | 390.6 | 716 / 1206 | 0.0 % | 972 |
| v1 | R1 | 500 | 374.8 | 1008 / 1539 | 23.0 % | 876 |
| v1 | R1 | 600 | 352.6 | 1230 / 1828 | 37.7 % | 946 |
| v1 | R3 | 300 | 296.1 | 360 / 538 | 0.0 % | 1092 |
| v1 | R3 | 400 | 372.9 | 758 / 1402 | 2.5 % | 955 |
| v1 | R3 | 500 | 385.3 | 976 / 1612 | 20.6 % | 1145 |
| v1 | R3 | 600 | 340.1 | 1316 / 2362 | 39.3 % | 946 |
| v2 | R0 | 300 | 296.9 | 250 / 369 | 0.0 % | 922 |
| v2 | R0 | 400 | 218.2 | 1846 / 4270 | 40.5 % | 911 |
| v2 | R0 | 500 | 229.0 | 1951 / 4458 | 50.9 % | 688 |
| v2 | R0 | 600 | 238.9 | 1999 / 3857 | 57.5 % | 805 |
| v2 | R1 | 300 | 270.2 | 325 / 2407 | 3.6 % | 937 |
| v2 | R1 | 400 | 219.2 | 2009 / 4250 | 40.2 % | 683 |
| v2 | R1 | 500 | 210.7 | 2342 / 4139 | 53.5 % | 694 |
| v2 | R1 | 600 | 221.8 | 2168 / 4968 | 58.6 % | 782 |
| v2 | R2 | 300 | 297.3 | 268 / 670 | 0.0 % | 921 |
| v2 | R2 | 400 | 327.6 | 1169 / 2523 | 12.6 % | 906 |
| v2 | R2 | 500 | 316.2 | 1440 / 2626 | 32.8 % | 885 |
| v2 | R2 | 600 | 298.7 | 1319 / 3315 | 46.7 % | 1005 |
| v2 | R3 | 300 | 288.8 | 256 / 774 | 0.0 % | 1028 |
| v2 | R3 | 400 | 385.8 | 730 / 1574 | 0.0 % | 970 |
| v2 | R3 | 500 | 368.9 | 1128 / 1902 | 22.6 % | 944 |
| v2 | R3 | 600 | 363.0 | 1254 / 2086 | 36.3 % | 927 |
| v3 RASS-TS | R0 | 300 | 297.9 | 151 / 260 | 0.0 % | 992 |
| v3 RASS-TS | R0 | 400 | 232.4 | 1902 / 3334 | 36.8 % | 1028 |
| v3 RASS-TS | R0 | 500 | 251.9 | 1743 / 3542 | 45.4 % | 776 |
| v3 RASS-TS | R0 | 600 | 263.1 | 1804 / 3441 | 53.3 % | 936 |
| v3 RASS-TS | R1 | 300 | 275.1 | 206 / 2033 | 2.5 % | 788 |
| v3 RASS-TS | R1 | 400 | 280.1 | 1393 / 2850 | 25.2 % | 682 |
| v3 RASS-TS | R1 | 500 | 262.2 | 1744 / 3329 | 43.0 % | 680 |
| v3 RASS-TS | R1 | 600 | 249.6 | 1907 / 3584 | 53.3 % | 648 |
| v3 RASS-TS | R2 | 300 | 298.0 | 186 / 340 | 0.0 % | 1037 |
| v3 RASS-TS | R2 | 400 | 376.9 | 446 / 1513 | 0.0 % | 919 |
| v3 RASS-TS | R2 | 500 | 318.2 | 986 / 3866 | 31.1 % | 778 |
| v3 RASS-TS | R2 | 600 | 354.0 | 1174 / 2631 | 37.5 % | 819 |
| v3 RASS-TS | R3 | 300 | 298.3 | 226 / 638 | 0.0 % | 872 |
| v3 RASS-TS | R3 | 400 | 392.6 | 343 / 1218 | 0.0 % | 966 |
| v3 RASS-TS | R3 | 500 | 396.8 | 850 / 1683 | 18.4 % | 969 |
| v3 RASS-TS | R3 | 600 | 400.1 | 912 / 1822 | 31.6 % | 925 |

**Інваріант грошей після кожної сесії** (баланси + незгорнуті зарахування − депозити; активних резервів):

| Серія | Версія | Різниця | Резервів | ERROR у логах |
|---|---|---|---|---|
| R1 | v1 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R1 | v2 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R1 | v3 RASS-TS | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R2 | v2 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R2 | v3 RASS-TS | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R3 | v1 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R3 | v2 | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |
| R3 | v3 RASS-TS | 0.0 | 0 | {"api-gateway": 0, "account-service": 0, "transfer-service": 0, "transaction-service": 0, "fraud-service": 0} |

**CPU за контейнерами при 500/с, % одного ядра** (v1 / v2 / v3):

| Контейнер | R0 | R1 | R2 | R3 |
|---|---|---|---|---|
| transfer-service | 168 / 113 / 135 | 152 / 121 / 118 | — / 148 / 142 | 198 / 147 / 181 |
| transfer-db | 171 / 102 / 106 | 158 / 98 / 102 | — / 142 / 132 | 203 / 152 / 152 |
| account-service | 125 / 81 / 79 | 114 / 85 / 68 | — / 122 / 93 | 163 / 128 / 107 |
| account-db | 127 / 77 / 74 | 117 / 82 / 73 | — / 114 / 85 | 167 / 137 / 129 |
| fraud-service | 71 / 48 / 62 | 66 / 49 / 56 | — / 78 / 62 | 83 / 78 / 66 |
| fraud-db | 199 / 93 / 113 | 54 / 40 / 47 | — / 54 / 52 | 62 / 59 / 56 |
| kafka | 69 / 50 / 55 | 59 / 51 / 52 | — / 70 / 58 | 76 / 66 / 62 |
| api-gateway | 81 / 64 / 72 | 65 / 72 / 60 | — / 77 / 61 | 83 / 72 / 75 |
| keycloak | 1 / 1 / 1 | 3 / 1 / 1 | — / 1 / 4 | 3 / 7 / 7 |

**Профіль переказів v3: кошики ризику RASS і частка спекулятивних саг** (усі перекази сесії):

| Серія | Переказів | Кошики | Спекулятивних |
|---|---|---|---|
| R0 | 20054 | lt1k|known 100 %; lt1k|new 0 % | 76 % |
| R0 | 18177 | lt1k|known 100 %; lt1k|new 0 % | 87 % |
| R1 | 26815 | lt1k|new 36 %; lt1k|known 35 %; 1k-10k|known 10 %; 1k-10k|new 9 %; 10k-50k|known 5 %; 10k-50k|new 4 % | 77 % |
| R2 | 32397 | lt1k|known 36 %; lt1k|new 35 %; 1k-10k|known 11 %; 1k-10k|new 8 %; 10k-50k|known 5 %; 10k-50k|new 4 % | 85 % |
| R3 | 34378 | lt1k|known 37 %; lt1k|new 35 %; 1k-10k|known 10 %; 1k-10k|new 8 %; 10k-50k|known 5 %; 10k-50k|new 4 % | 90 % |

## Чого чекають з'єднання БД (v3 RASS-TS, 500/с)

| Стан / очікування | account-db, R0 | account-db, R1 | account-db, R2 | account-db, R3 | transfer-db, R0 | transfer-db, R1 | transfer-db, R2 | transfer-db, R3 |
|---|---|---|---|---|---|---|---|---|
| Client: ClientRead | 0.1 | 0.4 | 0.6 | 0.8 | 0.5 | 1.6 | 0.2 | 0.4 |
| LWLock: BufferContent | 0.0 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 |
| LWLock: WALInsert | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 |
| Lock (замок рядка) | 4.9 | 5.4 | 2.2 | 0.0 | 0.1 | 0.2 | 0.2 | 0.9 |
| WALWrite / WALSync (скидання WAL) | 0.7 | 1.4 | 3.2 | 3.0 | 7.5 | 7.2 | 8.8 | 8.7 |
| active: виконання (CPU) | 0.4 | 0.3 | 0.3 | 0.9 | 0.3 | 0.5 | 0.7 | 1.6 |
| idle in transaction | 1.5 | 0.5 | 2.7 | 4.1 | 1.7 | 2.8 | 2.9 | 8.0 |
| idle (вільні з'єднання пулу) | 32.4 | 31.8 | 31.0 | 31.1 | 29.9 | 27.7 | 27.2 | 20.3 |

Найдорожчі запити account-db за фазу 500/с (pg_stat_statements; час включає очікування замків):

| Серія | Викликів | Сумарно, мс | Середнє, мс | Запит |
|---|---|---|---|---|
| R0 | 16330 | 9794 | 0.60 | `select a1_0.id,a1_0.balance,a1_0.created_at,a1_0.currency,a1_0.daily_limit,a1_0.iban,a1_0.` |
| R0 | 62 | 5577 | 89.96 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6) ORDER BY id FOR UPDATE` |
| R0 | 19 | 4085 | 214.98 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ORDER BY id F` |
| R0 | 15 | 3848 | 256.56 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$1` |
| R1 | 17115 | 6555 | 0.38 | `SELECT * FROM accounts WHERE id = $1 FOR NO KEY UPDATE` |
| R1 | 105 | 6143 | 58.51 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4) ORDER BY id FOR NO KEY UPDATE` |
| R1 | 44 | 4762 | 108.23 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8) ORDER BY id FOR NO KEY UPDAT` |
| R1 | 21 | 4059 | 193.28 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$1` |
| R2 | 1365 | 18641 | 13.66 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8) ORDER BY id FOR NO KEY UPDAT` |
| R2 | 537 | 7443 | 13.86 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7) ORDER BY id FOR NO KEY UPDATE` |
| R2 | 20679 | 3705 | 0.18 | `SELECT * FROM accounts WHERE id = $1 FOR NO KEY UPDATE` |
| R2 | 272 | 2049 | 7.53 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4) ORDER BY id FOR NO KEY UPDATE` |
| R3 | 16324 | 2670 | 0.16 | `insert into ledger_entries (account_id,amount,applied_at,balance_after,booked_at,currency,` |
| R3 | 32648 | 2395 | 0.07 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| R3 | 32648 | 1674 | 0.05 | `insert into outbox_events (aggregate_id,aggregate_type,created_at,event_id,event_type,not_` |
| R3 | 23357 | 1594 | 0.07 | `update accounts set balance=$1,currency=$2,daily_limit=$3,iban=$4,name=$5,owner_id=$6,rese` |

Найдорожчі запити transfer-db за фазу 500/с (pg_stat_statements; час включає очікування замків):

| Серія | Викликів | Сумарно, мс | Середнє, мс | Запит |
|---|---|---|---|---|
| R0 | 16386 | 3570 | 0.22 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud` |
| R0 | 17146 | 1485 | 0.09 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values` |
| R0 | 27310 | 1474 | 0.05 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| R0 | 27310 | 1324 | 0.05 | `insert into outbox_events (created_at,event_id,event_type,message_key,payload,published_at` |
| R1 | 17115 | 3729 | 0.22 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud` |
| R1 | 18301 | 1579 | 0.09 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values` |
| R1 | 28525 | 1393 | 0.05 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| R1 | 17115 | 1363 | 0.08 | `select t1_0.id,t1_0.amount,t1_0.attempts,t1_0.command_round,t1_0.completed_at,t1_0.created` |
| R2 | 20679 | 5003 | 0.24 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud` |
| R2 | 34465 | 2548 | 0.07 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| R2 | 34465 | 2366 | 0.07 | `insert into outbox_events (created_at,event_id,event_type,message_key,payload,published_at` |
| R2 | 21205 | 2259 | 0.11 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values` |
| R3 | 24486 | 6858 | 0.28 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud` |
| R3 | 40810 | 4755 | 0.12 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| R3 | 40810 | 3743 | 0.09 | `insert into outbox_events (created_at,event_id,event_type,message_key,payload,published_at` |
| R3 | 24759 | 3074 | 0.12 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values` |

Споживачі Kafka сервісів (v3 RASS-TS, 500/с; знімки kill -3):

| Серія | Сервіс | Знімків | Розподіл станів |
|---|---|---|---|
| R0 | transfer-service | 4 | Kafka poll 89 %; чекає PostgreSQL 11 % |
| R0 | account-service | 4 | Kafka poll 55 %; чекає PostgreSQL 45 % |
| R1 | transfer-service | 4 | Kafka poll 85 %; чекає PostgreSQL 15 % |
| R1 | account-service | 4 | Kafka poll 58 %; чекає PostgreSQL 42 % |
| R2 | transfer-service | 4 | Kafka poll 51 %; чекає PostgreSQL 49 % |
| R2 | account-service | 4 | Kafka poll 62 %; чекає PostgreSQL 38 % |
| R3 | transfer-service | 4 | Kafka poll 59 %; чекає PostgreSQL 41 % |
| R3 | account-service | 4 | Kafka poll 69 %; чекає PostgreSQL 31 % |
