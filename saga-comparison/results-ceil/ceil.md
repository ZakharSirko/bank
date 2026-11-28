## Стеля пропускної здатності (1000 відправників)

| Версія | До | Після | Зміна |
|---|---|---|---|
| v1 | 169.8 (при 300/с) | 399.9 (при 500/с) | +136 % |
| v2 | 168.3 (при 300/с) | 296.9 (при 300/с) | +76 % |
| v3 RASS-TS | 160.2 (при 300/с) | 297.9 (при 300/с) | +86 % |

**За рівнями навантаження** (до → після; рівні 250 і 400-600/с є лише «після»):

| Версія | Навантаження/с | Завершено/с | p50, мс | p95, мс | 429, % | CPU сума, % |
|---|---|---|---|---|---|---|
| v1 | 150 | 148.7 → 149.1 | 305 → 179 | 950 → 245 | 0.0 → 0.0 | 884 → 843 |
| v1 | 200 | 146.1 → 198.4 | 2462 → 209 | 5507 → 297 | 17.5 → 0.0 | 599 → 817 |
| v1 | 250 | — → 247.4 | — → 259 | — → 869 | — → 0.0 | — → 883 |
| v1 | 300 | 169.8 → 297.2 | 2126 → 318 | 5645 → 448 | 34.5 → 0.0 | 693 → 953 |
| v1 | 400 | — → 315.2 | — → 1149 | — → 2056 | — → 19.3 | — → 1297 |
| v1 | 500 | — → 399.9 | — → 859 | — → 1304 | — → 18.0 | — → 1103 |
| v1 | 600 | — → 370.3 | — → 1183 | — → 1882 | — → 35.4 | — → 1291 |
| v2 | 150 | 148.0 → 149.3 | 211 → 136 | 767 → 217 | 0.0 → 0.0 | 845 → 905 |
| v2 | 200 | 150.2 → 198.7 | 1977 → 162 | 6152 → 233 | 15.3 → 0.0 | 626 → 815 |
| v2 | 250 | — → 248.1 | — → 217 | — → 1165 | — → 0.0 | — → 830 |
| v2 | 300 | 168.3 → 296.9 | 2534 → 250 | 5478 → 369 | 35.2 → 0.0 | 703 → 922 |
| v2 | 400 | — → 218.2 | — → 1846 | — → 4270 | — → 40.5 | — → 911 |
| v2 | 500 | — → 229.0 | — → 1951 | — → 4458 | — → 50.9 | — → 688 |
| v2 | 600 | — → 238.9 | — → 1999 | — → 3857 | — → 57.5 | — → 805 |
| v3 RASS-TS | 150 | 123.8 → 149.4 | 2280 → 106 | 6212 → 380 | 11.0 → 0.0 | 641 → 775 |
| v3 RASS-TS | 200 | 128.6 → 199.2 | 2950 → 116 | 6618 → 178 | 29.4 → 0.0 | 544 → 680 |
| v3 RASS-TS | 250 | — → 248.7 | — → 132 | — → 218 | — → 0.0 | — → 925 |
| v3 RASS-TS | 300 | 160.2 → 297.9 | 2326 → 151 | 6310 → 260 | 42.5 → 0.0 | 474 → 992 |
| v3 RASS-TS | 400 | — → 232.4 | — → 1902 | — → 3334 | — → 36.8 | — → 1028 |
| v3 RASS-TS | 500 | — → 251.9 | — → 1743 | — → 3542 | — → 45.4 | — → 776 |
| v3 RASS-TS | 600 | — → 263.1 | — → 1804 | — → 3441 | — → 53.3 | — → 936 |

**Інваріант грошей після сесії** (сума балансів − депозити; активних резервів):

| Серія | Версія | Різниця | Резервів |
|---|---|---|---|
| 100-300/с | v1 | 0.0 | 0 |
| 100-300/с | v2 | 0.0 | 0 |
| 100-300/с | v3 RASS-TS | 0.0 | 0 |
| 400-600/с | v1 | 0.0 | 0 |
| 400-600/с | v2 | 0.0 | 0 |
| 400-600/с | v3 RASS-TS | 0.0 | 0 |

**CPU за контейнерами при 300/с, % одного ядра** (до → після):

| Контейнер | v1 | v2 | v3 RASS-TS |
|---|---|---|---|
| transfer-service | 113 → 133 | 102 → 121 | 74 → 146 |
| transfer-db | 97 → 136 | 94 → 120 | 70 → 133 |
| account-service | 91 → 130 | 94 → 116 | 59 → 103 |
| account-db | 81 → 105 | 82 → 109 | 46 → 98 |
| fraud-service | 43 → 63 | 56 → 74 | 35 → 79 |
| fraud-db | 75 → 179 | 78 → 171 | 55 → 208 |
| kafka | 74 → 77 | 97 → 92 | 44 → 96 |
| transaction-service | 24 → 32 | 22 → 33 | 17 → 39 |
| api-gateway | 40 → 45 | 40 → 42 | 40 → 53 |

## Чого чекають з'єднання БД (v3 RASS-TS)

Середня кількість з'єднань у стані за зразок (pg_stat_activity, раз на ~2 с):

| Стан / очікування | account-db, до, 200/с | account-db, після, 200/с | account-db, після, 500/с | transfer-db, до, 200/с | transfer-db, після, 200/с | transfer-db, після, 500/с |
|---|---|---|---|---|---|---|
| Client: ClientRead | 0.1 | 0.2 | 0.1 | 0.5 | 0.2 | 0.5 |
| LWLock: LockManager | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 |
| Lock (замок рядка) | 0.0 | 0.1 | 4.9 | 4.3 | 0.6 | 0.1 |
| WALWrite / WALSync (скидання WAL на коміт) | 5.5 | 5.8 | 0.7 | 4.6 | 8.4 | 7.5 |
| active: виконання (CPU) | 0.1 | 0.2 | 0.4 | 1.0 | 0.2 | 0.3 |
| idle in transaction | 0.8 | 1.3 | 1.5 | 1.0 | 1.9 | 1.7 |
| idle (вільні з'єднання пулу) | 33.5 | 32.4 | 32.4 | 28.5 | 28.7 | 29.9 |

Найдорожчі запити transfer-db за фазу (pg_stat_statements; час включає очікування замків):

|  | Викликів | Сумарно, мс | Середнє, мс | Запит |
|---|---|---|---|---|
| до, 200/с | 2793 | 116956 | 41.88 | `INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES ($1, $2, $3,` |
| до, 200/с | 8460 | 1452 | 0.17 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud_outc` |
| до, 200/с | 9309 | 679 | 0.07 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values ($1,` |
| до, 200/с | 14077 | 668 | 0.05 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| до, 200/с | 8460 | 665 | 0.08 | `select t1_0.id,t1_0.amount,t1_0.attempts,t1_0.command_round,t1_0.completed_at,t1_0.created_at,t` |
| після, 200/с | 12003 | 8834 | 0.74 | `select t1_0.id,t1_0.amount,t1_0.attempts,t1_0.command_round,t1_0.completed_at,t1_0.created_at,t` |
| після, 200/с | 1421 | 2756 | 1.94 | `SELECT id FROM transfers WHERE id IN ($1,$2) ORDER BY id FOR UPDATE` |
| після, 200/с | 12003 | 2153 | 0.18 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud_outc` |
| після, 200/с | 13137 | 974 | 0.07 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values ($1,` |
| після, 200/с | 20005 | 790 | 0.04 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| після, 500/с | 16386 | 3570 | 0.22 | `update transfers set attempts=$1,command_round=$2,completed_at=$3,decision_reason=$4,fraud_outc` |
| після, 500/с | 17146 | 1485 | 0.09 | `insert into transfer_history (from_status,occurred_at,reason,to_status,transfer_id) values ($1,` |
| після, 500/с | 27310 | 1474 | 0.05 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| після, 500/с | 27310 | 1324 | 0.05 | `insert into outbox_events (created_at,event_id,event_type,message_key,payload,published_at,topi` |
| після, 500/с | 16386 | 1269 | 0.08 | `select t1_0.id,t1_0.amount,t1_0.attempts,t1_0.command_round,t1_0.completed_at,t1_0.created_at,t` |

Найдорожчі запити account-db за фазу (pg_stat_statements; час включає очікування замків):

|  | Викликів | Сумарно, мс | Середнє, мс | Запит |
|---|---|---|---|---|
| до, 200/с | 8466 | 1529 | 0.18 | `select a1_0.id,a1_0.balance,a1_0.created_at,a1_0.currency,a1_0.daily_limit,a1_0.iban,a1_0.name,` |
| до, 200/с | 5644 | 542 | 0.10 | `insert into ledger_entries (account_id,amount,balance_after,booked_at,currency,direction,transf` |
| до, 200/с | 11288 | 487 | 0.04 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| до, 200/с | 8466 | 428 | 0.05 | `update accounts set balance=$1,currency=$2,daily_limit=$3,iban=$4,name=$5,owner_id=$6,reserved=` |
| до, 200/с | 5644 | 395 | 0.07 | `INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ($1, $2, now()) ON C` |
| після, 200/с | 12003 | 1448 | 0.12 | `select a1_0.id,a1_0.balance,a1_0.created_at,a1_0.currency,a1_0.daily_limit,a1_0.iban,a1_0.name,` |
| після, 200/с | 8002 | 744 | 0.09 | `insert into ledger_entries (account_id,amount,balance_after,booked_at,currency,direction,transf` |
| після, 200/с | 16004 | 679 | 0.04 | `update outbox_events set published_at=$1,traceparent=$2 where id=$3` |
| після, 200/с | 12003 | 594 | 0.05 | `update accounts set balance=$1,currency=$2,daily_limit=$3,iban=$4,name=$5,owner_id=$6,reserved=` |
| після, 200/с | 8002 | 536 | 0.07 | `INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ($1, $2, now()) ON C` |
| після, 500/с | 16330 | 9794 | 0.60 | `select a1_0.id,a1_0.balance,a1_0.created_at,a1_0.currency,a1_0.daily_limit,a1_0.iban,a1_0.name,` |
| після, 500/с | 62 | 5577 | 89.96 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6) ORDER BY id FOR UPDATE` |
| після, 500/с | 19 | 4085 | 214.98 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ORDER BY id FOR UP` |
| після, 500/с | 15 | 3848 | 256.56 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) OR` |
| після, 500/с | 30 | 3483 | 116.09 | `SELECT id FROM accounts WHERE id IN ($1,$2,$3,$4,$5,$6,$7,$8) ORDER BY id FOR UPDATE` |

Стани потоків сервісів (v3 RASS-TS; знімки kill -3):

|  | Сервіс | Потоки | Знімків | Потоків | Розподіл станів |
|---|---|---|---|---|---|
| до, 200/с | account-service | споживачі Kafka | 4 | 16 | Kafka poll (чекає записів) 92 %; чекає PostgreSQL (запит, замок, коміт) 8 % |
| до, 200/с | account-service | смуги outbox | 4 | 4 | простоює 69 %; чекає PostgreSQL (запит, замок, коміт) 25 %; чекає підтвердження Kafka 6 % |
| до, 200/с | account-service | HTTP (Tomcat) | 4 | 21 | простоює 100 % |
| до, 200/с | account-service | планувальник | 4 | 3 | простоює 100 % |
| після, 200/с | transfer-service | споживачі Kafka | 4 | 24 | Kafka poll (чекає записів) 74 %; чекає PostgreSQL (запит, замок, коміт) 26 % |
| після, 200/с | transfer-service | смуги outbox | 4 | 4 | чекає PostgreSQL (запит, замок, коміт) 75 %; чекає підтвердження Kafka 12 %; виконує код (CPU) 6 %; простоює 6 % |
| після, 200/с | transfer-service | HTTP (Tomcat) | 4 | 24 | простоює 93 %; чекає PostgreSQL (запит, замок, коміт) 7 % |
| після, 200/с | transfer-service | планувальник | 4 | 3 | простоює 100 % |
| після, 200/с | account-service | споживачі Kafka | 4 | 16 | Kafka poll (чекає записів) 84 %; чекає PostgreSQL (запит, замок, коміт) 16 % |
| після, 200/с | account-service | смуги outbox | 4 | 4 | чекає підтвердження Kafka 44 %; чекає PostgreSQL (запит, замок, коміт) 38 %; простоює 12 %; виконує код (CPU) 6 % |
| після, 200/с | account-service | HTTP (Tomcat) | 4 | 21 | простоює 100 % |
| після, 200/с | account-service | планувальник | 4 | 3 | простоює 100 % |
| після, 500/с | transfer-service | споживачі Kafka | 4 | 24 | Kafka poll (чекає записів) 89 %; чекає PostgreSQL (запит, замок, коміт) 11 % |
| після, 500/с | transfer-service | смуги outbox | 4 | 4 | простоює 50 %; чекає підтвердження Kafka 25 %; чекає PostgreSQL (запит, замок, коміт) 25 % |
| після, 500/с | transfer-service | HTTP (Tomcat) | 4 | 73 | простоює 96 %; чекає PostgreSQL (запит, замок, коміт) 4 %; виконує код (CPU) 0 % |
| після, 500/с | transfer-service | планувальник | 4 | 3 | простоює 100 % |
| після, 500/с | account-service | споживачі Kafka | 4 | 16 | Kafka poll (чекає записів) 55 %; чекає PostgreSQL (запит, замок, коміт) 45 % |
| після, 500/с | account-service | смуги outbox | 4 | 4 | простоює 50 %; чекає PostgreSQL (запит, замок, коміт) 50 % |
| після, 500/с | account-service | HTTP (Tomcat) | 4 | 21 | простоює 100 % |
| після, 500/с | account-service | планувальник | 4 | 3 | простоює 100 % |
