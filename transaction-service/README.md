# Transaction (History) Service

Spring Boot 3.3 · Java 21 · MongoDB 7 · Spring Data MongoDB · springdoc-openapi

Read-модель історії операцій платформи переказів (CQRS). Джерело істини про баланси лишається
в Account Service (PostgreSQL); цей сервіс зберігає похідні документи й відповідає на читальні та аналітичні запити.

Документи надходять з Kafka-топіка `transaction.events`: account-service публікує туди (через outbox)
кожну проводку ledger (DEBIT відправника при `ConfirmDebit`, CREDIT отримувача при `CreditBeneficiary`).
Формат повідомлення = `IngestTransactionRequest`, `eventId` детермінований, тож повтори не дублюють записів.

## Доступ і кеш
- Усі запити - з JWT від Keycloak (realm `bank`). CLIENT читає історію й статистику лише своїх рахунків
  (власник - поле `ownerId` з події account-service), OPERATOR/ADMIN - усіх; `POST /transactions` - лише OPERATOR/ADMIN.
- Агрегації статистики кешуються в Redis з версією рахунку в ключі: нова подія рахунку одразу інвалідує його статистику.
  Вимкнути: `CACHE_ENABLED=false`. Деталі й замір - `../reports/SECURITY-CACHE-REPORT.md` у корені.

## Запуск
```bash
docker compose up -d history-db kafka   # з кореня репозиторію: MongoDB і Kafka з кореневого docker-compose.yml
mvn spring-boot:run             # порт 8081
```
Swagger UI: http://localhost:8081/swagger-ui.html

## Тести
```bash
mvn test        # інтеграційні тести потребують Docker (Testcontainers, mongo:7.0)
```

## Модель документа (колекція `transactions`)
| Дані | Підхід | Чому |
|---|---|---|
| `amount`, `fee`, `counterparty`, `tags` | embedding | читаються разом з операцією, після проведення не змінюються |
| `accountId`, `transferId` | reference | джерело істини в інших сервісах |
| `bookedAt` / `recordedAt` | два часи | час події в джерелі / час запису сюди, різниця = лаг eventual consistency |
| `amount.value` | `Decimal128` | не рядок і не double; працюють `$sum`, порівняння, сортування |

## Індекси (створюються в `MongoIndexInitializer`)
| Індекс | Призначення |
|---|---|
| `ux_event_id` (unique) | ідемпотентність: дубль події відхиляє сама БД |
| `(accountId, bookedAt desc)` | виписка: фільтр + діапазон + сортування без Sort-етапу |
| `(accountId, category, bookedAt desc)` | виписка та агрегації за категорією |
| `transferId` | усі проводки одного переказу |

## API
| Метод | Шлях | Опис |
|---|---|---|
| POST | `/api/v1/transactions` | запис події; 201 нова, 200 повтор (`Idempotent-Replay: true`), 409 eventId з іншим вмістом |
| GET | `/api/v1/transactions/{id}` | операція за id |
| GET | `/api/v1/accounts/{accountId}/transactions` | виписка: `from`, `to`, `direction`, `category`, `currency`, `minAmount`, `maxAmount`, `page`, `size`, `sort` |
| GET | `/api/v1/accounts/{accountId}/statistics/daily` | обороти по днях |
| GET | `/api/v1/accounts/{accountId}/statistics/top-counterparties` | топ контрагентів |
| GET | `/api/v1/accounts/{accountId}/statistics/by-category` | структура за категоріями |
| GET | `/api/v1/accounts/{accountId}/statistics/summary` | зведення одним запитом (`$facet`) |

Параметри статистики: `currency`, `from`, `to` (ISO-8601, напр. `2026-10-01T00:00:00Z`) обов'язкові.
Суми різних валют не змішуються.

## Приклад
```bash
curl -i -X POST localhost:8081/api/v1/transactions -H 'Content-Type: application/json' -d '{
  "eventId":"11111111-1111-1111-1111-111111111111",
  "transferId":"22222222-2222-2222-2222-222222222222",
  "accountId":"33333333-3333-3333-3333-333333333333",
  "direction":"DEBIT",
  "amount":{"value":1000.00,"currency":"UAH"},
  "counterparty":{"name":"Іван Петренко","iban":"UA213223130000026007233566001"},
  "category":"TRANSFER","tags":["monthly"]
}'
# повтор тієї самої команди -> 200 OK + Idempotent-Replay: true, у БД один документ
```

## Аналіз запитів у mongosh
```js
db.transactions.find({accountId: UUID("..."), bookedAt: {$gte: ISODate("2026-10-01"), $lt: ISODate("2026-11-01")}})
  .sort({bookedAt: -1}).limit(20).explain("executionStats")
// шукайте stage: IXSCAN, порівняйте totalKeysExamined / totalDocsExamined / nReturned
```
