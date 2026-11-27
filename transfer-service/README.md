# Transfer Service

Spring Boot 3.3 · Java 21 · PostgreSQL 16 · Kafka · Flyway · springdoc-openapi

Приймає перекази й оркеструє сагу: антифрод → резерв → зарахування → фіналізація списання,
із компенсацією при збої. Усі повідомлення йдуть через Transactional Outbox, відповіді учасників
обробляються як Idempotent Consumer.

## Запуск
```bash
docker compose up -d                        # з кореня репозиторію: БД, Mongo, Redis і одна Kafka для всіх
# лише антифрод-заглушка, рахунки обробляє реальний account-service (порт 8080):
SPRING_PROFILES_ACTIVE=simulator SIMULATOR_ACCOUNT_ENABLED=false mvn spring-boot:run   # порт 8083
# автономно, без account-service (обидві заглушки):
SPRING_PROFILES_ACTIVE=simulator mvn spring-boot:run
```
Профіль `simulator` вмикає заглушки учасників саги. Кожну можна вимкнути окремо:
`simulator.fraud.enabled` (Fraud Service, реального ще немає) і `simulator.account.enabled`
(обробка `account.commands`, реалізована в account-service). Без профілю сервіс чекатиме реальних учасників.
Заглушку Account Service не можна вмикати разом з реальним account-service: кожна команда отримала б дві відповіді.
Swagger UI: http://localhost:8083/swagger-ui.html

## Машина станів
```mermaid
stateDiagram-v2
    [*] --> FRAUD_CHECK: POST /transfers
    FRAUD_CHECK --> RESERVING: FraudApproved
    FRAUD_CHECK --> MANUAL_REVIEW: FraudReview / таймаут антифроду
    FRAUD_CHECK --> REJECTED: FraudRejected
    MANUAL_REVIEW --> RESERVING: оператор: APPROVE
    MANUAL_REVIEW --> REJECTED: оператор: REJECT
    RESERVING --> CREDITING: FundsReserved
    RESERVING --> REJECTED: ReserveFailed
    RESERVING --> COMPENSATING: таймаут (резерв міг пройти)
    CREDITING --> COMPLETING: Credited
    CREDITING --> COMPENSATING: CreditFailed
    CREDITING --> ACTION_REQUIRED: таймаут (результат невідомий)
    COMPLETING --> COMPLETED: Debited
    COMPLETING --> ACTION_REQUIRED: таймаут
    COMPENSATING --> FAILED: FundsReleased
    COMPENSATING --> ACTION_REQUIRED: таймаут
    COMPLETED --> [*]
    REJECTED --> [*]
    FAILED --> [*]
    ACTION_REQUIRED --> [*]
```

## API
| Метод | Шлях | Опис |
|---|---|---|
| POST | `/api/v1/transfers` | Лише роль CLIENT (ініціатор = `sub` токена). Заголовок `Idempotency-Key` обов'язковий і унікальний у межах користувача. 202 новий, 200 повтор (`Idempotent-Replay: true`), 409 ключ з іншим запитом |
| GET | `/api/v1/transfers/{id}` | Статус |
| GET | `/api/v1/transfers/{id}/history` | Хронологія переходів саги |
| GET | `/api/v1/transfers` | Фільтри: `sourceAccountId`, `destinationAccountId`, `status`, `currency`, `from`, `to`; `page`, `size` (≤100), `sort` (createdAt, amount, status) |
| POST | `/api/v1/transfers/{id}/review` | Рішення оператора (роль OPERATOR або ADMIN), лише для MANUAL_REVIEW (409 в інших станах) |

## Kafka-контракти
| Топік | Напрямок | Ключ | Повідомлення |
|---|---|---|---|
| `fraud.commands` | Transfer → Fraud | transferId | `CheckFraud` |
| `fraud.events` | Fraud → Transfer | transferId | `FraudApproved`, `FraudReview`, `FraudRejected` |
| `account.commands` | Transfer → Account | accountId | `ReserveFunds`, `CreditBeneficiary`, `ConfirmDebit`, `ReleaseFunds` |
| `account.replies` | Account → Transfer | transferId | `FundsReserved`, `ReserveFailed`, `Credited`, `CreditFailed`, `Debited`, `FundsReleased` |
| `transfer.events` | Transfer → усі | transferId | `TransferCreated`, `TransferCompleted`, `TransferRejected`, `TransferFailed`, `TransferActionRequired` |

Відповіді (`ReplyMessage`): `{eventId, eventType, transferId, reason?}`. `eventId` має бути унікальним для
кожної відповіді й однаковим при повторній доставці. Команди несуть детермінований `commandId`
(transferId + тип команди), однаковий у всіх повторах: учасник дедуплікує за ним.

`account.replies`, а не `account.events`: останній вже зайнятий потоком подій життєвого циклу рахунку.

## Симулятор (профіль `simulator`)
Сценарій визначає копійчана частина суми (рядки `.13`, `.14`, `.18` стосуються лише заглушки Account Service;
з реальним account-service результат визначають баланс, статус і валюта рахунків):

| Сума | Поведінка | Очікуваний результат |
|---|---|---|
| `1000.00` | усе успішно | COMPLETED |
| `1000.13` | `CreditFailed` | COMPENSATING → FAILED |
| `1000.14` | `ReserveFailed` | REJECTED |
| `1000.15` | `FraudReview` | MANUAL_REVIEW, далі `/review` |
| `1000.16` | `FraudRejected` | REJECTED |
| `1000.17` | кожна відповідь двічі | COMPLETED, без подвійного застосування |
| `1000.18` | немає відповіді на `CreditBeneficiary` | повтори, потім ACTION_REQUIRED |

```bash
curl -i -X POST localhost:8083/api/v1/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{
  "sourceAccountId":"11111111-1111-1111-1111-111111111111",
  "destinationAccountId":"22222222-2222-2222-2222-222222222222",
  "amount":{"value":1000.13,"currency":"UAH"},"description":"demo"}'
curl localhost:8083/api/v1/transfers/<id>/history
```

## Налаштування саги (`transfer.saga.*`)
| Ключ | За замовчуванням | Зміст |
|---|---|---|
| `step-timeout` | 10s | скільки чекаємо відповідь перед повтором команди |
| `max-attempts` | 5 | кількість повторів перед ескалацією |
| `max-backoff` | 2m | межа експоненційної паузи |

## Тести
```bash
mvn test        # потребує Docker (Testcontainers: postgres:16, cp-kafka:7.6.1)
```
| Клас | Що перевіряє |
|---|---|
| `SagaTransitionsTest` | таблиця переходів без Spring (кінцеві стани, заборона підробки рішень оператора) |
| `TransferControllerTest` | HTTP-контракт, валідація, коди помилок |
| `TransferFlowIntegrationTest` | приймання, ідемпотентність і гонка, обмеження БД, вся логіка саги, таймаути й ескалація (PostgreSQL) |
| `TransferSagaKafkaIntegrationTest` | наскрізні сценарії через реальну Kafka і симулятор |

## Свідомі обмеження
- Лише внутрішні перекази (обидва рахунки в системі). Зовнішній банк (Bank Gateway) додається як ще один учасник.
- Усі запити - з JWT від Keycloak (realm `bank`); CLIENT бачить лише свої перекази, OPERATOR/ADMIN - усі.
  Власність рахунку-відправника перевіряє account-service (`ReserveFailed: NOT_ACCOUNT_OWNER`). Деталі - `../reports/SECURITY-CACHE-REPORT.md`.
- `processed_messages` не очищується автоматично.
