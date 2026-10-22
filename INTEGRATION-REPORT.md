# Інтеграція сервісів: account-service + transfer-service + transaction-service

Гілка `integrate-services`, дата: 2026-10-22. Мета: замкнути сагу переказу на реальному Account Service,
доставляти проводки в історію (transaction-service) і запускати всі сервіси на спільній інфраструктурі.

## 1. Контракти Kafka: до і після

### До

| Топік | Публікує | Слухає | Формат | Проблема |
|---|---|---|---|---|
| `fraud.commands` | transfer-service (outbox, ключ transferId) | лише `ParticipantSimulator` (профіль simulator) | `CommandMessage` | Fraud Service не існує (очікувано) |
| `fraud.events` | симулятор | transfer-service `SagaReplyListener` | `ReplyMessage` | — |
| `account.commands` | transfer-service (outbox, ключ accountId) | **лише симулятор** | `CommandMessage` | **розрив:** account-service команд не обробляв |
| `account.replies` | симулятор | transfer-service | `ReplyMessage` | **розрив:** account-service не відповідав |
| `transaction.events` | **ніхто** | transaction-service `TransactionEventListener` | `IngestTransactionRequest` | **розрив:** історія не наповнювалась |
| `account.events` | account-service (outbox) | ніхто | `AccountEventPayload` | `JsonSerializer` вдруге кодував уже готовий JSON у рядок (`"{\"eventId\"…}"`) і додавав заголовок `__TypeId__=java.lang.String` |
| `transfer.events` | transfer-service | ніхто | `TransferEventMessage` | споживача ще немає (не блокує) |

Інші знайдені розриви конфігурації:

- account-service: група споживача `sensor-processing-group` і `JsonDeserializer` з `trusted.packages=…dto` (залишок з іншого проєкту); `outbox.publisher.poll-interval-ms=50000` (50 с, а оркестратор чекає відповідь 10 с); змінні `DB_URL`, `REDIS_HOST`, `KAFKA_BOOTSTRAP` з його ж docker-compose ігнорувались (рядки в properties були закоментовані).
- account-service має залежність `spring-boot-docker-compose`: при старті з IDE він сам піднімав `account-service/docker-compose.yml` з окремою Kafka на 9092. Через це спільну інфраструктуру не можна було запустити поруч.
- Kafka була лише в compose account-service; transfer-service і transaction-service покладались на неї неявно (README transfer-service обіцяв «БД і Kafka разом», хоча в його compose лише БД).
- Порти БД у файлах не конфліктують (account-db 5433, transfer-db 5434). Справжні конфлікти інші: фіксований `container_name: account-redis`, друга Kafka від spring-boot-docker-compose, а на цій машині порт 27017 займає локальна служба Windows MongoDB (`mongod.exe`).
- README transaction-service вказував порт 8082, фактично 8081.

### Після

| Топік | Публікує | Слухає | Формат |
|---|---|---|---|
| `fraud.commands` | transfer-service | `FraudServiceSimulator` (`simulator.fraud.enabled`) | `CommandMessage` |
| `fraud.events` | `FraudServiceSimulator` | transfer-service | `ReplyMessage` |
| `account.commands` | transfer-service (ключ accountId) | **account-service `AccountCommandListener`** (група `account-service`); або `AccountServiceSimulator`, якщо `simulator.account.enabled=true` | `CommandMessage` = `AccountCommand` |
| `account.replies` | **account-service (outbox, ключ transferId)** | transfer-service | `SagaReply {eventId, eventType, transferId, accountId, reason?, occurredAt}` ⊇ `ReplyMessage` |
| `transaction.events` | **account-service (outbox, ключ accountId): одна проводка ledger = одна подія** | transaction-service | `TransactionBookedEvent` = `IngestTransactionRequest` |
| `account.events` | account-service, тепер `StringSerializer` (чистий JSON) | ніхто | `AccountEventPayload` |
| `transfer.events` | transfer-service | ніхто | `TransferEventMessage` |
| `account.commands.DLT` | error handler account-service | — | отруйні команди |

Усі сервіси: `StringSerializer` / `StringDeserializer`, без type-заголовків, `acks=all`, idempotent producer,
`ack-mode=record`, одна Kafka (`KAFKA_BOOTSTRAP`, за замовчуванням `localhost:9092`).

Відповідність команд і відповідей (назви збігаються з `SagaCommand` і `SagaMessageType` transfer-service):

| Команда (рахунок) | Успіх | Відмова (reason) |
|---|---|---|
| `ReserveFunds` (відправник) | `FundsReserved` | `ReserveFailed`: `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_ACTIVE`, `CURRENCY_MISMATCH`, `DAILY_LIMIT_EXCEEDED`, `ACCOUNT_NOT_FOUND`, `RESERVATION_CANCELLED` |
| `CreditBeneficiary` (отримувач) | `Credited` + подія CREDIT у `transaction.events` | `CreditFailed`: `BENEFICIARY_NOT_ACTIVE`, `CURRENCY_MISMATCH`, `BENEFICIARY_NOT_FOUND` |
| `ConfirmDebit` (відправник) | `Debited` + подія DEBIT у `transaction.events` | відповіді немає (див. §5) |
| `ReleaseFunds` (відправник) | `FundsReleased` (ідемпотентна, навіть без резерву) | відповіді немає, якщо гроші вже списано |

## 2. Змінені та нові файли

### account-service (учасник саги)
| Файл | Що і навіщо |
|---|---|
| `db/migration/V3__saga_participant.sql` (новий) | `accounts.reserved` + `CHECK (0 <= reserved <= balance)`; `fund_reservations` (резерв під переказ, статуси RESERVED/CONFIRMED/RELEASED); `ledger_entries` (незмінні проводки, `UNIQUE (transfer_id, account_id, direction)`); `processed_messages`. V1 і V2 не змінювались |
| `domain/Account.java` | поле `reserved`, `getAvailableBalance()`, операції `reserve`, `releaseReserve`, `debitReserved`, `credit` з інваріантами; закриття заборонене за наявності резервів |
| `domain/FundReservation.java`, `domain/LedgerEntry.java` (нові) | сутності для резервів і проводок |
| `repository/AccountRepository.java` | `lockById` (`SELECT … FOR UPDATE`) |
| `repository/FundReservationRepository.java`, `LedgerEntryRepository.java` (нові) | суми активних резервів і списань за день (для денного ліміту) |
| `saga/AccountCommandHandler.java` (новий) | логіка 4 команд в одній транзакції: дедуплікація → блокування рахунку → перевірки → зміна балансу/резерву → проводка → відповідь і подія історії через outbox → інвалідація Redis після коміту |
| `saga/AccountCommand`, `SagaReply`, `TransactionBookedEvent`, `SagaCommandType`, `SagaReplyType`, `CommandResult`, `ProcessedMessageStore` (нові) | контракти повідомлень та idempotent consumer (як у transfer-service) |
| `messaging/AccountCommandListener.java` (новий) | `@KafkaListener` на `account.commands`, валідація, отруйні повідомлення в DLT; `app.kafka.saga-listener.enabled` для вимкнення |
| `config/KafkaConfig.java`, `config/TopicProperties.java` (нові) | топіки (3 партиції) + DLT, `DefaultErrorHandler` з backoff |
| `outbox/OutboxService.java` | загальний `enqueue(...)` для довільного топіка (відповіді й проводки), `record(...)` переписано через нього |
| `dto/AccountResponse.java`, `mapper/AccountMapper.java` | API v1 додатково віддає `reserved` і `availableBalance` (адитивна зміна) |
| `application.properties` | змінні оточення (`DB_URL`, `REDIS_*`, `KAFKA_BOOTSTRAP`, `SERVER_PORT`, `SHOW_SQL`), `StringSerializer/Deserializer`, група `account-service`, топіки, poll 500 мс, `spring.docker.compose.enabled=false` |
| `pom.xml` | surefire `-Dnet.bytebuddy.experimental=true`: Mockito на JDK 25 |
| `AccountSagaCommandIntegrationTest.java` (новий) | 8 тестів, PostgreSQL + Kafka + Redis (Testcontainers) |
| `AccountApiIntegrationTest`, `AccountOutboxIntegrationTest`, `AccountCacheIntegrationTest` | Redis-контейнер замість залежності від локального Redis; слухач саги вимкнено там, де Kafka не потрібна |

### transfer-service
| Файл | Що і навіщо |
|---|---|
| `messaging/ParticipantSimulator.java` | тепер лише спільний код заглушок (відповідь, «копійки») |
| `messaging/FraudServiceSimulator.java`, `AccountServiceSimulator.java` (нові) | окремі заглушки: `simulator.fraud.enabled`, `simulator.account.enabled` (за замовчуванням `true`, тож наявні тести не змінились) |
| `application.properties` | змінні оточення, прапорці симулятора (`SIMULATOR_FRAUD_ENABLED`, `SIMULATOR_ACCOUNT_ENABLED`) |
| `pom.xml` | surefire argLine для Mockito на JDK 25 |
| `messaging/SimulatorToggleTest.java` (новий) | 4 тести незалежного вмикання заглушок (без Docker) |
| `README.md` | запуск з реальним account-service |

### transaction-service
| Файл | Що і навіщо |
|---|---|
| `application.properties` | `KAFKA_BOOTSTRAP`, `SERVER_PORT`; коментар, хто публікує `transaction.events` |
| `TransactionKafkaIntegrationTest.java` | тест контракту: JSON у форматі account-service + повтор |
| `README.md` | порт 8081 замість 8082, джерело подій |

### Корінь
| Файл | Що і навіщо |
|---|---|
| `docker-compose.yml` (новий) | account-db 5433, transfer-db 5434, mongo 27017, redis 6379, одна Kafka 9092/29092 (KRaft, автостворення топіків вимкнено), kafka-ui 8090 (`--profile tools`); порти хоста змінюються змінними `*_PORT` |
| `.gitignore` (новий) | `target/`; артефакти збірки прибрано з індексу окремим комітом |
| `INTEGRATION-REPORT.md` | цей звіт |

## 3. Результати тестів

Середовище: Windows 11, JDK 25 (JDK 21 на машині немає; компіляція з `release 21`), Maven 3.9 з IntelliJ, Docker Desktop 28.5.

| Сервіс | До змін (master, ця машина) | Після |
|---|---|---|
| account-service | 29 тестів: **7 failures + 10 errors** | **37/37** ✔ (+8 нових) |
| transfer-service | `TransferControllerTest`: **13 errors** (та сама причина, що й в account) | **57/57** ✔ (+4 нових) |
| transaction-service | 27 тестів у коді; на master окремо не запускався (його набір на JDK 25 проходить і без змін оточення) | **28/28** ✔ (+1 новий у `TransactionKafkaIntegrationTest`) |

Разом **122 тести, 0 падінь**. Падіння на master спричиняло оточення, а не код:
- `AccountApiIntegrationTest` (5) і `AccountOutboxIntegrationTest` (2): `RedisConnectionFailureException: Unable to connect to localhost:6379`. Тести піднімали PostgreSQL, але кеш ішов у локальний Redis.
- `AccountControllerV1Test` (10) і `TransferControllerTest` (13): `Java 25 (69) is not supported by the current version of Byte Buddy which officially supports Java 23 (67)` (Mockito `@MockBean`).

Перевірено окремим прогоном master у тимчасовому worktree: та сама картина (29 тестів, 7F/10E). Обидві причини виправлено (Redis-контейнер, `net.bytebuddy.experimental`).
Без опції `-o` `mvn package` теж проходить; в offline-режимі бракувало залежностей `spring-boot-maven-plugin:repackage`, тому після першого прогону jar-файли зібрано онлайн.

Нові тести `AccountSagaCommandIntegrationTest`:
1. повна сага через Kafka: резерв → зарахування → списання, баланси, ключі, проводки, формат `transaction.events`;
2. повторна доставка команди: застосовано й відповіли рівно один раз;
3. відмови резерву: брак коштів, інша валюта, заблокований рахунок, неіснуючий рахунок, денний ліміт з урахуванням резервів;
4. відмова зарахування на закритий рахунок;
5. компенсація знімає резерв, баланс і ledger не змінюються, повтор `ReleaseFunds` ігнорується;
6. `ReleaseFunds` раніше за `ReserveFunds` залишає «надгробок», запізнілий резерв відхиляється;
7. `ConfirmDebit` без резерву не дає відповіді (переказ піде на звірку);
8. зміна балансу інвалідує кеш Redis.

## 4. Наскрізна перевірка

Кореневий compose запущено як окремий проєкт `bank-e2e` на зсунутих портах (15433/15434/27018/16379/19092),
бо на машині вже працював compose-стек account-service (5433/6379/9092/8090) і локальна MongoDB (27017).
Сервіси: account 18080, transaction 18081, transfer 18083 з `SPRING_PROFILES_ACTIVE=simulator SIMULATOR_ACCOUNT_ENABLED=false`
(заглушкою лишився тільки антифрод). Початкові баланси задано SQL-оновленням: API поповнення в account-service немає.

| Сценарій | Результат |
|---|---|
| A(1000) → B(50), 300.00 | `FRAUD_CHECK → RESERVING → CREDITING → COMPLETING → COMPLETED` за ≈2.0 с; A = 700, B = 350, резерви 0; в історії A: `DEBIT 300 TRANSFER` (контрагент = IBAN B), в історії B: `CREDIT 300` (контрагент = IBAN A) ✔ |
| A → B, 5000.00 | `REJECTED`, reason `INSUFFICIENT_FUNDS` за ≈1.2 с; баланси без змін ✔ |
| A → C (C заблокований), 100.00 | `… CREDITING → COMPENSATING → FAILED`, reason `BENEFICIARY_NOT_ACTIVE` за ≈2.2 с; резерв A знято (reserved = 0), баланс A без змін ✔ |
| Повтор `POST /transfers` з тим самим `Idempotency-Key` | `200`, `Idempotent-Replay: true` ✔ |
| Повторна публікація 3 команд успішного переказу в `account.commands` | у логах `Duplicate command … skipped` ×3; баланси без змін; нових відповідей не з'явилось (у outbox 3 відповіді на переказ) ✔ |
| Повторна публікація 2 подій у `transaction.events` | `Duplicate eventId=… skipped` ×2; кількість записів історії 2 → 2 ✔ |
| Звірка | сума балансів A+B+C = 1050.00 (як на початку); ledger: 2 DEBIT + 2 CREDIT; резерви: 2 CONFIRMED, 1 RELEASED; неопублікованих outbox-рядків 0 в обох БД; ERROR у логах трьох сервісів: 0 ✔ |

Після перевірки сервіси зупинено, `docker compose -p bank-e2e down -v` виконано. Контейнери, запущені до перевірки (стек account-service), не зачіпались.

Побічне спостереження: одразу після створення рахунку і SQL-поповнення GET повертав `balance=0`, бо `create()` кладе рахунок у кеш (`@CachePut`), а SQL кеш оминає. Це артефакт способу поповнення в тесті. Після першої операції саги кеш інвалідовано, і далі значення правильні.

## 5. Аналіз

### Що тепер працює наскрізно
- Сага переказу з реальним учасником Account Service: резерв, зарахування, фіналізація списання, компенсація. Кожен крок транзакційний (зміна балансу + відмітка про обробку + відповідь + подія в одній транзакції БД), повідомлення передаються через Transactional Outbox у обох напрямках.
- Ідемпотентність на всіх трьох межах: `Idempotency-Key` на REST, `processed_messages` за `commandId` в account-service і за `eventId` у transfer-service, унікальний `eventId` у Mongo для історії. Ідентифікатори відповідей і проводок детерміновані, тож навіть повторна генерація не дасть дубля.
- Історія (CQRS read-модель) наповнюється з ledger: по одному запису на кожну реальну зміну балансу, з контрагентом.
- Одна інфраструктура з одного `docker-compose.yml`, сервіси налаштовуються змінними оточення.

### Обмеження, що лишились
1. **Антифрод — заглушка.** Рішення визначає копійчана частина суми; реальний Fraud Service має слухати `fraud.commands` і відповідати в `fraud.events` за тим самим контрактом.
2. **Гарантії доставки: at-least-once.** Outbox-публікатор опитує БД (500 мс), тож затримка ≈ кількість кроків × інтервал (≈2 с на переказ). Порядок гарантовано лише в межах ключа (рахунок або переказ). `processed_messages` і опубліковані outbox-рядки ростуть (в account-service outbox чиститься через 7 днів, `processed_messages` не чиститься в жодному сервісі).
3. **Узгодженість — eventual.** Між `Credited` і `Debited` гроші вже є в отримувача, а у відправника ще утримані: сума балансів тимчасово більша, хоча доступний залишок відправника вже зменшено. Це властиво обраному порядку кроків саги. Історія відстає від ledger на час доставки.
4. **Таймаути.** Якщо account-service недоступний довше за `step-timeout × max-attempts` з backoff (до кількох хвилин), сага йде в `COMPENSATING` (для резерву) або в `ACTION_REQUIRED`. «Надгробок» у `fund_reservations` захищає від запізнілого резерву. Але `ConfirmDebit` без резерву і `ReleaseFunds` після списання не мають відповіді в контракті: такі перекази після вичерпання повторів потрапляють в `ACTION_REQUIRED` без явної причини від учасника.
5. **Кеш.** Інвалідація Redis виконується після коміту. Якщо Redis у цей момент недоступний, обробник отримає виняток уже після коміту; повтор буде відкинуто як дублікат, а застарілий кеш проживе до TTL (5 хв). Баланс у `GET /accounts/{id}` може відставати не більше ніж на TTL.
6. **Немає поповнення рахунку** (deposit/top-up) і зовнішніх переказів; баланс для демонстрації задається SQL.
7. `transfer.events` і `account.events` поки ніхто не споживає.
8. Автентифікації немає (зокрема `/review` і операцій над рахунками).

### Ризики
- Одночасне ввімкнення `AccountServiceSimulator` і реального account-service дасть дві відповіді на кожну команду: перша переможе, і результат буде недетермінованим. Тому прапорець задокументовано, а за замовчуванням для `simulator` він `true` лише заради наявних тестів.
- `apache/kafka:latest` і `kafka-ui:latest` не зафіксовані за версією, тож оновлення образу може змінити поведінку.
- Песимістичне блокування рахунку серіалізує всі операції над ним. Для «гарячих» рахунків (мерчантів) це вузьке місце.
- Обчислення денного ліміту залежить від часового поясу (UTC) і враховує активні резерви, що може відрізнятися від бізнес-правил банку.

### Рекомендації для магістерської роботи
1. Описати в тексті таблицю контрактів (§1) і діаграму послідовності саги з outbox на обох боках; результати §4 (≈1.2–2.2 с на переказ, 0 розбіжностей у звірці) використати як експериментальне підтвердження коректності.
2. Додати експеримент на відмовостійкість: зупинка account-service посеред саги, kill -9 між комітом і публікацією, повторна доставка. Метрики: частка `COMPLETED / FAILED / ACTION_REQUIRED`, сума балансів до і після.
3. Навантажувальний тест (k6 вже є в account-service/perf): пропускна здатність переказів, вплив `poll-interval-ms` і блокувань на латентність; порівняти polling outbox з CDC (Debezium).
4. Додати в контракт явні відмови `DebitFailed` / `ReleaseFailed` замість мовчання і операцію поповнення рахунку з проводкою в ledger і подією в історії (категорія `OTHER` або нова `DEPOSIT`).
5. Реалізувати Fraud Service як окремий сервіс за існуючим контрактом; тоді профіль `simulator` для production-подібного запуску стане непотрібним.
6. Очищення `processed_messages` за TTL, зафіксовані версії образів, Dockerfile для transfer- і transaction-service та сервіси застосунків у compose (профіль `apps`).

## Запуск

> Оновлено в гілці `security-and-cache`: API всіх сервісів тепер вимагає JWT від Keycloak (входить у кореневий
> `docker-compose.yml`, порт 8180). Ролі, правила доступу, кеш і dev-користувачі описано в `SECURITY-CACHE-REPORT.md`.
>
> Оновлено в гілці `api-gateway`: єдина точка входу — API Gateway на порту 8088. Усе в Docker:
> `mvn -DskipTests package` у кожній теці сервісу, далі `docker compose --profile apps up -d --build`; назовні опубліковано лише gateway.
> Деталі — `API-GATEWAY-REPORT.md`. Нижче — dev-запуск сервісів з хоста.

```bash
docker compose up -d                                   # з кореня: БД, Mongo, Redis, Kafka, Keycloak
cd account-service     && mvn spring-boot:run          # 8080
cd transaction-service && mvn spring-boot:run          # 8081
cd transfer-service    && SPRING_PROFILES_ACTIVE=simulator SIMULATOR_ACCOUNT_ENABLED=false mvn spring-boot:run   # 8083
# токен (dev): curl -X POST localhost:8180/realms/bank/protocol/openid-connect/token -d grant_type=password \
#   -d client_id=bank-cli -d client_secret=bank-cli-dev-secret -d username=client1 -d password=client1
```
Якщо 27017 зайнятий локальною MongoDB: `MONGO_PORT=27018 docker compose up -d` і `MONGO_URI=mongodb://localhost:27018/history_db` для transaction-service.
Стек з `account-service/docker-compose.yml` одночасно з кореневим не запускати: вони займають ті самі порти.
