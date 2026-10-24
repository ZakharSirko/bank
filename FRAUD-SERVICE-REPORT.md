# Fraud Service: антифрод-перевірка переказів

Гілка `fraud-service` (від `api-gateway`), 2026-10-24. Новий модуль `fraud-service`: Spring Boot 3.3.5, Java 21, власна БД
PostgreSQL `fraud-db` (Flyway), Kafka, OAuth2 resource server. Замінює `FraudServiceSimulator` у запущеній системі
(заглушка лишилася в transfer-service для його автотестів і профілю `simulator`).

## 1. Архітектура

```
 transfer-service (оркестратор саги)                      fraud-service                                  fraud-db (PostgreSQL)
 ┌──────────────────────────────┐  fraud.commands   ┌────────────────────────────────────────┐      ┌─────────────────────────┐
 │ FRAUD_CHECK: CheckFraud ─────┼──────────────────▶│ FraudCommandListener                   │      │ processed_messages      │
 │  (outbox, key = transferId)  │                   │  └ FraudCheckService (одна транзакція):│─────▶│ fraud_checks            │
 │                              │                   │     дедуплікація за commandId          │      │ known_recipients        │
 │ FraudApproved  → RESERVING   │   fraud.events    │     контекст: вікно, отримувачі, ЧС    │      │ blocked_accounts        │
 │ FraudReview    → MANUAL_REV. │◀──────────────────┼──── RiskEngine: Σ ваг правил → рішення │      │ outbox_events           │
 │ FraudRejected  → REJECTED    │  (outbox → Kafka) │     запис перевірки + відповідь в outbox│      └─────────────────────────┘
 │ таймаут → MANUAL_REVIEW      │                   │                                        │
 │   (FRAUD_UNAVAILABLE)        │  transfer.events  │ TransferEventListener: TransferCompleted│
 │ TransferCompleted ───────────┼──────────────────▶│  → отримувач стає «відомим» ініціатору │
 └──────────────────────────────┘                   │ REST /api/v1/fraud/** (OPERATOR/ADMIN) │◀── API Gateway :8088 (маршрут fraud,
                                                    └────────────────────────────────────────┘     circuit breaker, rate limit)
```

- **Контракт не змінювався.** Команда `CheckFraud` від transfer-service уже містить усе потрібне правилам: `transferId`,
  `sourceAccountId`, `destinationAccountId`, `amount {value, currency}`, `initiatorId`, `commandId`, `attempt`. Відповідь має формат
  `ReplyMessage` оркестратора (`eventId`, `eventType`, `transferId`, `reason`) плюс додаткові поля `decision`, `score`, `rules`
  (`ReplyMessage` ігнорує невідомі поля, тож transfer-service не змінено).
- **Причина до `Transfer.reason`:** `FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90` / `FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100`.
  Оркестратор бере `reason` з відповіді (як і раніше для `FRAUD_REVIEW`/`SIMULATED_FRAUD`), тож клієнт і оператор бачать, чому
  переказ зупинено. Довжина обмежена 100 символами (розмір колонки `transfers.reason`).
- **Надійність — ті самі патерни, що в інших сервісах:**
  - Idempotent Consumer: `processed_messages` (`ON CONFLICT DO NOTHING`) за `commandId`. Повтор оркестратора після таймауту має
    той самий `commandId` і відкидається. Якщо перевірка для переказу вже є, але `commandId` новий, сервіс повторно надсилає
    збережене рішення, не перераховуючи його.
  - Transactional Outbox: запис перевірки і відповідь — в одній транзакції; publisher кожні 500 мс. `eventId` відповіді
    детермінований (`UUID.nameUUIDFromBytes(commandId + ":reply")`), тож дублікат відповіді оркестратор теж відкине.
  - DLT `fraud.commands.DLT`, `transfer.events.DLT` для повідомлень, які не вдається розібрати.
- **Недоступність антифроду** обробляє оркестратор: після `step-timeout × max-attempts` переказ іде в `MANUAL_REVIEW` з reason
  `FRAUD_UNAVAILABLE` (fail-safe: без перевірки гроші не рухаються, але й автоматичної відмови немає).

## 2. Модель ризику

Кожне правило — окремий клас `FraudRule` (`rules/*Rule.java`, порядок — `@Order`). Правило отримує незмінний `CheckContext`
(сума, валюта, час, лічильники вікна, «відомий отримувач», чорний список) і повертає список спрацювань `RuleHit(code, weight)`.
`RiskEngine` додає ваги: **score ≥ 100 → REJECT, score ≥ 50 → REVIEW, інакше APPROVE**. Усі пороги, ваги й межі — у
`application.properties` (`fraud.*`, record `FraudProperties`); деякі можна задати змінними середовища (`FRAUD_SCORE_REVIEW`,
`FRAUD_SCORE_REJECT`, `FRAUD_VELOCITY_WINDOW`, `FRAUD_VELOCITY_MAX_COUNT`).

| Правило (код) | Умова | Вага | Окремо — рішення |
|---|---|---|---|
| `LARGE_AMOUNT` | сума ≥ 50 000 UAH / 1 500 USD, EUR | 60 | REVIEW |
| `VERY_LARGE_AMOUNT` | сума ≥ 500 000 UAH / 15 000 USD, EUR (замість `LARGE_AMOUNT`) | 100 | REJECT |
| `HIGH_FREQUENCY` | понад 10 переказів ініціатора за 10 хв (цей — 11-й) | 50 | REVIEW |
| `HIGH_VOLUME` | сума за 10 хв разом із цим переказом > 100 000 UAH / 3 000 USD, EUR | 50 | REVIEW |
| `NEW_RECIPIENT` | ініціатор ще не завершив жодного переказу цьому отримувачу, сума ≥ 10 000 UAH / 300 USD, EUR | 30 | APPROVE |
| `BLOCKLISTED_ACCOUNT` | рахунок відправника або отримувача в чорному списку | 100 | REJECT |
| `NIGHT_TIME` | 00:00–06:00 Europe/Kyiv, сума ≥ 20 000 UAH / 600 USD, EUR | 20 | APPROVE |

**Обґрунтування.**
- *Адитивний score замість «першого правила, що спрацювало».* Слабкі сигнали окремо не зупиняють переказ, але разом — так:
  новий отримувач (30) + ніч (20) = 50 → REVIEW; велика сума (60) + новий отримувач (30) + ніч (20) = 110 → REJECT. Так влаштовані
  rule-based скорингові системи банків. Модель легко пояснити оператору: у відповіді й у перевірці видно кожне правило з вагою.
- *Сума.* Пороги задано для кожної валюти, бо 50 000 UAH ≈ 1 200 USD. 50 000 UAH — межа, від якої більшість банків запитує
  підтвердження. 500 000 UAH для онлайн-переказу фізособи — нетипово, і без попередньої домовленості з банком автоматично не
  проводиться. Дуже велика сума замінює велику (вага 100, не 160), щоб score лишався читабельним.
- *Частота й обсяг (velocity)* — головна ознака захоплення облікового запису або «розпилення» коштів. Вікно — 10 хв (коротка
  атака). Ключ — ініціатор (`initiatorId` з JWT; без нього — рахунок відправника). Тож ліміт не обійти, розкидавши перекази по
  кількох своїх рахунках. Частота рахує **всі спроби**, бо серія відхилених спроб сама є сигналом. Обсяг рахує лише **не відхилені**
  перевірки: гроші відхилених переказів не рухались, а одна відхилена спроба на 600 000 інакше «отруїла» б вікно для всіх
  звичайних переказів після неї. Цей дефект знайшов e2e: у першому прогоні переказ 15 000 після відхиленого 600 000 отримав
  `HIGH_VOLUME`. Виправлено, покрито тестом `rejectedAttempt_doesNotCountTowardsWindowVolume`.
- *Новий отримувач* — типова ознака шахрайства з соціальною інженерією («переведіть на безпечний рахунок»). Невеликі суми
  новим отримувачам звичайні, тому правило має поріг. Отримувач стає відомим після `TransferCompleted` з `transfer.events`, тобто
  лише після реально проведеного переказу, а не після спроби.
- *Чорний список* — рахунки-«мули», які веде ADMIN. Вага 100: відмова незалежно від інших правил.
- *Нічний час* — слабкий сигнал (20). Сам не зупиняє переказ, лише підсилює інші.

## 3. API (через gateway, `/api/v1/fraud/**`)

| Метод і шлях | Ролі | Опис |
|---|---|---|
| `GET /api/v1/fraud/checks/{transferId}` | OPERATOR, ADMIN | перевірка переказу: рішення, score, правила з вагами, reason; 404, якщо немає |
| `GET /api/v1/fraud/checks` | OPERATOR, ADMIN | список з фільтрами `decision`, `initiatorId`, `accountId` (відправник або отримувач), `from`, `to`; сторінки `page`, `size` (≤ 100); `sort=checkedAt\|score\|amount,asc\|desc` (інше поле → 400) |
| `GET /api/v1/fraud/blocklist` | OPERATOR, ADMIN | чорний список |
| `POST /api/v1/fraud/blocklist` | ADMIN | `{accountId, reason}` → 201; рахунок уже в списку → 409; без `reason` → 400 |
| `DELETE /api/v1/fraud/blocklist/{accountId}` | ADMIN | 204 (ідемпотентно) |

- CLIENT → 403, без токена → 401 (ProblemDetail, як в інших сервісах). Зміни чорного списку пишуться в окремий журнал аудиту
  `fraud.audit` (хто, коли, який рахунок, причина).
- Gateway: маршрут `fraud` з тим самим набором фільтрів (circuit breaker `fraud-service` з fallback, retry GET, rate limit, TokenRelay);
  Swagger UI gateway має пункт **fraud** (`/docs/fraud`). Коли fraud-service зупинено, `GET /api/v1/fraud/checks` повертає
  ProblemDetail 504 «fraud-service did not respond in time» за 5 с (TimeLimiter), далі breaker відкривається.

## 4. Схема БД (`V1__fraud_schema.sql`)

| Таблиця | Призначення |
|---|---|
| `fraud_checks` | одна перевірка на переказ (PK `transfer_id`, унікальний `command_id`): учасники, сума, `score`, `decision`, `rules` (`CODE:вага,…`), `checked_at`. Індекси `(initiator_key, checked_at desc)` для вікна velocity і `(decision, checked_at desc)` для списку оператора |
| `known_recipients` | пари (ініціатор, отримувач) після завершених переказів |
| `blocked_accounts` | чорний список: рахунок, причина, хто додав, коли |
| `processed_messages`, `outbox_events` | ідемпотентність і transactional outbox |

## 5. Docker Compose

- `fraud-db` (postgres:16-alpine, порт `${FRAUD_DB_PORT:-5435}`, том `fraud-db-data`) і `fraud-service` (профіль `apps`, порт не
  опубліковано, лише через gateway).
- transfer-service у compose більше **не** вмикає профіль `simulator`: антифрод тепер справжній. Додано змінні
  `SAGA_STEP_TIMEOUT` (за замовчуванням 10s) і `SAGA_MAX_ATTEMPTS` (5), щоб у перевірках можна було швидко побачити таймаут.
- Gateway отримав `FRAUD_SERVICE_URI=http://fraud-service:8080`.

## 6. Тести

`fraud-service`: **34 тести, усі зелені** (`mvn package`, Testcontainers postgres:16-alpine + cp-kafka 7.6.1).

| Клас | Тестів | Що перевіряє |
|---|---|---|
| `FraudRulesTest` (вкладені класи на кожне правило) | 12 | поріг суми включно і нижче порогу, заміна LARGE на VERY_LARGE, пороги інших валют; 10-й переказ у вікні — ок, 11-й — частота; обсяг; обидва сигнали разом; новий/відомий отримувач і мала сума; ЧС відправника або отримувача; велика сума вночі, мала вночі або вдень |
| `RiskEngineTest` | 8 | звичайний переказ → APPROVE без reason; новий отримувач сам < 50, а з ніччю = REVIEW; велика сума + новий отримувач → REVIEW з обома причинами, + ніч → REJECT; дуже велика сума або ЧС → REJECT самі; частота + обсяг → REJECT; reason ≤ 100 символів |
| `FraudKafkaIntegrationTest` | 8 | команда → відповідь у `fraud.events` (APPROVE, REVIEW з reason, REJECT); повторна команда → одна перевірка й одна відповідь; 11-й переказ → `HIGH_FREQUENCY`; відхилена спроба не входить в обсяг вікна; `TransferCompleted` → отримувач відомий; ЧС → REJECT |
| `FraudApiIntegrationTest` | 6 | 401 без токена; CLIENT → 403; оператор бачить перевірку з правилами; фільтри й сторінки; ADMIN керує ЧС, OPERATOR → 403; валідація (400, 409) |

`api-gateway`: 18 тестів, зелені (додано маршрут `fraud` і заглушку сервісу в `GatewayRoutingSecurityTest`).

## 7. E2E (окремий compose-проєкт `bank-fraud-e2e`, зсунуті порти, `SAGA_STEP_TIMEOUT=3s`, `SAGA_MAX_ATTEMPTS=2`)

Усе через gateway з токенами Keycloak. Рахунки: A1 client1 = 1 000, A2 client1 «Alice savings» = 200 000, B1 client2 = 50.

| # | Сценарій | Результат |
|---|---|---|
| 1 | A1 → B1 300 | `COMPLETED`; перевірка `APPROVE`, score 0 |
| 2 | A2 → B1 60 000 (B1 уже відомий) | `MANUAL_REVIEW`, reason `FRAUD_REVIEW:LARGE_AMOUNT;score=60`; review від client1 → 403, від operator → 200 → `COMPLETED` (A2 140 000, B1 60 350) |
| 3 | A2 → B1 600 000 | `REJECTED`, `FRAUD_REJECT:VERY_LARGE_AMOUNT,HIGH_VOLUME;score=150` |
| 4 | A2 → A1 15 000 (новий отримувач) | `COMPLETED`; перевірка `APPROVE`, score 30 (`NEW_RECIPIENT`) |
| 5 | ЧС: operator додає → 403; admin додає B1 → 201; A1 → B1 10 | `REJECTED`, `FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100`; operator бачить список; admin видаляє → 204 |
| 6 | client2: 11 переказів B1 → A1 по 1.00 поспіль | 10 × `COMPLETED`, 11-й — `MANUAL_REVIEW`, `FRAUD_REVIEW:HIGH_FREQUENCY;score=50` |
| 7 | доступ до перевірок | client1 → 403, без токена → 401; operator `?decision=REVIEW` → 2 записи (HIGH_FREQUENCY 50, LARGE_AMOUNT 60) |
| 8 | fraud-service зупинено, A1 → B1 5.00 | `MANUAL_REVIEW` / `FRAUD_UNAVAILABLE` за 22 с; історія `FRAUD_CHECK → MANUAL_REVIEW` |
| 9 | fraud-service запущено знову | обидві команди з Kafka (первинна + повтор) мають той самий `commandId`: одна перевірка, у лозі 2 × «Duplicate command … skipped»; запізніла відповідь — «Message FRAUD_APPROVED ignored … not expected in status MANUAL_REVIEW»; переказ лишився `MANUAL_REVIEW`, далі operator APPROVE → `COMPLETED` |
| 10 | звірка | сума A1+A2+B1 = 201 050 (без змін); рішення APPROVE 13 / REVIEW 2 / REJECT 2; неопублікованих outbox 0 у fraud-, account-, transfer-db |

Також перевірено: `/docs/fraud` через gateway (4 шляхи API); fallback gateway при зупиненому fraud-service (504 ProblemDetail).
`ERROR` у логах: 0 у gateway, account-, transaction-, fraud-service. У transfer-service один рядок — очікуваний
«Transfer … stuck in FRAUD_CHECK after 2 attempts» (сценарій 8, так оркестратор позначає ескалацію). Після перевірки стек
зупинено й видалено разом з томами та образами (`down -v --rmi local`).

Окремо `MANUAL-TESTING.md` оновлено під справжній антифрод (третій рахунок `Alice savings`, кроки 4.4–4.9, частота в 8.2,
звірка з fraud-db) і прогнано повністю в Windows PowerShell 5.1 як контрольний прогін (проєкт `bank-manual`, зсунуті порти):
усі 37 блоків дали очікуваний результат, приклади в інструкції — з цього прогону.

## 8. Обмеження

- **Правила, а не модель.** Пороги задано експертно, а не навчено на даних. Хибні спрацювання (наприклад, купівля авто) потрапляють
  на ручну перевірку. Ваги не адаптуються.
- **Вікно velocity — запит до БД** на кожну перевірку (індекс `initiator_key, checked_at`). Для тисяч перевірок за секунду вікно
  варто тримати в Redis (sorted set) або рахувати потоково (Kafka Streams).
- **Відомі отримувачі** з'являються лише після першого завершеного переказу і зберігаються безстроково.
- **Повторне рішення.** Якщо переказ уже пішов у `MANUAL_REVIEW` за таймаутом, запізніле рішення антифроду оркестратор ігнорує.
  Навіть `REJECT` чи `APPROVE` не застосовується автоматично, оператор бачить перевірку в `/fraud/checks` і вирішує сам.
- **Чорний список — лише рахунки** (не IBAN зовнішніх банків, не пристрої, не IP), без строку дії.
- **Нічний час — за київським часом банку**, а не за часовим поясом клієнта.
- Таблиця `processed_messages` на цій гілці росте без очищення (TTL-очищення додано в гілці `fixes`, див. `FIXES-REPORT.md`).

## 9. Ідеї розвитку

- **ML-модель** (градієнтний бустинг / логістична регресія) поверх тих самих ознак плюс нових: середня сума клієнта, відхилення від
  звичного часу, вік рахунку, частка нових отримувачів. Правила лишаються як жорсткі обмеження (ЧС, дуже велика сума), модель дає
  ймовірність замість адитивного score. Розмітка — рішення операторів у `MANUAL_REVIEW` (APPROVE/REJECT) як навчальна вибірка.
  Інтерфейс `FraudRule` уже дає змогу додати `MlScoreRule`, що викликає модель (ONNX у JVM або окремий сервіс) з таймаутом.
- **Графові ознаки:** граф «рахунок → рахунок» з `transfer.events` (Neo4j або in-memory). Ознаки: скільки різних відправників за добу
  переказують на рахунок (рахунок-«мул» — багато входів, швидкий вихід), ланцюжки транзитних переказів, відстань до рахунку з ЧС,
  спільні отримувачі в різних клієнтів.
- Пристрій та IP з gateway (`X-Forwarded-For`, fingerprint) як ознаки входу; підтвердження клієнтом (step-up/OTP) замість ручної
  перевірки оператором для середнього ризику.
- Метрики рішень і спрацювань правил (етап C, Micrometer) і дашборд частки REVIEW/REJECT для налаштування порогів.
