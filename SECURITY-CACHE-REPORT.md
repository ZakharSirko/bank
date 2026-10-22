# Авторизація та кешування

Гілка `security-and-cache` (від `integrate-services`), 2026-10-22.

## 1. Архітектура авторизації

```
 Swagger UI / фронт ──(Authorization Code + PKCE, клієнт bank-web)──▶ Keycloak (realm bank)
 скрипти / e2e ───────(password grant, клієнт bank-cli, лише dev)────▶     │ видає JWT (RS256)
                                                                           ▼
 запит + Authorization: Bearer <JWT> ──▶ account / transfer / transaction service
                                          1) підпис і issuer: JWKS з issuer-uri (OAuth2 Resource Server)
                                          2) URL-рівень: усе, крім /v3/api-docs і /swagger-ui, лише з токеном
                                          3) метод-рівень: @PreAuthorize / @PostAuthorize (ролі + власність)
 Kafka між сервісами: без токенів; ідентичність ініціатора передається в повідомленнях (initiatorId, ownerId)
```

- **Ідентичність:** `sub` токена = id користувача в Keycloak = `ownerId` рахунку = `initiatorId` переказу.
- **Ролі** (realm roles → `ROLE_*` через `KeycloakRealmRoleConverter`): `CLIENT`, `OPERATOR`, `ADMIN`.
  `ADMIN` у Keycloak композитна роль, що включає `OPERATOR`; токен адміністратора містить обидві.
  Токен без жодної з цих ролей не дає доступу до даних.
- **Stateless:** сесій і CSRF немає (токен у заголовку, а не в cookie); 401/403 у форматі RFC 7807, як і решта помилок API.
  401 містить `WWW-Authenticate: Bearer` (RFC 6750). `AccessDeniedException` з `@PreAuthorize` раніше перехопив би
  загальний `@ExceptionHandler(Exception.class)` і повернув 500, тому для нього додано окремі обробники.

### Матриця доступу

| Сервіс / дія | CLIENT | OPERATOR / ADMIN | Де перевіряється |
|---|---|---|---|
| **account** відкрити рахунок | лише на себе (`ownerId` = `sub`) | будь-кому | `AccountAccess.canOpenFor` |
| переглянути / змінити назву, ліміт / закрити | лише свій | будь-який | `AccountAccess.canAccess` (власник з рахунку, зокрема з кешу) |
| список рахунків | лише свої (чужий `ownerId` → 403) | усі, з фільтрами | `AccountAccess.restrict` |
| змінити статус (блокування) | ✗ | ✓ | `hasAnyRole('OPERATOR','ADMIN')` |
| **transfer** створити переказ | ✓ (ініціатор = `sub`) | ✗ (розділення обов'язків) | `hasRole('CLIENT')` |
| рахунок-відправник має належати ініціатору | перевіряє account-service під час `ReserveFunds` → `ReserveFailed: NOT_ACCOUNT_OWNER` | | `AccountCommandHandler` |
| переглянути переказ / історію саги | лише свої | усі | `TransferAccess.canRead` |
| список переказів | лише свої | усі | `TransferAccess.visibleInitiator` |
| ручна перевірка (`/review`) | ✗ | ✓ | `hasAnyRole('OPERATOR','ADMIN')` |
| **transaction** виписка / статистика рахунку | лише свого (за `ownerId` у записах) | усіх | `HistoryAccess.canReadAccount` (до звернення в кеш) |
| операція за id | лише своя | будь-яка | `@PostAuthorize HistoryAccess.canRead` |
| запис події вручну (`POST /transactions`) | ✗ | ✓ | `hasAnyRole('OPERATOR','ADMIN')` |

**Чому власність рахунку-відправника перевіряє account-service, а не transfer-service.** Дані про власника
є лише в account-service. Синхронний REST-виклик із transfer-service додав би зв'язність і точку відмови
в шлях приймання переказу. Натомість `initiatorId` переходить у команду `ReserveFunds`, а власник даних
відмовляє асинхронно, тим самим механізмом, що й у разі браку коштів. Переказ від чужого рахунку
завершується `REJECTED`, і гроші не рухаються. Ціна рішення: відмова приходить не одразу у відповіді на POST, а через сагу (≈1 с).

**Idempotency-Key тепер унікальний у межах користувача** (міграція `V3__transfer_initiator.sql`,
індекс `(initiator_id, idempotency_key) NULLS NOT DISTINCT`). Раніше ключ був глобальним: клієнт, який
повторив чужий ключ із тим самим тілом, отримав би у відповідь чужий переказ.

## 2. Список змін

### Інфраструктура
| Файл | Зміна |
|---|---|
| `docker-compose.yml` | Keycloak `quay.io/keycloak/keycloak:25.0.6` (`start-dev --import-realm`, порт 8180, healthcheck); змінна `KEYCLOAK_PORT` |
| `infra/keycloak/realm-bank.json` (новий) | realm `bank`: ролі, 4 dev-користувачі з фіксованими id, клієнти `bank-web` (public, PKCE S256) і `bank-cli` (confidential, password grant, лише dev) |

### account-service
| Файл | Зміна |
|---|---|
| `security/SecurityConfig`, `KeycloakRealmRoleConverter`, `ProblemDetailSecurityHandlers`, `CurrentUser`, `AccountAccess` (нові) | Resource Server, ролі, 401/403 у форматі RFC 7807, правила доступу |
| `web/v1/AccountControllerV1`, `web/v2/AccountControllerV2` | `@PreAuthorize`, обмеження списку |
| `web/error/ApiExceptionHandler` | 403/401 замість 500 для винятків безпеки |
| `config/OpenApiConfig` | схеми безпеки `keycloak` (OAuth2 code flow) і `bearer` |
| `saga/AccountCommand`, `AccountCommandHandler` | `initiatorId` → відмова `NOT_ACCOUNT_OWNER`; `ownerId` у `TransactionBookedEvent` |
| `config/RedisCacheConfig`, `config/ResilientCacheManager` (новий) | див. §3 |
| `pom.xml`, `application.properties` | `spring-boot-starter-oauth2-resource-server`, `spring-security-test`; `JWT_ISSUER_URI`, `ACCOUNT_CACHE_TTL`, Swagger OAuth |

### transfer-service
| Файл | Зміна |
|---|---|
| `security/*` (нові, `TransferAccess`) | як в account-service + правила для переказів |
| `db/migration/V3__transfer_initiator.sql` (новий) | `initiator_id`, ідемпотентність у межах користувача, індекс «мої перекази» |
| `domain/Transfer`, `service/*`, `repository/*`, `dto/TransferResponse`, `TransferMapper` | `initiatorId` у переказі, пошуку й відповіді |
| `saga/CommandMessage`, `TransferEventMessage`, `SagaMessenger` | `initiatorId` у командах (перевірка власності) і подіях (аудит) |
| `web/TransferController`, `web/error/ApiExceptionHandler`, `config/OpenApiConfig` | `@PreAuthorize`, 401/403, схеми безпеки |

### transaction-service
| Файл | Зміна |
|---|---|
| `security/*` (нові, `HistoryAccess`) | Resource Server + правила для історії |
| `domain/TransactionRecord`, `dto/IngestTransactionRequest`, `TransactionResponse`, `TransactionMapper` | поле `ownerId` (з події account-service) |
| `web/TransactionController`, `StatisticsController`, `web/error/ApiExceptionHandler`, `config/OpenApiConfig` | `@PreAuthorize`/`@PostAuthorize`, 401/403, схеми безпеки |
| `cache/StatisticsCacheKeys`, `config/StatisticsCacheConfig`, `config/ResilientCacheManager` (нові) | кеш статистики, див. §3 |
| `service/StatisticsService`, `service/TransactionService` | `@Cacheable` на 4 агрегаціях; інвалідація версії рахунку після запису |
| `pom.xml`, `application.properties` | resource server, cache, data-redis; `REDIS_*`, `CACHE_ENABLED`, `STATISTICS_CACHE_TTL` |

## 3. Кеш: рішення та обґрунтування

### account-service (кеш рахунків, Redis): перевірено й виправлено
| Що знайдено | Що зроблено |
|---|---|
| **Недоступний Redis давав 500 на будь-який запис.** `TransactionAwareCacheManagerProxy` відкладає `put`/`evict` до `afterCommit`, тож виняток Redis вилітає вже після коміту, повз `CacheErrorHandler`. Тест `AccountCacheResilienceTest` без виправлення падає з `500` на `POST /accounts`, з виправленням проходить | `ResilientCacheManager`: обгортка під транзакційним декоратором. Збій читання = промах (дані з PostgreSQL), збій запису/видалення лише логується |
| TTL з `spring.cache.redis.time-to-live` ігнорувався: власний `CacheManager` мав жорсткі 5 хв | TTL з властивості (`ACCOUNT_CACHE_TTL`, за замовчуванням 5m) |
| Ключі без версії формату: після додавання поля `reserved` старі записи десеріалізувались з `null` | префікс `account-service:v2:accounts::<id>`, невідомі поля ігноруються |
| Сага інвалідувала кеш через `evict`, і збій Redis валив би обробку команди | `evict` іде через транзакційний декоратор (після коміту) і безпечну обгортку |
| Авторизація | Кеш за id не обходить перевірку: `AccountAccess` бере власника з прочитаного (зокрема з кешу) рахунку. `ownerId` незмінний, тож застарілий запис не може дати чужого доступу. Тест: client2 отримує 403 на рахунок, що вже лежить у Redis |

Що свідомо **не** кешується: список рахунків (пагінація з фільтрами, мала частка повторів, складна інвалідація).

### transaction-service (кеш агрегацій статистики, Redis): додано
- **Що:** `summary` ($facet), `daily`, `top-counterparties`, `by-category`: агрегації по періоду, найдорожчі запити сервісу.
  Виписки (сторінки з фільтрами) і пошук за id не кешуються: це дешеві індексні запити з безліччю комбінацій параметрів.
- **Ключ:** `transaction-service:v1:<кеш>::<accountId>:v<версія рахунку>:<валюта>:<from>:<to>[:<direction>:<limit>]`.
- **Інвалідація версіями (generational keys):** після кожного нового запису рахунку `INCR stats-version:<accountId>`.
  Усі агрегації цього рахунку перестають читатися миттєво, інші рахунки не зачіпаються, перебирати ключі не потрібно,
  осиротілі записи зникають за TTL (10 хв, `STATISTICS_CACHE_TTL`). Застаріле значення не може потрапити під нову версію:
  версія читається до обчислення, а збільшується після запису в MongoDB.
- **Чому не лише короткий TTL:** історія додається після кожного переказу, тож користувач бачив би
  розбіжність між випискою і статистикою аж до кінця TTL. Версії дають свіжі дані одразу після події, а TTL лише прибирає сміття.
- **Авторизація:** `@PreAuthorize` на контролері виконується до звернення в кеш.
- **Збій Redis:** промах + розрахунок у MongoDB (`StatisticsCacheResilienceTest`). Якщо Redis недоступний саме
  в момент інвалідації, статистика рахунку може бути застарілою до кінця TTL (обмеження, див. §6).

### transfer-service: кеш не додано (свідомо)
- `GET /transfers/{id}` — це вибірка за первинним ключем (одиниці мс), а статус змінюється кілька разів за секунду саги.
  Кеш мав би низьку частку влучань і ризик показати застарілий статус, а клієнт якраз опитує статус, щоб побачити зміну.
- Ідемпотентність і стан саги мусять бути строго узгодженими і живуть у PostgreSQL під блокуваннями, тож кешувати їх не можна.
- Варіант на майбутнє (якщо опитування статусу стане навантаженням): HTTP `ETag` за полем `version` + `304 Not Modified`,
  або кеш лише для завершених (незмінних) переказів.

### Замір (до/після) для статистики transaction-service
50 000 операцій одного рахунку за місяць у MongoDB 7 (Docker), запити через HTTP з JWT (включно з перевіркою доступу);
«промах» = версію рахунку збільшено перед кожним запитом (15 запитів), «влучання» = 50 повторних запитів.

| Запит | промах: медіана / p95, мс | влучання: медіана / p95, мс | прискорення (медіана) |
|---|---|---|---|
| summary ($facet) | 118.4 / 120.9 | 4.9 / 5.8 | ×24 |
| daily ($group by day) | 99.0 / 111.4 | 4.1 / 5.1 | ×24 |
| top-counterparties | 87.5 / 92.6 | 3.7 / 4.4 | ×24 |
| by-category | 76.7 / 81.6 | 3.6 / 4.7 | ×21 |

Окремо: читання рахунку в account-service з кешу ≈4–7 мс на HTTP-запит (з перевіркою JWT).

## 4. Результати тестів

JDK 25, Maven 3.9, Testcontainers (PostgreSQL 16, MongoDB 7, Redis 7, Kafka 7.6). Повні прогони `mvn test`:

| Сервіс | До (integrate-services) | Після | Нових тестів |
|---|---|---|---|
| account-service | 37/37 | **46/46** ✔ | +9 |
| transfer-service | 57/57 | **63/63** ✔ | +6 |
| transaction-service | 28/28 | **37/37** ✔ | +9 |
| **Разом** | 122 | **146, 0 падінь, 0 пропущених** | +24 |

Нові тести:
- `AccountSecurityIntegrationTest` (7): 401 з `WWW-Authenticate`, відкритий Swagger, відкриття рахунку лише на себе, чужий рахунок → 403 (зокрема з кешу; v1 і v2; GET/PUT/DELETE), список лише своїх, статус лише для персоналу, токен без ролі → 403.
- `AccountCacheResilienceTest` (1): API й сага працюють, коли Redis недоступний (без виправлення → 500).
- `AccountSagaCommandIntegrationTest` (+1): резерв з чужого рахунку → `NOT_ACCOUNT_OWNER`; `ownerId` у події історії.
- `TransferSecurityIntegrationTest` (6): 401, переказ створює лише CLIENT, свої/чужі перекази й історія саги, Idempotency-Key у межах користувача, review лише оператор, `initiatorId` у команді `ReserveFunds`.
- `TransactionSecurityIntegrationTest` (5): 401, своя/чужа виписка, статистика й операція за id, порожня історія без помилки, записи без власника лише для персоналу, ручний запис лише для персоналу.
- `StatisticsCacheIntegrationTest` (3): влучання (документ, вставлений повз сервіс, не видно), інвалідація лише свого рахунку, окремі ключі для різних параметрів.
- `StatisticsCacheResilienceTest` (1): запис і статистика без Redis.

Наявні тести не вимикались. Вони працюють від імені користувача, заданого явно (`defaultRequest(... jwt ...)`):
у функціональних тестах — оператор або клієнт, рішення оператора — `.with(operator())`.

## 5. Наскрізна перевірка

Стек `bank-e2e` (зсунуті порти, Keycloak 18180), сервіси на 18080/18081/18083, transfer-service лише з антифрод-заглушкою.
Токени отримано з Keycloak (password grant, `bank-cli`). Після перевірки сервіси зупинено, `docker compose -p bank-e2e down -v`.

| Перевірка | Результат |
|---|---|
| Без токена / з невалідним токеном | 401 у всіх трьох сервісах, тіло RFC 7807; `/v3/api-docs` — 200 |
| Токен admin | `realm_access.roles = [OPERATOR, ADMIN]` (композитна роль) |
| client1 відкриває рахунок на client2 | 403 |
| client2 → рахунок client1 (GET v1/v2, PUT, DELETE) | 403 ×4; список client2 — лише його рахунок; оператор бачить обидва |
| client1 блокує свій рахунок (`PATCH /status`) | 403; admin блокує рахунок — 200; operator розблоковує — 200 |
| Переказ client1 300.00 | `COMPLETED`; баланси 1000/50 → 700/350; історія: client1 — DEBIT (ownerId = client1), client2 — CREDIT |
| client2 → історія/статистика рахунку client1, переказ client1, його історія | 403 ×4; список переказів client2 — 0, client1 — 1 |
| client2 переказує з рахунку client1 | `REJECTED`, reason `NOT_ACCOUNT_OWNER`, баланси без змін |
| Недостатньо коштів | `REJECTED INSUFFICIENT_FUNDS` |
| Оператор створює переказ | 403 |
| Сума .15 → `MANUAL_REVIEW`; review від client1 / operator | 403 / 200 → `COMPLETED` (689.85 / 360.15) |
| Один Idempotency-Key у client1 і client2 | два різні перекази |
| Кеш статистики | ключ `…stats-summary::<A1>:v4:UAH:…`; після нового переказу версія 4 → 5, summary 4 → 5 операцій |
| Кеш рахунків | ключі `account-service:v2:accounts::<id>`, TTL 300 с; після операції саги ключ видаляється |
| Звірка | сума балансів 1050 до і після; outbox порожній; ERROR у логах — 0 |

## 6. Обмеження та подальші кроки

Обмеження:
- **Dev-налаштування Keycloak:** `start-dev`, H2 усередині контейнера (realm імпортується заново при кожному створенні), паролі в realm-файлі,
  password grant у `bank-cli`, HTTP без TLS. Для production: `start` з PostgreSQL, TLS, без password grant, секрети поза репозиторієм.
- Токени перевіряються лише за issuer і підписом. Перевірки `aud` (аудиторії сервісу) немає: токен, виданий для одного сервісу realm, приймуть усі три.
  Рекомендовано окремий audience mapper у Keycloak і перевірку `aud`.
- Відкликання токена діє лише після закінчення його строку (15 хв). Можна скоротити строк або використати introspection.
- Kafka без автентифікації та ACL: будь-хто з доступом до брокера може надіслати команду `ReserveFunds` з довільним `initiatorId`.
  Перевірки на рівні повідомлень довіряють внутрішній мережі.
- Відмова `NOT_ACCOUNT_OWNER` асинхронна: POST повертає 202, а `REJECTED` з'являється через сагу.
- Інвалідація кешу статистики під час недоступності Redis не виконується: застарілість обмежена TTL (10 хв).
- Записи історії, створені до цієї гілки (без `ownerId`), бачать лише працівники банку. Потрібна разова міграція даних з account-service.

Рекомендації (не реалізовано):
- **API Gateway** (Spring Cloud Gateway / Kong): єдина точка входу, перевірка токена, CORS, маршрутизація, Token Relay для фронта.
- **Rate limiting** (Redis token bucket на шлюзі): окремо для `POST /transfers` і для `/token`.
- **Kafka:** SASL/SCRAM або mTLS між сервісами й брокером, ACL на топіки (лише transfer-service пише в `account.commands`, лише account-service — в `account.replies` і `transaction.events`), підпис повідомлень.
- **Аудит:** журнал рішень безпеки (хто, що, коли, результат), зокрема `review` оператора з `sub` і коментарем; `initiatorId` уже є в `transfer.events`.
- **Спостережуваність:** Micrometer + Prometheus (влучання/промахи кешу, 401/403 за сервісом, тривалість саги), трасування OpenTelemetry через Kafka-заголовки, кореляція за `transferId`.
- Service-to-service токени (client credentials), якщо з'являться синхронні виклики між сервісами.

## 7. Запуск

```bash
docker compose up -d                       # з кореня: БД, Mongo, Redis, Kafka, Keycloak (8180)
cd account-service     && mvn spring-boot:run   # 8080
cd transaction-service && mvn spring-boot:run   # 8081
cd transfer-service    && SPRING_PROFILES_ACTIVE=simulator SIMULATOR_ACCOUNT_ENABLED=false mvn spring-boot:run   # 8083
```

Отримати токен (лише dev):
```bash
curl -s -X POST http://localhost:8180/realms/bank/protocol/openid-connect/token \
  -d grant_type=password -d client_id=bank-cli -d client_secret=bank-cli-dev-secret \
  -d username=client1 -d password=client1
```

| Користувач (dev) | Пароль | Роль | id (`sub`) |
|---|---|---|---|
| client1 | client1 | CLIENT | 11111111-1111-1111-1111-111111111111 |
| client2 | client2 | CLIENT | 22222222-2222-2222-2222-222222222222 |
| operator | operator | OPERATOR | 33333333-3333-3333-3333-333333333333 |
| admin | admin | ADMIN (+OPERATOR) | 44444444-4444-4444-4444-444444444444 |

Swagger UI кожного сервісу: кнопка **Authorize**, далі схема `keycloak` (клієнт `bank-web`, PKCE) або вставлений токен у схему `bearer`.
Адмінка Keycloak: http://localhost:8180 (admin / admin). Якщо порти зайняті, задайте `KEYCLOAK_PORT` і передайте сервісам `JWT_ISSUER_URI=http://localhost:<порт>/realms/bank`.
