# API Gateway, circuit breaker, rate limiting

Гілка `api-gateway` (від `security-and-cache`), 2026-10-22. Новий модуль `api-gateway`: Spring Cloud Gateway 4.1.5
(release train 2023.0.3, сумісний зі Spring Boot 3.3.5), Java 21, порт 8088.

## 1. Архітектура

```
                      ┌──────────────────────────── API Gateway :8088 (єдиний опублікований порт застосунків) ───────────────────────────┐
 браузер / SPA ──────▶│ X-Request-Id ─▶ CORS ─▶ Security ─▶ маршрут: CircuitBreaker ─▶ Retry(GET) ─▶ RateLimiter ─▶ TokenRelay ─▶ -Cookie│──▶ account-service :8080
  (cookie BANK_SESSION)│                         │  ① Bearer JWT (resource server)                                                     │──▶ transfer-service
 API-клієнт ──────────▶│                         │  ② сесія BFF (oauth2Login, токени в Redis)                                          │──▶ transaction-service
  (Authorization)      └──────────────┬──────────┴──────────────────────────┬────────────────────────────┬──────────────────────────┘
                                      │                                     │                            │
                               Keycloak (realm bank)              Redis: сесії, token bucket     сервіси самі ще раз перевіряють
                               JWKS / token / logout              (rate limit)                   JWT (iss, підпис, aud) і права
```

Порядок обробки запиту:
1. `RequestIdWebFilter` (перший): бере `X-Request-Id` клієнта (якщо це схоже на id) або генерує новий; повертає його у відповіді,
   навіть для 401/429/503; пише рядок журналу доступу (id, метод, шлях, статус, мс, sub).
2. CORS (Spring Security, `CorsConfigurationSource`). Preflight обробляє сам gateway, сервіси CORS не налаштовують, тож заголовки не дублюються.
3. Безпека (див. §2): без валідної автентифікації запит до `/api/**` отримує 401 ProblemDetail і до сервісу не доходить.
4. Маршрут і фільтри (зовнішній → внутрішній): circuit breaker з fallback → retry лише для GET → rate limiter → TokenRelay →
   зняття `Cookie` і `X-XSRF-TOKEN` (сервісам потрібен лише JWT). Перед ними `GlobalFilter` додає `X-Request-Id` до запиту в сервіс.

### Маршрути (шляхи сервісів без змін, версіонування v1/v2 збережено)
| Шлях | Сервіс | Ліміт |
|---|---|---|
| `/api/v1/transactions/**`, `/api/v1/accounts/{id}/transactions`, `/api/v1/accounts/{id}/statistics/**` | transaction-service | api |
| `POST /api/v1/transfers` | transfer-service | **transfer-create** |
| `/api/v1/transfers/**` | transfer-service | api |
| `/api/v1/accounts/**`, `/api/v2/accounts/**` | account-service | api |
| `/docs/accounts/v1`, `/docs/accounts/v2`, `/docs/transfers`, `/docs/history` | `/v3/api-docs` сервісів | — |

Маршрути історії мають вищий пріоритет (`order`), ніж загальний маршрут рахунків, бо обидва починаються з `/api/v1/accounts/`.
URI сервісів задаються через `ACCOUNT_SERVICE_URI`, `TRANSFER_SERVICE_URI`, `TRANSACTION_SERVICE_URI`.
Swagger UI gateway (`/swagger-ui.html`) показує описи всіх сервісів; кнопка Try it out іде через gateway
(сервіси будують `servers` з `X-Forwarded-*`, `server.forward-headers-strategy=framework`).

## 2. Два способи автентифікації в одному ланцюгу

| | ① API-клієнт (Bearer) | ② Браузер / SPA (BFF) |
|---|---|---|
| Як автентифікується | `Authorization: Bearer <JWT>` | логін на Keycloak, далі cookie `BANK_SESSION` |
| Перевірка | підпис за JWKS, `iss` = публічна адреса Keycloak, `aud` містить `bank-api` | сесія Spring Session у Redis |
| Токен до сервісу | той самий заголовок, без змін | `TokenRelay`: access token із сесії, автооновлення refresh token-ом |
| Де живуть токени | у клієнта | лише на сервері (сесія в Redis), браузер їх не бачить |
| Сесія | не створюється | `HttpOnly`, `SameSite=Lax` (`Secure` — змінною для HTTPS), 30 хв |
| CSRF | не потрібен (браузер сам Bearer не додає) | обов'язковий для POST/PUT/PATCH/DELETE: cookie `XSRF-TOKEN` → заголовок `X-XSRF-TOKEN` |
| Без автентифікації | `/api/**` → 401 ProblemDetail + `WWW-Authenticate: Bearer` | сторінки → 302 на `/oauth2/authorization/keycloak` |

- **Клієнт `bank-gateway`** у Keycloak: конфіденційний, Authorization Code **+ PKCE (S256)**, redirect `http://localhost:8088/login/oauth2/code/keycloak`.
  Реєстрацію задано явно: authorization endpoint — публічна адреса (браузер), token/JWKS/userinfo — внутрішня (`http://keycloak:8080` у docker).
  Тому gateway не звертається до Keycloak під час старту.
- **Logout** (`POST /logout` з CSRF-токеном) — RP-initiated: сесію gateway знищено, браузер перенаправлено на `end_session_endpoint` Keycloak.
- Токени сесії зберігаються у `WebSessionServerOAuth2AuthorizedClientRepository`, тобто в Redis, а не в пам'яті інстансу:
  будь-який інстанс gateway обслуговує сесію, а рестарт не розлогінює.
- Ім'я принципала в обох способах — `sub`, тож ліміти й журнал спільні для того самого користувача.
- `/actuator/health` публічний; `/actuator/circuitbreakers`, `circuitbreakerevents`, `gateway` — лише роль ADMIN.
- **Перевірка `aud`** додана в gateway і в усіх трьох сервісах (`spring.security.oauth2.resourceserver.jwt.audiences=bank-api`).
  У Keycloak клієнти `bank-web`, `bank-cli`, `bank-gateway` отримали audience mapper `bank-api`. Наявні клієнти не зламались,
  а токен іншого клієнта того самого realm (наприклад, вбудованого `admin-cli`) тепер відхиляється (401). У e2e це перевірено.
- **Defense in depth:** сервіси й далі самі перевіряють JWT і всі правила доступу (власник рахунку, ролі). Gateway лише відсікає
  неавтентифіковане і захищає службові ендпоінти.
- **Keycloak у docker:** `KC_HOSTNAME=http://localhost:<порт>` (iss завжди публічний) + `KC_HOSTNAME_BACKCHANNEL_DYNAMIC=true`
  (контейнери ходять на `http://keycloak:8080`). Сервіси отримують `JWT_JWK_SET_URI` з внутрішньою адресою і `JWT_ISSUER_URI` з публічною.

## 3. Rate limiting

`RequestRateLimiter` + `RedisRateLimiter` (token bucket, атомарний Lua-скрипт у Redis). Ліміт спільний для всіх інстансів gateway.

| Відро | Маршрут | За замовчуванням | Змінні |
|---|---|---|---|
| api | усі `/api/**`, крім створення переказу | 20 запитів/с, burst 40 | `RATE_LIMIT_API_RPS`, `RATE_LIMIT_API_BURST` |
| transfer-create | `POST /api/v1/transfers` | 2/с, burst 5 | `RATE_LIMIT_TRANSFER_RPS`, `RATE_LIMIT_TRANSFER_BURST` |

- Ключ — `sub` користувача (Bearer або сесія), для анонімних запитів — IP. Префікс відра в ключі (`api:` / `transfer-create:`),
  бо `RedisRateLimiter` не додає id маршруту до ключа Redis. Без префікса обидва ліміти ділили б одне відро.
- Обґрунтування: створення переказу — дорога операція (сага, кілька сервісів, гроші), тому ліміт суворий. Читання — дешеве, і SPA робить багато GET.
- Перевищення → **429** із заголовками `X-RateLimit-Remaining`, `X-RateLimit-Burst-Capacity`, `X-RateLimit-Replenish-Rate`,
  `X-RateLimit-Requested-Tokens` (видно з браузера через `exposedHeaders` CORS).
- **Redis недоступний → fail-open** (запит пропускається, помилка логується; так поводиться `RedisRateLimiter`).
  Обґрунтування: ліміт тут захищає від зловживань і перевантаження, а не забезпечує коректність. Подвійне списання
  неможливе завдяки Idempotency-Key і сазі. Відмова всім клієнтам через збій допоміжного Redis була б гіршою за тимчасову
  відсутність ліміту. Груба мережева межа має стояти перед gateway (WAF / ingress). Перевірено тестом `GatewayRedisDownTest`.

## 4. Circuit breaker і retry

**На gateway** (Resilience4j, по одному breaker-у на сервіс; стан видно в `/actuator/circuitbreakers` і в health):

| Параметр | Значення | Чому |
|---|---|---|
| вікно / мінімум викликів | 20 / 10 (за кількістю) | рішення не на основі 1–2 випадкових збоїв |
| поріг збоїв | 50 % | половина збоїв — сервіс фактично недоступний |
| повільний виклик | > 3 с, поріг 80 % | «висить» = майже так само погано, як «впав» |
| відкритий стан | 15 с, далі 3 пробні виклики (half-open) | дати сервісу піднятися без лавини запитів |
| TimeLimiter | 5 с (`CB_TIMEOUT`) | клієнт не чекає довше; у сервісів типові відповіді — десятки мс |
| що вважається збоєм | помилка з'єднання, таймаут, **502/503/504** | 4xx і 500 — це відповідь сервісу по суті, вони проходять без змін і breaker не відкривають |

- Fallback `/fallback/{service}`, ProblemDetail:
  - **503** + `Retry-After: 15`: сервіс недоступний або breaker відкритий, запит до сервісу не відправлявся;
  - **504**: сервіс не встиг. Операція могла виконатися; для `POST /transfers` повтор із тим самим Idempotency-Key безпечний.
- **Retry** — лише `GET`: 2 повтори з backoff 100–500 мс на помилку з'єднання, 502 і 503. POST/PUT/PATCH/DELETE не повторюються,
  бо могли вже виконатися.

**Де ще потрібен CB (аналіз):**
- **Між сервісами** синхронних HTTP-викликів немає: сага йде через Kafka. Тож CB на клієнтах сервіс→сервіс не потрібен.
- **Redis-кеш у account- і transaction-service — додано.** Раніше обгортка `ResilientCacheManager` уже перетворювала помилки Redis на промах.
  Але коли Redis не відмовляє, а «висить», кожна операція чекала таймаут (2 с), і запит до API сповільнювався на секунди.
  Тепер після 50 % збоїв або повільних (> 500 мс) викликів у вікні з 10 breaker відкривається на 30 с, і get/put одразу йдуть повз Redis.
  `evict`/`clear` виконуються завжди: пропущене видалення залишило б застарілий баланс до кінця TTL.
  Тест: 100 операцій при «зависаючому» Redis — менше 1 с, звернень до Redis після відкриття — 0.
- **Kafka-продюсер / outbox — не додано.** Запит користувача Kafka не торкається: outbox-публікатор працює за розкладом у фоні,
  зупиняється на першій помилці й повторює наступного разу (`max.block.ms=10s`). CB лише замінив би одну затримку фонового завдання
  іншою, нічого не давши клієнту.
- **Rate limiter / сесії в gateway** — fail-open (див. §3). Сесії без Redis неможливі: BFF-логін тоді не працює, а Bearer-запити — так.

## 5. Кореляція запитів і заголовки
- `X-Request-Id` генерує або приймає gateway, передає сервісу, сервіс кладе його в MDC (`RequestIdFilter`), і він з'являється в кожному
  рядку логу запиту (`logging.pattern.correlation`). Gateway повертає його клієнту в кожній відповіді.
  У e2e той самий id видно в журналі доступу gateway і в лозі transfer-service:
  `[transfer-service] [nio-8080-exec-1] [e2e-gw-req-0003] u.e.t.t.service.TransferRegistrar : Transfer … accepted: initiator=…`.
- До сервісу не передаються `Cookie` (сесія gateway) і `X-XSRF-TOKEN`. Значення `X-Request-Id` від клієнта перевіряється за шаблоном (захист від ін'єкцій у логи).
- Обмеження: в обробку Kafka-повідомлень (потоки саги) id не переходить. Наступний крок — передавати його заголовком Kafka через outbox.

## 6. Docker: сервіси доступні лише через gateway
- `Dockerfile` у `api-gateway`, `transfer-service`, `transaction-service` і `account-service/Dockerfile.runtime` (існуючий
  `account-service/Dockerfile` для його власного compose не змінювався). Образи копіюють уже зібраний jar,
  запускаються від непривілейованого користувача, `-XX:MaxRAMPercentage=75`.
- Профіль `apps` у кореневому `docker-compose.yml`: чотири застосунки. **Порт назовні має лише `api-gateway` (8088).** Сервіси слухають
  `8080` лише у внутрішній мережі compose. У e2e `localhost:8080` недоступний (connection refused), а `docker compose ps` показує
  `8080/tcp` без публікації.
- Для розробки сервіси, як і раніше, можна запускати з хоста (`mvn spring-boot:run`) на 8080/8081/8083. Тоді вони доступні напряму,
  але все одно вимагають валідний JWT. `X-Forwarded-*` сервіси приймають (`forward-headers-strategy=framework`).
  Це безпечно лише за умови, що сервіси недоступні ззовні в обхід gateway, як у профілі apps.
- Інфраструктурні порти (БД, Redis, Kafka, Keycloak) лишились опублікованими для dev. У production їх треба закрити так само.

## 7. Тести

| Модуль | Тестів | Результат |
|---|---|---|
| api-gateway (новий) | 18 | ✔ 18/18 |
| account-service | 50 (було 46: +3 breaker кешу, +1 X-Request-Id) | ✔ |
| transfer-service | 63 | ✔ |
| transaction-service | 40 (було 37: +3 breaker кешу) | ✔ |
| **Разом** | **171** | **0 падінь, 0 пропущених** |

Фінальний прогін `mvn test` у кожному модулі (JDK 25, Testcontainers): усі чотири — BUILD SUCCESS.

Тести gateway (сервіси — заглушки на вбудованому HTTP-сервері JDK, Redis — Testcontainers, токени — тестовий декодер JWT):
- `GatewayRoutingSecurityTest` (12): маршрутизація всіх шляхів зі збереженням v1/v2; Bearer передається без змін, `Cookie` знімається;
  401 ProblemDetail і сервіс не викликається; редирект браузера на логін і PKCE (`code_challenge_method=S256`); TokenRelay із сесії;
  CSRF для сесії обов'язковий, для Bearer — ні; CORS preflight з дозволеного/чужого origin, один `Access-Control-Allow-Origin`;
  X-Request-Id; 429 після вичерпання ліміту, окреме відро для читання, інший користувач не страждає; actuator (health публічний, решта ADMIN); проксі api-docs.
- `GatewayResilienceTest` (5): недоступний сервіс → 503 + Retry-After; повільний → 504 за час TimeLimiter, POST без повтору;
  GET повторюється після 503 і успішний; після серії збоїв breaker OPEN і запити до сервісу не доходять (видно в actuator); 4xx проходить без змін.
- `GatewayRedisDownTest` (1): Redis недоступний → rate limiter fail-open, запити обслуговуються.
- `ResilientCacheManagerTest` (3 у кожному з двох сервісів): breaker відкривається, get/put не чекають, evict виконується завжди, відновлення після повернення Redis.

## 8. Наскрізна перевірка

Усе в Docker (`docker compose -p bank-gw-e2e --profile apps up -d --build`, інфраструктура на зсунутих портах, gateway 8088, Keycloak 18180).
Після перевірки — `docker compose -p bank-gw-e2e --profile apps down -v`.

| Перевірка | Результат |
|---|---|
| Порти | назовні лише gateway 8088 (+ інфраструктура); сервіси — `8080/tcp` у мережі; `localhost:8080` — connection refused |
| Без токена / невалідний токен | 401 ProblemDetail, `WWW-Authenticate: Bearer realm="bank"`, є `X-Request-Id` |
| Токен `admin-cli` того самого realm (без `aud=bank-api`) | **401** |
| `/actuator/circuitbreakers` без токена / client1 / admin | 401 / 403 / 200 |
| client1 і client2 відкривають рахунки через gateway | 201 / 201 |
| Переказ 300.00 client1 → client2 (Bearer) | 202, `Location` з адресою gateway → `COMPLETED`; баланси 1000/50 → 700/350; історія через gateway — DEBIT 300 |
| client2 → рахунок / історія / переказ client1 | 403 / 403 / 403 (рішення сервісів проходить крізь gateway) |
| CORS preflight з `http://localhost:5173` | 200, `Allow-Origin: http://localhost:5173`, `Allow-Credentials: true` |
| CORS preflight з `https://evil.example` | 403, без `Allow-Origin` |
| 9 POST /transfers поспіль від client1 | `202 ×6, 429 ×3`; `X-RateLimit-Remaining: 0`, `Burst-Capacity: 5`, `Replenish-Rate: 2`; client2 і GET client1 у той самий момент — 202 / 200 |
| Зупинено transaction-service | перші запити — 504 за 5,0 с (TimeLimiter: ім'я зупиненого контейнера не резолвиться); після серії збоїв breaker **OPEN**, далі **503 за ~5 мс** без звернення до сервісу; рахунки й перекази працюють (інші breaker-и CLOSED) |
| transaction-service знову запущено | 200 через 14 с; breaker HALF_OPEN → CLOSED |
| Браузерний вхід (автоматизовано: cookie jar, форма Keycloak) | `/` → 302 на логін; редирект на Keycloak з `client_id=bank-gateway`, `code_challenge_method=S256`; після логіну callback → 302 на `/`; `Set-Cookie: BANK_SESSION=…; HttpOnly; SameSite=Lax` |
| API лише з cookie (TokenRelay) | 200, повернуто рахунки client1 |
| POST із cookie без `X-XSRF-TOKEN` / з токеном | 403 / 202 (ініціатор = client1), переказ `COMPLETED` |
| Сесія | 1 запис `bank:gateway:session:*` у Redis |
| Logout | 302 на `…/protocol/openid-connect/logout` Keycloak; після нього API з cookie → 401 |
| Звірка | сума балансів 1050 до і після; outbox порожній; ERROR у логах усіх чотирьох застосунків — 0 |

## 9. Обмеження та подальші кроки
- **Dev-налаштування:** HTTP без TLS (`Secure` для cookie вимкнено змінною), Keycloak `start-dev`, секрети клієнтів у realm-файлі й у
  змінних за замовчуванням. Для production: TLS на вході, `SESSION_COOKIE_SECURE=true`, секрети з vault, Keycloak з БД.
- Один інстанс gateway у compose. Стан (сесії, ліміти) уже в Redis, тож горизонтальне масштабування можливе без змін коду.
  Redis тоді стає критичним для BFF: потрібні Sentinel або кластер.
- 429 повертається без тіла ProblemDetail (так працює `RequestRateLimiter`). Заголовки `X-RateLimit-*` є. Можна обгорнути власним фільтром.
- Retry і breaker не розрізняють ендпоінти одного сервісу (один breaker на сервіс). Для довгих звітів може знадобитися окремий TimeLimiter.
- Кореляційний id не проходить через Kafka (див. §5). Наступний крок — OpenTelemetry (W3C `traceparent`) через gateway, HTTP і Kafka.
- Сервіси в dev-режимі (з хоста) доступні напряму, хоча й вимагають JWT. Мережева ізоляція є лише в профілі apps.
- Рекомендації: метрики gateway в Prometheus (`spring.cloud.gateway.metrics`, Resilience4j micrometer) і алерти на OPEN-стан;
  rate limiting також на рівні ingress/WAF; mTLS між gateway і сервісами; ліміти за роллю (окремі для OPERATOR).

## 10. Запуск

Усе в Docker (рекомендовано):
```bash
for s in account-service transfer-service transaction-service api-gateway; do (cd $s && mvn -DskipTests package); done
docker compose --profile apps up -d --build
# API: http://localhost:8088/api/...   Swagger: http://localhost:8088/swagger-ui.html   Логін (BFF): http://localhost:8088/oauth2/authorization/keycloak
```

Або dev-режим з хоста: `docker compose up -d` (інфраструктура), сервіси через `mvn spring-boot:run` (8080/8081/8083), потім `cd api-gateway && mvn spring-boot:run`.

Головні змінні gateway: `ACCOUNT_SERVICE_URI`, `TRANSFER_SERVICE_URI`, `TRANSACTION_SERVICE_URI`, `KEYCLOAK_PUBLIC_URL`, `KEYCLOAK_INTERNAL_URL`,
`GATEWAY_CLIENT_SECRET`, `CORS_ALLOWED_ORIGINS`, `REDIS_HOST`/`REDIS_PORT`, `RATE_LIMIT_*`, `CB_TIMEOUT`, `SESSION_COOKIE_SECURE`.
