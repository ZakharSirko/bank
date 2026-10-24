# Виправлення після Fraud Service (етап B)

Гілка `fixes` (від `fraud-service`), 2026-10-24. Чотири виправлення обмежень, знайдених під час ручної перевірки
(`MANUAL-TESTING.md`, кроки 7.3 і 8.5) та аналізу саги.

## 1. Redis недоступний: секунди очікування → ~300 мс

**Було.** Під час перевірки 7.3 (Redis зупинено) кожен запит через gateway чекав Redis 2 с: rate limiter пропускає запит без
Redis (fail-open) лише після таймауту. transaction-service на кожен запит статистики читав з Redis версію кешу рахунку
**без** circuit breaker і теж чекав таймаут 2 с, хоча сам кеш уже йшов повз Redis. Разом — 4–5 с і 504 через раз.

**Зроблено.**
- transaction-service: circuit breaker кешу став біном (`redisCacheBreaker`) і спільним для `ResilientCacheManager` та
  `StatisticsCacheKeys`. Коли breaker відкритий, версія не читається: унікальний ключ, тобто промах кешу без звернення до Redis.
  Збільшення версії (інвалідація) виконується завжди, як і evict у кеші: пропущена інвалідація лишила б застарілу статистику.
- Таймаути Redis: gateway — 200 мс, account- і transaction-service — 300 мс (`REDIS_TIMEOUT`, `REDIS_CONNECT_TIMEOUT`).
  Redis у тій самій мережі відповідає за одиниці мс, тож запасу достатньо, а «завислий» Redis коштує 0,2–0,3 с, а не 2 с.

**Заміри** (той самий сценарій на ізольованих стеках з однаковими налаштуваннями: спершу 3 запити з Redis, потім `docker compose stop redis`
і 8 пар запитів рахунок + статистика, потім `POST /transfers`):

| | до (`fraud-service`) | після (`fixes`) |
|---|---|---|
| Redis працює | 14–44 мс | 12–44 мс |
| рахунок, перший запит | `504` за 5 043 мс | `200` за 1 494 мс |
| рахунок, далі | `200` за 2 068–4 096 мс, ще один `504` за 5 007 мс | `200` за 290–598 мс |
| статистика, перші запити | `504` ×3 за ~5 025 мс | `200` за 1 199 і 904 мс |
| статистика, далі | `200` за ~4 100 мс, ще один `504` | `200` за 298–309 мс |
| створення переказу | `202` за 2 101 мс → `COMPLETED` | `202` за 307 мс → `COMPLETED` |
| після `start redis` | 17 / 25 мс | 26 / 20 мс |

Решта ~300 мс — таймаут Redis у gateway для rate limiter. Прибрати і їх можна лише окремим breaker-ом навколо rate limiter
(ідея на майбутнє). Без Redis і далі не працює вхід через браузер (сесії BFF у Redis).

## 2. Gateway: 429 у форматі ProblemDetail, один X-Request-Id

- `RequestRateLimiter` повертав `429` з порожнім тілом. Новий `RateLimitProblemFilter` загортає відповідь: якщо її
  завершують зі статусом 429 без тіла, пише RFC 7807 і `Retry-After: 1`. Тепер усі відповіді gateway (401, 403, 429, 503, 504)
  мають однаковий формат. Заголовки `X-RateLimit-*` зберігаються.
- Сервіси повертають `X-Request-Id`, який gateway уже поставив у відповідь, тож клієнт бачив `id,id`.
  `DedupeResponseHeader=X-Request-Id, RETAIN_FIRST` на всіх маршрутах лишає одне значення.

| | до | після |
|---|---|---|
| 429 | порожнє тіло, без `Content-Type` і `Retry-After` | `application/problem+json`, `Retry-After: 1`, `{"title":"Too Many Requests","status":429,…,"instance":"/api/v1/transfers"}` |
| `X-Request-Id` у відповіді | `['b5-check-0001', 'b5-check-0001']` | `['b5-check-0001']` |

## 3. Сага: явні DebitFailed / ReleaseFailed

**Було.** Якщо `ConfirmDebit` не знаходив активного резерву або `ReleaseFunds` приходив після підтвердженого списання,
account-service писав ERROR і **не відповідав**. Оркестратор повторював команду, а після вичерпання спроб (з паузами — хвилини)
ставив `ACTION_REQUIRED` із загальною причиною `COMPLETING_UNCONFIRMED` / `COMPENSATING_UNCONFIRMED`.

**Стало.** account-service відповідає явно:

| Команда | Ситуація | Відповідь | reason |
|---|---|---|---|
| `ConfirmDebit` | рахунку немає | `DebitFailed` | `ACCOUNT_NOT_FOUND` |
| `ConfirmDebit` | резерву не було | `DebitFailed` | `NO_RESERVATION` |
| `ConfirmDebit` | резерв уже знято | `DebitFailed` | `RESERVATION_RELEASED` |
| `ReleaseFunds` | списання вже підтверджено | `ReleaseFailed` | `DEBIT_ALREADY_CONFIRMED` |

transfer-service: нові типи в `SagaMessageType`, переходи `COMPLETING + DEBIT_FAILED → ACTION_REQUIRED` і
`COMPENSATING + RELEASE_FAILED → ACTION_REQUIRED` у `SagaTransitions`. Причина складається з типу й відповіді учасника:
`DEBIT_FAILED:NO_RESERVATION`, `RELEASE_FAILED:DEBIT_ALREADY_CONFIRMED`. Оператор одразу бачить, що саме не вдалося і чому.
Подія `TransferActionRequired` іде в `transfer.events`, як і раніше. Автоматичного відкату немає й тут: на цьому кроці гроші
отримувачу вже зараховано або вже списано, тож «виправлення» без людини могло б їх задвоїти. Ескалація за таймаутом
(`*_UNCONFIRMED`) лишилася для випадку, коли учасник мовчить.

## 4. TTL-очищення processed_messages

Таблиця ідемпотентності (`processed_messages`) у account-, transfer- і fraud-service росла з кожним повідомленням.
`ProcessedMessageCleanup` (у кожному сервісі) щогодини (`app.processed-messages.cleanup.interval=PT1H`, перший запуск через
1 хв після старту) видаляє записи, старші за `app.processed-messages.retention` (7 днів, `PROCESSED_MESSAGES_RETENTION`).
Видаляє порціями по 5 000 (`DELETE … WHERE ctid IN (SELECT … LIMIT …)`), щоб не тримати довгу транзакцію. Міграції
`V4__processed_messages_ttl.sql` (account, transfer) і `V2__processed_messages_ttl.sql` (fraud) додають індекс за `processed_at`.

Чому 7 днів. Повтори оркестратора приходять за хвилини (step-timeout × max-attempts з паузами до 2 хв). Але скидання офсетів
групи споживачів може повторно прочитати топік за весь час зберігання в Kafka (за замовчуванням 7 днів). Запис має жити
не менше, ніж повідомлення може повернутися.

## 5. Тести

| Модуль | Було | Стало | Нові тести |
|---|---|---|---|
| api-gateway | 18 | 18 | розширено наявні: тіло й заголовки 429, один `X-Request-Id` (заглушки сервісів тепер, як справжні, повертають `X-Request-Id`) |
| account-service | 50 | 53 | `DebitFailed` без резерву і після зняття резерву, `ReleaseFailed` після списання (баланс не повертається); TTL-очищення. Тест «ConfirmDebit без резерву → немає відповіді» змінено на «→ DebitFailed» |
| transfer-service | 63 | 67 | `SagaTransitionsTest`: нові переходи і розпізнавання типів; потік `DEBIT_FAILED` → `ACTION_REQUIRED` з причиною, історія й подія; `RELEASE_FAILED` під час компенсації; TTL-очищення |
| transaction-service | 40 | 44 | `StatisticsCacheKeysTest`: версія в ключі, збої Redis відкривають спільний breaker і далі Redis не викликається, інвалідація при відкритому breaker, збій інвалідації фіксується |
| fraud-service | 34 | 35 | TTL-очищення |

Разом **217 тестів, усі зелені**. Жоден тест не вимкнено.
- transaction-service отримав прапорець surefire `-Dnet.bytebuddy.experimental=true`, як інші модулі. Без нього Mockito на JDK 24+
  не створює моків, а до цього етапу модуль Mockito не використовував.
- `GatewayRoutingSecurityTest` явно задає таймаут Redis 2 с. Тест перевіряє логіку лімітів, а перший виклик Lua-скрипта на
  холодній JVM через проброс портів Docker Desktop іноді довший за робочі 200 мс, і тоді limiter пропускає запит (fail-open).

Ручна перевірка: `MANUAL-TESTING.md` оновлено (7.3 — нові заміри, 8.2 — тіло 429, 8.5 — один `X-Request-Id`).
Інструкцію повністю прогнано в Windows PowerShell 5.1 на гілці `fixes`.
