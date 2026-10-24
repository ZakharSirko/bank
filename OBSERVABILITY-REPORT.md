# Спостережуваність (етап C)

Гілка `observability` (від `fixes`), 2026-10-24.

## Що зроблено

- **Health.** Actuator у всіх п'яти застосунках. Є liveness і readiness; readiness включає БД (у transaction-service — MongoDB).
  Redis — лише кеш, тому він з health виключений. У docker actuator працює на внутрішньому порту 9090: він не опублікований
  і не має маршруту в gateway. Там його читають healthcheck-и compose і Prometheus. Локально actuator на порту застосунку:
  відкритий лише `health`, решта ендпоінтів вимагає ролі ADMIN.
- **Compose.** Healthcheck кожного застосунку — `curl /actuator/health/readiness`. Gateway стартує лише після `service_healthy`
  усіх сервісів; `up --wait` чекає, доки весь стек стане готовим.
- **Метрики** (Micrometer → Prometheus). Стандартні: HTTP із гістограмою, JVM, Kafka listener/template. Власні:

  | Метрика | Що показує |
  |---|---|
  | `bank_transfer_transitions_total{from,to}` | переходи станів саги |
  | `bank_transfer_saga_duration_seconds{status}` | тривалість саги від створення переказу до кінцевого стану (гістограма) |
  | `bank_fraud_decisions_total{decision}` | рішення антифроду |
  | `bank_fraud_rule_hits_total{rule}` | спрацювання правил антифроду |
  | `bank_outbox_pending` | кількість неопублікованих подій outbox |
  | `bank_outbox_oldest_age_seconds` | вік найстарішої неопублікованої події |
  | `bank_cache_requests_total{cache,result}` | запити до кешу: hit / miss / error / skipped |
  | `resilience4j_circuitbreaker_state{name="redis-cache"}` | стан breaker-а кешу Redis |
  | `bank_gateway_rate_limited_total{route}` | запити, відхилені rate limiter-ом (429) |

- **Трасування.** Micrometer Tracing з OTel-мостом відправляє span-и по OTLP у Jaeger, з семплюванням 100 %. Kafka observations
  увімкнено. traceId і spanId пишуться в кожен рядок логу.
- **Trace крізь outbox.** `OutboxTracing` зберігає W3C `traceparent` поточного span-а в рядку outbox (нова колонка, міграції
  V5/V5/V3). Publisher відновлює з нього trace, а KafkaTemplate кладе заголовок у повідомлення. Завдяки цьому один trace
  покриває весь ланцюжок gateway → transfer → fraud → account → transaction.
- **Prometheus і Grafana** (профіль `observability`). Prometheus — порт 9091. Grafana — порт 3001 з provisioned дашбордом
  «Bank overview» (15 панелей у трьох рядах). Jaeger запускається разом із застосунками, UI на порту 16686.

## Тести

228 тестів, усі зелені: gateway 18, account 56, transfer 72, transaction 45, fraud 37. Нові тести:

- `OutboxTracingTest` (account, transfer, fraud): працює на справжньому OTel SDK; traceparent зберігається, а публікація продовжує
  той самий trace.
- Метрики: переходи й тривалість саги, gauges outbox, рішення й правила антифроду, кеш і стан breaker-а, лічильник 429.
- Actuator на порту застосунку: health відкритий, решта — 401 / 403, для ADMIN — 200.

## E2E

Окремий compose-проєкт `bank-obs-e2e` на зсунутих портах; після перевірки видалений.

- Стек піднявся з `up --wait` за 86 с, усі 5 застосунків `healthy`.
- Через gateway `/actuator/*` недоступний (401 / 404); зсередини контейнера `:9090/actuator/health/liveness` повертає UP.
- Один переказ дав **один trace на 49 span-ів**, depth 33, тривалість 3,2 с. У ньому всі 5 сервісів: `http post` →
  `outbox publish CheckFraud` → `fraud.commands send/receive` → … → `transaction.events receive`. Рядки з цим traceId є в логах
  усіх п'яти сервісів.
- Prometheus: усі 5 цілей `up=1`, усі власні метрики присутні (зокрема 429 по маршруту `transfer-create` = 4).
- Grafana: дашборд знайдено, джерело даних OK. Дві панелі були порожні з об'єктивних причин: не було помилок 5xx і не
  спрацювало жодне правило антифроду. Після додаткового навантаження дані з'явилися.
- Знімки екрана: `observability/screenshots/`.
- `ERROR` у логах: 0.

## Обмеження

- Семплювання 100 % підходить для демонстрації. У production його треба знизити (`TRACING_SAMPLING_PROBABILITY`) або перейти на
  tail sampling у колекторі.
- Gauge-и outbox виконують SQL під час кожного збору метрик (раз на 5 с). Запити дешеві завдяки частковому індексу.
- Лічильники обнуляються після рестарту сервісу; Prometheus це враховує в `rate()` та `increase()`.
- Контрольний прогін оновленого `MANUAL-TESTING.md` у PowerShell 5.1 на гілці `observability` пройшов: усі 13 контейнерів `healthy`
  після `--wait`, breaker-и читаються зі службового порту, s9 — 5 цілей `up`, один trace на 49 span-ів через 5 сервісів,
  дашборд із 18 панелями, звірка 201 050. Одна дрібниця в 9.5 (рядок `Select-String` у скрипті нічого не виводив) виправлена
  в гілці `deposits-ops` (`-match`).
