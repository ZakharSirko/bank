# CI/CD

[![CI](https://github.com/ZakharSirko/bank/actions/workflows/ci.yml/badge.svg)](https://github.com/ZakharSirko/bank/actions/workflows/ci.yml)
[![System tests](https://github.com/ZakharSirko/bank/actions/workflows/system-tests.yml/badge.svg)](https://github.com/ZakharSirko/bank/actions/workflows/system-tests.yml)
[![CD](https://github.com/ZakharSirko/bank/actions/workflows/cd.yml/badge.svg)](https://github.com/ZakharSirko/bank/actions/workflows/cd.yml)

Три GitHub Actions workflow у `.github/workflows` і Dependabot (`.github/dependabot.yml`).

| Workflow | Коли запускається | Що робить | Час |
|---|---|---|---|
| `ci.yml` (CI) | push у будь-яку гілку, pull request, вручну | збирання, тести модулів, перевірка скриптів і конфігурації | ~10–15 хв |
| `system-tests.yml` | щоночі о 01:00 UTC, вручну | системні тести стійкості (Toxiproxy) | ~15–25 хв |
| `cd.yml` (CD) | після успішного CI на `master`, push тега `v*`, вручну | образи сервісів у GHCR, за бажанням деплой | ~5 хв + деплой |

## CI (`ci.yml`)

Новий push у ту саму гілку скасовує попередній незавершений запуск (concurrency). Завдання (jobs):

- **build** — `mvn install -DskipTests` з кореня (агрегатор `pom.xml`): компілює `common` і всі сервіси разом із
  тестами. Зламаний модуль видно за кілька хвилин.
- **test** — матриця з шести модулів: `common`, account, transfer, fraud, transaction, api-gateway.
  - Кожен модуль окремим завданням: спершу `mvn -pl common install -DskipTests`, потім `mvn -pl <модуль> verify`.
  - Інтеграційні тести через Testcontainers (PostgreSQL, Kafka, MongoDB, Redis) користуються Docker раннера.
  - Підсумок (тести / збої / пропущені, назви тестів, що впали) з'являється у Summary запуску.
  - Звіти Surefire/Failsafe зберігаються як артефакт `test-reports-<модуль>` (14 днів).
- **scripts** — скрипти експериментів:
  - `py_compile` усіх Python-скриптів;
  - `ruff` лише з правилами, що ламають запуск (синтаксис, невизначені імена — `E9,F63,F7,F82`; стиль не перевіряється);
  - `k6 inspect` трьох k6-сценаріїв (версія 0.54.0, та сама, що в `run_experiments.py`).
- **config** — `docker compose config` для всіх профілів, для образів із реєстру (`IMAGE_REGISTRY`/`IMAGE_TAG`) і для
  накладки `account-service/docker-compose.perf.yml`; валідність JSON дашбордів Grafana, Kafka-контрактів і realm Keycloak.

Maven-кеш — `actions/setup-java` (`cache: maven`), ключ — хеш усіх `pom.xml`.

## Системні тести (`system-tests.yml`)

18 сценаріїв збоїв (Kafka, БД, Redis, падіння сервісу посеред саги) для v1/v2/v3. Після кожного сценарію перевіряється
інваріант грошей. Через тривалість вони не запускаються на кожен push: щоночі на гілці за замовчуванням і вручну.

Запустити вручну: **Actions → System tests → Run workflow** (можна вибрати гілку).

Кроки:
1. `mvn install -DskipTests` — jar-файли сервісів;
2. `mvn -Psystem-tests -pl system-tests verify`.

Таблиця результатів сценаріїв (`resilience-results.csv`) виводиться в Summary. Звіти й логи контейнерів зберігаються як
артефакт `system-tests-reports` (30 днів).

Локально те саме: `mvn install -DskipTests`, потім `mvn -Psystem-tests -pl system-tests verify`. Потрібен Docker.

## CD (`cd.yml`)

### Коли

- Після **успішного** CI на push у `master` (тригер `workflow_run`). Публікується той самий коміт, який пройшов CI.
- На push тега `v*` (наприклад `v1.0.0`).
- Вручну (Run workflow).

### Образи

1. **jars:** `mvn package -DskipTests`. Тести цього коміту вже пройшли в CI.
2. **images:** п'ять образів паралельно, тими самими Dockerfile, що й у кореневому `docker-compose.yml`:
   - для `account-service` — `Dockerfile.runtime`;
   - для решти — `Dockerfile` у папці сервісу.

   Збирання через buildx із кешем GitHub Actions.

Образи публікуються в GitHub Container Registry: `ghcr.io/zakharsirko/<сервіс>`. Сервіси: `account-service`,
`transfer-service`, `fraud-service`, `transaction-service`, `api-gateway`.

| Тег | Коли |
|---|---|
| `sha-<7 символів коміту>` | завжди |
| `latest` | після CI на `master` |
| `1.2.3`, `1.2` | на тег `v1.2.3` |

### Деплой (необов'язковий)

Завдання **deploy** запускається лише тоді, коли задано секрети `DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY`. Без них
воно пропускається з поясненням у Summary.

Деплой прив'язаний до Environment `production`, тож можна вимагати ручного підтвердження. Кроки:
1. по SSH копіює на сервер у `DEPLOY_PATH` кореневий `docker-compose.yml` і конфігурацію, яку він монтує (`infra/`,
   `observability/`);
2. виконує вхід у GHCR тимчасовим `GITHUB_TOKEN` запуску;
3. виконує `docker compose --profile apps pull` і `up -d --no-build --wait` з `IMAGE_REGISTRY=ghcr.io/<owner>` і
   `IMAGE_TAG=sha-<коміт>`.

Секрети застосунку (паролі БД, Keycloak, Grafana, `GATEWAY_CLIENT_SECRET`) зберігаються на сервері у `DEPLOY_PATH/.env`
(шаблон — `.env.example`). У репозиторій вони не потрапляють.

### Образи в `docker-compose.yml`

Сервіси профілю `apps` мають `image: ${IMAGE_REGISTRY:-bank}/<сервіс>:${IMAGE_TAG:-local}`.
- Локально нічого не змінюється: `docker compose --profile apps up -d --build` збирає образи `bank/<сервіс>:local`, як і
  `run_experiments.py`.
- На сервері ті самі сервіси беруться з GHCR.

## Що налаштувати на GitHub після push

1. **Actions увімкнені** (Settings → Actions → General). Для `cd.yml` потрібен дозвіл `packages: write`. Він заданий у
   самому workflow, тож у налаштуваннях достатньо стандартного «Read repository contents and packages permissions».
2. **GHCR:** після першого запуску CD пакети з'являться в Packages профілю. Вони приватні, якщо репозиторій приватний.
   Щоб тягнути образи без входу, зробіть пакети публічними (Package settings → Change visibility). Для приватних
   деплой входить у реєстр сам.
3. **Деплой** (якщо потрібен):
   - Settings → Environments → **New environment `production`** → за бажанням Required reviewers (ручне підтвердження);
   - Secrets (рівень Environment або репозиторію):
     - `DEPLOY_HOST`;
     - `DEPLOY_USER`;
     - `DEPLOY_SSH_KEY` — приватний ключ, публічний має бути в `~/.ssh/authorized_keys` на сервері;
     - необов'язково `DEPLOY_KNOWN_HOSTS` — рядок `known_hosts` сервера. Без нього ключ сервера береться через
       `ssh-keyscan` під час деплою;
   - Variables (необов'язково):
     - `DEPLOY_PATH` — папка на сервері, за замовчуванням `bank` у домашній теці;
     - `DEPLOY_PORT` — 22;
     - `DEPLOY_PROFILES` — `apps`, через кому можна додати `observability`;
   - на сервері: Docker із Compose v2 і файл `DEPLOY_PATH/.env` із секретами.
4. **Захист `master`** (Settings → Branches → Branch protection), за бажанням: Require status checks — `build (root
   reactor)`, `test …` (усі шість), `experiment scripts (Python, k6)`, `compose and configuration files`.
5. **Dependabot:** раз на тиждень відкриває PR з оновленнями Maven (кожен модуль), GitHub Actions і базових Docker-образів.
   Мінорні й патч-оновлення групуються.
