# Поповнення рахунку та ручне розв'язання ACTION_REQUIRED (етап D)

Гілка `deposits-ops` (від `observability`), 2026-10-25.

## 1. Поповнення рахунку

`POST /api/v1/accounts/{id}/deposits` (account-service, через gateway), лише **OPERATOR/ADMIN**.

```json
{ "amount": 1000.00, "currency": "UAH", "comment": "cash desk #3" }
```

- **Одна транзакція.** Баланс, запис у `deposits`, проводка `CREDIT` у ledger, подія `TransactionBooked` з категорією
  `DEPOSIT` в outbox (історія, статистика). Після коміту рахунок вилучається з кешу, тож клієнт одразу бачить новий баланс.
- **Ідемпотентність** — як у переказів, за заголовком `Idempotency-Key` у межах оператора:
  - той самий ключ з тим самим тілом повертає `200`, `Idempotent-Replay: true` і те саме поповнення;
  - той самий ключ з іншим тілом — `409`;
  - запит без ключа — `400`.
  Гарантію дає унікальний індекс `(created_by, idempotency_key)`.
- **Перевірки:** сума > 0 і щонайбільше 2 знаки після коми; валюта збігається з валютою рахунку, інакше `400`; рахунок
  `ACTIVE`, інакше `409`; рахунку немає — `404`; CLIENT — `403`.
- **Аудит:** логер `account.audit` пише хто, скільки і на який рахунок.
- **Контракт історії.** transaction-service отримав нове значення `TransactionCategory.DEPOSIT`. Зміна адитивна: наявні
  повідомлення не змінюються.

`MANUAL-TESTING.md` більше не задає баланс через SQL і не чистить кеш Redis вручну: крок 3.2 поповнює рахунки через API.
Звірка в 10.1 тепер перевіряє інваріант «сума балансів = сума поповнень = CREDIT − DEBIT у ledger».

## 2. ACTION_REQUIRED: звірка й ручне розв'язання

### Звірка: стан переказу на боці рахунків

`GET /api/v1/accounts/transfer-state/{transferId}` (OPERATOR/ADMIN) показує резерв і проводки переказу, висновок
і безпечну дію:

| assessment | що сталося з грошима | suggestedResolution |
|---|---|---|
| `NOTHING_BOOKED` | нічого | ROLLBACK |
| `RESERVATION_RELEASED` | резерв знято, гроші на місці | ROLLBACK |
| `RESERVED_ONLY` | утримано, отримувачу не зараховано | ROLLBACK |
| `CREDITED_NOT_DEBITED` | отримувач має гроші, відправник ще не віддав | COMPLETE |
| `COMPLETED` | гроші переміщено повністю | COMPLETE |
| `INCONSISTENT` | інше: автоматично не виправити | NONE (ручне коригування) |

### Рішення оператора

`POST /api/v1/transfers/{id}/resolution` (OPERATOR/ADMIN) з тілом `{ "action": "COMPLETE" | "ROLLBACK", "comment": "…" }`.
Коментар обов'язковий. Дія можлива лише в `ACTION_REQUIRED`, інакше `409`.

- **COMPLETE** переводить переказ у `CREDITING` і повторює зарахування та списання.
- **ROLLBACK** переводить переказ у `COMPENSATING` і знімає резерв.
- **Новий раунд команд.** commandId детермінований за переказом і командою, тож повторна команда без раунду була б відкинута
  учасником як дублікат. Колонка `transfers.command_round` додає раунд до commandId, а повтори в межах раунду мають той самий id.
- **Аудит.** Таблиця `transfer_resolutions` зберігає дію, оператора, коментар і причину, з якою переказ стояв в
  `ACTION_REQUIRED`. Окремо пишуться історія переходів (`MANUAL_COMPLETE` / `MANUAL_ROLLBACK`) і логер `transfer.audit`.
  `GET /api/v1/transfers/{id}/resolutions` повертає аудит.

### Чому це безпечно: запобіжники account-service

Оператор може помилитися з вибором дії, а повідомлення можуть приходити із запізненням. Тому захист закладено в самих
командах учасника, а не в правильності рішення:

| Команда | Запобіжник | Відповідь при порушенні |
|---|---|---|
| `CreditBeneficiary` | лише під активний резерв відправника (`RESERVED` або `CONFIRMED`) | `CreditFailed NO_ACTIVE_RESERVATION` |
| `CreditBeneficiary` | не двічі за переказ (ідемпотентність за `transfer_id`, навіть з новим commandId) | `Credited` без повторного зарахування |
| `ConfirmDebit` | лише після зарахування | `DebitFailed CREDIT_NOT_BOOKED` |
| `ReleaseFunds` | не після зарахування | `ReleaseFailed CREDIT_ALREADY_BOOKED` |

Небезпечна дія повертає переказ в `ACTION_REQUIRED` з причиною, тож гроші не з'являються і не зникають. У звичайному
потоці саги ці умови виконуються завжди, тому поведінка без ручного втручання не змінилася.

Обережне рішення. Відкат зарахування (списання з отримувача) **не** автоматизовано: це вже повернення коштів, а не відкат
саги, і воно потребує окремого бізнес-процесу. Для такого стану інструмент показує `INCONSISTENT` / `NONE`.

## 3. Тести

| Модуль | Було | Стало | Що додано |
|---|---|---|---|
| account-service | 56 | 64 | `AccountOperationsIntegrationTest`: поповнення (баланс, ledger, подія `DEPOSIT`, інвалідація кешу), ідемпотентність, валідація й доступ, стан переказу; 4 тести запобіжників саги |
| transfer-service | 72 | 78 | переходи `ACTION_REQUIRED` → `MANUAL_*` у `SagaTransitionsTest`; COMPLETE з новими commandId і аудитом; ROLLBACK → `FAILED`; відмова учасника → знову `ACTION_REQUIRED`; розв'язання лише в `ACTION_REQUIRED`; доступ (403, 400, 404) |
| transaction-service | 45 | 45 | — |

Разом з gateway (18) і fraud-service (37) — **242 тести, усі зелені**.

Змінено два наявні тести, бо змінилася очікувана поведінка:
- тест «кінцеві стани ігнорують усі повідомлення» тепер допускає `MANUAL_*` в `ACTION_REQUIRED`;
- тести, що зараховували або списували без резерву чи зарахування, тепер спершу створюють резерв (зарахування).

## 4. E2E

Окремий стек `bank-dep-e2e`, `SAGA_STEP_TIMEOUT=3s`, `SAGA_MAX_ATTEMPTS=2`; після перевірки видалений.

1. **Поповнення через gateway.**
   - Оператор вносить 1 000 → `201`, баланс одразу 1 000.
   - Повтор з тим самим ключем → `200`, `Idempotent-Replay: true`, той самий id, баланс не змінився.
   - Перевірки: інша сума з тим самим ключем → `409`; клієнт → `403`; без ключа → `400`; USD → `400`.
   - Історія показує `CREDIT 1000 DEPOSIT`.
2. **ACTION_REQUIRED після зарахування.** account-service призупинено (`docker compose pause`) саме на кроці `CREDITING`.
   - Переказ переходить в `ACTION_REQUIRED` з причиною `CREDITING_UNCONFIRMED`.
   - Після `unpause` стан на боці рахунків — `CREDITED_NOT_DEBITED`, пропозиція `COMPLETE`.
   - ROLLBACK від клієнта → `403`. ROLLBACK від оператора → `200`, але account-service відмовляє, і переказ знову в
     `ACTION_REQUIRED` з причиною `RELEASE_FAILED:CREDIT_ALREADY_BOOKED`.
   - COMPLETE → `COMPLETED`; баланси A1 700, B1 350, проводки `CREDIT` і `DEBIT`.
   - В аудиті два рядки. Повторне розв'язання вже завершеного переказу → `409`.
3. **ACTION_REQUIRED під час компенсації.** account-service зупинено.
   - Переказ проходить `RESERVE_TIMEOUT` → `COMPENSATING` → `ACTION_REQUIRED` з причиною `COMPENSATING_UNCONFIRMED`.
   - Після старту стан на боці рахунків — `RESERVATION_RELEASED`.
   - ROLLBACK → `FAILED` з причиною `MANUAL_ROLLBACK`.
4. **Звірка.** Сума балансів = сума поповнень = CREDIT − DEBIT = 1 050. Резерви: `CONFIRMED` 1, `RELEASED` 1. Outbox
   порожній. `ERROR` у логах лише три, і всі очікувані: «stuck in … after 2 attempts», тобто ескалації сценаріїв 2 і 3.

Ручна перевірка: `MANUAL-TESTING.md` — 3.2 (поповнення через API), s5 (історія з `DEPOSIT`), новий крок 8.6 (ACTION_REQUIRED),
10.1 (новий інваріант), 10.3 (242 тести). Інструкцію повністю прогнано в PowerShell 5.1.
