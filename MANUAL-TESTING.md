# Ручна перевірка всієї системи

Інструкція для **Windows PowerShell 5.1** (стандартна консоль Windows 11 / термінал IntelliJ з PowerShell).
Команди виконуються по черзі копіюванням: токени й id зберігаються в змінних (`$T1`, `$ACC1`, …), тож усі кроки
треба робити **в одному вікні PowerShell**. Усе йде через API Gateway (`http://localhost:8088`); сервіси назовні не опубліковані.

Під кожною командою — очікуваний результат і **приклад, отриманий під час контрольного прогону** (id у вас будуть інші).

Склад: Keycloak (8180), API Gateway (8088), account-service, transfer-service (з заглушкою антифроду), transaction-service,
PostgreSQL ×2, MongoDB, Redis, Kafka — усе в Docker (`docker compose --profile apps`).

---

## s0. Передумови

1. **Docker Desktop** запущений (`docker version` показує Server).
2. **JDK 21+** (на цьому комп'ютері: `C:\Program Files\Java\jdk-25`) і **Maven** (вбудований в IntelliJ:
   `D:\IntelliJ IDEA 2025.2.3\plugins\maven-plugin\lib\maven3\bin\mvn.cmd`).
3. Гілка `api-gateway` (містить усі попередні етапи). Незакомічені зміни (кореневий `pom.xml`, `.idea`) при перемиканні зберігаються.

```ps1
cd "D:\IntelliJ IDEA 2025.2.3\projects\bank"
git checkout api-gateway
git log --oneline -1          # da1544a docs: API gateway report and run instructions (або новіший коміт)
```

4. **Зупинити старі compose-стеки окремих сервісів** — вони займають ті самі порти (5433, 5434, 6379, 9092, 8090, 27017).
   `stop` зберігає їхні дані, контейнери можна буде запустити знову через `start`.

```ps1
docker compose -f account-service/docker-compose.yml stop
docker compose -f transfer-service/docker-compose.yml stop
docker compose -f transaction-service/docker-compose.yml stop
docker ps --format "{{.Names}}  {{.Ports}}"   # не має лишитися контейнерів з портами 5433/5434/6379/9092/27017
```

5. **Локальна MongoDB (служба Windows `mongod.exe`) слухає 27017.** Її не чіпаємо — Mongo з docker-compose
   публікуємо на 27018 (сервіси в Docker однаково ходять у Mongo по внутрішній мережі):

```powershell
cd "D:\IntelliJ IDEA 2025.2.3\projects\bank"
$env:MONGO_PORT = "27018"
```

---

## s1. Запуск

**1.1. Збірка jar** (образи Docker копіюють готовий jar; тести тут пропускаємо — див. s9):

```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-25"
$MVN = "D:\IntelliJ IDEA 2025.2.3\plugins\maven-plugin\lib\maven3\bin\mvn.cmd"
foreach ($m in "account-service", "transfer-service", "transaction-service", "api-gateway") {
    Push-Location $m; & $MVN -q -DskipTests package; Pop-Location
}
Get-ChildItem */target/*.jar | Format-Table Name, Length -AutoSize
```
Очікувано: 4 файли `account-service-0.1.0.jar`, `transfer-service-0.1.0.jar`, `transaction-service-0.1.0.jar`, `api-gateway-0.1.0.jar`.

**1.2. Старт усього стеку:**

```powershell
docker compose --profile apps up -d --build
docker compose --profile apps ps --format "table {{.Service}}\t{{.Status}}\t{{.Ports}}"
```
Очікувано: 10 контейнерів `Up`; у `account-service`, `transfer-service`, `transaction-service` у колонці портів лише `8080/tcp`
(не опубліковані), у `api-gateway` — `0.0.0.0:8088->8088/tcp`, у `keycloak` — `0.0.0.0:8180->8080/tcp`.

**1.3. Дочекатися готовності** (сервіси стартують ~30–60 с після контейнерів):

```powershell
$GW = "http://localhost:8088"
for ($i = 0; $i -lt 60; $i++) {
    try { $h = Invoke-RestMethod "$GW/actuator/health"; if ($h.status -eq "UP") { break } } catch { }
    Start-Sleep 2
}
$h | Format-List
```
Очікувано: `status : UP` (у контрольному прогоні — приблизно через 40 с після `up`).

**1.4. Swagger UI** (необов'язково): відкрити у браузері http://localhost:8088/swagger-ui.html — угорі список
`accounts v1 / accounts v2 / transfers / history`. Кнопка **Authorize → keycloak** → логін `client1` / `client1`
дає змогу викликати API прямо зі сторінки (запити йдуть через gateway).
Адмінка Keycloak: http://localhost:8180 (`admin` / `admin`, realm **bank**).

---

## s2. Токени

**2.1. Допоміжні функції** — вставити один раз (потрібні для всіх наступних кроків):

```powershell
$GW = "http://localhost:8088"
$KC_BASE = "http://localhost:8180"
$KC = "$KC_BASE/realms/bank/protocol/openid-connect/token"

# HTTP-виклик через gateway: повертає статус, тіло (JSON -> об'єкт) і заголовки; не падає на 4xx/5xx
function Api($Method, $Path, $Token, $Body, $Headers = @{}) {
    $h = @{} + $Headers
    if ($Token) { $h["Authorization"] = "Bearer $Token" }
    $p = @{ Method = $Method; Uri = "$GW$Path"; Headers = $h; UseBasicParsing = $true }
    if ($null -ne $Body) { $p.Body = ($Body | ConvertTo-Json -Depth 6); $p.ContentType = "application/json" }
    try {
        $r = Invoke-WebRequest @p
        $status = [int]$r.StatusCode; $raw = $r.Content; $hdr = $r.Headers
        if ($raw -is [byte[]]) { $raw = [Text.Encoding]::UTF8.GetString($raw) }   # напр. відповіді actuator
    } catch {
        $resp = $_.Exception.Response
        if ($null -eq $resp) { throw }
        $status = [int]$resp.StatusCode; $hdr = $resp.Headers; $raw = $_.ErrorDetails.Message
        if (-not $raw) { try { $raw = (New-Object IO.StreamReader($resp.GetResponseStream())).ReadToEnd() } catch { } }
    }
    $json = $null; if ($raw) { try { $json = $raw | ConvertFrom-Json } catch { } }
    [pscustomobject]@{ Status = $status; Body = $json; Raw = $raw; Headers = $hdr }
}

# Токен з Keycloak (password grant через dev-клієнт bank-cli; лише для розробки)
function Get-Token($User, $Client = "bank-cli", $Secret = "bank-cli-dev-secret") {
    $form = @{ grant_type = "password"; client_id = $Client; username = $User; password = $User }
    if ($Secret) { $form.client_secret = $Secret }
    (Invoke-RestMethod -Method Post -Uri $KC -Body $form).access_token
}

# Вміст JWT (payload) без перевірки підпису
function Show-Token($Token) {
    $p = $Token.Split(".")[1].Replace("-", "+").Replace("_", "/")
    switch ($p.Length % 4) { 2 { $p += "==" } 3 { $p += "=" } }
    [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($p)) | ConvertFrom-Json |
        Select-Object sub, preferred_username, azp, aud, iss, @{ n = "roles"; e = { $_.realm_access.roles -join "," } }
}

function New-Transfer($Token, $From, $To, $Amount, $Key = [guid]::NewGuid().ToString(), $Extra = @{}) {
    Api POST "/api/v1/transfers" $Token @{ sourceAccountId = $From; destinationAccountId = $To;
        amount = @{ value = $Amount; currency = "UAH" } } (@{ "Idempotency-Key" = $Key } + $Extra)
}

# Чекає кінцевого стану саги (або MANUAL_REVIEW)
function Wait-Transfer($Id, $Token) {
    for ($i = 0; $i -lt 60; $i++) {
        $t = (Api GET "/api/v1/transfers/$Id" $Token).Body
        if ($t.status -in "COMPLETED", "REJECTED", "FAILED", "ACTION_REQUIRED", "MANUAL_REVIEW") { break }
        Start-Sleep -Milliseconds 500
    }
    $t | Select-Object id, status, reason
}

function Balance($Token, $Id) { (Api GET "/api/v1/accounts/$Id" $Token).Body | Select-Object name, balance, reserved, availableBalance, status }

function Sql($Db, $Query) { docker compose exec -T $Db psql -U postgres -d ($Db -replace "-db$", "_db") -tAc $Query }
```

**2.2. Токени dev-користувачів** (паролі = логіни; ролі: client1/client2 — CLIENT, operator — OPERATOR, admin — ADMIN+OPERATOR):

```powershell
$T1  = Get-Token "client1"
$T2  = Get-Token "client2"
$TOP = Get-Token "operator"
$TAD = Get-Token "admin"
Show-Token $T1 | Format-List
Show-Token $TAD | Format-List
```
Очікувано для client1: `sub = 11111111-1111-1111-1111-111111111111`, `aud = bank-api`, `azp = bank-cli`,
`iss = http://localhost:8180/realms/bank`, `roles = CLIENT`; для admin — `roles = OPERATOR,ADMIN`.
Приклад:
```text
sub                : 11111111-1111-1111-1111-111111111111
preferred_username : client1
azp                : bank-cli
aud                : bank-api
iss                : http://localhost:8180/realms/bank
roles              : CLIENT
```
Токен живе 15 хв: якщо далі з'являються 401 — повторіть крок 2.2.

---

## s3. Рахунки

**3.1. Відкрити рахунки** (клієнт відкриває рахунок лише на себе: `ownerId` = `sub` його токена):

```powershell
$U1 = "11111111-1111-1111-1111-111111111111"; $U2 = "22222222-2222-2222-2222-222222222222"
$r = Api POST "/api/v1/accounts" $T1 @{ ownerId = $U1; currency = "UAH"; name = "Alice main" }; $r.Status; $ACC1 = $r.Body.id
$r = Api POST "/api/v1/accounts" $T2 @{ ownerId = $U2; currency = "UAH"; name = "Bob main" };   $r.Status; $ACC2 = $r.Body.id
"ACC1=$ACC1  ACC2=$ACC2"
```
Очікувано: `201`, `201`, два UUID. Приклад: `ACC1=8c74bd42-0c6b-4e69-b2a5-20fb771232a2  ACC2=52ba833e-5c84-4e8c-b239-4e3c8a2e880c`.

**3.2. Початковий баланс.** API поповнення немає (баланс змінює лише сага), тож для перевірки задаємо його в БД
і прибираємо рахунки з кешу Redis (інакше 5 хв показуватиметься закешований нуль):

```powershell
Sql "account-db" "UPDATE accounts SET balance = CASE WHEN id = '$ACC1' THEN 1000 ELSE 50 END WHERE id IN ('$ACC1', '$ACC2')"
docker compose exec -T redis redis-cli DEL "account-service:v2:accounts::$ACC1" "account-service:v2:accounts::$ACC2"
```
Очікувано: `UPDATE 2` і число видалених ключів (`2`, або `0`, якщо рахунки ще не читалися).

**3.3. Перегляд:**

```powershell
Balance $T1 $ACC1 | Format-Table -AutoSize
Balance $T2 $ACC2 | Format-Table -AutoSize
(Api GET "/api/v1/accounts" $T1).Body.content | Format-Table name, balance -AutoSize   # клієнт бачить лише свої
(Api GET "/api/v1/accounts" $TOP).Body.totalElements                            # оператор бачить усі
(Api GET "/api/v2/accounts/$ACC1" $T1).Body.balance | Format-List                # v2: { amount, currency }
```
Очікувано: `Alice main 1000.0000 / reserved 0.0000 / ACTIVE`, `Bob main 50.0000`; список client1 — лише `Alice main`;
оператор бачить `2` рахунки; v2 повертає `amount : 1000.0000, currency : UAH`. Приклад:
```text
name         balance reserved availableBalance status
----         ------- -------- ---------------- ------
Alice main 1000.0000   0.0000        1000.0000 ACTIVE
```

---

## s4. Перекази

**4.1. Успішний переказ 300.00** (сага: антифрод-заглушка → резерв → зарахування → списання):

```powershell
$r = New-Transfer $T1 $ACC1 $ACC2 300.00; $r.Status; $TR1 = $r.Body.id
Wait-Transfer $TR1 $T1 | Format-Table -AutoSize
(Api GET "/api/v1/transfers/$TR1/history" $T1).Body | Format-Table from, to, reason -AutoSize
Balance $T1 $ACC1 | Format-Table -AutoSize
Balance $T2 $ACC2 | Format-Table -AutoSize
```
Очікувано: `202`; статус `COMPLETED` (за 1–2 с); історія `FRAUD_CHECK → RESERVING → CREDITING → COMPLETING → COMPLETED`;
баланси `700.0000` і `350.0000`, `reserved = 0.0000`. Приклад:
```text
id                                   status    reason
299dc6a6-5732-426b-bbca-064af1173efa COMPLETED
from        to          reason
            FRAUD_CHECK
FRAUD_CHECK RESERVING
RESERVING   CREDITING
CREDITING   COMPLETING
COMPLETING  COMPLETED
```

**4.2. Недостатньо коштів:**

```powershell
$r = New-Transfer $T1 $ACC1 $ACC2 5000.00; $TR2 = $r.Body.id
Wait-Transfer $TR2 $T1 | Format-Table -AutoSize
Balance $T1 $ACC1 | Format-Table -AutoSize
```
Очікувано: `REJECTED`, reason `INSUFFICIENT_FUNDS`; баланс без змін (`700.0000`).

**4.3. Отримувач заблокований → компенсація.** Блокувати рахунок може лише OPERATOR/ADMIN:

```powershell
(Api PATCH "/api/v1/accounts/$ACC2/status" $TOP @{ status = "BLOCKED" }).Body.status
$r = New-Transfer $T1 $ACC1 $ACC2 100.00; $TR3 = $r.Body.id
Wait-Transfer $TR3 $T1 | Format-Table -AutoSize
(Api GET "/api/v1/transfers/$TR3/history" $T1).Body | Format-Table from, to, reason -AutoSize
Balance $T1 $ACC1 | Format-Table -AutoSize
(Api PATCH "/api/v1/accounts/$ACC2/status" $TOP @{ status = "ACTIVE" }).Body.status   # розблокувати назад
```
Очікувано: `BLOCKED`; статус `FAILED`, reason `BENEFICIARY_NOT_ACTIVE`; історія `… RESERVING → CREDITING → COMPENSATING → FAILED`;
баланс client1 `700.0000`, `reserved = 0.0000` (резерв знято); у кінці `ACTIVE`.

**4.4. Ручна перевірка (MANUAL_REVIEW).** Заглушка антифроду (`FraudServiceSimulator`) вирішує за копійками суми:
`.15` → `FraudReview` (на ручну перевірку), `.16` → `FraudRejected`, решта → схвалено. Отже сума `10.15`:

```powershell
$r = New-Transfer $T1 $ACC1 $ACC2 10.15; $TR4 = $r.Body.id
Wait-Transfer $TR4 $T1 | Format-Table -AutoSize
(Api POST "/api/v1/transfers/$TR4/review" $T1  @{ decision = "APPROVE" }).Status                       # клієнт не може
(Api POST "/api/v1/transfers/$TR4/review" $TOP @{ decision = "APPROVE"; comment = "checked" }).Status  # оператор
Wait-Transfer $TR4 $T1 | Format-Table -AutoSize
Balance $T1 $ACC1 | Format-Table -AutoSize
```
Очікувано: `MANUAL_REVIEW` (reason `FRAUD_REVIEW`); review від client1 → `403`; від operator → `200`;
далі `COMPLETED`; баланс `689.8500`.
(Сума `xx.16` дасть `REJECTED` з reason `SIMULATED_FRAUD`; `decision = "REJECT"` на ручній перевірці — `REJECTED`.)

---

## s5. Історія і статистика

Історію (transaction-service, MongoDB) наповнює account-service: кожна реальна зміна балансу → подія в Kafka
`transaction.events` → запис DEBIT або CREDIT з контрагентом.

```powershell
Start-Sleep 2
(Api GET "/api/v1/accounts/$ACC1/transactions" $T1).Body.content |
    Format-Table direction, @{ n = "amount"; e = { $_.amount.value } }, @{ n = "counterparty"; e = { $_.counterparty.name } }, category, bookedAt -AutoSize
(Api GET "/api/v1/accounts/$ACC2/transactions" $T2).Body.content | Format-Table direction, @{ n = "amount"; e = { $_.amount.value } } -AutoSize
$id = (Api GET "/api/v1/accounts/$ACC1/transactions" $T1).Body.content[0].id
(Api GET "/api/v1/transactions/$id" $T1).Body | Format-List id, direction, ownerId
```
Очікувано: у client1 два записи `DEBIT` (`10.15` і `300.0`, контрагент `Bob main`, категорія `TRANSFER`); у client2 — два `CREDIT`;
запис за id містить `ownerId = 1111…` (власник рахунку, за ним перевіряється доступ). Приклад:
```text
direction   amount counterparty category bookedAt
DEBIT      10.1500 Bob main     TRANSFER 2026-10-24T15:35:18.521Z
DEBIT     300.0000 Bob main     TRANSFER 2026-10-24T15:35:10.938Z
```

**Статистика** (`currency`, `from`, `to` обов'язкові):

```powershell
$FROM = (Get-Date).ToUniversalTime().Date.AddDays(-1).ToString("yyyy-MM-ddTHH:mm:ssZ")
$TO   = (Get-Date).ToUniversalTime().Date.AddDays(2).ToString("yyyy-MM-ddTHH:mm:ssZ")
$Q = "currency=UAH&from=$FROM&to=$TO"
(Api GET "/api/v1/accounts/$ACC1/statistics/daily?$Q" $T1).Body | Format-Table -AutoSize
(Api GET "/api/v1/accounts/$ACC1/statistics/by-category?$Q" $T1).Body | Format-Table -AutoSize
(Api GET "/api/v1/accounts/$ACC1/statistics/top-counterparties?$Q" $T1).Body | Format-Table -AutoSize
(Api GET "/api/v1/accounts/$ACC1/statistics/summary?$Q" $T1).Body | Format-Table totalDebit, totalCredit, count -AutoSize
```
Очікувано: `daily` — один день з `debit = 310.15`, `credit = 0.0`, `count = 2`; `by-category` — `TRANSFER 310.15 (2)`;
`top-counterparties` — IBAN і `Bob main`, `310.15`, `2`; `summary` — `totalDebit 310.15`, `totalCredit 0.0`, `count 2`. Приклад:
```text
date          debit credit count
2026-10-24 310.1500 0.0000     2
category    total count
TRANSFER 310.1500     2
iban                          name        total count
UA269814039889814317119083411 Bob main 310.1500     2
```

---

## s6. Авторизація

```powershell
$r = Api GET "/api/v1/accounts"; $r.Status; $r.Body.title; $r.Headers["WWW-Authenticate"]      # без токена
(Api GET "/api/v1/accounts" "abc.def.ghi").Status                                               # зіпсований токен
(Api GET "/api/v1/accounts/$ACC1" $T2).Status                       # client2 -> рахунок client1
(Api GET "/api/v2/accounts/$ACC1" $T2).Status
(Api GET "/api/v1/accounts/$ACC1/transactions" $T2).Status          # -> історія client1
(Api GET "/api/v1/accounts/$ACC1/statistics/summary?$Q" $T2).Status
(Api GET "/api/v1/transfers/$TR1" $T2).Status                       # -> переказ client1
(Api GET "/api/v1/transfers" $T2).Body.totalElements                # client2 бачить лише свої перекази
(Api POST "/api/v1/accounts" $T1 @{ ownerId = $U2; currency = "UAH"; name = "x" }).Status   # рахунок на іншого
(Api PATCH "/api/v1/accounts/$ACC1/status" $T1 @{ status = "BLOCKED" }).Status              # клієнт блокує
```
Очікувано: `401`, `Unauthorized`, `Bearer realm="bank"`; `401`; далі `403` ×6; `0`; `403`; `403`.

**Переказ з чужого рахунку** (client2 вказує рахунок client1 як відправника). Gateway і transfer-service запит приймають (`202`),
а account-service під час резерву бачить, що рахунок не належить ініціатору:

```powershell
$r = New-Transfer $T2 $ACC1 $ACC2 100.00; $r.Status; $TR5 = $r.Body.id
Wait-Transfer $TR5 $T2 | Format-Table -AutoSize
Balance $T1 $ACC1 | Format-Table -AutoSize
```
Очікувано: `202`, потім `REJECTED`, reason `NOT_ACCOUNT_OWNER`; баланс client1 без змін.

**Розділення обов'язків і перевірка `aud`:**

```powershell
(New-Transfer $TOP $ACC1 $ACC2 1.00).Status                    # оператор не створює переказів
$TX = Get-Token "client1" -Client "admin-cli" -Secret $null    # токен іншого клієнта того самого realm
"aud=[$((Show-Token $TX).aud)]"
(Api GET "/api/v1/accounts" $TX).Status
```
Очікувано: `403`; `aud=[]`; `401` — gateway (і сервіси) приймають лише токени з `aud = bank-api`.

---

## s7. Ідемпотентність і кеш

**7.1. Повтор того самого запиту з тим самим `Idempotency-Key`:**

```powershell
$KEY = "manual-" + [guid]::NewGuid()
$a = New-Transfer $T1 $ACC1 $ACC2 1.00 $KEY
$b = New-Transfer $T1 $ACC1 $ACC2 1.00 $KEY
"$($a.Status) $($b.Status) replay=$($b.Headers['Idempotent-Replay']) same=$($a.Body.id -eq $b.Body.id)"
(New-Transfer $T1 $ACC1 $ACC2 2.00 $KEY).Status          # той самий ключ, інший запит
$c = New-Transfer $T2 $ACC2 $ACC1 1.00 $KEY              # той самий ключ, інший користувач
"$($c.Status) different=$($c.Body.id -ne $a.Body.id)"
Wait-Transfer $a.Body.id $T1 | Out-Null; Wait-Transfer $c.Body.id $T2 | Out-Null
```
Очікувано: `202 200 replay=true same=True`; `409`; `202 different=True` (ключ унікальний у межах користувача).

**7.2. Кеш у Redis:**

```powershell
Balance $T1 $ACC1 | Out-Null
docker compose exec -T redis redis-cli --scan --pattern "account-service:*"
docker compose exec -T redis redis-cli TTL "account-service:v2:accounts::$ACC1"
(Measure-Command { Api GET "/api/v1/accounts/$ACC1/statistics/summary?$Q" $T1 }).TotalMilliseconds
(Measure-Command { Api GET "/api/v1/accounts/$ACC1/statistics/summary?$Q" $T1 }).TotalMilliseconds
docker compose exec -T redis redis-cli --scan --pattern "transaction-service:*"
docker compose exec -T redis redis-cli GET "transaction-service:stats-version:$ACC1"
```
Очікувано: ключ `account-service:v2:accounts::<ACC1>`, TTL ≤ `300` (приклад: `299`); два заміри — десятки мс (приклад: `29` і `43`); ключі `transaction-service:v1:stats-summary::<ACC1>:v<N>:UAH:…`
і `transaction-service:stats-version:<ACC1>` (кількість подій рахунку). На кількох операціях різниця в часі невелика
(одиниці–десятки мс); на 50 000 операцій замір дав ~80–120 мс без кешу проти ~4–5 мс з кешем (`SECURITY-CACHE-REPORT.md`).
Новий переказ збільшує версію рахунку — і статистика одразу перераховується.

**7.3. Redis зупинено** (кеш, ліміти й сесії gateway живуть у Redis):

```powershell
docker compose stop redis
foreach ($i in 1..6) {
    $ma = Measure-Command { $a = Api GET "/api/v1/accounts/$ACC1" $T1 }
    $ms = Measure-Command { $s = Api GET "/api/v1/accounts/$ACC1/statistics/summary?$Q" $T1 }
    "account {0} {1,6:N0} ms | statistics {2} {3,6:N0} ms" -f $a.Status, $ma.TotalMilliseconds, $s.Status, $ms.TotalMilliseconds
}
$r = New-Transfer $T1 $ACC1 $ACC2 1.00; $r.Status
Wait-Transfer $r.Body.id $T1 | Format-Table -AutoSize
docker compose start redis
Start-Sleep 20      # дати breaker-ам закритися (див. нижче)
```
Що побачите (заміряно під час контрольного прогону):
```text
account 504  5 018 ms | statistics 504  5 011 ms
account 200  4 114 ms | statistics 504  5 009 ms
account 200  2 086 ms | statistics 504  5 008 ms
account 200  2 091 ms | statistics 200  4 110 ms      <- або 503 за ~5 мс, якщо breaker gateway уже відкрився
account 200  2 093 ms | statistics 200  4 100 ms
202
status: COMPLETED
```
- **Рахунки й перекази працюють** (дані з PostgreSQL, rate limiter без Redis пропускає запити — fail-open), але кожен запит
  через gateway довший приблизно на 2 с: стільки gateway чекає з'єднання з Redis, перш ніж пропустити запит. Перший запит до рахунку може дати 504.
- **Статистика без Redis на межі недоступності** — це виявлене обмеження: transaction-service на кожну статистику читає з Redis версію
  кешу рахунку без circuit breaker і чекає таймаут (2 с); разом із затримкою gateway (2 с) це 4–5+ с. Перші запити — 504;
  далі або ~4,1 с і 200 (коли breaker кешу в сервісі відкрився), або 503, якщо gateway встиг відкрити breaker `transaction-service`
  (тоді на ~15 с недоступні й виписки). В одному контрольному прогоні було перше, в іншому — друге. Після `docker compose start redis`
  усе відновлюється автоматично. (Можливе виправлення: той самий circuit breaker для читання версії кешу і коротший таймаут Redis у gateway.)
- Вхід через браузер (сесії в Redis) у цей час не працює.

---

## s8. Gateway

**8.1. CORS** (дозволені origins: `http://localhost:5173`, `http://localhost:3000`; змінна `CORS_ALLOWED_ORIGINS`):

```powershell
curl.exe -s -i -X OPTIONS "$GW/api/v1/transfers" -H "Origin: http://localhost:5173" -H "Access-Control-Request-Method: POST" -H "Access-Control-Request-Headers: authorization,content-type,idempotency-key" | Select-String "HTTP/|Access-Control-Allow"
curl.exe -s -i -X OPTIONS "$GW/api/v1/transfers" -H "Origin: https://evil.example" -H "Access-Control-Request-Method: POST" | Select-String "HTTP/|Access-Control-Allow"
```
Очікувано: `HTTP/1.1 200`, `Access-Control-Allow-Origin: http://localhost:5173`, `Access-Control-Allow-Credentials: true`,
`Access-Control-Allow-Headers: authorization, content-type, idempotency-key`; для чужого origin — `HTTP/1.1 403` без `Allow-Origin`.

**8.2. Rate limiting** (створення переказу: 2/с, запас 5 на користувача):

```powershell
$codes = foreach ($i in 1..9) { $last = New-Transfer $T1 $ACC1 $ACC2 1.00; $last.Status }
$codes -join " "
$last.Headers["X-RateLimit-Remaining"], $last.Headers["X-RateLimit-Burst-Capacity"], $last.Headers["X-RateLimit-Replenish-Rate"]
(New-Transfer $T2 $ACC2 $ACC1 1.00).Status          # інший користувач у цей момент
(Api GET "/api/v1/transfers" $T1).Status            # читання - окремий ліміт
Start-Sleep 5
```
Очікувано: спершу 5–7 разів `202` (запас 5 + поповнення 2/с за час циклу), далі `429` (у прогонах: `202 ×5, 429 ×4` і `202 ×7, 429 ×2`); заголовки `0`, `5`, `2`;
client2 → `202`; GET → `200`.

**8.3. Circuit breaker** — зупиняємо transaction-service:

```powershell
docker compose stop transaction-service
foreach ($i in 1..13) {
    $t = Measure-Command { $r = Api GET "/api/v1/accounts/$ACC1/transactions" $T1 }
    "{0} {1,6:N0} ms  {2}" -f $r.Status, $t.TotalMilliseconds, $r.Body.detail
}
((Api GET "/actuator/circuitbreakers" $TAD).Body.circuitBreakers.PSObject.Properties | ForEach-Object { "$($_.Name)=$($_.Value.state)" }) -join "  "
(Api GET "/actuator/circuitbreakers" $T1).Status            # не ADMIN
(Api GET "/api/v1/accounts/$ACC1" $T1).Status                # інший сервіс працює
```
Очікувано (≈40 с): перші 7–9 запитів — `504` за ~5000 мс («did not respond in time») або `503` за ~4000 мс («is unavailable»);
далі breaker відкривається і відповіді — `503` за 3–5 мс («circuit breaker is open», заголовок `Retry-After: 15`);
стан `account-service=CLOSED  transaction-service=OPEN  transfer-service=CLOSED`; для client1 актуатор `403`; рахунки `200`.

```powershell
docker compose start transaction-service
for ($i = 0; $i -lt 90; $i++) { if ((Api GET "/api/v1/accounts/$ACC1/transactions" $T1).Status -eq 200) { break }; Start-Sleep 1 }
"recovered after $i s"
((Api GET "/actuator/circuitbreakers" $TAD).Body.circuitBreakers.PSObject.Properties | ForEach-Object { "$($_.Name)=$($_.Value.state)" }) -join "  "
```
Очікувано: `recovered after 14 s` (приблизно 15–30 с: старт сервісу + 15 с відкритого стану); стан `transaction-service=HALF_OPEN`,
після трьох успішних запитів — `CLOSED`.

**8.4. Вхід через браузер (BFF)** — вручну:
1. Відкрити http://localhost:8088/api/v1/accounts → `401` (JSON). Відкрити http://localhost:8088/ → перенаправлення на сторінку входу Keycloak.
2. Увійти `client1` / `client1` → повернення на `http://localhost:8088/` (сторінка 404 — нормально, фронта немає).
3. Відкрити http://localhost:8088/api/v1/accounts → JSON з рахунком `Alice main` (браузер не має токена: його додає gateway, TokenRelay).
4. DevTools (F12) → Application → Cookies → `http://localhost:8088`: `BANK_SESSION` (HttpOnly ✓, SameSite Lax) і `XSRF-TOKEN` (без HttpOnly — для JS).
5. Вихід: на вкладці з http://localhost:8088/api/v1/accounts у консолі DevTools виконати:
```js
const f = document.createElement('form'); f.method = 'POST'; f.action = '/logout';
const i = document.createElement('input'); i.type = 'hidden'; i.name = '_csrf';
i.value = decodeURIComponent(document.cookie.match(/XSRF-TOKEN=([^;]+)/)[1]);
f.appendChild(i); document.body.appendChild(f); f.submit();
```
   → браузер проходить через `…/protocol/openid-connect/logout` Keycloak і повертається; http://localhost:8088/api/v1/accounts знову `401`.

Перевірка, що сесія живе в Redis (поки ви увійшли):

```powershell
docker compose exec -T redis redis-cli --scan --pattern "bank:gateway:session:*"
```

**8.5. X-Request-Id** — один id у журналі gateway і в лозі сервісу:

```powershell
$r = New-Transfer $T1 $ACC1 $ACC2 1.00 -Extra @{ "X-Request-Id" = "manual-check-0001" }
$r.Status; $r.Headers["X-Request-Id"]
Start-Sleep 1
docker compose logs --no-color api-gateway transfer-service | Select-String "manual-check-0001" | ForEach-Object { $_.Line }
```
Очікувано: `202`, `manual-check-0001` (заголовок у відповіді може бути двічі — `manual-check-0001,manual-check-0001`:
його повертають і gateway, і сервіс); рядок `gateway.access : manual-check-0001 POST /api/v1/transfers -> 202 ACCEPTED … user=1111…`
і рядок transfer-service `[manual-check-0001] u.e.t.t.service.TransferRegistrar : Transfer … accepted: initiator=1111…, <ACC1> -> <ACC2>, 1.0000 UAH`.

---

## s9. Звірка й завершення

**9.1. Гроші не з'являються і не зникають:**

```powershell
Start-Sleep 5
Sql "account-db" "SELECT sum(balance) FROM accounts WHERE id IN ('$ACC1', '$ACC2')"
Sql "account-db" "SELECT direction, count(*), sum(amount) FROM ledger_entries GROUP BY direction ORDER BY 1"
Sql "account-db" "SELECT status, count(*) FROM fund_reservations GROUP BY status ORDER BY 1"
Sql "account-db" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL"
Sql "transfer-db" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL"
Sql "transfer-db" "SELECT status, coalesce(reason, '-'), count(*) FROM transfers GROUP BY 1, 2 ORDER BY 1, 2"
```
Очікувано: сума балансів `1050.0000` (як на початку: 1000 + 50); кількість і сума `DEBIT` дорівнюють `CREDIT`
(приклад: `CREDIT|14|322.1500`, `DEBIT|14|322.1500`);
резерви лише `CONFIRMED` і `RELEASED` (жодного `RESERVED`); неопублікованих outbox-повідомлень `0` в обох БД;
статуси переказів — `COMPLETED`, `REJECTED` (INSUFFICIENT_FUNDS, NOT_ACCOUNT_OWNER), `FAILED` (BENEFICIARY_NOT_ACTIVE).

**9.2. Логи без помилок:**

```powershell
foreach ($s in "api-gateway", "account-service", "transfer-service", "transaction-service") {
    "{0,-20} ERROR: {1}" -f $s, @(docker compose logs --no-color $s | Select-String " ERROR " -CaseSensitive).Count
}
```
Очікувано: `0` для всіх (`-CaseSensitive` обов'язковий: без нього рахуються INFO-рядки Kafka зі словом «error»).
Попередження (`WARN`) про недоступний Redis/сервіс після кроків 7.3 і 8.3 — нормальні.

**9.3. Автотести** (за бажання; потребують Docker, ~5 хв):

```ps1
foreach ($m in "api-gateway", "account-service", "transfer-service", "transaction-service") {
    Push-Location $m; & $MVN test; Pop-Location
}
```
Очікувано: `BUILD SUCCESS` у всіх: 18 + 50 + 63 + 40 = 171 тест.

**9.4. Зупинка й прибирання:**

```powershell
docker compose --profile apps down -v --rmi local
```
Зупиняє все, видаляє томи (дані БД) і зібрані образи застосунків. Образи з попередніх автоматичних перевірок (якщо лишились):

```ps1
docker images --format "{{.Repository}}" | Select-String "^bank-gw-e2e-" | ForEach-Object { docker image rm $_.ToString() }
```

Повернути старі стеки сервісів (за потреби): `docker compose -f account-service/docker-compose.yml start` (і так само для двох інших).
