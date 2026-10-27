# Ручна перевірка всієї системи

Інструкція для **Windows PowerShell 5.1** (стандартна консоль Windows 11 / термінал IntelliJ з PowerShell).
Команди виконуються по черзі копіюванням: токени й id зберігаються в змінних (`$T1`, `$ACC1`, …), тож усі кроки
треба робити **в одному вікні PowerShell**. Усе йде через API Gateway (`http://localhost:8088`); сервіси назовні не опубліковані.

Під кожною командою — очікуваний результат і **приклад, отриманий під час контрольного прогону** (id у вас будуть інші).

Склад: Keycloak (8180), API Gateway (8088), account-service, transfer-service, transaction-service, fraud-service (антифрод),
PostgreSQL ×3, MongoDB, Redis, Kafka, Jaeger — усе в Docker (`docker compose --profile apps`); за бажання ще Prometheus і Grafana
(профіль `observability`, розділ s9).

---

## s0. Передумови

1. **Docker Desktop** запущений (`docker version` показує Server).
2. **JDK 21+** (на цьому комп'ютері: `C:\Program Files\Java\jdk-25`) і **Maven** (вбудований в IntelliJ:
   `D:\IntelliJ IDEA 2025.2.3\plugins\maven-plugin\lib\maven3\bin\mvn.cmd`).
3. Гілка `resilience-tests` (містить усі попередні етапи). Незакомічені зміни (кореневий `pom.xml`, `.idea`) при перемиканні зберігаються.

```ps1
cd "D:\IntelliJ IDEA 2025.2.3\projects\bank"
git checkout resilience-tests
git log --oneline -1          # docs: resilience, contracts and load report (або новіший коміт)
```

4. **Зупинити старі compose-стеки окремих сервісів** — вони займають ті самі порти (5433, 5434, 6379, 9092, 8090, 27017).
   `stop` зберігає їхні дані, контейнери можна буде запустити знову через `start`.

```ps1
docker compose -p account-service stop       # окремих compose-файлів сервісів уже немає: стеки зупиняються за назвою проєкту
docker compose -p transfer-service stop
docker compose -p transaction-service stop
docker ps --format "{{.Names}}  {{.Ports}}"   # не має лишитися контейнерів з портами 5433/5434/6379/9092/27017
```

5. **Локальна MongoDB (служба Windows `mongod.exe`) слухає 27017.** Її не чіпаємо — Mongo з docker-compose
   публікуємо на 27018 (сервіси в Docker однаково ходять у Mongo по внутрішній мережі):

```powershell
cd "D:\IntelliJ IDEA 2025.2.3\projects\bank"
$env:MONGO_PORT = "27018"
```

6. **Короткі таймаути саги** — щоб у кроці 4.9 (антифрод недоступний) чекати ~20 с, а не ~4,5 хв (за замовчуванням крок саги
   чекає 10 с і повторюється 5 разів з експоненційною паузою). На решту перевірок не впливає: учасники відповідають за мілісекунди.

```powershell
$env:SAGA_STEP_TIMEOUT = "3s"
$env:SAGA_MAX_ATTEMPTS = "2"
```

---

## s1. Запуск

**1.1. Збірка jar** (образи Docker копіюють готовий jar; тести тут пропускаємо — див. s11):

```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-25"
$MVN = "D:\IntelliJ IDEA 2025.2.3\plugins\maven-plugin\lib\maven3\bin\mvn.cmd"
foreach ($m in "account-service", "transfer-service", "transaction-service", "fraud-service", "api-gateway") {
    Push-Location $m; & $MVN -q -DskipTests package; Pop-Location
}
Get-ChildItem */target/*.jar | Format-Table Name, Length -AutoSize
```
Очікувано: 5 файлів `account-service-0.1.0.jar`, `transfer-service-0.1.0.jar`, `transaction-service-0.1.0.jar`, `fraud-service-0.1.0.jar`, `api-gateway-0.1.0.jar`.

**1.2. Старт усього стеку** (`--wait` чекає, доки healthcheck-и всіх контейнерів стануть `healthy`, ~1,5 хв):

```powershell
$env:TRACING_SAMPLING_PROBABILITY = "1.0"   # трасувати кожен запит (типово 10 %); потрібно для s9.2
docker compose --profile apps up -d --build --wait
docker compose --profile apps ps --format "table {{.Service}}\t{{.Status}}\t{{.Ports}}"
```
Очікувано: 13 контейнерів `Up`; у `account-service`, `transfer-service`, `transaction-service`, `fraud-service`, `api-gateway` —
`(healthy)`: healthcheck питає `/actuator/health/readiness` на внутрішньому порту 9090 (застосунок піднявся і його БД доступна),
а gateway стартує лише після того, як healthy всі сервіси. У сервісів у колонці портів лише `8080/tcp` (не опубліковані),
у `api-gateway` — `0.0.0.0:8088->8088/tcp`, у `keycloak` — `0.0.0.0:8180->8080/tcp`, у `jaeger` — `0.0.0.0:16686->16686/tcp`.

**1.3. Адреса gateway:**

```powershell
$GW = "http://localhost:8088"
```
Окремо чекати не треба: після `--wait` усі сервіси вже готові. (Actuator застосунків тепер на внутрішньому порту 9090,
тож `$GW/actuator/health` ззовні недоступний — стан видно в `docker compose ps`.)

**1.4. Swagger UI** (необов'язково): відкрити у браузері http://localhost:8088/swagger-ui.html — угорі список
`accounts v1 / accounts v2 / transfers / history / fraud`. Кнопка **Authorize → keycloak** → логін `client1` / `client1`
дає змогу викликати API прямо зі сторінки (запити йдуть через gateway). Jaeger UI (trace-и запитів; типово трасується 10 %, з `TRACING_SAMPLING_PROBABILITY=1.0` з кроку 1.2 - усі): http://localhost:16686.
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

function Balance($Token, $Id) { (Api GET "/api/v1/accounts/$Id" $Token).Body | Select-Object name, balance, pendingCredits, reserved, availableBalance, status }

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
$r = Api POST "/api/v1/accounts" $T1 @{ ownerId = $U1; currency = "UAH"; name = "Alice savings" }; $r.Status; $ACC3 = $r.Body.id
"ACC1=$ACC1  ACC2=$ACC2  ACC3=$ACC3"
```
Очікувано: `201` ×3, три UUID. `ACC3` — накопичувальний рахунок client1 з великим балансом для перевірок антифроду (4.4–4.9).
Приклад: `ACC1=8c799240-72f4-437f-999a-8530777356ca  ACC2=98beaa76-027f-443c-b0ed-30e79fb4e2f1  ACC3=8cf97c1e-684a-47ce-b980-45a25f2422ef`.

**3.2. Початковий баланс — поповнення через API.** Поповнює лише персонал банку (OPERATOR/ADMIN), запит ідемпотентний
за заголовком `Idempotency-Key` (у межах оператора). Поповнення — проводка `CREDIT` у ledger, подія в історію (категорія `DEPOSIT`)
і вилучення рахунку з кешу:

```powershell
function Deposit($Token, $Account, $Amount, $Key = [guid]::NewGuid().ToString()) {
    Api POST "/api/v1/accounts/$Account/deposits" $Token @{ amount = $Amount; currency = "UAH"; comment = "initial deposit" } @{ "Idempotency-Key" = $Key }
}
$DK = "dep-" + [guid]::NewGuid()
$d = Deposit $TOP $ACC1 1000.00 $DK; $d.Status; $d.Body | Format-List id, accountId, amount, createdBy
(Deposit $TOP $ACC2 50.00).Status
(Deposit $TAD $ACC3 200000.00).Status
$r = Deposit $TOP $ACC1 1000.00 $DK; "$($r.Status) replay=$($r.Headers['Idempotent-Replay']) same=$($r.Body.id -eq $d.Body.id)"   # повтор
(Deposit $TOP $ACC1 5.00 $DK).Status                                       # той самий ключ, інша сума
(Deposit $T1 $ACC1 10.00).Status                                           # клієнт
(Api POST "/api/v1/accounts/$ACC1/deposits" $TOP @{ amount = 10.00; currency = "UAH" }).Status   # без Idempotency-Key
```
Очікувано: `201` і поповнення з `amount : 1000.0`, `createdBy : 3333…` (оператор); `201`, `201`; повтор — `200 replay=true same=True`
(баланс не змінився вдруге); `409`; `403`; `400`.

**3.3. Перегляд:**

```powershell
Balance $T1 $ACC1 | Format-Table -AutoSize
Balance $T2 $ACC2 | Format-Table -AutoSize
(Api GET "/api/v1/accounts" $T1).Body.content | Format-Table name, balance -AutoSize   # клієнт бачить лише свої
(Api GET "/api/v1/accounts" $TOP).Body.totalElements                            # оператор бачить усі
(Api GET "/api/v2/accounts/$ACC1" $T1).Body.balance | Format-List                # v2: { amount, currency }
```
Очікувано: `Alice main 1000.0000 / reserved 0.0000 / ACTIVE`, `Bob main 50.0000`; список client1 — лише його `Alice main` і
`Alice savings` (200000.0000); оператор бачить `3` рахунки; v2 повертає `amount : 1000.0000, currency : UAH`. Приклад:
```text
name         balance reserved availableBalance status
----         ------- -------- ---------------- ------
Alice main 1000.0000   0.0000        1000.0000 ACTIVE
```

---

## s4. Перекази

**4.1. Успішний переказ 300.00** (сага: антифрод → резерв → зарахування → списання):

```powershell
$r = New-Transfer $T1 $ACC1 $ACC2 300.00; $r.Status; $TR1 = $r.Body.id
Wait-Transfer $TR1 $T1 | Format-Table -AutoSize
(Api GET "/api/v1/transfers/$TR1/history" $T1).Body | Format-Table from, to, reason -AutoSize
Balance $T1 $ACC1 | Format-Table -AutoSize
Balance $T2 $ACC2 | Format-Table -AutoSize
```
Очікувано: `202`; статус `COMPLETED` (менш ніж за секунду; антифрод схвалив: score 0); історія `FRAUD_CHECK → RESERVING → CREDITING → COMPLETING → COMPLETED`;
баланси `700.0000` і `350.0000`, `reserved = 0.0000`. Зарахування типово відкладене (`CREDITS_MODE=DEFERRED`): одразу після
`COMPLETED` сума може ще бути в `pendingCredits` отримувача, а не в `balance` - у баланс її згортає CreditFolder за ~100 мс; до
того її не можна витратити (`availableBalance = balance − reserved`). З `CREDITS_MODE=DIRECT` - одразу в балансі. Приклад:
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

**4.4. Велика сума → ручна перевірка (MANUAL_REVIEW).** Антифрод (fraud-service) рахує score — суму ваг правил, що спрацювали:
score ≥ 50 → `FraudReview` (ручна перевірка), ≥ 100 → `FraudRejected`. Правила й пороги (UAH): велика сума від 50 000 — 60;
дуже велика від 500 000 — 100; понад 10 переказів або понад 100 000 за 10 хв від одного клієнта — по 50; новий отримувач від 10 000 — 30;
рахунок у чорному списку — 100; 00:00–06:00 (Київ) від 20 000 — 20 (повний опис — `FRAUD-SERVICE-REPORT.md`).
Переказ 60 000 з `Alice savings` до Bob (Bob уже відомий отримувач client1 після 4.1):

```powershell
$r = New-Transfer $T1 $ACC3 $ACC2 60000.00; $TR4 = $r.Body.id
Wait-Transfer $TR4 $T1 | Format-Table -AutoSize
(Api POST "/api/v1/transfers/$TR4/review" $T1  @{ decision = "APPROVE" }).Status                       # клієнт не може
(Api POST "/api/v1/transfers/$TR4/review" $TOP @{ decision = "APPROVE"; comment = "checked" }).Status  # оператор
Wait-Transfer $TR4 $T1 | Format-Table -AutoSize
Balance $T1 $ACC3 | Format-Table -AutoSize
```
Очікувано: `MANUAL_REVIEW`, reason `FRAUD_REVIEW:LARGE_AMOUNT;score=60` (уночі ще `NIGHT_TIME`, score 80); review від client1 → `403`;
від operator → `200`; далі `COMPLETED`; баланс `Alice savings` `140000.0000`. Приклад:
```text
id                                   status        reason
04496925-8530-4d0e-b559-29788578ed85 MANUAL_REVIEW FRAUD_REVIEW:LARGE_AMOUNT;score=60
403
200
04496925-8530-4d0e-b559-29788578ed85 COMPLETED
```

**4.5. Дуже велика сума → відмова:**

```powershell
$r = New-Transfer $T1 $ACC3 $ACC2 600000.00
Wait-Transfer $r.Body.id $T1 | Format-Table -AutoSize
```
Очікувано: `REJECTED`, reason `FRAUD_REJECT:VERY_LARGE_AMOUNT,HIGH_VOLUME;score=150` (`HIGH_VOLUME` — разом із 60 000 з 4.4 за 10 хв
понад 100 000; якщо з 4.4 минуло більше 10 хв, лише `VERY_LARGE_AMOUNT;score=100`). Гроші не рухались, тож у ліміт обсягу
наступних переказів відхилена спроба не входить.

**4.6. Новий отримувач:** client2 вперше переказує 15 000 на `Alice savings`:

```powershell
$r = New-Transfer $T2 $ACC2 $ACC3 15000.00; $TR6 = $r.Body.id
Wait-Transfer $TR6 $T2 | Format-Table -AutoSize
$c = (Api GET "/api/v1/fraud/checks/$TR6" $TOP).Body
"$($c.decision) score=$($c.score) rules=$(($c.rules | ForEach-Object { "$($_.code):$($_.weight)" }) -join ',')"
```
Очікувано: `COMPLETED`; `APPROVE score=30 rules=NEW_RECIPIENT:30` — слабкий сигнал сам переказ не зупиняє
(разом із нічним часом або великою сумою — зупинив би).

**4.7. Чорний список** (керує лише ADMIN; переглядати може й OPERATOR):

```powershell
(Api POST "/api/v1/fraud/blocklist" $TOP @{ accountId = $ACC2; reason = "test" }).Status                  # оператор не може
(Api POST "/api/v1/fraud/blocklist" $TAD @{ accountId = $ACC2; reason = "suspected money mule" }).Status
(Api POST "/api/v1/fraud/blocklist" $TAD @{ accountId = $ACC2; reason = "again" }).Status                  # уже в списку
(Api GET "/api/v1/fraud/blocklist" $TOP).Body | Format-Table accountId, reason, addedBy -AutoSize
$r = New-Transfer $T1 $ACC1 $ACC2 10.00
Wait-Transfer $r.Body.id $T1 | Format-Table -AutoSize
(Api DELETE "/api/v1/fraud/blocklist/$ACC2" $TAD).Status
```
Очікувано: `403`, `201`, `409`; у списку рахунок Bob з причиною `suspected money mule`; переказ — `REJECTED`,
reason `FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100`; видалення — `204`. Хто й коли змінював список — у журналі аудиту:
`docker compose logs fraud-service | Select-String "fraud.audit"`.

**4.8. Перевірки антифроду для оператора:**

```powershell
(Api GET "/api/v1/fraud/checks/$TR4" $TOP).Body | Format-List transferId, decision, score, reason, @{ n = "rules"; e = { ($_.rules | ForEach-Object { "$($_.code):$($_.weight)" }) -join "," } }
$p = (Api GET "/api/v1/fraud/checks?decision=REJECT&sort=score,desc&size=10" $TOP).Body
"total=$($p.totalElements)"; $p.content | Format-Table transferId, score, reason -AutoSize
(Api GET "/api/v1/fraud/checks?accountId=$ACC3" $TOP).Body.totalElements
(Api GET "/api/v1/fraud/checks" $T1).Status          # клієнт
(Api GET "/api/v1/fraud/checks").Status              # без токена
(Api GET "/api/v1/fraud/checks?sort=password" $TOP).Status
```
Очікувано: для `TR4` — `REVIEW`, `60`, `FRAUD_REVIEW:LARGE_AMOUNT;score=60`, `LARGE_AMOUNT:60`; відмов `2` (4.5 зі score 150 вище,
4.7 зі score 100); перевірок за участі `Alice savings` — `3` (4.4, 4.5, 4.6); клієнт → `403`; без токена → `401`;
невідоме поле сортування → `400`.

**4.9. Антифрод недоступний → ручна перевірка за таймаутом; після підйому дублікати відкидаються:**

```powershell
docker compose stop fraud-service
$sw = [Diagnostics.Stopwatch]::StartNew()
$r = New-Transfer $T1 $ACC1 $ACC2 5.00; $TR9 = $r.Body.id
for ($i = 0; $i -lt 90; $i++) { $t = (Api GET "/api/v1/transfers/$TR9" $T1).Body; if ($t.status -ne "FRAUD_CHECK") { break }; Start-Sleep 1 }
"$($t.status) $($t.reason) за $([int]$sw.Elapsed.TotalSeconds) с"
docker compose start fraud-service
Start-Sleep 40
Sql "fraud-db" "SELECT decision, score FROM fraud_checks WHERE transfer_id = '$TR9'"
docker compose logs --no-color fraud-service | Select-String "Duplicate command.*$TR9" | Measure-Object | Select-Object -ExpandProperty Count
docker compose logs --no-color transfer-service | Select-String "$TR9.*ignored" | ForEach-Object { ($_.Line -split " : ")[-1] }
Wait-Transfer $TR9 $T1 | Format-Table -AutoSize
(Api POST "/api/v1/transfers/$TR9/review" $TOP @{ decision = "REJECT"; comment = "fraud check was unavailable" }).Status
Wait-Transfer $TR9 $T1 | Format-Table -AutoSize
```
Очікувано: `MANUAL_REVIEW FRAUD_UNAVAILABLE за ~22 с` (2 спроби по 3 с з паузою — змінні з s0.6); після старту fraud-service обробляє
команди, що чекали в Kafka: одна перевірка (`APPROVE|0`), повтор оркестратора має той самий `commandId` → `2` рядки «Duplicate command …
skipped»; запізніле рішення transfer-service ігнорує: `Message FRAUD_APPROVED ignored for transfer …: not expected in status MANUAL_REVIEW`;
переказ лишається `MANUAL_REVIEW` (гроші не рухались), рішення за оператором: `REJECT` → `200`, статус `REJECTED` з коментарем
оператора як reason. Приклад:
```text
MANUAL_REVIEW FRAUD_UNAVAILABLE за 22 с
APPROVE|0
2
dfe2b081-120d-44d7-a690-cdedc4892cd2 MANUAL_REVIEW FRAUD_UNAVAILABLE
200
dfe2b081-120d-44d7-a690-cdedc4892cd2 REJECTED      fraud check was unavailable
```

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
Очікувано: у `Alice main` два записи — `DEBIT 300.0` (контрагент `Bob main`, категорія `TRANSFER`; 4.2, 4.3, 4.7, 4.9 гроші не рухали)
і `CREDIT 1000.0` без контрагента, категорія `DEPOSIT` (поповнення з 3.2); у Bob — `CREDIT 50` (поповнення), `CREDIT 300`,
`CREDIT 60000` (з `Alice savings`) і `DEBIT 15000` (на `Alice savings`); запис за id містить `ownerId = 1111…`
(власник рахунку, за ним перевіряється доступ). Приклад:
```text
direction    amount counterparty category bookedAt
DEBIT      300.0000 Bob main     TRANSFER 2026-10-24T21:03:02.196Z
CREDIT    1000.0000              DEPOSIT  2026-10-24T21:02:57.956Z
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
Очікувано: `daily` — один день з `debit = 300.0`, `credit = 1000.0`, `count = 2`; `by-category` (витрати) — `TRANSFER 300.0 (1)`;
`top-counterparties` — IBAN і `Bob main`, `300.0`, `1`; `summary` — `totalDebit 300.0`, `totalCredit 1000.0`, `count 2`. Приклад:
```text
date          debit    credit count
2026-10-24 300.0000 1000.0000     2
category    total count
TRANSFER 300.0000     1
iban                          name        total count
UA525341817919308532680068721 Bob main 300.0000     1
totalDebit totalCredit count
  300.0000   1000.0000     2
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
account 200  1 494 ms | statistics 200  1 199 ms
account 200    598 ms | statistics 200    904 ms
account 200    297 ms | statistics 200    309 ms
account 200    290 ms | statistics 200    300 ms
account 200    295 ms | statistics 200    303 ms
account 200    297 ms | statistics 200    302 ms
202
status: COMPLETED
```
- **Усе працює, лише трохи повільніше:** рахунки, статистика й перекази — `200`/`202`, дані з PostgreSQL і MongoDB.
  Перші 1–2 запити — до 1,5 с (сервіси ще чекають Redis, поки не відкриється circuit breaker кешу), далі стабільно ~300 мс:
  це 200 мс таймауту Redis у gateway (rate limiter без Redis пропускає запит — fail-open) плюс сам запит.
- Так було до виправлень (гілка `fraud-service`, той самий сценарій): рахунок — `504` за 5 с, потім `200` за ~2 с;
  статистика — `504` за 5 с через раз і `200` за ~4,1 с (gateway чекав Redis 2 с, transaction-service читав версію кешу
  без circuit breaker і теж чекав 2 с). Виправлено: таймаути Redis 200 мс у gateway і 300 мс у сервісах, читання версії кешу
  статистики — через той самий breaker, що й кеш (`FIXES-REPORT.md`).
- Після `docker compose start redis` усе відновлюється автоматично (breaker кешу пробує Redis знову за 30 с).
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
$last.Headers["Retry-After"]; $last.Body | Format-List title, status, detail
(New-Transfer $T2 $ACC2 $ACC1 1.00).Status          # інший користувач у цей момент
(Api GET "/api/v1/transfers" $T1).Status            # читання - окремий ліміт
Start-Sleep 5
```
Очікувано: спершу 5–7 разів `202` (запас 5 + поповнення 2/с за час циклу), далі `429` (у прогонах: `202 ×5, 429 ×4` і `202 ×7, 429 ×2`); заголовки `0`, `5`, `2`;
`Retry-After` `1` і тіло ProblemDetail: `title : Too Many Requests`, `status : 429`, `detail : Rate limit exceeded for this user. …`;
client2 → `202`; GET → `200`.

Ліміт gateway і антифрод доповнюють одне одного: gateway обмежує темп запитів (технічний захист), антифрод — кількість переказів
клієнта за 10 хв (бізнес-правило `HIGH_FREQUENCY`). Якщо з s4 минуло менше 10 хв, частина щойно прийнятих переказів стала 11-ю і далі —
вони в `MANUAL_REVIEW`. Перевірка:

```powershell
Start-Sleep 3
(Api GET "/api/v1/transfers?status=MANUAL_REVIEW" $T1).Body.content | Format-Table id, @{ n = "amount"; e = { $_.amount.value } }, reason -AutoSize
(Api GET "/api/v1/fraud/checks?decision=REVIEW&initiatorId=$U1" $TOP).Body.content | Format-Table transferId, score, reason -AutoSize
```
Очікувано: або порожньо (минуло понад 10 хв), або перекази з reason `FRAUD_REVIEW:HIGH_FREQUENCY;score=50`; у списку перевірок
оператора поруч і `LARGE_AMOUNT` з 4.4. Перекази в `MANUAL_REVIEW` гроші не рухали. Приклад (контрольний прогін скриптом, без пауз
між кроками, тож 8.2 потрапив у те саме 10-хвилинне вікно, що й s4–s7):
```text
id                                   amount reason
2291b319-2757-4c1d-8a4f-86e352f5ef48 1.0000 FRAUD_REVIEW:HIGH_FREQUENCY;score=50
a7c43d5c-d699-4a92-8aa0-e56b1bb6ed42 1.0000 FRAUD_REVIEW:HIGH_FREQUENCY;score=50
5804ade4-91bb-41eb-a891-83b2f047986c 1.0000 FRAUD_REVIEW:HIGH_FREQUENCY;score=50
```
Так само в `MANUAL_REVIEW` може піти й переказ із 8.5 (на сам крок це не впливає).

**8.3. Circuit breaker** — зупиняємо transaction-service:

```powershell
# стан circuit breaker-ів gateway: actuator на внутрішньому порту 9090, читаємо його зсередини контейнера
function Breakers {
    $json = docker compose exec -T api-gateway curl -s http://localhost:9090/actuator/circuitbreakers | Out-String
    (($json | ConvertFrom-Json).circuitBreakers.PSObject.Properties | ForEach-Object { "$($_.Name)=$($_.Value.state)" }) -join "  "
}
docker compose stop transaction-service
foreach ($i in 1..13) {
    $t = Measure-Command { $r = Api GET "/api/v1/accounts/$ACC1/transactions" $T1 }
    "{0} {1,6:N0} ms  {2}" -f $r.Status, $t.TotalMilliseconds, $r.Body.detail
}
Breakers
(Api GET "/actuator/circuitbreakers" $T1).Status             # ззовні: службові ендпоінти не опубліковані
(Api GET "/actuator/circuitbreakers" $TAD).Status
(Api GET "/api/v1/accounts/$ACC1" $T1).Status                # інший сервіс працює
```
Очікувано (≈40 с): перші 7–9 запитів — `504` за ~5000 мс («did not respond in time») або `503` за ~4000 мс («is unavailable»);
далі breaker відкривається і відповіді — `503` за 3–5 мс («circuit breaker is open», заголовок `Retry-After: 15`);
стан `account-service=CLOSED  fraud-service=CLOSED  transaction-service=OPEN  transfer-service=CLOSED`; actuator через gateway недоступний:
client1 → `403`, admin → `404` (ендпоінтів на порту 8088 немає); рахунки `200`.

```powershell
docker compose start transaction-service
for ($i = 0; $i -lt 90; $i++) { if ((Api GET "/api/v1/accounts/$ACC1/transactions" $T1).Status -eq 200) { break }; Start-Sleep 1 }
"recovered after $i s"
Breakers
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
Очікувано: `202`, `manual-check-0001` (один раз: значення сервісу gateway прибирає фільтром `DedupeResponseHeader`); рядок `gateway.access : manual-check-0001 POST /api/v1/transfers -> 202 ACCEPTED … user=1111…`
і рядок transfer-service `[<traceId>,<spanId>] [manual-check-0001] u.e.t.t.service.TransferRegistrar : Transfer … accepted: initiator=1111…, <ACC1> -> <ACC2>, 1.0000 UAH`
(перед X-Request-Id тепер ще traceId і spanId — за ними запит знаходиться в Jaeger, s9).

**8.6. ACTION_REQUIRED: звірка й ручне розв'язання.** Переказ потрапляє в `ACTION_REQUIRED`, коли результат кроку на боці рахунків
невідомий (учасник не відповів після повторів) або учасник відмовив у кроці, після якого автоматичний відкат небезпечний.
Відтворимо найнебезпечніший випадок: account-service «зависає» саме на зарахуванні отримувачу. Сага проходить стан `CREDITING`
за десятки мілісекунд, тож момент не ловимо, а створюємо: інша транзакція тримає рядок рахунку отримувача (Alice) заблокованим
30 с (`SELECT … FOR UPDATE`, як довга транзакція іншого процесу), і зарахування чекає на цей замок. (У режимі DEFERRED
зарахування рядок рахунку не блокує, але вставка проводки перевіряє зовнішній ключ - `FOR KEY SHARE`, - а він із `FOR UPDATE`
несумісний, тож сценарій відтворюється так само.)

```powershell
$lock = Start-Job -ArgumentList (Get-Location).Path, $ACC1 -ScriptBlock {
    param($dir, $acc)
    Set-Location $dir
    docker compose exec -T account-db psql -U postgres -d account_db -c "BEGIN; SELECT id FROM accounts WHERE id = '$acc' FOR UPDATE; SELECT pg_sleep(30); COMMIT;"
}
Start-Sleep 3
$TRA = (New-Transfer $T2 $ACC2 $ACC1 50.00).Body.id
Wait-Transfer $TRA $T2 | Format-Table -AutoSize
Receive-Job $lock -Wait -AutoRemoveJob | Out-Null      # замок знято: зарахування, що чекало, виконується
Start-Sleep 5
$s = (Api GET "/api/v1/accounts/transfer-state/$TRA" $TOP).Body
"$($s.assessment) suggested=$($s.suggestedResolution) reservation=$($s.reservation.status) ledger=$(($s.ledger | ForEach-Object direction) -join ',')"
```
Очікувано: `ACTION_REQUIRED`, reason `CREDITING_UNCONFIRMED` (~20 с: 2 спроби по 3 с з паузою; повтор команди стоїть у тій самій
черзі за замком); коли замок знято, account-service виконує зарахування, що чекало (повтор із тим самим `commandId` —
дублікат, пропускається), тож на боці рахунків `CREDITED_NOT_DEBITED suggested=COMPLETE reservation=RESERVED ledger=CREDIT`:
отримувач гроші має, відправник їх ще не віддав (утримано).

Відкат тут небезпечний, і account-service його не допускає; завершення — безпечне:

```powershell
(Api POST "/api/v1/transfers/$TRA/resolution" $T2 @{ action = "COMPLETE"; comment = "x" }).Status          # клієнт
(Api POST "/api/v1/transfers/$TRA/resolution" $TOP @{ action = "ROLLBACK"; comment = "try rollback" }).Status
Wait-Transfer $TRA $T2 | Format-Table -AutoSize
(Api POST "/api/v1/transfers/$TRA/resolution" $TOP @{ action = "COMPLETE"; comment = "credit confirmed in account-service" }).Status
Wait-Transfer $TRA $T2 | Format-Table -AutoSize
(Api GET "/api/v1/transfers/$TRA/history" $T2).Body | Select-Object -Skip 3 | Format-Table from, to, reason -AutoSize
(Api GET "/api/v1/transfers/$TRA/resolutions" $TOP).Body | Format-Table action, fromReason, comment -AutoSize
(Api POST "/api/v1/transfers/$TRA/resolution" $TOP @{ action = "COMPLETE"; comment = "again" }).Status     # уже COMPLETED
```
Очікувано: `403`; `200`, але відкат не вдається — `ACTION_REQUIRED`, reason `RELEASE_FAILED:CREDIT_ALREADY_BOOKED` (зняття резерву
повернуло б гроші відправнику, хоча отримувач їх уже має); `200` і `COMPLETED` (зарахування повторно не виконується — воно
ідемпотентне за переказом, — далі списання з резерву); в історії `ACTION_REQUIRED → COMPENSATING (MANUAL_ROLLBACK) → ACTION_REQUIRED
(RELEASE_FAILED:…) → CREDITING (MANUAL_COMPLETE) → COMPLETING → COMPLETED`; аудит — два рядки (`ROLLBACK`, `COMPLETE`) з причиною,
з якої переказ стояв в `ACTION_REQUIRED`, і коментарем оператора; повторне розв'язання — `409`.

Запобіжники account-service, на яких це тримається: зарахування — лише під активний резерв і не двічі за переказ; списання — лише
після зарахування; зняття резерву — не після зарахування. Тож хоч би яку дію обрав оператор, гроші не з'являться і не зникнуть:
небезпечна дія повертає переказ в `ACTION_REQUIRED` з причиною.

---

## s9. Спостережуваність

Метрики (Micrometer → Prometheus), дашборд Grafana і розподілене трасування (Micrometer Tracing → OTLP → Jaeger).
Actuator застосунків — на внутрішньому порту 9090 (`/actuator/health/liveness|readiness`, `/actuator/prometheus`): назовні не
опублікований і не має маршруту в gateway. Jaeger піднімається разом із застосунками, Prometheus і Grafana — профіль `observability`.

**9.1. Prometheus і Grafana:**

```powershell
docker compose --profile apps --profile observability up -d --wait
$PROM = "http://localhost:9091"; $GRAFANA = "http://localhost:3001"; $JAEGER = "http://localhost:16686"
function Prom($Query) {
    (Invoke-RestMethod "$PROM/api/v1/query?query=$([uri]::EscapeDataString($Query))").data.result | ForEach-Object {
        $labels = $_.metric.PSObject.Properties | Where-Object { $_.Name -notin "job", "instance", "__name__" } | ForEach-Object { "$($_.Name)=$($_.Value)" }
        "{0} -> {1}" -f ($labels -join ","), $_.value[1]
    }
}
Start-Sleep 10
(Invoke-RestMethod "$PROM/api/v1/query?query=up").data.result | ForEach-Object { "$($_.metric.instance) up=$($_.value[1])" }
```
Очікувано: 5 рядків `api-gateway:9090 up=1`, `account-service:9090 up=1`, … `fraud-service:9090 up=1`.

**9.2. Один trace на весь переказ:** gateway → transfer-service → (Kafka) fraud-service → transfer-service → account-service → transaction-service.
traceId беремо з рядка логу (`[traceId,spanId]` у кожному рядку), trace — з API Jaeger:

```powershell
$r = New-Transfer $T2 $ACC2 $ACC1 1.00; $TRT = $r.Body.id
Wait-Transfer $TRT $T2 | Format-Table -AutoSize
$line = docker compose logs --no-color transfer-service | Select-String "Transfer $TRT accepted" | Select-Object -First 1
$TRACE = [regex]::Match($line.Line, '\[([0-9a-f]{32}),').Groups[1].Value; "traceId=$TRACE"
Start-Sleep 5
$tr = (Invoke-RestMethod "$JAEGER/api/traces/$TRACE").data[0]
"spans=$($tr.spans.Count)  services=" + (($tr.processes.PSObject.Properties | ForEach-Object { $_.Value.serviceName } | Sort-Object -Unique) -join ",")
foreach ($s in "api-gateway", "account-service", "transfer-service", "transaction-service", "fraud-service") {
    "{0,-20} рядків логу з traceId: {1}" -f $s, @(docker compose logs --no-color $s | Select-String $TRACE).Count
}
"$JAEGER/trace/$TRACE"
```
Очікувано: `COMPLETED`; 32 hex-символи traceId; `spans=` близько 45–50, `services=account-service,api-gateway,fraud-service,transaction-service,transfer-service`
(лише якщо стек піднято з `TRACING_SAMPLING_PROBABILITY=1.0`, крок 1.2; з типовими 10 % trace є лише в кожного десятого запиту);
рядки з цим traceId у логах api-gateway (журнал доступу) і transfer-service (`accepted`). Успішні кроки саги в account-,
fraud- і transaction-service логуються на рівні DEBUG (аудит - у `transfer_history` і подіях історії), тож на INFO у них
рядків цього переказу немає; на INFO пишуться відмови кроків, компенсації, ручна перевірка, ACTION_REQUIRED. Посилання в останньому рядку відкриває trace у Jaeger UI: дерево span-ів
`http post` (gateway) → `http post /api/v1/transfers` → `outbox publish CheckFraud` → `fraud.commands send` → `fraud.commands receive`
(fraud-service) → … → `transaction.events receive` (transaction-service).
Як це працює: при записі в outbox зберігається W3C `traceparent` поточного span-а, publisher відновлює з нього trace,
KafkaTemplate передає його в заголовку повідомлення, а listener одержувача продовжує той самий trace.

**9.3. Метрики:**

```powershell
Prom 'sum by (to) (bank_transfer_transitions_total)'
Prom 'sum by (status) (bank_transfer_saga_duration_seconds_count)'
Prom 'sum by (decision) (bank_fraud_decisions_total)'
Prom 'sum by (rule) (bank_fraud_rule_hits_total)'
Prom 'bank_outbox_pending'
Prom 'sum by (application, result) (bank_cache_requests_total)'
Prom 'sum by (application, name) (resilience4j_circuitbreaker_state{state="closed"})'
Prom 'sum by (route) (bank_gateway_rate_limited_total)'
```
Очікувано (значення залежать від пройдених кроків; лічильники — від старту сервісу): переходи саги в `COMPLETED`, `REJECTED`,
`MANUAL_REVIEW`, …; тривалість саги для кінцевих станів; рішення `APPROVE`/`REVIEW`/`REJECT` і правила (`LARGE_AMOUNT`,
`VERY_LARGE_AMOUNT`, `HIGH_FREQUENCY`, …); `bank_outbox_pending` = `0` для account-, transfer- і fraud-service; кеш з
`hit`/`miss` (і `error`/`skipped` після кроку 7.3); breaker-и `redis-cache` сервісів і breaker-и gateway — `1` у стані `closed`;
`transfer-create -> 2…4` (429 з кроку 8.2).

**9.4. Grafana** — відкрити http://localhost:3001 (анонімний перегляд; редагування — `admin` / `admin`) → дашборд **Bank overview**
(стартова сторінка): перекази за станом, переходи саги, тривалість саги p50/p95, рішення і правила антифроду, outbox, circuit breaker-и,
частка влучань у кеш, 429, запити й латентність, JVM. Перевірка з консолі:

```powershell
(Invoke-RestMethod "$GRAFANA/api/search?query=Bank").title
(Invoke-RestMethod "$GRAFANA/api/dashboards/uid/bank-overview").dashboard.panels.Count
```
Очікувано: `Bank`, `Bank overview` (тека і дашборд) і `18` (панелі разом із 3 рядками-заголовками).

**9.5. Actuator лише всередині мережі:**

```powershell
(Api GET "/actuator/prometheus" $TAD).Status
docker compose exec -T transfer-service curl -s http://localhost:9090/actuator/health/readiness
(docker compose exec -T transfer-service curl -s http://localhost:9090/actuator/prometheus) -match "^bank_outbox_pending"
```
Очікувано: `404` через gateway; `{"status":"UP"}` зсередини контейнера; рядок `bank_outbox_pending{application="transfer-service"} 0.0`.

---

## s10. Три версії саги

Переказ можна створити трьома версіями саги — тіло, заголовки, ідемпотентність і права однакові, читання й історія спільні
(`/api/v1/transfers/{id}`, поле `sagaVersion`):

| Ендпоінт | Версія | Як рухається сага |
|---|---|---|
| `POST /api/v1/transfers` | v1, оркестрація | transfer-service послідовно надсилає команди: антифрод → резерв → зарахування → списання; повтори й компенсації за таймаутом |
| `POST /api/v2/transfers` | v2, хореографія | центрального координатора немає: учасники реагують на події один одного в топіку `transfer.choreography`; статус переказу — проєкція цих подій, є лише watchdog |
| `POST /api/v3/transfers` | v3, RASS | для кожного переказу обирається режим: `SPECULATIVE` (антифрод ∥ резерв, далі атомарний розрахунок `SettleTransfer`) або `CONSERVATIVE` (послідовно) — за онлайн-оцінкою ризику відмови p̂ і виміряними витратами |

Порівняльні вимірювання (навантаження, відмови, дрейф ризику, збої) — `SAGA-COMPARISON-REPORT.md`.

**10.1. Один переказ трьома версіями** (client2, Bob → Alice по 10.00):

```powershell
function New-TransferV($V, $Token, $From, $To, $Amount) {
    Api POST "/api/$V/transfers" $Token @{ sourceAccountId = $From; destinationAccountId = $To;
        amount = @{ value = $Amount; currency = "UAH" } } @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
}
function Show-Saga($Id, $Token) {
    Wait-Transfer $Id $Token | Out-Null
    $t = (Api GET "/api/v1/transfers/$Id" $Token).Body
    $h = ((Api GET "/api/v1/transfers/$Id/history" $Token).Body | ForEach-Object { $_.to }) -join " -> "
    $ms = [int]([datetime]$t.completedAt - [datetime]$t.createdAt).TotalMilliseconds
    "{0} {1,-9} mode={2,-12} {3,5} мс  {4}" -f $t.sagaVersion, $t.status, $t.sagaMode, $ms, $h
}
$TRV = @{}
foreach ($v in "v1", "v2", "v3") { $r = New-TransferV $v $T2 $ACC2 $ACC1 10.00; "$v -> $($r.Status)"; $TRV[$v] = $r.Body.id }
foreach ($v in "v1", "v2", "v3") { Show-Saga $TRV[$v] $T2 }
Sql "transfer-db" "SELECT saga_version, saga_mode, risk_bucket, risk_estimate, decision_reason FROM transfers WHERE id = '$($TRV.v3)'"
```
Очікувано: тричі `202`; усі `COMPLETED` з однаковим результатом для балансів, але різним шляхом:
v1 `FRAUD_CHECK -> RESERVING -> CREDITING -> COMPLETING -> COMPLETED` (як у 4.1); v2 — ті самі стани, але це проєкція подій учасників;
v3 `SCREENING -> SETTLING -> COMPLETED`, `mode=SPECULATIVE`: антифрод і резерв ідуть паралельно, зарахування і списання — одна
локальна транзакція account-service. У БД для v3: кошик ризику `lt1k|known` (сума до 1 000, відомий отримувач),
`risk_estimate` ≈ `0.1` (апріорна оцінка Beta(1, 9)) і причина рішення `RULE pC=…<…`: очікувана вартість марної спекуляції
p̂·C_comp менша за зважений виграш у затримці λ·ΔL. Приклад:
```text
v1 -> 202
v2 -> 202
v3 -> 202
v1 COMPLETED mode=               122 мс  FRAUD_CHECK -> RESERVING -> CREDITING -> COMPLETING -> COMPLETED
v2 COMPLETED mode=                97 мс  FRAUD_CHECK -> RESERVING -> CREDITING -> COMPLETING -> COMPLETED
v3 COMPLETED mode=speculative     64 мс  SCREENING -> SETTLING -> COMPLETED
PARALLEL|SPECULATIVE|lt1k|known|0.10000|RULE pC=152<160
```

**10.2. v3 вчиться на відмовах.** Bob у чорному списку антифроду; client1 двічі переказує йому v3:

```powershell
(Api POST "/api/v1/fraud/blocklist" $TAD @{ accountId = $ACC2; reason = "saga v3 demo" }).Status
$a = (New-TransferV "v3" $T1 $ACC1 $ACC2 10.00).Body.id; Show-Saga $a $T1
$b = (New-TransferV "v3" $T1 $ACC1 $ACC2 10.00).Body.id; Show-Saga $b $T1
(Api DELETE "/api/v1/fraud/blocklist/$ACC2" $TAD).Status
Sql "transfer-db" "SELECT saga_mode, risk_estimate, decision_reason, reason FROM transfers WHERE id IN ('$a', '$b') ORDER BY created_at"
Sql "transfer-db" "SELECT bucket, round(alpha::numeric, 3), round(beta::numeric, 3), observations FROM saga_risk_stats ORDER BY 1"
Balance $T1 $ACC1 | Format-Table -AutoSize
```
Очікувано: `201`; перший переказ — `REJECTED`, `mode=SPECULATIVE`, `SCREENING -> COMPENSATING -> REJECTED`: резерв уже зроблено,
поки антифрод відмовив, тож його знято (марна спекуляція, компенсація); оцінка кошика зростає (α + 1), p̂ перевищує поріг
p* = λ·ΔL / C_comp ≈ 0.1, і другий такий самий переказ іде `mode=CONSERVATIVE`, `FRAUD_CHECK -> REJECTED` — без резерву й без
компенсації; `204`. У `saga_risk_stats` для `lt1k|known` 3 спостереження. Баланс Alice не змінився, `reserved = 0.0000`.
(З імовірністю ε = 5 % режим обирається випадково — дослідження; тоді `decision_reason = EXPLORATION`, і другий переказ
може піти спекулятивно.) У прикладі видно поріг: p̂·C_comp = 131 < λ·ΔL = 145 для першого, 218 ≥ 131 для другого. Приклад:
```text
201
v3 REJECTED  mode=speculative     63 мс  SCREENING -> COMPENSATING -> REJECTED
v3 REJECTED  mode=conservative    29 мс  FRAUD_CHECK -> REJECTED
204
SPECULATIVE|0.09091|RULE pC=131<145|FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100
CONSERVATIVE|0.16681|RULE pC=218>=131|FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100
lt1k|known|2.990|9.980|3

name        balance reserved availableBalance status
----        ------- -------- ---------------- ------
Alice main 731.0000   0.0000         731.0000 ACTIVE
```

**10.3. Метрики за версіями** (Prometheus з s9; мітки `saga_version`, `saga_mode`):

```powershell
Start-Sleep 15
Prom 'sum by (saga_version, saga_mode, status) (bank_transfer_saga_duration_seconds_count)'
Prom 'sum by (saga_version, saga_mode) (bank_transfer_saga_duration_seconds_sum) / sum by (saga_version, saga_mode) (bank_transfer_saga_duration_seconds_count)'
Prom 'sum by (saga_version, saga_mode) (bank_transfer_compensations_total)'
Prom 'sum by (saga_version) (bank_transfer_wasted_reservations_total)'
Prom 'sum by (saga_version, type) (bank_saga_messages_total)'
Prom 'sum by (saga_mode, reason) (bank_rass_decisions_total)'
Prom 'bank_rass_risk_estimate'
Prom 'bank_rass_latency_gain_milliseconds'; Prom 'bank_rass_compensation_cost_milliseconds'
```
Очікувано: кінцеві стани з розбивкою за версією й режимом (v1/v2 — `saga_mode=none`); середня тривалість саги, с;
компенсації v3 `speculative` — `1` (10.2) і `bank_transfer_wasted_reservations_total{saga_version="v3"}` — `1`; повідомлення,
які надіслав transfer-service: v1 — команди `CheckFraud`, `ReserveFunds`, `CreditBeneficiary`, `ConfirmDebit`; v2 — лише
`TransferRequested` (далі учасники самі); v3 — `CheckFraud`, `ReserveFunds`, `SettleTransfer`, `ReleaseFunds`; рішення RASS
`rule`; p̂ за кошиками (`lt1k|known` вище за решту, що лишились на апріорних 0.1); ΔL і C_comp — ковзні середні виміряних затримок, мс. Приклад (контрольний прогін, де перед s10 виконано 4.1 і 8.6 — звідси v1 `ACTION_REQUIRED`, `ReleaseFunds` і більша
середня тривалість v1):
```text
saga_mode=none,saga_version=v1,status=COMPLETED -> 4
saga_mode=none,saga_version=v1,status=ACTION_REQUIRED -> 1
saga_mode=none,saga_version=v2,status=COMPLETED -> 1
saga_mode=speculative,saga_version=v3,status=COMPLETED -> 1
saga_mode=speculative,saga_version=v3,status=REJECTED -> 1
saga_mode=conservative,saga_version=v3,status=REJECTED -> 1
saga_mode=none,saga_version=v1 -> 4.902836349399999
saga_mode=none,saga_version=v2 -> 0.097257357
saga_mode=speculative,saga_version=v3 -> 0.06388181200000001
saga_mode=conservative,saga_version=v3 -> 0.028587517
saga_mode=none,saga_version=v1 -> 1
saga_mode=speculative,saga_version=v3 -> 1
saga_version=v3 -> 1
saga_version=v1,type=CheckFraud -> 5
saga_version=v1,type=ConfirmDebit -> 5
saga_version=v1,type=CreditBeneficiary -> 8
saga_version=v1,type=ReserveFunds -> 5
saga_version=v1,type=ReleaseFunds -> 1
saga_version=v2,type=TransferRequested -> 1
saga_version=v3,type=CheckFraud -> 3
saga_version=v3,type=ReleaseFunds -> 1
saga_version=v3,type=ReserveFunds -> 2
saga_version=v3,type=SettleTransfer -> 1
reason=rule,saga_mode=speculative -> 2
reason=rule,saga_mode=conservative -> 1
application=transfer-service,bucket=10k-50k|known -> 0.1
application=transfer-service,bucket=10k-50k|new -> 0.1
application=transfer-service,bucket=1k-10k|known -> 0.1
application=transfer-service,bucket=1k-10k|new -> 0.1
application=transfer-service,bucket=ge50k|known -> 0.1
application=transfer-service,bucket=ge50k|new -> 0.1
application=transfer-service,bucket=lt1k|known -> 0.2305302195048612
application=transfer-service,bucket=lt1k|new -> 0.1
application=transfer-service -> 592.156
application=transfer-service -> 1244.856
```

**10.4. Без координатора: зупинка антифроду в v2.** У v1 оркестратор повторює команду й за таймаутом віддає переказ на ручну
перевірку (4.9). У v2 повторювати нікому — є лише watchdog (`SAGA_CHOREOGRAPHY_STALL_TIMEOUT`, типово 60 с):

```powershell
docker compose stop fraud-service
$sw = [Diagnostics.Stopwatch]::StartNew()
$c = (New-TransferV "v2" $T2 $ACC2 $ACC1 5.00).Body.id
for ($i = 0; $i -lt 120; $i++) { $t = (Api GET "/api/v1/transfers/$c" $T2).Body; if ($t.status -ne "FRAUD_CHECK") { break }; Start-Sleep 1 }
"$($t.status) $($t.reason) за $([int]$sw.Elapsed.TotalSeconds) с"
docker compose start fraud-service
for ($i = 0; $i -lt 90; $i++) { if ((Api GET "/api/v1/transfers/$c" $T2).Body.status -eq "COMPLETED") { break }; Start-Sleep 1 }
Show-Saga $c $T2
docker compose logs --no-color transfer-service | Select-String "$c.*no events" | ForEach-Object { ($_.Line -split " : ")[-1] }
```
Очікувано: `ACTION_REQUIRED STALLED_IN_FRAUD_CHECK за ~60–70 с` — лише позначка для оператора, жодної дії; подія
`TransferRequested` тим часом чекає в Kafka. Після старту fraud-service обробляє її, учасники продовжують ланцюжок, і проєкція
доводить переказ від стану, де він застряг: `COMPLETED` (тривалість у `Show-Saga` — до першого кінцевого стану, тобто до
`ACTION_REQUIRED`, ~60 000 мс), в історії `… FRAUD_CHECK -> ACTION_REQUIRED -> RESERVING -> CREDITING ->
COMPLETING -> COMPLETED`; у лозі — попередження watchdog. Приклад:
```text
ACTION_REQUIRED STALLED_IN_FRAUD_CHECK за 62 с
v2 COMPLETED mode=             60982 мс  FRAUD_CHECK -> ACTION_REQUIRED -> RESERVING -> CREDITING -> COMPLETING -> COMPLETED
Transfer 1ecfad37-dda8-4480-b124-a8e51ff7a5d0 [v2] has had no events in FRAUD_CHECK for PT1M
```

---

## s11. Звірка й завершення

**11.1. Гроші не з'являються і не зникають:**

```powershell
Start-Sleep 5
$ids = "'$ACC1', '$ACC2', '$ACC3'"    # баланси + ще не згорнуті зарахування (DEFERRED; за 5 с їх уже немає)
Sql "account-db" "SELECT (SELECT sum(balance) FROM accounts WHERE id IN ($ids)) + (SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE applied_at IS NULL AND account_id IN ($ids))"
Sql "account-db" "SELECT direction, count(*), sum(amount) FROM ledger_entries GROUP BY direction ORDER BY 1"
Sql "account-db" "SELECT count(*), sum(amount) FROM deposits"
Sql "account-db" "SELECT status, count(*) FROM fund_reservations GROUP BY status ORDER BY 1"
Sql "account-db" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL"
Sql "transfer-db" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL"
Sql "transfer-db" "SELECT status, coalesce(reason, '-'), count(*) FROM transfers GROUP BY 1, 2 ORDER BY 1, 2"
Sql "fraud-db" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL"
Sql "fraud-db" "SELECT decision, count(*) FROM fraud_checks GROUP BY 1 ORDER BY 1"
```
Очікувано: сума балансів `201050.0000` = сума поповнень (`3|201050.0000`): гроші в системі з'являються лише через поповнення;
сума `CREDIT` мінус сума `DEBIT` у ledger теж `201050` (кожен переказ — пара CREDIT/DEBIT, поповнення — лише CREDIT;
приклад: `CREDIT|17|276441.0000`, `DEBIT|14|75391.0000`);
резерви лише `CONFIRMED` і `RELEASED` (жодного `RESERVED`; `RELEASED` — і марний спекулятивний резерв v3 з 10.2); неопублікованих outbox-повідомлень `0` у трьох БД;
статуси переказів — `COMPLETED`, `REJECTED` (INSUFFICIENT_FUNDS, NOT_ACCOUNT_OWNER, `FRAUD_REJECT:…`, коментар оператора з 4.9),
`FAILED` (BENEFICIARY_NOT_ACTIVE), можливо `MANUAL_REVIEW` (`FRAUD_REVIEW:HIGH_FREQUENCY…` з 8.2); рішення антифроду —
переважно `APPROVE`, `REJECT` 4 (4.5, 4.7 і два перекази v3 з 10.2), `REVIEW` 1 (4.4) плюс перекази з 8.2/8.5, якщо спрацювала частота. Приклад:
```text
COMPLETED|-|13
FAILED|BENEFICIARY_NOT_ACTIVE|1
MANUAL_REVIEW|FRAUD_REVIEW:HIGH_FREQUENCY;score=50|4
REJECTED|FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100|3
REJECTED|FRAUD_REJECT:VERY_LARGE_AMOUNT,HIGH_VOLUME;score=150|1
REJECTED|INSUFFICIENT_FUNDS|1
REJECTED|NOT_ACCOUNT_OWNER|1
REJECTED|fraud check was unavailable|1
0
APPROVE|16
REJECT|4
REVIEW|5
```

**11.2. Логи без помилок:**

```powershell
foreach ($s in "api-gateway", "account-service", "transfer-service", "transaction-service", "fraud-service") {
    "{0,-20} ERROR: {1}" -f $s, @(docker compose logs --no-color $s | Select-String " ERROR " -CaseSensitive).Count
}
docker compose logs --no-color transfer-service | Select-String " ERROR " -CaseSensitive | ForEach-Object { ($_.Line -split " : ")[-1] }
```
Очікувано: `0` для всіх, крім transfer-service — там `2`: `Transfer … stuck in FRAUD_CHECK after 2 attempts` з кроку 4.9 і
`Transfer … stuck in CREDITING after 2 attempts` з кроку 8.6 (так оркестратор позначає ескалацію на ручну перевірку чи звірку,
це очікувано). `-CaseSensitive` обов'язковий: без нього рахуються INFO-рядки Kafka зі словом «error».
Попередження (`WARN`) про недоступний Redis/сервіс після кроків 7.3 і 8.3 і попередження watchdog v2 з 10.4 — нормальні;
розділ s10 рядків `ERROR` не додає.

**11.3. Автотести** (за бажання; потребують Docker, ~5 хв):

```ps1
foreach ($m in "api-gateway", "account-service", "transfer-service", "transaction-service", "fraud-service") {
    Push-Location $m; & $MVN test; Pop-Location
}
```
Очікувано: `BUILD SUCCESS` у всіх: 19 + 72 + 108 + 47 + 42 = 288 тестів (разом із контрактними тестами Kafka-повідомлень
`KafkaContractTest`, що перевіряють JSON Schema з теки `contracts/kafka`).

Системні тести відмовостійкості (за бажання, ~20 хв: ті самі 6 сценаріїв для кожної з трьох версій саги; потребують зібраних jar account-, transfer- і fraud-service з кроку 1.1):

```ps1
Push-Location system-tests; & $MVN test; Pop-Location
```
Очікувано: `Tests run: 18, Failures: 0` і в журналі рядки на кшталт `[v1 kafka outage] … settled before recovery: 0/12` (обрив справжній)
і `[v1 kafka outage 10s] 12 transfers: {COMPLETED=12}; settled in 4.2 s; invariant violations: []`
(затримки й обриви Kafka, обрив БД рахунків, Redis, падіння account-service між зарахуванням і списанням — `RESILIENCE-REPORT.md`; підсумки за версіями — у
`system-tests/target/resilience-results.csv` і `SAGA-COMPARISON-REPORT.md`, розд. 5.5).
Навантажувальний тест (k6) — `load/README.md`.

**11.4. Зупинка й прибирання:**

```powershell
docker compose --profile apps --profile observability down -v --rmi local
```
Зупиняє все, видаляє томи (дані БД) і зібрані образи застосунків. Образи з попередніх автоматичних перевірок (якщо лишились):

```ps1
docker images --format "{{.Repository}}" | Select-String "^bank-(gw|fraud|obs)-e2e-" | ForEach-Object { docker image rm $_.ToString() }
```

Повернути старі стеки сервісів (за потреби): `docker compose -p account-service start` (і так само для двох інших).
