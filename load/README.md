# Навантажувальний тест переказів (k6)

Сценарій `k6/transfers.js` проганяє через API Gateway два потоки:
- створення переказів (`POST /api/v1/transfers`) із заданою частотою `RATE`; client1 і client2 переказують одне одному по 1 UAH;
- читання рахунку (`GET /api/v1/accounts/{id}`) з частотою `READ_RATE`.

У `setup` сценарій бере токени з Keycloak, відкриває по рахунку на клієнта й поповнює їх через API поповнення.
Результат записується в `results/<NAME>.json`: відправлено, прийнято (202), частка 429, RPS, p95.

## Запуск

Стек (окремий compose-проєкт, щоб не чіпати робочий):

```powershell
docker compose -p bank-load --profile apps up -d --build --wait
```

Прогін із робочими лімітами gateway (2 перекази/с на користувача, запас 5):

```powershell
docker run --rm --network bank-load_default -v "${PWD}/load/k6:/scripts" -v "${PWD}/load/results:/out" grafana/k6:0.54.0 run -e RATE=10 -e NAME=default-limits /scripts/transfers.js
```

Прогін на пропускну здатність саги: ліміти gateway і правило частоти антифроду знято змінними середовища.

```powershell
$env:RATE_LIMIT_TRANSFER_RPS = "1000"; $env:RATE_LIMIT_TRANSFER_BURST = "2000"; $env:FRAUD_VELOCITY_MAX_COUNT = "100000"
docker compose -p bank-load --profile apps up -d --wait
docker run --rm --network bank-load_default -v "${PWD}/load/k6:/scripts" -v "${PWD}/load/results:/out" grafana/k6:0.54.0 run -e RATE=30 -e NAME=raised-limits /scripts/transfers.js
```

Прибирання:

```powershell
docker compose -p bank-load --profile apps down -v --rmi local
```

Результати контрольного прогону та їх аналіз — у `RESILIENCE-REPORT.md`, розділ «Навантаження».
