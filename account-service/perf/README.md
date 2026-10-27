# Продуктивність: EXPLAIN, індекси, бенчмарк

## 0. Підготовка
```bash
# з account-service/: кореневий стек + накладка для замірів; далі всі `docker compose` у цій сесії працюють із ним
$env:COMPOSE_FILE = "..\docker-compose.yml;docker-compose.perf.yml"
docker compose up -d account-db redis kafka
mvn spring-boot:run                       # Flyway створить схему
docker compose exec account-db  psql -U postgres -d account_db -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;"   
Get-Content .\perf\01_seed.sql -Raw |                                                                                                                             
     docker compose exec -T account-db psql -v ON_ERROR_STOP=1 -U postgres -d account_db
```

## 1. Плани виконання
```bash
Get-Content .\perf\02_explain.sql -Raw |                                                                                                        
     docker compose exec -T account-db psql -U postgres -d account_db `
     > .\perf\explain_output.txt
```
Для кожного запиту занесіть: вузол плану, rows (estimated / actual), Buffers, Execution Time.

## 2. Навантаження
```bash
docker compose exec account-db psql -U postgres -d account_db -c "SELECT pg_stat_statements_reset();" 
docker run --rm -i `
   -v "${PWD}:/work" `
   -w /work `
   grafana/k6 run `
   -e BASE_URL=http://host.docker.internal:8080 `
   --summary-export=perf/result-readCache.json `
   perf/k6-accounts.js
Get-Content .\perf\03_diagnostics.sql -Raw |
     docker compose exec -T account-db psql -U postgres -d account_db `
     > .\perf\diagnostics_output.txt      # одразу після тесту
```
Повторіть для readById, deepPage, create, до і після додавання індексів.
    
## 3. Шаблон результатів
| Сценарій | Конфігурація | p50, мс | p95, мс | p99, мс | Макс. RPS при p95 ≤ поріг | Помилки, % |
|---|---|---|---|---|---|---|
| readById | базова | | | | | |
| listFilter | тільки індекси V1 | | | | | |
| listFilter | + (owner_id, status, created_at DESC) | | | | | |
| deepPage | OFFSET 400 000 | | | | | |
| create | з усіма індексами | | | | | |

В умовах експерименту вкажіть: CPU/RAM, версії PostgreSQL і JDK, shared_buffers,
розмір пулу Hikari, чи працює k6 на тій самій машині.
