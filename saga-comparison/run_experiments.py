"""Драйвер експериментів порівняння версій саги (v1 оркестрація, v2 хореографія, v3 RASS + абляція).

Для кожної політики і повторення - чистий стек compose (проєкт bank-exp, зсунуті порти), однакові рахунки і розігрів,
далі в одній сесії: дрейф ризику (2 % -> 30 % -> 2 %), розгортка навантаження, сценарій із часткою відмов.
Джерело істини - бази сервісів (час створення/завершення переказу, історія, outbox), плюс k6 (прийняття) і docker stats.

Запуск (з кореня репозиторію; jar-и сервісів мають бути зібрані):  python saga-comparison/run_experiments.py [reps]
Змінні: RESULTS_DIR, SWEEP_RATES=5,10,..., POLICIES=v1,..., LOAD_S, DRIFT_PHASE_S (за замовчуванням - як в основній серії),
SOURCES (кількість рахунків-відправників, типово 10), DIAG_RATE і DIAG_POLICIES (діагностика очікувань у фазі навантаження
з цим рівнем: pg_stat_activity, pg_locks, pg_stat_statements, знімки потоків сервісів DIAG_SERVICES, типово account-service).
Результати: saga-comparison/results/*.csv, results/k6/*.json, results/raw/*.csv. Перерваний прогін продовжується
з наступної незавершеної сесії (results/done/).
"""
import bisect
import csv
import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HERE = os.path.join(ROOT, "saga-comparison")
# PILOT=1: короткий прогін для перевірки конвеєра (інша тека, коротші фази, перші дві політики)
PILOT = os.environ.get("PILOT") == "1"
# RESULTS_DIR - інша тека результатів (напр. серія після оптимізації outbox), щоб не змішувати з наявною
RES = os.path.join(HERE, os.environ.get("RESULTS_DIR", "results-pilot" if PILOT else "results"))
DRIFT_PHASE_S = int(os.environ.get("DRIFT_PHASE_S", 20 if PILOT else 60))      # дрейф: три фази по DRIFT_PHASE_S
LOAD_S = int(os.environ.get("LOAD_S", 15 if PILOT else 60))
WORK = os.path.join(HERE, "work")
PROJECT = "bank-exp"
GW = "http://localhost:8088"
KC = "http://localhost:18180/realms/bank/protocol/openid-connect/token"
KC_MASTER = "http://localhost:18180/realms/master/protocol/openid-connect/token"
KC_ADMIN = "http://localhost:18180/admin/realms/bank"
U1, U2 = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"

POLICIES = [  # назва, ендпоінт, змінні transfer-service
    ("v1", "v1", {}),
    ("v2", "v2", {}),
    # v3-adaptive - ε-greedy, як в основній серії (results, results-opt); -thompson / -epsilon - серія з Thompson sampling
    ("v3-adaptive", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "EPSILON"}),
    ("v3-adaptive-thompson", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "THOMPSON"}),
    ("v3-adaptive-epsilon", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "EPSILON"}),
    ("v3-speculative", "v3", {"SAGA_V3_MODE": "ALWAYS_SPECULATIVE"}),
    ("v3-conservative", "v3", {"SAGA_V3_MODE": "ALWAYS_CONSERVATIVE"}),
]
SWEEP_RATES = [int(r) for r in os.environ["SWEEP_RATES"].split(",")] if os.environ.get("SWEEP_RATES")     else ([5, 30] if PILOT else [5, 10, 20, 30, 50])
# POLICIES=v1,v3-adaptive - лише ці політики (за замовчуванням - п'ять основної серії)
ONLY = set(os.environ["POLICIES"].split(",")) if os.environ.get("POLICIES") else \
    {"v1", "v2", "v3-adaptive", "v3-speculative", "v3-conservative"}
# EXPERIMENTS=drift,load,failmix,mixed - які експерименти сесії виконувати (mixed - кошики з різним ризиком)
EXPERIMENTS = os.environ.get("EXPERIMENTS", "drift,load,failmix").split(",")
# mixed: частка «великих» переказів новим отримувачам (кошик 10k-50k|new), їх сума і частка відмов серед цих отримувачів
MIXED_S = int(os.environ.get("MIXED_S", 90))
MIXED_RATE = 20
MIXED_NEW_SHARE = 0.3
MIXED_NEW_AMOUNT = 15000
MIXED_NEW_REJECT = 0.4
DESTINATIONS = int(os.environ.get("DESTINATIONS", 50))
# рахунки-відправники: кожен крок резерву/списання блокує рядок свого рахунку, тож їх кількість - межа паралельності
SOURCES = int(os.environ.get("SOURCES", 10))
# Реалістичний профіль (усі типові значення = попередній профіль: один ініціатор client1, отримувачі рівномірно, 1.00 UAH):
#   CLIENTS > 1 - стільки окремих клієнтів-ініціаторів (дев-користувачі Keycloak), у кожного SOURCES_PER_CLIENT рахунків;
#   DEST_DIST=zipf (+ ZIPF_S) - популярність отримувачів за Zipf, а не рівномірно;
#   AMOUNTS - частки кошиків суми RASS, напр. lt1k:0.7,1k-10k:0.2,10k-50k:0.1 (ge50k не буває: від 50 000 UAH антифрод
#             завжди дає ручну перевірку оператором, і такі перекази не завершились би без оператора);
#   KNOWN_SHARE - частка переказів «відомому» отримувачу (одному з KNOWN_PER_CLIENT, яким клієнт уже переказував у розігріві).
CLIENTS = int(os.environ.get("CLIENTS", 1))
SOURCES_PER_CLIENT = int(os.environ.get("SOURCES_PER_CLIENT", 1))
DEST_DIST = os.environ.get("DEST_DIST", "uniform")
ZIPF_S = float(os.environ.get("ZIPF_S", 1.0))
AMOUNTS = os.environ.get("AMOUNTS", "")
KNOWN_SHARE = float(os.environ.get("KNOWN_SHARE", 0))
KNOWN_PER_CLIENT = int(os.environ.get("KNOWN_PER_CLIENT", 2))
# сума переказу кожного кошика (нижче порогів антифроду: «новий отримувач» від 10 000 дає 30 балів, ручна перевірка - від 50)
BUCKET_AMOUNT = {"lt1k": 1.00, "1k-10k": 5000.00, "10k-50k": 15000.00}
REALISTIC = CLIENTS > 1
# рівні навантаження з діагностикою (через кому: DIAG_RATE=300,500)
DIAG_RATES = {int(r) for r in os.environ.get("DIAG_RATE", "0").split(",") if r}
DIAG_POLICIES = set(os.environ.get("DIAG_POLICIES", "").split(",")) - {""}
DIAG_SERVICES = os.environ.get("DIAG_SERVICES", "account-service").split(",")
BASE_ENV = {
    "ACCOUNT_DB_PORT": "15433", "TRANSFER_DB_PORT": "15434", "FRAUD_DB_PORT": "15435", "MONGO_PORT": "27018",
    "REDIS_PORT": "16379", "KAFKA_PORT": "19092", "KEYCLOAK_PORT": "18180", "JAEGER_UI_PORT": "26686",
    # вимірюємо сагу, а не ліміти: rate limiting gateway і правило частоти антифроду зняті
    "RATE_LIMIT_TRANSFER_RPS": "100000", "RATE_LIMIT_TRANSFER_BURST": "100000",
    "RATE_LIMIT_API_RPS": "100000", "RATE_LIMIT_API_BURST": "100000",
    "FRAUD_VELOCITY_MAX_COUNT": "1000000000", "FRAUD_VELOCITY_MAX_AMOUNT_UAH": "1000000000000",
}
WAITING = "('FRAUD_CHECK','RESERVING','CREDITING','COMPLETING','COMPENSATING','SCREENING','SETTLING')"


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def env(policy_env):
    e = dict(os.environ)
    e.update(BASE_ENV)
    e.update(policy_env)
    return e


def dc(e, *args, check=False):
    r = subprocess.run(["docker", "compose", "-p", PROJECT, *args], cwd=ROOT, capture_output=True, text=True,
                       encoding="utf-8", env=e)
    if check and r.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)}: {r.stderr[-2000:]}")
    return r


def sql(e, db, query):
    r = dc(e, "exec", "-T", db, "psql", "-U", "postgres", "-d", db.replace("-db", "_db"), "-tA", "-F", "|", "-c", query)
    if r.returncode != 0:
        raise RuntimeError(f"{db}: {r.stderr[-1000:]}")
    return r.stdout.strip()


def copy_csv(e, db, query, path):
    r = dc(e, "exec", "-T", db, "psql", "-U", "postgres", "-d", db.replace("-db", "_db"), "-c",
           f"COPY ({query}) TO STDOUT WITH CSV HEADER")
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(r.stdout)


def http(method, path, token=None, body=None, headers=None, base=GW):
    h = dict(headers or {})
    if token:
        h["Authorization"] = "Bearer " + token
    data = json.dumps(body).encode() if body is not None else None
    if data:
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, method=method, headers=h)
    try:
        r = urllib.request.urlopen(req, timeout=30)
        raw, status = r.read().decode(), r.status
    except urllib.error.HTTPError as ex:
        raw, status = ex.read().decode(), ex.code
    try:
        return status, json.loads(raw) if raw else None
    except ValueError:
        return status, raw


def token(user):
    form = urllib.parse.urlencode({"grant_type": "password", "client_id": "bank-cli", "client_secret": "bank-cli-dev-secret",
                                   "username": user, "password": user}).encode()
    return json.load(urllib.request.urlopen(KC, form))["access_token"]


def kc_admin_token():
    """Токен адміністратора Keycloak (дев-обліковка з docker-compose; master realm, живе ~60 с)."""
    form = urllib.parse.urlencode({"grant_type": "password", "client_id": "admin-cli",
                                   "username": "admin", "password": "admin"}).encode()
    return json.load(urllib.request.urlopen(KC_MASTER, form))["access_token"]


def create_clients(n):
    """n дев-клієнтів реалістичного профілю (loadNNNN, пароль = логін, роль CLIENT): [(id, username)].
    Створюються через admin API на старті сесії - realm-bank.json і його типові користувачі не змінюються."""
    def admin(method, path, body=None):
        return http(method, path, admin_token[0], body, base=KC_ADMIN)

    admin_token = [kc_admin_token()]
    role = admin("GET", "/roles/CLIENT")[1]

    def one(i):
        name = f"load{i:04d}"
        for attempt in range(3):
            status, _ = admin("POST", "/users", {
                "username": name, "enabled": True, "emailVerified": True, "firstName": "Load", "lastName": f"{i:04d}",
                "email": f"{name}@bank.local", "credentials": [{"type": "password", "value": name, "temporary": False}]})
            if status in (201, 409):
                break
            admin_token[0] = kc_admin_token()           # адмін-токен master живе ~60 с
        uid = admin("GET", f"/users?username={name}&exact=true")[1][0]["id"]
        admin("POST", f"/users/{uid}/role-mappings/realm", [{"id": role["id"], "name": "CLIENT"}])
        return uid, name

    result = []
    with ThreadPoolExecutor(16) as pool:
        for start in range(0, n, 200):                     # пачками: між ними - свіжий адмін-токен
            admin_token[0] = kc_admin_token()
            result += list(pool.map(one, range(start, min(n, start + 200))))
    return result


def zipf_cdf(n, s):
    """Кумулятивні ймовірності Zipf(s) для рангів 1..n (k6 обирає отримувача бінарним пошуком)."""
    weights = [1 / (k ** s) for k in range(1, n + 1)]
    total, acc, cdf = sum(weights), 0.0, []
    for w in weights:
        acc += w / total
        cdf.append(round(acc, 9))
    cdf[-1] = 1.0
    return cdf


class StatsSampler(threading.Thread):
    """docker stats кожні ~3 с; кожен зразок позначений поточною фазою."""

    def __init__(self):
        super().__init__(daemon=True)
        self.phase = None
        self.samples = []
        self.stop_flag = False

    def run(self):
        while not self.stop_flag:
            phase = self.phase
            r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"],
                               capture_output=True, text=True, encoding="utf-8")
            if phase:
                for line in r.stdout.splitlines():
                    name, cpu, mem = (line.split("|") + ["", "", ""])[:3]
                    if not name.startswith(PROJECT + "-"):
                        continue
                    try:
                        cpu_v = float(cpu.strip("%"))
                        used = mem.split("/")[0].strip()
                        mb = float(used[:-3]) * (1024 if used.endswith("GiB") else 1) if used.endswith(("MiB", "GiB")) else 0.0
                    except ValueError:
                        continue
                    self.samples.append((phase, name[len(PROJECT) + 1:].rsplit("-", 1)[0], cpu_v, mb))
            time.sleep(1)

    def summary(self, phase):
        rows = {}
        for p, container, cpu, mb in self.samples:
            if p == phase:
                rows.setdefault(container, []).append((cpu, mb))
        return {c: (sum(x[0] for x in v) / len(v), max(x[0] for x in v), sum(x[1] for x in v) / len(v), max(x[1] for x in v))
                for c, v in rows.items()}


def append_csv(name, row):
    path = os.path.join(RES, name)
    new = not os.path.exists(path)
    with open(path, "a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)


def run_k6(version, rate, duration, name, funds_fail=0.0, mode="uniform"):
    cmd = ["docker", "run", "--rm", "--network", f"{PROJECT}_default",
           "-v", f"{os.path.join(HERE, 'k6')}:/scripts", "-v", f"{WORK}:/data", "-v", f"{os.path.join(RES, 'k6')}:/out",
           "grafana/k6:0.54.0", "run", "-q", "-e", f"VERSION={version}", "-e", f"RATE={rate}", "-e", f"DURATION={duration}",
           "-e", f"NAME={name}", "-e", f"FUNDS_FAIL={funds_fail}", "-e", f"MODE={mode}",
           "-e", f"NEW_SHARE={MIXED_NEW_SHARE}", "-e", f"NEW_AMOUNT={MIXED_NEW_AMOUNT}", "/scripts/saga.js"]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")


def k6_result(name):
    with open(os.path.join(RES, "k6", f"{name}.json"), encoding="utf-8") as f:
        return json.load(f)


def db_now(e):
    return sql(e, "transfer-db", "SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")


def drain(e, t0, t1, limit=240):
    for _ in range(limit):
        n = int(sql(e, "transfer-db", f"SELECT count(*) FROM transfers WHERE created_at >= '{t0}' AND created_at < '{t1}' AND status IN {WAITING}"))
        if n == 0:
            return 0
        time.sleep(1)
    return n


def collect(e, policy, rep, experiment, rate, t0, t1, tdrain, k6name, sampler, phase):
    w = f"created_at >= '{t0}' AND created_at < '{t1}'"
    row = sql(e, "transfer-db", f"""
        SELECT count(*),
          count(*) FILTER (WHERE status='COMPLETED'), count(*) FILTER (WHERE status='REJECTED'),
          count(*) FILTER (WHERE status='FAILED'), count(*) FILTER (WHERE status='MANUAL_REVIEW'),
          count(*) FILTER (WHERE status='ACTION_REQUIRED'), count(*) FILTER (WHERE status IN {WAITING}),
          percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)) FILTER (WHERE status='COMPLETED'),
          percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)) FILTER (WHERE status='COMPLETED'),
          percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)) FILTER (WHERE status='COMPLETED'),
          avg(extract(epoch FROM completed_at - created_at)) FILTER (WHERE status='COMPLETED'),
          avg(extract(epoch FROM completed_at - created_at)) FILTER (WHERE completed_at IS NOT NULL),
          extract(epoch FROM max(completed_at) FILTER (WHERE status='COMPLETED') - min(created_at)),
          count(*) FILTER (WHERE saga_mode='SPECULATIVE'), avg(risk_estimate)
        FROM transfers WHERE {w}""").split("|")
    n = int(row[0] or 0)
    num = lambda x: float(x) if x not in ("", None) else None
    comp = int(sql(e, "transfer-db", f"SELECT count(*) FROM transfer_history h JOIN transfers t ON t.id = h.transfer_id WHERE t.{w} AND h.to_status='COMPENSATING'") or 0)
    wasted = int(sql(e, "transfer-db", f"SELECT count(*) FROM transfer_history h JOIN transfers t ON t.id = h.transfer_id WHERE t.{w} AND h.to_status='COMPENSATING' AND t.saga_mode='SPECULATIVE' AND t.fraud_outcome IN ('REJECTED','REVIEW')") or 0)
    saga_topics = ("account.commands", "account.replies", "fraud.commands", "fraud.events", "transfer.choreography")
    msgs = {}
    for db in ("transfer-db", "account-db", "fraud-db"):
        out = sql(e, db, f"SELECT topic, count(*) FROM outbox_events WHERE created_at >= '{t0}' AND created_at < '{tdrain}' GROUP BY topic")
        for line in filter(None, out.splitlines()):
            topic, c = line.split("|")
            msgs[topic] = msgs.get(topic, 0) + int(c)
    saga_msgs = sum(v for k, v in msgs.items() if k in saga_topics)
    writes = 0
    for db, tables in (("transfer-db", [("transfers", "created_at"), ("transfer_history", "occurred_at"), ("outbox_events", "created_at"), ("processed_messages", "processed_at")]),
                       ("account-db", [("ledger_entries", "booked_at"), ("fund_reservations", "created_at"), ("outbox_events", "created_at"), ("processed_messages", "processed_at")]),
                       ("fraud-db", [("fraud_checks", "checked_at"), ("outbox_events", "created_at"), ("processed_messages", "processed_at")])):
        q = " + ".join(f"(SELECT count(*) FROM {t} WHERE {c} >= '{t0}' AND {c} < '{tdrain}')" for t, c in tables)
        writes += int(sql(e, db, f"SELECT {q}"))
    k = k6_result(k6name) if k6name else {}
    res = sampler.summary(phase)
    cpu_total = sum(v[0] for v in res.values())
    mem_total = sum(v[2] for v in res.values())
    out = {
        "policy": policy, "rep": rep, "experiment": experiment, "rate": rate,
        "transfers": n, "completed": int(row[1] or 0), "rejected": int(row[2] or 0), "failed": int(row[3] or 0),
        "manual_review": int(row[4] or 0), "action_required": int(row[5] or 0), "unsettled": int(row[6] or 0),
        "e2e_p50_ms": round(num(row[7]) * 1000, 1) if num(row[7]) is not None else None,
        "e2e_p95_ms": round(num(row[8]) * 1000, 1) if num(row[8]) is not None else None,
        "e2e_p99_ms": round(num(row[9]) * 1000, 1) if num(row[9]) is not None else None,
        "e2e_avg_ms": round(num(row[10]) * 1000, 1) if num(row[10]) is not None else None,
        "e2e_all_terminal_avg_ms": round(num(row[11]) * 1000, 1) if num(row[11]) is not None else None,
        "throughput_completed_per_s": round(int(row[1] or 0) / num(row[12]), 2) if num(row[12]) else None,
        "speculative_share": round(int(row[13] or 0) / n, 4) if n else None,
        "avg_risk_estimate": round(num(row[14]), 5) if num(row[14]) is not None else None,
        "compensations": comp, "compensations_per_1000": round(comp * 1000 / n, 2) if n else None,
        "wasted_reservations": wasted,
        "saga_messages_per_transfer": round(saga_msgs / n, 3) if n else None,
        "all_messages_per_transfer": round(sum(msgs.values()) / n, 3) if n else None,
        "db_rows_per_transfer": round(writes / n, 3) if n else None,
        "accept_p50_ms": k.get("acceptMs", {}).get("p50"), "accept_p95_ms": k.get("acceptMs", {}).get("p95"),
        "accept_p99_ms": k.get("acceptMs", {}).get("p99"), "http_error_share": k.get("failedShare"),
        "k6_sent": k.get("sent"), "k6_dropped": k.get("droppedIterations"),
        "cpu_total_pct": round(cpu_total, 1), "mem_total_mb": round(mem_total, 1),
        "cpu_transfer_pct": round(res.get("transfer-service", (0,))[0], 1),
        "cpu_account_pct": round(res.get("account-service", (0,))[0], 1),
        "cpu_kafka_pct": round(res.get("kafka", (0,))[0], 1),
        "t0": t0, "t1": t1,
    }
    append_csv("runs.csv", out)
    for container, (cpu_avg, cpu_max, mem_avg, mem_max) in sorted(res.items()):
        append_csv("resources.csv", {"policy": policy, "rep": rep, "experiment": experiment, "rate": rate, "container": container,
                                     "cpu_avg_pct": round(cpu_avg, 2), "cpu_max_pct": round(cpu_max, 2),
                                     "mem_avg_mb": round(mem_avg, 1), "mem_max_mb": round(mem_max, 1)})
    msg_row = {"policy": policy, "rep": rep, "experiment": experiment, "rate": rate, "transfers": n}
    msg_row.update({t: msgs.get(t, 0) for t in saga_topics + ("transfer.events", "transaction.events", "account.events")})
    append_csv("messages.csv", msg_row)
    log(f"  {policy} r{rep} {experiment} @{rate}/s: n={n} done={out['completed']} rej={out['rejected']} "
        f"e2e p50/p95={out['e2e_p50_ms']}/{out['e2e_p95_ms']} ms comp={comp} spec={out['speculative_share']} msgs/tr={out['saga_messages_per_transfer']}")
    return out


def drift_timeseries(e, policy, rep, t0, t1):
    out = sql(e, "transfer-db", f"""
        SELECT floor(extract(epoch FROM t.created_at - '{t0}'::timestamptz) / 10) * 10 AS b, count(*),
          avg((t.saga_mode = 'SPECULATIVE')::int), avg(t.risk_estimate),
          percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM t.completed_at - t.created_at)) FILTER (WHERE t.status='COMPLETED'),
          sum((SELECT count(*) FROM transfer_history h WHERE h.transfer_id = t.id AND h.to_status = 'COMPENSATING')),
          avg((t.status = 'REJECTED')::int)
        FROM transfers t WHERE t.created_at >= '{t0}' AND t.created_at < '{t1}' GROUP BY 1 ORDER BY 1""")
    for line in filter(None, out.splitlines()):
        b, n, spec, p, p95, comp, rej = (line.split("|") + [""] * 7)[:7]
        n = int(n)
        append_csv("drift_timeseries.csv", {
            "policy": policy, "rep": rep, "t_s": int(float(b)), "transfers": n,
            "speculative_share": round(float(spec), 4) if spec else None,
            "risk_estimate": round(float(p), 5) if p else None,
            "e2e_p95_ms": round(float(p95) * 1000, 1) if p95 else None,
            "compensations_per_1000": round(int(comp or 0) * 1000 / n, 2) if n else None,
            "reject_share": round(float(rej), 4) if rej else None})


def session(policy, version, policy_env, rep):
    e = env(policy_env)
    log(f"=== {policy} rep {rep}: start (results: {RES})")
    dc(e, "--profile", "apps", "down", "-v")
    dc(e, "--profile", "apps", "up", "-d", "--build", "--wait", "--wait-timeout", "400", check=True)
    c1, c2, op, adm = token("client1"), token("client2"), token("operator"), token("admin")
    if REALISTIC:
        dests, fresh = realistic_setup(e, version, c2, op)
    else:
        dests, fresh = legacy_setup(e, version, c1, c2, op)

    sampler = StatsSampler()
    sampler.start()

    def block(accounts, on):
        for a in accounts:
            if on:
                http("POST", "/api/v1/fraud/blocklist", adm, {"accountId": a, "reason": "experiment"})
            else:
                http("DELETE", f"/api/v1/fraud/blocklist/{a}", adm)

    # ---- дрейф ризику: 2 % -> 30 % -> 2 % відмов антифроду (чорний список отримувачів), 20 переказів/с, 180 с
    if "drift" in EXPERIMENTS:
        drift_phase(e, policy, rep, version, dests, block, sampler)
    if "load" in EXPERIMENTS:
        load_sweep(e, policy, rep, version, sampler)
    if "failmix" in EXPERIMENTS:
        failmix(e, policy, rep, version, dests, block, sampler)
    if "mixed" in EXPERIMENTS:
        mixed(e, policy, rep, version, dests, fresh, block, sampler)
    sampler.stop_flag = True
    finish_session(e, policy, rep)


def legacy_setup(e, version, c1, c2, op):
    """Попередній профіль: усі відправники - рахунки client1, отримувачі - рахунки client2."""
    with ThreadPoolExecutor(16) as pool:   # сотні рахунків: паралельно (порядок списку зберігається)
        sources = list(pool.map(lambda i: http("POST", "/api/v1/accounts", c1, {"ownerId": U1, "currency": "UAH",
                                                                                 "name": f"src{i}"})[1]["id"], range(SOURCES)))
        empty = http("POST", "/api/v1/accounts", c1, {"ownerId": U1, "currency": "UAH", "name": "empty"})[1]["id"]
        dests = [http("POST", "/api/v1/accounts", c2, {"ownerId": U2, "currency": "UAH", "name": f"dst{i}"})[1]["id"] for i in range(DESTINATIONS)]
        # 5 млн на кожному: з будь-якою кількістю відправників кошти не закінчуються (переказ - 1.00)
        codes = list(pool.map(lambda a: http("POST", f"/api/v1/accounts/{a}/deposits", op, {"amount": 5000000, "currency": "UAH"},
                                             {"Idempotency-Key": str(uuid.uuid4())})[0], sources))
    assert all(c == 201 for c in codes), codes
    # mixed: кожен «великий» переказ - новому отримувачу (рахунок ще не отримував успішних переказів), тож кошик лишається new
    fresh = [http("POST", "/api/v1/accounts", c2, {"ownerId": U2, "currency": "UAH", "name": f"new{i}"})[1]["id"]
             for i in range(int(MIXED_RATE * MIXED_S * MIXED_NEW_SHARE * 1.2) if "mixed" in EXPERIMENTS else 0)]
    os.makedirs(WORK, exist_ok=True)
    with open(os.path.join(WORK, "accounts.json"), "w", encoding="utf-8") as f:
        json.dump({"sources": sources, "empty": empty, "destinations": dests, "fresh": fresh}, f)

    # розігрів: по одному переказу кожному отримувачу (отримувачі стають «відомими», JVM прогріті)
    tw0 = db_now(e)
    for i, d in enumerate(dests):
        http("POST", f"/api/{version}/transfers", c1, {"sourceAccountId": sources[i % SOURCES], "destinationAccountId": d,
             "amount": {"value": 1.00, "currency": "UAH"}}, {"Idempotency-Key": str(uuid.uuid4())})
    drain(e, tw0, db_now(e))
    time.sleep(3)
    return dests, fresh


def realistic_setup(e, version, c2, op):
    """Реалістичний профіль: CLIENTS клієнтів (по SOURCES_PER_CLIENT рахунків), DESTINATIONS отримувачів з популярністю
    DEST_DIST; кожен клієнт у розігріві переказує KNOWN_PER_CLIENT отримувачам (вони стають для нього «відомими»).
    k6 отримує токен власника кожного рахунку-відправника (власника перевіряє account-service)."""
    t0 = time.time()
    clients = create_clients(CLIENTS)
    with ThreadPoolExecutor(16) as pool:
        tokens = list(pool.map(lambda c: token(c[1]), clients))
        owners = [(cid, tok) for (cid, _), tok in zip(clients, tokens) for _ in range(SOURCES_PER_CLIENT)]
        sources = list(pool.map(lambda o: http("POST", "/api/v1/accounts", op, {"ownerId": o[0], "currency": "UAH",
                                                                                "name": "src"})[1]["id"], owners))
        empty = http("POST", "/api/v1/accounts", op, {"ownerId": clients[0][0], "currency": "UAH", "name": "empty"})[1]["id"]
        dests = list(pool.map(lambda i: http("POST", "/api/v1/accounts", op, {"ownerId": U2, "currency": "UAH",
                                                                              "name": f"dst{i}"})[1]["id"], range(DESTINATIONS)))
        codes = list(pool.map(lambda a: http("POST", f"/api/v1/accounts/{a}/deposits", op, {"amount": 5000000, "currency": "UAH"},
                                             {"Idempotency-Key": str(uuid.uuid4())})[0], sources))
    assert all(c == 201 for c in codes), codes
    cdf = zipf_cdf(DESTINATIONS, ZIPF_S) if DEST_DIST == "zipf" else None
    rng = random.Random(42)

    def pick():
        if cdf is None:
            return rng.randrange(DESTINATIONS)
        return bisect.bisect_left(cdf, rng.random())

    # «відомі» отримувачі кожного рахунку-відправника - з того самого розподілу популярності (індекси в dests)
    known = [[pick() for _ in range(KNOWN_PER_CLIENT)] for _ in sources]
    mix = []
    for part in filter(None, AMOUNTS.split(",")):
        bucket, share = part.split(":")
        mix.append([BUCKET_AMOUNT[bucket], float(share)])
    os.makedirs(WORK, exist_ok=True)
    with open(os.path.join(WORK, "accounts.json"), "w", encoding="utf-8") as f:
        json.dump({"sources": sources, "tokens": [tok for _, tok in owners], "empty": empty, "emptyToken": tokens[0],
                   "destinations": dests, "destCdf": cdf, "known": known, "knownShare": KNOWN_SHARE,
                   "amounts": mix, "fresh": []}, f)
    log(f"  realistic setup: {CLIENTS} clients, {len(sources)} sources, {DESTINATIONS} destinations ({DEST_DIST}), "
        f"amounts={AMOUNTS or 'lt1k'}, known share={KNOWN_SHARE}; {time.time() - t0:.0f} s")

    # розігрів: кожен клієнт переказує своїм «відомим» отримувачам (вони стають відомими і для RASS, і для антифроду)
    tw0 = db_now(e)
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda job: http("POST", f"/api/{version}/transfers", job[0], {
            "sourceAccountId": job[1], "destinationAccountId": dests[job[2]], "amount": {"value": 1.00, "currency": "UAH"}},
            {"Idempotency-Key": str(uuid.uuid4())}),
            [(tok, s, d) for (_, tok), s, ks in zip(owners, sources, known) for d in ks]))
    drain(e, tw0, db_now(e))
    time.sleep(3)
    return dests, []


def drift_phase(e, policy, rep, version, dests, block, sampler):
    block(dests[:1], True)
    name = f"{policy}_r{rep}_drift"
    sampler.phase = "drift"
    t0 = db_now(e)
    p = run_k6(version, 20, f"{3 * DRIFT_PHASE_S}s", name)
    time.sleep(DRIFT_PHASE_S)
    block(dests[1:15], True)
    time.sleep(DRIFT_PHASE_S)
    block(dests[1:15], False)
    p.communicate()
    t1 = db_now(e)
    drain(e, t0, t1)
    tdrain = db_now(e)
    sampler.phase = None
    collect(e, policy, rep, "drift", 20, t0, t1, tdrain, name, sampler, "drift")
    drift_timeseries(e, policy, rep, t0, t1)
    block(dests[:1], False)
    time.sleep(5)


class DiagSampler(threading.Thread):
    """Чого чекають з'єднання БД під навантаженням: pg_stat_activity (стан, тип і подія очікування) і pg_locks (очікувані
    замки) в account-db і transfer-db, раз на ~2 с; знімки потоків сервісів DIAG_SERVICES (kill -3 -> stdout контейнера)."""

    DBS = ("account-db", "transfer-db")

    def __init__(self, e, policy, rate):
        super().__init__(daemon=True)
        self.e, self.policy, self.rate = e, policy, rate
        self.stop_flag = False

    def run(self):
        sample, started = 0, time.time()
        dumps = {4, 8, 12, 16}                                  # секунди від початку фази
        while not self.stop_flag:
            sample += 1
            for db in self.DBS:
                try:
                    acts = sql(self.e, db, """SELECT coalesce(state, '-'), coalesce(wait_event_type, 'CPU'), coalesce(wait_event, '-'),
                        count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()
                        AND backend_type = 'client backend' GROUP BY 1, 2, 3""")
                    locks = sql(self.e, db, "SELECT locktype, mode, count(*) FROM pg_locks WHERE NOT granted GROUP BY 1, 2")
                except RuntimeError:
                    continue
                for line in filter(None, acts.splitlines()):
                    st, wt, we, n = line.split("|")
                    append_csv("diag_activity.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample,
                                                     "state": st, "wait_event_type": wt, "wait_event": we, "count": int(n)})
                append_csv("diag_samples.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample})
                for line in filter(None, locks.splitlines()):
                    lt, mode, n = line.split("|")
                    append_csv("diag_locks.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample,
                                                  "locktype": lt, "mode": mode, "waiting": int(n)})
                # хто тримає транзакцію відкритою без запиту: останній запит такої транзакції і її вік
                try:
                    idle = sql(self.e, db, """SELECT left(regexp_replace(query, '[[:space:]]+', ' ', 'g'), 80), count(*),
                        round(avg(extract(epoch FROM now() - xact_start)) * 1000) FROM pg_stat_activity
                        WHERE datname = current_database() AND state LIKE 'idle in transaction%' GROUP BY 1""")
                except RuntimeError:
                    idle = ""
                for line in filter(None, idle.splitlines()):
                    query, n, age = line.rsplit("|", 2)
                    append_csv("diag_idle_tx.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample,
                                                    "last_query": query, "count": int(n), "xact_age_ms": float(age or 0)})
            elapsed = time.time() - started
            for d in sorted(dumps):
                if elapsed >= d:
                    dumps.discard(d)
                    for service in DIAG_SERVICES:
                        dc(self.e, "exec", "-T", service, "kill", "-3", "1")
            time.sleep(1)

    @staticmethod
    def reset_statements(e):
        for db in DiagSampler.DBS:
            sql(e, db, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            sql(e, db, "SELECT pg_stat_statements_reset()")

    def finish(self, since):
        self.stop_flag = True
        self.join(timeout=30)
        for db in self.DBS:
            copy_csv(self.e, db, """SELECT calls, round(total_exec_time::numeric, 1) AS total_ms,
                round(mean_exec_time::numeric, 3) AS mean_ms, rows, wal_bytes, wal_records, left(regexp_replace(query, '[[:space:]]+', ' ', 'g'), 200) AS query
                FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                ORDER BY total_exec_time DESC LIMIT 25""",
                     os.path.join(RES, "raw", f"statements_{self.policy}_{db}_load{self.rate}.csv"))
        for service in DIAG_SERVICES:
            logs = dc(self.e, "logs", "--no-color", "--since", since, service).stdout
            # лише самі знімки потоків (без решти логу сервісу)
            dumps, keep = [], False
            for line in logs.splitlines():
                line = line.split("| ", 1)[1] if "| " in line else line
                keep = keep or line.startswith("Full thread dump")
                if keep:
                    dumps.append(line)
                if line.startswith("JNI global refs"):
                    keep = False
            with open(os.path.join(RES, "raw", f"threads_{self.policy}_{service}_load{self.rate}.txt"), "w",
                      encoding="utf-8") as f:
                f.write("\n".join(dumps) + "\n")


DB_STATS_DBS = ("transfer-db", "account-db", "fraud-db")


def db_stats(e):
    """Лічильники БД (коміти, рядки, WAL) - для витрат на переказ: різниця знімків до фази і після дочищення черги."""
    out = {}
    for db in DB_STATS_DBS:
        row = sql(e, db, """SELECT d.xact_commit, d.xact_rollback, d.tup_inserted, d.tup_updated, d.tup_deleted,
            w.wal_records, w.wal_bytes, w.wal_write, w.wal_sync, w.wal_fpi, b.checkpoints_timed + b.checkpoints_req
            FROM pg_stat_database d, pg_stat_wal w, pg_stat_bgwriter b WHERE d.datname = current_database()""").split("|")
        out[db] = [float(x) for x in row]
    return out


def write_db_stats(e, policy, rep, rate, before, after, t0, t1):
    n = int(sql(e, "transfer-db", f"SELECT count(*) FROM transfers WHERE created_at >= '{t0}' AND created_at < '{t1}'"))
    names = ["commits", "rollbacks", "rows_inserted", "rows_updated", "rows_deleted", "wal_records", "wal_bytes",
             "wal_writes", "wal_syncs", "wal_fpi", "checkpoints"]
    for db in DB_STATS_DBS:
        delta = [a - b for a, b in zip(after[db], before[db])]
        row = {"policy": policy, "rep": rep, "rate": rate, "db": db, "transfers": n}
        row.update({k: round(v) for k, v in zip(names, delta)})
        row.update({f"{k}_per_transfer": round(v / n, 2) if n else None for k, v in zip(names, delta)})
        append_csv("diag_dbstats.csv", row)


def load_sweep(e, policy, rep, version, sampler):
    # ---- розгортка навантаження без відмов
    for rate in SWEEP_RATES:
        name = f"{policy}_r{rep}_load{rate}"
        phase = f"load{rate}"
        sampler.phase = phase
        diag = None
        stats_before = None
        if rate in DIAG_RATES and policy in DIAG_POLICIES:
            stats_before = db_stats(e)
            DiagSampler.reset_statements(e)
            diag = DiagSampler(e, policy, rate)
            since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            diag.start()
        t0 = db_now(e)
        run_k6(version, rate, f"{LOAD_S}s", name).communicate()
        if diag:
            diag.finish(since)
        t1 = db_now(e)
        drain(e, t0, t1)
        tdrain = db_now(e)
        if stats_before:
            time.sleep(2)                                       # статистика бекендів скидається з інтервалом ~1 с
            write_db_stats(e, policy, rep, rate, stats_before, db_stats(e), t0, t1)
        sampler.phase = None
        collect(e, policy, rep, "load", rate, t0, t1, tdrain, name, sampler, phase)
        time.sleep(5)


def failmix(e, policy, rep, version, dests, block, sampler):
    # ---- частка відмов: 20 % антифрод (10 з 50 отримувачів у чорному списку) + 10 % брак коштів, 20 переказів/с
    block(dests[:10], True)
    name = f"{policy}_r{rep}_failmix"
    sampler.phase = "failmix"
    t0 = db_now(e)
    run_k6(version, 20, f"{LOAD_S}s", name, funds_fail=0.1).communicate()
    t1 = db_now(e)
    drain(e, t0, t1)
    tdrain = db_now(e)
    sampler.phase = None
    collect(e, policy, rep, "failmix", 20, t0, t1, tdrain, name, sampler, "failmix")
    block(dests[:10], False)
    time.sleep(5)


def mixed(e, policy, rep, version, dests, fresh, block, sampler):
    # ---- кошики з різним ризиком одночасно: 70 % - 1.00 UAH відомим отримувачам (2 % відмов, кошик lt1k|known),
    # 30 % - 15 000 UAH новим отримувачам (40 % з них у чорному списку, кошик 10k-50k|new)
    block(dests[:1], True)
    # відмовні отримувачі чергуються з рештою (i mod 5 < 2): частка відмов у кошику стала протягом усього прогону
    block([a for i, a in enumerate(fresh) if i % 5 < round(5 * MIXED_NEW_REJECT)], True)
    name = f"{policy}_r{rep}_mixed"
    sampler.phase = "mixed"
    t0 = db_now(e)
    run_k6(version, MIXED_RATE, f"{MIXED_S}s", name, mode="mixed").communicate()
    t1 = db_now(e)
    drain(e, t0, t1)
    tdrain = db_now(e)
    sampler.phase = None
    collect(e, policy, rep, "mixed", MIXED_RATE, t0, t1, tdrain, name, sampler, "mixed")
    block(dests[:1], False)


def finish_session(e, policy, rep):
    # профілі JFR (PROFILE_JFR_OPTS з dumponexit=true,filename=/tmp/profile.jfr): коректна зупинка сервісу скидає запис,
    # файл забирається зі зупиненого контейнера до його видалення
    for service in filter(None, os.environ.get("JFR_SERVICES", "").split(",")):
        dc(e, "stop", "-t", "60", service)
        dc(e, "cp", f"{service}:/tmp/profile.jfr", os.path.join(RES, "raw", f"profile_{policy}_{service}.jfr"))
    copy_csv(e, "transfer-db", "SELECT id, saga_version, saga_mode, status, reason, created_at, completed_at, risk_bucket, "
             "risk_estimate, decision_reason, fraud_outcome, funds_outcome FROM transfers ORDER BY created_at",
             os.path.join(RES, "raw", f"transfers_{policy}_r{rep}.csv"))
    errors = {s: sum(1 for l in dc(e, "logs", "--no-color", s).stdout.splitlines() if " ERROR " in l)
              for s in ["api-gateway", "account-service", "transfer-service", "transaction-service", "fraud-service"]}
    # баланси + ще не згорнуті зарахування (CREDITS_MODE=DEFERRED; у DIRECT їх немає) - депозити
    money = sql(e, "account-db", "SELECT (SELECT sum(balance) FROM accounts) + (SELECT coalesce(sum(amount), 0) FROM ledger_entries "
                                 "WHERE applied_at IS NULL) - (SELECT sum(amount) FROM deposits), "
                                 "(SELECT count(*) FROM fund_reservations WHERE status='RESERVED')")
    append_csv("sessions.csv", {"policy": policy, "rep": rep, "money_balance_minus_deposits": money.split("|")[0],
                                "reservations_left": money.split("|")[1], "errors": json.dumps(errors)})
    log(f"=== {policy} rep {rep}: done; money diff={money}; errors={errors}")
    dc(e, "--profile", "apps", "down", "-v")


def main():
    reps = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    for d in ("k6", "raw", "done"):
        os.makedirs(os.path.join(RES, d), exist_ok=True)
    for rep in range(1, reps + 1):
        for policy, version, penv in POLICIES:
            if policy not in ONLY:
                continue
            marker = os.path.join(RES, "done", f"{policy}_r{rep}")
            if os.path.exists(marker):
                continue
            session(policy, version, penv, rep)
            open(marker, "w").close()
    dc(env({}), "--profile", "apps", "down", "-v", "--rmi", "local")
    # --rmi local лишає образи, зібрані compose під іменем проєкту (bank-exp-<сервіс>:latest) - прибираємо явно
    images = subprocess.run(["docker", "images", "--format", "{{.Repository}}", "--filter", f"reference={PROJECT}-*"],
                            capture_output=True, text=True).stdout.split()
    if images:
        subprocess.run(["docker", "image", "rm", *images], capture_output=True)
    log("all sessions done")


if __name__ == "__main__":
    main()
