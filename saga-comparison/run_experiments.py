"""Experiment driver for the saga version comparison (v1 orchestration, v2 choreography, v3 RASS + ablation).

For each policy and repeat: a clean compose stack (project bank-exp, shifted ports), the same accounts and warm-up, then
in one session: risk drift (2 % -> 30 % -> 2 %), a load sweep, a scenario with a share of refusals. The source of truth
is the service databases (transfer creation/completion times, history, outbox), plus k6 (acceptance) and docker stats.

Run (from the repository root; the service jars must be built):  python saga-comparison/run_experiments.py [reps]
Variables: RESULTS_DIR, SWEEP_RATES=5,10,..., POLICIES=v1,..., LOAD_S, DRIFT_PHASE_S (defaults as in the main series),
SOURCES (number of sender accounts, default 10), DIAG_RATE and DIAG_POLICIES (wait diagnostics in the load phase of that
level: pg_stat_activity, pg_locks, pg_stat_statements, thread dumps of DIAG_SERVICES, default account-service).
Results: saga-comparison/results/*.csv, results/k6/*.json, results/raw/*.csv. An interrupted run resumes from the next
unfinished session (results/done/).
"""
import bisect
import re
import csv
import gzip
import json
import os
import random
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

import devenv

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HERE = os.path.join(ROOT, "saga-comparison")
# PILOT=1: a short run to check the pipeline (another folder, shorter phases, the first two policies)
PILOT = os.environ.get("PILOT") == "1"
# RESULTS_DIR: another results folder (e.g. a series after an optimisation), so it does not mix with existing ones
RES = os.path.join(HERE, os.environ.get("RESULTS_DIR", "results-pilot" if PILOT else "results"))
DRIFT_PHASE_S = int(os.environ.get("DRIFT_PHASE_S", 20 if PILOT else 60))      # drift: three phases of DRIFT_PHASE_S
LOAD_S = int(os.environ.get("LOAD_S", 15 if PILOT else 60))
WORK = os.path.join(HERE, "work")
PROJECT = "bank-exp"
# COMPOSE_FILES=docker-compose.yml,docker-compose.scale.yml: the stack with N replicas of the saga services (SCALE_REPLICAS)
# SAVE_LOGS=1: every session's container logs and states to RES/logs/ (a failed session's are always saved)
SAVE_LOGS = os.environ.get("SAVE_LOGS", "0") == "1"
COMPOSE_FILES = [name for name in os.environ.get("COMPOSE_FILES", "docker-compose.yml").split(",") if name]
# CPU-capped stand (a *_SERVICE_CPUS limit set: configurations C1/C2): docker-compose.cpu-capped.yml is added (one
# consumer thread for the shard retry topics; results-arch3 C1/C2 ran with 4/2 per listener, an older version of it).
# CAPPED_CONSUMERS=0 runs without it, as every series up to results-arch2 did.
CPU_CAPPED = any(float(os.environ.get(name) or 0) > 0 for name in
                 ("ACCOUNT_SERVICE_CPUS", "TRANSFER_SERVICE_CPUS", "FRAUD_SERVICE_CPUS", "TRANSACTION_SERVICE_CPUS"))
if CPU_CAPPED and os.environ.get("CAPPED_CONSUMERS", "1") != "0" and "docker-compose.cpu-capped.yml" not in COMPOSE_FILES:
    COMPOSE_FILES.append("docker-compose.cpu-capped.yml")
# account-db shards (compose services); docker-compose.shards.yml: ACCOUNT_DBS=account-db,account-db-2
ACCOUNT_DBS = [name for name in os.environ.get("ACCOUNT_DBS", "account-db").split(",") if name]
GW = "http://localhost:8088"
KC = "http://localhost:18180/realms/bank/protocol/openid-connect/token"
KC_MASTER = "http://localhost:18180/realms/master/protocol/openid-connect/token"
KC_ADMIN = "http://localhost:18180/admin/realms/bank"
U1, U2 = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"

POLICIES = [  # name, endpoint, transfer-service variables
    ("v1", "v1", {}),
    ("v2", "v2", {}),
    # v3-adaptive is ε-greedy, as in the main series (results, results-opt); -thompson / -epsilon: the Thompson sampling series
    ("v3-adaptive", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "EPSILON"}),
    ("v3-adaptive-thompson", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "THOMPSON"}),
    ("v3-adaptive-epsilon", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "EPSILON"}),
    ("v3-adaptive-greedy", "v3", {"SAGA_V3_MODE": "ADAPTIVE", "SAGA_V3_EXPLORATION": "EPSILON", "SAGA_V3_EPSILON": "0"}),
    ("v3-speculative", "v3", {"SAGA_V3_MODE": "ALWAYS_SPECULATIVE"}),
    ("v3-conservative", "v3", {"SAGA_V3_MODE": "ALWAYS_CONSERVATIVE"}),
]
SWEEP_RATES = [int(rate) for rate in os.environ["SWEEP_RATES"].split(",")] if os.environ.get("SWEEP_RATES")     else ([5, 30] if PILOT else [5, 10, 20, 30, 50])
# POLICIES=v1,v3-adaptive: only these policies (default: the five of the main series)
ONLY = set(os.environ["POLICIES"].split(",")) if os.environ.get("POLICIES") else \
    {"v1", "v2", "v3-adaptive", "v3-speculative", "v3-conservative"}
# EXPERIMENTS=drift,load,failmix,mixed: which experiments a session runs (mixed: buckets with different risk)
EXPERIMENTS = os.environ.get("EXPERIMENTS", "drift,load,failmix").split(",")
# mixed: share of "large" transfers to new recipients (bucket 10k-50k|new), their amount and the refusal share among them
MIXED_S = int(os.environ.get("MIXED_S", 90))
MIXED_RATE = 20
MIXED_NEW_SHARE = 0.3
MIXED_NEW_AMOUNT = 15000
MIXED_NEW_REJECT = 0.4
DESTINATIONS = int(os.environ.get("DESTINATIONS", 50))
# sender accounts: each reserve/debit step locks its account row, so their number bounds the parallelism
SOURCES = int(os.environ.get("SOURCES", 10))
# Realistic profile (all defaults = the previous profile: one initiator client1, uniform recipients, 1.00 UAH):
#   CLIENTS > 1: that many separate initiating clients (Keycloak dev users), each with SOURCES_PER_CLIENT accounts;
#   DEST_DIST=zipf (+ ZIPF_S): Zipf recipient popularity instead of uniform;
#   AMOUNTS: shares of the RASS amount buckets, e.g. lt1k:0.7,1k-10k:0.2,10k-50k:0.1 (no ge50k: from 50 000 UAH the fraud
#             check always asks for manual review, and such transfers would not finish without an operator);
#   KNOWN_SHARE: share of transfers to a "known" recipient (one of KNOWN_PER_CLIENT the client paid during warm-up).
CLIENTS = int(os.environ.get("CLIENTS", 1))
SOURCES_PER_CLIENT = int(os.environ.get("SOURCES_PER_CLIENT", 1))
DEST_DIST = os.environ.get("DEST_DIST", "uniform")
ZIPF_S = float(os.environ.get("ZIPF_S", 1.0))
AMOUNTS = os.environ.get("AMOUNTS", "")
KNOWN_SHARE = float(os.environ.get("KNOWN_SHARE", 0))
KNOWN_PER_CLIENT = int(os.environ.get("KNOWN_PER_CLIENT", 2))
# transfer amount per bucket (below the fraud thresholds: "new recipient" from 10 000 scores 30, manual review starts at 50)
BUCKET_AMOUNT = {"lt1k": 1.00, "1k-10k": 5000.00, "10k-50k": 15000.00}
REALISTIC = CLIENTS > 1
# load levels with diagnostics (comma-separated: DIAG_RATE=300,500)
DIAG_RATES = {int(rate) for rate in os.environ.get("DIAG_RATE", "0").split(",") if rate}
DIAG_POLICIES = set(os.environ.get("DIAG_POLICIES", "").split(",")) - {""}
DIAG_SERVICES = os.environ.get("DIAG_SERVICES", "account-service").split(",")
BASE_ENV = {
    "ACCOUNT_DB_PORT": "15433", "TRANSFER_DB_PORT": "15434", "FRAUD_DB_PORT": "15435", "MONGO_PORT": "27018",
    "REDIS_PORT": "16379", "KAFKA_PORT": "19092", "KEYCLOAK_PORT": "18180", "JAEGER_UI_PORT": "26686",
    # we measure the saga, not the limits: gateway rate limiting and the fraud velocity rule are lifted
    "RATE_LIMIT_TRANSFER_RPS": "100000", "RATE_LIMIT_TRANSFER_BURST": "100000",
    "RATE_LIMIT_API_RPS": "100000", "RATE_LIMIT_API_BURST": "100000",
    "FRAUD_VELOCITY_MAX_COUNT": "1000000000", "FRAUD_VELOCITY_MAX_AMOUNT_UAH": "1000000000000",
}
WAITING = "('FRAUD_CHECK','RESERVING','CREDITING','COMPLETING','COMPENSATING','SCREENING','SETTLING')"


def log(*parts):
    print(time.strftime("%H:%M:%S"), *parts, flush=True)


def env(policy_env):
    environment = dict(os.environ)
    environment.update(BASE_ENV)
    environment.update(policy_env)
    return environment


def dc(environment, *args, check=False):
    files = [option for name in COMPOSE_FILES for option in ("-f", name)]
    result = subprocess.run(["docker", "compose", "-p", PROJECT, *files, *args], cwd=ROOT, capture_output=True, text=True,
                       encoding="utf-8", env=environment)
    if check and result.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)}: {result.stderr[-2000:]}")
    return result


def save_logs(environment, tag):
    """Every container of the stack: its whole log (gzip) and its state (exit code, OOM kill, restarts, health) in
    RES/logs/<tag>/, written before the stack is removed - also when a session fails - so a failure can be explained."""
    folder = os.path.join(RES, "logs", tag)
    os.makedirs(folder, exist_ok=True)
    listing = dc(environment, "ps", "-a", "--format", "json").stdout.strip()
    # compose v2 prints one JSON object per line (older versions: one JSON array)
    containers = json.loads(listing) if listing.startswith("[") else [json.loads(line) for line in listing.splitlines()
                                                                      if line.strip().startswith("{")]
    states = {}
    for container in containers:
        name = container.get("Name")
        logs = subprocess.run(["docker", "logs", "--timestamps", name], capture_output=True, text=True, encoding="utf-8",
                              errors="replace")
        with gzip.open(os.path.join(folder, f"{name}.log.gz"), "wt", encoding="utf-8") as file:
            file.write(logs.stdout + logs.stderr)
        inspected = subprocess.run(["docker", "inspect", "--format", "{{json .State}}", name], capture_output=True,
                                   text=True, encoding="utf-8")
        try:
            states[name] = json.loads(inspected.stdout)
        except ValueError:
            states[name] = {"inspect": inspected.stderr.strip()}
    with open(os.path.join(folder, "states.json"), "w", encoding="utf-8") as file:
        json.dump(states, file, indent=1)
    return folder


def database(db):
    """Database name of a compose service: account-db -> account_db, its shard account-db-2 -> account_db too."""
    return re.sub(r"-\d+$", "", db).replace("-db", "_db")


def sql(environment, db, query):
    result = dc(environment, "exec", "-T", db, "psql", "-U", "postgres", "-d", database(db), "-tA", "-F", "|", "-c", query)
    if result.returncode != 0:
        raise RuntimeError(f"{db}: {result.stderr[-1000:]}")
    return result.stdout.strip()


def money_invariant(environment):
    """Over all account-db shards: balances + credits not folded yet (CREDITS_MODE=DEFERRED) + credits sent and not
    returned (v3 asynchronous settlement) - credits received - deposits (0 when no money appeared or vanished; exact once
    the queues drained), active reservations left, and money in transit (sent - received).
    Returns (net, reservations, in_transit) as strings."""
    net, reservations, transit = 0.0, 0, 0.0
    for db in ACCOUNT_DBS:
        row = sql(environment, db, "SELECT (SELECT coalesce(sum(balance), 0) FROM accounts) + (SELECT coalesce(sum(amount), 0) "
                                   "FROM ledger_entries WHERE applied_at IS NULL) + (SELECT coalesce(sum(amount), 0) FROM "
                                   "outgoing_credits WHERE status = 'SENT') - (SELECT coalesce(sum(amount), 0) FROM incoming_credits) "
                                   "- (SELECT coalesce(sum(amount), 0) FROM deposits), "
                                   "(SELECT count(*) FROM fund_reservations WHERE status = 'RESERVED'), "
                                   "(SELECT coalesce(sum(amount), 0) FROM outgoing_credits WHERE status = 'SENT') - "
                                   "(SELECT coalesce(sum(amount), 0) FROM incoming_credits)").split("|")
        net += float(row[0])
        reservations += int(row[1])
        transit += float(row[2])
    return f"{net:.4f}", str(reservations), f"{transit:.4f}"


def copy_csv(environment, db, query, path):
    result = dc(environment, "exec", "-T", db, "psql", "-U", "postgres", "-d", database(db), "-c",
           f"COPY ({query}) TO STDOUT WITH CSV HEADER")
    with open(path, "w", encoding="utf-8", newline="") as file:
        file.write(result.stdout)


def http(method, path, token=None, body=None, headers=None, base=GW):
    all_headers = dict(headers or {})
    if token:
        all_headers["Authorization"] = "Bearer " + token
    data = json.dumps(body).encode() if body is not None else None
    if data:
        all_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, method=method, headers=all_headers)
    try:
        response = urllib.request.urlopen(req, timeout=30)
        raw, status = response.read().decode(), response.status
    except urllib.error.HTTPError as ex:
        raw, status = ex.read().decode(), ex.code
    try:
        return status, json.loads(raw) if raw else None
    except ValueError:
        return status, raw


# setup requests (accounts, deposits) on a saturated stand (CPU caps): attempts with backoff 0.5 s doubling up to 5 s
SETUP_ATTEMPTS = int(os.environ.get("SETUP_ATTEMPTS", 8))
RETRYABLE = (429, 500, 502, 503, 504)


def setup_call(method, path, auth, body=None, headers=None, expect=(200, 201)):
    """A setup request that survives a stand slow to answer: retried on 429/5xx and timeouts, then a clear error
    instead of a KeyError on a missing field. A retried account creation may leave an extra unused account (harmless);
    a deposit keeps its Idempotency-Key across attempts, so it is applied once."""
    delay = 0.5
    for attempt in range(1, SETUP_ATTEMPTS + 1):
        try:
            status, answer = http(method, path, auth, body, headers)
            if status in expect:
                return answer
            if status not in RETRYABLE:
                raise RuntimeError(f"{method} {path}: HTTP {status} {answer}")
            reason = f"HTTP {status}"
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError) as error:
            reason = repr(error)
        if attempt == SETUP_ATTEMPTS:
            raise RuntimeError(f"{method} {path}: no success after {attempt} attempts (last: {reason})")
        time.sleep(delay)
        delay = min(delay * 2, 5.0)


def create_account(auth, owner, name):
    return setup_call("POST", "/api/v1/accounts", auth, {"ownerId": owner, "currency": "UAH", "name": name})["id"]


def deposit(auth, account, amount=5000000):
    key = str(uuid.uuid4())  # the same key on every attempt
    setup_call("POST", f"/api/v1/accounts/{account}/deposits", auth, {"amount": amount, "currency": "UAH"},
               {"Idempotency-Key": key})


def token(user):
    form = urllib.parse.urlencode({"grant_type": "password", "client_id": "bank-cli", "client_secret": devenv.CLI_CLIENT_SECRET,
                                   "username": user, "password": devenv.password(user)}).encode()
    return json.load(urllib.request.urlopen(KC, form))["access_token"]


def kc_admin_token():
    """Keycloak admin token (KEYCLOAK_ADMIN / KEYCLOAK_ADMIN_PASSWORD of the stack; master realm, lives ~60 s)."""
    form = urllib.parse.urlencode({"grant_type": "password", "client_id": "admin-cli",
                                   "username": devenv.KEYCLOAK_ADMIN, "password": devenv.KEYCLOAK_ADMIN_PASSWORD}).encode()
    return json.load(urllib.request.urlopen(KC_MASTER, form))["access_token"]


def create_clients(count):
    """n dev clients of the realistic profile (loadNNNN, password = login, role CLIENT): [(id, username)].
    Created through the admin API when a session starts; realm-bank.json and its default users stay unchanged."""
    def admin(method, path, body=None):
        return http(method, path, admin_token[0], body, base=KC_ADMIN)

    admin_token = [kc_admin_token()]
    role = admin("GET", "/roles/CLIENT")[1]

    def one(index):
        name = f"load{index:04d}"
        for attempt in range(3):
            status, _ = admin("POST", "/users", {
                "username": name, "enabled": True, "emailVerified": True, "firstName": "Load", "lastName": f"{index:04d}",
                "email": f"{name}@bank.local", "credentials": [{"type": "password", "value": name, "temporary": False}]})
            if status in (201, 409):
                break
            admin_token[0] = kc_admin_token()           # the master admin token lives ~60 s
        uid = admin("GET", f"/users?username={name}&exact=true")[1][0]["id"]
        admin("POST", f"/users/{uid}/role-mappings/realm", [{"id": role["id"], "name": "CLIENT"}])
        return uid, name

    result = []
    with ThreadPoolExecutor(16) as pool:
        for start in range(0, count, 200):                     # in batches, with a fresh admin token between them
            admin_token[0] = kc_admin_token()
            result += list(pool.map(one, range(start, min(count, start + 200))))
    return result


def zipf_cdf(count, exponent):
    """Cumulative Zipf(s) probabilities of ranks 1..n (k6 picks a recipient by binary search)."""
    weights = [1 / (rank ** exponent) for rank in range(1, count + 1)]
    total, acc, cdf = sum(weights), 0.0, []
    for weight in weights:
        acc += weight / total
        cdf.append(round(acc, 9))
    cdf[-1] = 1.0
    return cdf


class StatsSampler(threading.Thread):
    """docker stats every ~3 s; each sample is tagged with the current phase."""

    def __init__(self):
        super().__init__(daemon=True)
        self.phase = None
        self.samples = []
        self.stop_flag = False

    def run(self):
        while not self.stop_flag:
            phase = self.phase
            result = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"],
                               capture_output=True, text=True, encoding="utf-8")
            if phase:
                for line in result.stdout.splitlines():
                    name, cpu, mem = (line.split("|") + ["", "", ""])[:3]
                    if not name.startswith(PROJECT + "-"):
                        continue
                    try:
                        cpu_v = float(cpu.strip("%"))
                        used = mem.split("/")[0].strip()
                        mb = float(used[:-3]) * (1024 if used.endswith("GiB") else 1) if used.endswith(("MiB", "GiB")) else 0.0
                    except ValueError:
                        continue
                    # <service>-1 keeps the plain service name (as with one replica); further replicas stay <service>-<n>
                    service, replica = name[len(PROJECT) + 1:].rsplit("-", 1)
                    self.samples.append((phase, service if replica == "1" else f"{service}-{replica}", cpu_v, mb))
            time.sleep(1)

    def summary(self, phase):
        rows = {}
        for policy, container, cpu, mb in self.samples:
            if policy == phase:
                rows.setdefault(container, []).append((cpu, mb))
        return {container: (sum(sample[0] for sample in samples) / len(samples), max(sample[0] for sample in samples), sum(sample[1] for sample in samples) / len(samples), max(sample[1] for sample in samples))
                for container, samples in rows.items()}


def append_csv(name, row):
    path = os.path.join(RES, name)
    new = not os.path.exists(path)
    with open(path, "a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(row.keys()))
        if new:
            writer.writeheader()
        writer.writerow(row)


def run_k6(version, rate, duration, name, funds_fail=0.0, mode="uniform"):
    cmd = ["docker", "run", "--rm", "--network", f"{PROJECT}_default",
           "-v", f"{os.path.join(HERE, 'k6')}:/scripts", "-v", f"{WORK}:/data", "-v", f"{os.path.join(RES, 'k6')}:/out",
           "grafana/k6:0.54.0", "run", "-q", "-e", f"VERSION={version}", "-e", f"RATE={rate}", "-e", f"DURATION={duration}",
           "-e", f"NAME={name}", "-e", f"FUNDS_FAIL={funds_fail}", "-e", f"MODE={mode}",
           "-e", f"NEW_SHARE={MIXED_NEW_SHARE}", "-e", f"NEW_AMOUNT={MIXED_NEW_AMOUNT}",
           "-e", f"CLI_CLIENT_SECRET={devenv.CLI_CLIENT_SECRET}", "-e", f"CLIENT1_PASSWORD={devenv.password('client1')}",
           "/scripts/saga.js"]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")


def k6_result(name):
    with open(os.path.join(RES, "k6", f"{name}.json"), encoding="utf-8") as file:
        return json.load(file)


def db_now(environment):
    return sql(environment, "transfer-db", "SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")


def drain(environment, t0, t1, limit=240):
    for _ in range(limit):
        open_count = int(sql(environment, "transfer-db", f"SELECT count(*) FROM transfers WHERE created_at >= '{t0}' AND created_at < '{t1}' AND status IN {WAITING}"))
        if open_count == 0:
            return 0
        time.sleep(1)
    return open_count


def collect(environment, policy, rep, experiment, rate, t0, t1, tdrain, k6name, sampler, phase):
    window = f"created_at >= '{t0}' AND created_at < '{t1}'"
    row = sql(environment, "transfer-db", f"""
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
        FROM transfers WHERE {window}""").split("|")
    transfers_count = int(row[0] or 0)
    num = lambda value: float(value) if value not in ("", None) else None
    comp = int(sql(environment, "transfer-db", f"SELECT count(*) FROM transfer_history h JOIN transfers t ON t.id = h.transfer_id WHERE t.{window} AND h.to_status='COMPENSATING'") or 0)
    wasted = int(sql(environment, "transfer-db", f"SELECT count(*) FROM transfer_history h JOIN transfers t ON t.id = h.transfer_id WHERE t.{window} AND h.to_status='COMPENSATING' AND t.saga_mode='SPECULATIVE' AND t.fraud_outcome IN ('REJECTED','REVIEW')") or 0)
    # account.credits: v3 credits settled asynchronously (between shards, SETTLE_MODE=ASYNC_CREDIT); none otherwise
    saga_topics = ("account.commands", "account.replies", "fraud.commands", "fraud.events", "transfer.choreography",
                   "account.credits")
    msgs = {}
    for db in ("transfer-db", *ACCOUNT_DBS, "fraud-db"):
        out = sql(environment, db, f"SELECT topic, count(*) FROM outbox_events WHERE created_at >= '{t0}' AND created_at < '{tdrain}' GROUP BY topic")
        for line in filter(None, out.splitlines()):
            topic, count = line.split("|")
            msgs[topic] = msgs.get(topic, 0) + int(count)
    saga_msgs = sum(value for key, value in msgs.items() if key in saga_topics)
    writes = 0
    account_tables = [("ledger_entries", "booked_at"), ("fund_reservations", "created_at"), ("outbox_events", "created_at"), ("processed_messages", "processed_at")]
    for db, tables in (("transfer-db", [("transfers", "created_at"), ("transfer_history", "occurred_at"), ("outbox_events", "created_at"), ("processed_messages", "processed_at")]),
                       *((account_db, account_tables) for account_db in ACCOUNT_DBS),
                       ("fraud-db", [("fraud_checks", "checked_at"), ("outbox_events", "created_at"), ("processed_messages", "processed_at")])):
        query = " + ".join(f"(SELECT count(*) FROM {table} WHERE {column} >= '{t0}' AND {column} < '{tdrain}')" for table, column in tables)
        writes += int(sql(environment, db, f"SELECT {query}"))
    k6 = k6_result(k6name) if k6name else {}
    res = sampler.summary(phase)
    cpu_total = sum(usage[0] for usage in res.values())
    mem_total = sum(usage[2] for usage in res.values())
    out = {
        "policy": policy, "rep": rep, "experiment": experiment, "rate": rate,
        "transfers": transfers_count, "completed": int(row[1] or 0), "rejected": int(row[2] or 0), "failed": int(row[3] or 0),
        "manual_review": int(row[4] or 0), "action_required": int(row[5] or 0), "unsettled": int(row[6] or 0),
        "e2e_p50_ms": round(num(row[7]) * 1000, 1) if num(row[7]) is not None else None,
        "e2e_p95_ms": round(num(row[8]) * 1000, 1) if num(row[8]) is not None else None,
        "e2e_p99_ms": round(num(row[9]) * 1000, 1) if num(row[9]) is not None else None,
        "e2e_avg_ms": round(num(row[10]) * 1000, 1) if num(row[10]) is not None else None,
        "e2e_all_terminal_avg_ms": round(num(row[11]) * 1000, 1) if num(row[11]) is not None else None,
        "throughput_completed_per_s": round(int(row[1] or 0) / num(row[12]), 2) if num(row[12]) else None,
        "speculative_share": round(int(row[13] or 0) / transfers_count, 4) if transfers_count else None,
        "avg_risk_estimate": round(num(row[14]), 5) if num(row[14]) is not None else None,
        "compensations": comp, "compensations_per_1000": round(comp * 1000 / transfers_count, 2) if transfers_count else None,
        "wasted_reservations": wasted,
        "saga_messages_per_transfer": round(saga_msgs / transfers_count, 3) if transfers_count else None,
        "all_messages_per_transfer": round(sum(msgs.values()) / transfers_count, 3) if transfers_count else None,
        "db_rows_per_transfer": round(writes / transfers_count, 3) if transfers_count else None,
        "accept_p50_ms": k6.get("acceptMs", {}).get("p50"), "accept_p95_ms": k6.get("acceptMs", {}).get("p95"),
        "accept_p99_ms": k6.get("acceptMs", {}).get("p99"), "http_error_share": k6.get("failedShare"),
        "k6_sent": k6.get("sent"), "k6_dropped": k6.get("droppedIterations"),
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
    msg_row = {"policy": policy, "rep": rep, "experiment": experiment, "rate": rate, "transfers": transfers_count}
    msg_row.update({topic: msgs.get(topic, 0) for topic in saga_topics + ("transfer.events", "transaction.events", "account.events")})
    append_csv("messages.csv", msg_row)
    log(f"  {policy} r{rep} {experiment} @{rate}/s: n={transfers_count} done={out['completed']} rej={out['rejected']} "
        f"e2e p50/p95={out['e2e_p50_ms']}/{out['e2e_p95_ms']} ms comp={comp} spec={out['speculative_share']} msgs/tr={out['saga_messages_per_transfer']}")
    return out


def drift_timeseries(environment, policy, rep, t0, t1):
    out = sql(environment, "transfer-db", f"""
        SELECT floor(extract(epoch FROM t.created_at - '{t0}'::timestamptz) / 10) * 10 AS b, count(*),
          avg((t.saga_mode = 'SPECULATIVE')::int), avg(t.risk_estimate),
          percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM t.completed_at - t.created_at)) FILTER (WHERE t.status='COMPLETED'),
          sum((SELECT count(*) FROM transfer_history h WHERE h.transfer_id = t.id AND h.to_status = 'COMPENSATING')),
          avg((t.status = 'REJECTED')::int)
        FROM transfers t WHERE t.created_at >= '{t0}' AND t.created_at < '{t1}' GROUP BY 1 ORDER BY 1""")
    for line in filter(None, out.splitlines()):
        second, count, spec, risk_estimate, p95, comp, rej = (line.split("|") + [""] * 7)[:7]
        count = int(count)
        append_csv("drift_timeseries.csv", {
            "policy": policy, "rep": rep, "t_s": int(float(second)), "transfers": count,
            "speculative_share": round(float(spec), 4) if spec else None,
            "risk_estimate": round(float(risk_estimate), 5) if risk_estimate else None,
            "e2e_p95_ms": round(float(p95) * 1000, 1) if p95 else None,
            "compensations_per_1000": round(int(comp or 0) * 1000 / count, 2) if count else None,
            "reject_share": round(float(rej), 4) if rej else None})


def session(policy, version, policy_env, rep):
    environment = env(policy_env)
    log(f"=== {policy} rep {rep}: start (results: {RES})")
    dc(environment, "--profile", "apps", "down", "-v")
    dc(environment, "--profile", "apps", "up", "-d", "--build", "--wait", "--wait-timeout", "400", check=True)
    c1, c2, op, adm = token("client1"), token("client2"), token("operator"), token("admin")
    if REALISTIC:
        dests, fresh = realistic_setup(environment, version, c2, op)
    else:
        dests, fresh = legacy_setup(environment, version, c1, c2, op)

    sampler = StatsSampler()
    sampler.start()

    def block(accounts, on):
        for account in accounts:
            if on:
                http("POST", "/api/v1/fraud/blocklist", adm, {"accountId": account, "reason": "experiment"})
            else:
                http("DELETE", f"/api/v1/fraud/blocklist/{account}", adm)

    # ---- risk drift: 2 % -> 30 % -> 2 % fraud refusals (recipient blocklist), 20 transfers/s
    if "drift" in EXPERIMENTS:
        drift_phase(environment, policy, rep, version, dests, block, sampler)
    if "load" in EXPERIMENTS:
        load_sweep(environment, policy, rep, version, sampler)
    if "failmix" in EXPERIMENTS:
        failmix(environment, policy, rep, version, dests, block, sampler)
    if "mixed" in EXPERIMENTS:
        mixed(environment, policy, rep, version, dests, fresh, block, sampler)
    sampler.stop_flag = True
    finish_session(environment, policy, rep)


def legacy_setup(environment, version, c1, c2, op):
    """Previous profile: all senders are client1's accounts, recipients are client2's accounts."""
    with ThreadPoolExecutor(16) as pool:   # hundreds of accounts: in parallel (list order kept)
        sources = list(pool.map(lambda index: create_account(c1, U1, f"src{index}"), range(SOURCES)))
        empty = create_account(c1, U1, "empty")
        dests = [create_account(c2, U2, f"dst{index}") for index in range(DESTINATIONS)]
        # 5 million on each: funds never run out with any number of senders (a transfer is 1.00)
        list(pool.map(lambda account: deposit(op, account), sources))
    # mixed: each "large" transfer goes to a new recipient (no successful incoming transfer yet), so the bucket stays new
    fresh = [create_account(c2, U2, f"new{index}")
             for index in range(int(MIXED_RATE * MIXED_S * MIXED_NEW_SHARE * 1.2) if "mixed" in EXPERIMENTS else 0)]
    os.makedirs(WORK, exist_ok=True)
    with open(os.path.join(WORK, "accounts.json"), "w", encoding="utf-8") as file:
        json.dump({"sources": sources, "empty": empty, "destinations": dests, "fresh": fresh}, file)

    # warm-up: one transfer to each recipient (recipients become "known", JVMs warm)
    tw0 = db_now(environment)
    for index, destination in enumerate(dests):
        http("POST", f"/api/{version}/transfers", c1, {"sourceAccountId": sources[index % SOURCES], "destinationAccountId": destination,
             "amount": {"value": 1.00, "currency": "UAH"}}, {"Idempotency-Key": str(uuid.uuid4())})
    drain(environment, tw0, db_now(environment))
    time.sleep(3)
    return dests, fresh


def realistic_setup(environment, version, c2, op):
    """Realistic profile: CLIENTS clients (SOURCES_PER_CLIENT accounts each), DESTINATIONS recipients with popularity
    DEST_DIST; during warm-up each client pays KNOWN_PER_CLIENT recipients (they become "known" to it).
    k6 gets the owner token of each sender account (account-service checks the owner)."""
    t0 = time.time()
    clients = create_clients(CLIENTS)
    with ThreadPoolExecutor(16) as pool:
        tokens = list(pool.map(lambda client: token(client[1]), clients))
        owners = [(cid, tok) for (cid, _), tok in zip(clients, tokens) for _ in range(SOURCES_PER_CLIENT)]
        sources = list(pool.map(lambda owner: create_account(op, owner[0], "src"), owners))
        empty = create_account(op, clients[0][0], "empty")
        dests = list(pool.map(lambda index: create_account(op, U2, f"dst{index}"), range(DESTINATIONS)))
        list(pool.map(lambda account: deposit(op, account), sources))
    cdf = zipf_cdf(DESTINATIONS, ZIPF_S) if DEST_DIST == "zipf" else None
    rng = random.Random(42)

    def pick():
        if cdf is None:
            return rng.randrange(DESTINATIONS)
        return bisect.bisect_left(cdf, rng.random())

    # "known" recipients of each sender account come from the same popularity distribution (indexes into dests)
    known = [[pick() for _ in range(KNOWN_PER_CLIENT)] for _ in sources]
    mix = []
    for part in filter(None, AMOUNTS.split(",")):
        bucket, share = part.split(":")
        mix.append([BUCKET_AMOUNT[bucket], float(share)])
    os.makedirs(WORK, exist_ok=True)
    with open(os.path.join(WORK, "accounts.json"), "w", encoding="utf-8") as file:
        json.dump({"sources": sources, "tokens": [tok for _, tok in owners], "empty": empty, "emptyToken": tokens[0],
                   "destinations": dests, "destCdf": cdf, "known": known, "knownShare": KNOWN_SHARE,
                   "amounts": mix, "fresh": []}, file)
    log(f"  realistic setup: {CLIENTS} clients, {len(sources)} sources, {DESTINATIONS} destinations ({DEST_DIST}), "
        f"amounts={AMOUNTS or 'lt1k'}, known share={KNOWN_SHARE}; {time.time() - t0:.0f} s")

    # warm-up: each client pays its "known" recipients (they become known to RASS and to the fraud check)
    tw0 = db_now(environment)
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda job: http("POST", f"/api/{version}/transfers", job[0], {
            "sourceAccountId": job[1], "destinationAccountId": dests[job[2]], "amount": {"value": 1.00, "currency": "UAH"}},
            {"Idempotency-Key": str(uuid.uuid4())}),
            [(tok, source, destination) for (_, tok), source, ks in zip(owners, sources, known) for destination in ks]))
    drain(environment, tw0, db_now(environment))
    time.sleep(3)
    return dests, []


def drift_phase(environment, policy, rep, version, dests, block, sampler):
    block(dests[:1], True)
    name = f"{policy}_r{rep}_drift"
    sampler.phase = "drift"
    t0 = db_now(environment)
    k6_process = run_k6(version, 20, f"{3 * DRIFT_PHASE_S}s", name)
    time.sleep(DRIFT_PHASE_S)
    block(dests[1:15], True)
    time.sleep(DRIFT_PHASE_S)
    block(dests[1:15], False)
    k6_process.communicate()
    t1 = db_now(environment)
    drain(environment, t0, t1)
    tdrain = db_now(environment)
    sampler.phase = None
    collect(environment, policy, rep, "drift", 20, t0, t1, tdrain, name, sampler, "drift")
    drift_timeseries(environment, policy, rep, t0, t1)
    block(dests[:1], False)
    time.sleep(5)


class DiagSampler(threading.Thread):
    """What database connections wait for under load: pg_stat_activity (state, wait type and event) and pg_locks (awaited
    locks) in account-db and transfer-db every ~2 s; thread dumps of DIAG_SERVICES (kill -3 -> container stdout)."""

    DBS = (*ACCOUNT_DBS, "transfer-db")

    def __init__(self, environment, policy, rate):
        super().__init__(daemon=True)
        self.e, self.policy, self.rate = environment, policy, rate
        self.stop_flag = False

    def run(self):
        sample, started = 0, time.time()
        dumps = {4, 8, 12, 16}                                  # seconds since the start of the phase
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
                    st, wt, we, count = line.split("|")
                    append_csv("diag_activity.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample,
                                                     "state": st, "wait_event_type": wt, "wait_event": we, "count": int(count)})
                append_csv("diag_samples.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample})
                for line in filter(None, locks.splitlines()):
                    lt, mode, count = line.split("|")
                    append_csv("diag_locks.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample,
                                                  "locktype": lt, "mode": mode, "waiting": int(count)})
                # who keeps a transaction open without a query: its last query and its age
                try:
                    idle = sql(self.e, db, """SELECT left(regexp_replace(query, '[[:space:]]+', ' ', 'g'), 80), count(*),
                        round(avg(extract(epoch FROM now() - xact_start)) * 1000) FROM pg_stat_activity
                        WHERE datname = current_database() AND state LIKE 'idle in transaction%' GROUP BY 1""")
                except RuntimeError:
                    idle = ""
                for line in filter(None, idle.splitlines()):
                    query, count, age = line.rsplit("|", 2)
                    append_csv("diag_idle_tx.csv", {"policy": self.policy, "rate": self.rate, "db": db, "sample": sample,
                                                    "last_query": query, "count": int(count), "xact_age_ms": float(age or 0)})
            elapsed = time.time() - started
            for dump in sorted(dumps):
                if elapsed >= dump:
                    dumps.discard(dump)
                    for service in DIAG_SERVICES:
                        dc(self.e, "exec", "-T", service, "kill", "-3", "1")
            time.sleep(1)

    @staticmethod
    def reset_statements(environment):
        for db in DiagSampler.DBS:
            sql(environment, db, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            sql(environment, db, "SELECT pg_stat_statements_reset()")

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
            # only the thread dumps (without the rest of the service log)
            dumps, keep = [], False
            for line in logs.splitlines():
                line = line.split("| ", 1)[1] if "| " in line else line
                keep = keep or line.startswith("Full thread dump")
                if keep:
                    dumps.append(line)
                if line.startswith("JNI global refs"):
                    keep = False
            with open(os.path.join(RES, "raw", f"threads_{self.policy}_{service}_load{self.rate}.txt"), "w",
                      encoding="utf-8") as file:
                file.write("\n".join(dumps) + "\n")


DB_STATS_DBS = ("transfer-db", *ACCOUNT_DBS, "fraud-db")


def db_stats(environment):
    """Database counters (commits, rows, WAL) for per-transfer costs: the difference of snapshots before the phase and after the queue drains."""
    out = {}
    for db in DB_STATS_DBS:
        row = sql(environment, db, """SELECT d.xact_commit, d.xact_rollback, d.tup_inserted, d.tup_updated, d.tup_deleted,
            w.wal_records, w.wal_bytes, w.wal_write, w.wal_sync, w.wal_fpi, b.checkpoints_timed + b.checkpoints_req
            FROM pg_stat_database d, pg_stat_wal w, pg_stat_bgwriter b WHERE d.datname = current_database()""").split("|")
        out[db] = [float(value) for value in row]
    return out


def write_db_stats(environment, policy, rep, rate, before, after, t0, t1):
    transfers_count = int(sql(environment, "transfer-db", f"SELECT count(*) FROM transfers WHERE created_at >= '{t0}' AND created_at < '{t1}'"))
    names = ["commits", "rollbacks", "rows_inserted", "rows_updated", "rows_deleted", "wal_records", "wal_bytes",
             "wal_writes", "wal_syncs", "wal_fpi", "checkpoints"]
    for db in DB_STATS_DBS:
        delta = [after_value - before_value for after_value, before_value in zip(after[db], before[db])]
        row = {"policy": policy, "rep": rep, "rate": rate, "db": db, "transfers": transfers_count}
        row.update({key: round(value) for key, value in zip(names, delta)})
        row.update({f"{key}_per_transfer": round(value / transfers_count, 2) if transfers_count else None for key, value in zip(names, delta)})
        append_csv("diag_dbstats.csv", row)


def load_sweep(environment, policy, rep, version, sampler):
    # ---- load sweep without refusals
    for rate in SWEEP_RATES:
        name = f"{policy}_r{rep}_load{rate}"
        phase = f"load{rate}"
        sampler.phase = phase
        diag = None
        stats_before = None
        if rate in DIAG_RATES and policy in DIAG_POLICIES:
            stats_before = db_stats(environment)
            DiagSampler.reset_statements(environment)
            diag = DiagSampler(environment, policy, rate)
            since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            diag.start()
        t0 = db_now(environment)
        run_k6(version, rate, f"{LOAD_S}s", name).communicate()
        if diag:
            diag.finish(since)
        t1 = db_now(environment)
        drain(environment, t0, t1)
        tdrain = db_now(environment)
        if stats_before:
            time.sleep(2)                                       # backend statistics are flushed every ~1 s
            write_db_stats(environment, policy, rep, rate, stats_before, db_stats(environment), t0, t1)
        sampler.phase = None
        collect(environment, policy, rep, "load", rate, t0, t1, tdrain, name, sampler, phase)
        time.sleep(5)


def failmix(environment, policy, rep, version, dests, block, sampler):
    # ---- failure mix: 20 % fraud (10 of 50 recipients blocklisted) + 10 % insufficient funds, 20 transfers/s
    block(dests[:10], True)
    name = f"{policy}_r{rep}_failmix"
    sampler.phase = "failmix"
    t0 = db_now(environment)
    run_k6(version, 20, f"{LOAD_S}s", name, funds_fail=0.1).communicate()
    t1 = db_now(environment)
    drain(environment, t0, t1)
    tdrain = db_now(environment)
    sampler.phase = None
    collect(environment, policy, rep, "failmix", 20, t0, t1, tdrain, name, sampler, "failmix")
    block(dests[:10], False)
    time.sleep(5)


def mixed(environment, policy, rep, version, dests, fresh, block, sampler):
    # ---- buckets with different risk at once: 70 % 1.00 UAH to known recipients (2 % refusals, bucket lt1k|known),
    # 30 % 15 000 UAH to new recipients (40 % of them blocklisted, bucket 10k-50k|new)
    block(dests[:1], True)
    # refusing recipients alternate with the rest (i mod 5 < 2): the bucket's refusal share is constant over the run
    block([account for index, account in enumerate(fresh) if index % 5 < round(5 * MIXED_NEW_REJECT)], True)
    name = f"{policy}_r{rep}_mixed"
    sampler.phase = "mixed"
    t0 = db_now(environment)
    run_k6(version, MIXED_RATE, f"{MIXED_S}s", name, mode="mixed").communicate()
    t1 = db_now(environment)
    drain(environment, t0, t1)
    tdrain = db_now(environment)
    sampler.phase = None
    collect(environment, policy, rep, "mixed", MIXED_RATE, t0, t1, tdrain, name, sampler, "mixed")
    block(dests[:1], False)


def finish_session(environment, policy, rep):
    # JFR profiles (PROFILE_JFR_OPTS with dumponexit=true,filename=/tmp/profile.jfr): a graceful stop writes the recording,
    # and the file is copied out of the stopped container before it is removed
    for service in filter(None, os.environ.get("JFR_SERVICES", "").split(",")):
        dc(environment, "stop", "-t", "60", service)
        dc(environment, "cp", f"{service}:/tmp/profile.jfr", os.path.join(RES, "raw", f"profile_{policy}_{service}.jfr"))
    copy_csv(environment, "transfer-db", "SELECT id, saga_version, saga_mode, status, reason, created_at, completed_at, risk_bucket, "
             "risk_estimate, decision_reason, fraud_outcome, funds_outcome FROM transfers ORDER BY created_at",
             os.path.join(RES, "raw", f"transfers_{policy}_r{rep}.csv"))
    errors = {service: sum(1 for line in dc(environment, "logs", "--no-color", service).stdout.splitlines() if " ERROR " in line)
              for service in ["api-gateway", "account-service", "transfer-service", "transaction-service", "fraud-service"]}
    # Kafka consumer-group rebalances seen by the services: "partitions assigned" is logged once per consumer at start
    # and again at every rebalance that gives it partitions; "partitions revoked" when it loses some
    rebalances = {}
    for service in ["account-service", "transfer-service", "fraud-service"]:
        lines = dc(environment, "logs", "--no-color", service).stdout.splitlines()
        rebalances[f"{service}_assigned"] = sum(1 for line in lines if "partitions assigned" in line)
        rebalances[f"{service}_revoked"] = sum(1 for line in lines if "partitions revoked" in line)
    money = money_invariant(environment)
    append_csv("sessions.csv", {"policy": policy, "rep": rep, "money_balance_minus_deposits": money[0],
                                "reservations_left": money[1], "money_in_transit": money[2], "errors": json.dumps(errors)})
    append_csv("rebalances.csv", {"policy": policy, "rep": rep, **rebalances})
    log(f"=== {policy} rep {rep}: done; money diff={money}; errors={errors}")
    if SAVE_LOGS:
        save_logs(environment, f"{policy}_r{rep}")
    dc(environment, "--profile", "apps", "down", "-v")


def main():
    reps = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    for folder in ("k6", "raw", "done"):
        os.makedirs(os.path.join(RES, folder), exist_ok=True)
    for rep in range(1, reps + 1):
        for policy, version, penv in POLICIES:
            if policy not in ONLY:
                continue
            marker = os.path.join(RES, "done", f"{policy}_r{rep}")
            if os.path.exists(marker):
                continue
            try:
                session(policy, version, penv, rep)
            except Exception:
                # keep what explains the failure, then leave no stack behind for the next session
                folder = save_logs(env(penv), f"{policy}_r{rep}_failed")
                log(f"=== {policy} rep {rep}: FAILED, logs and container states in {folder}")
                dc(env(penv), "--profile", "apps", "down", "-v")
                raise
            open(marker, "w").close()
    dc(env({}), "--profile", "apps", "down", "-v", "--rmi", "local")
    # --rmi local keeps images compose built under the project name (bank-exp-<service>:latest): remove them explicitly
    images = subprocess.run(["docker", "images", "--format", "{{.Repository}}", "--filter", f"reference={PROJECT}-*"],
                            capture_output=True, text=True).stdout.split()
    if images:
        subprocess.run(["docker", "image", "rm", *images], capture_output=True)
    log("all sessions done")


if __name__ == "__main__":
    main()
