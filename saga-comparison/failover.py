"""Failover under load with several replicas (docker-compose.scale.yml): one replica is killed while transfers flow.

Checks that no transfer is lost or applied twice and measures how long the saga needs to recover.
  COMPOSE_FILES=docker-compose.yml,docker-compose.scale.yml SCALE_REPLICAS=2 RESULTS_DIR=results-scale/failover \
  POLICIES=v1,v2,v3-adaptive-thompson KILL=account-service:2 RATE=150 DURATION_S=60 KILL_AT_S=20 \
  CLIENTS=1000 ... (realistic profile, as run_experiments.py) python saga-comparison/failover.py [repeats]
Writes failover.csv (one row per session), failover_timeline.csv (completions per second around the kill),
raw/transfers_*.csv and k6/*.json into RESULTS_DIR.
"""
import os
import statistics
import subprocess
import sys
import threading
import time

import run_experiments as rx

KILL = os.environ.get("KILL", "account-service:2")             # <service>:<replica index>
RATE = int(os.environ.get("RATE", 150))
DURATION_S = int(os.environ.get("DURATION_S", 60))
KILL_AT_S = int(os.environ.get("KILL_AT_S", 20))
# 0: the container stays dead (a replica); > 0: it is started again after that many seconds (a database: shard outage)
DOWN_S = int(os.environ.get("DOWN_S", 0))
RECOVERED_SHARE = 0.8                                           # recovered: completions/s back to 80 % of the pre-kill rate


def timeline(environment, t0, kill_at):
    """Completions per second relative to the kill (second, completed, created)."""
    rows = rx.sql(environment, "transfer-db", f"""
        SELECT s, coalesce(c, 0), coalesce(n, 0) FROM generate_series(-{KILL_AT_S}, {DURATION_S + 60}) s
        LEFT JOIN (SELECT floor(extract(epoch FROM completed_at - '{kill_at}'::timestamptz))::int AS s, count(*) AS c
                   FROM transfers WHERE created_at >= '{t0}' AND completed_at IS NOT NULL GROUP BY 1) done USING (s)
        LEFT JOIN (SELECT floor(extract(epoch FROM created_at - '{kill_at}'::timestamptz))::int AS s, count(*) AS n
                   FROM transfers WHERE created_at >= '{t0}' GROUP BY 1) made USING (s)
        ORDER BY s""")
    return [tuple(int(value) for value in line.split("|")) for line in rows.splitlines() if line]


# Skipped duplicate commands: the processed_messages conflicts of the command consumers (account-saga, fraud-check),
# from the counter bank.messages.duplicates of every replica (the "Duplicate command" log lines these runs counted
# before are at DEBUG since 8b1036e). The same events for commands handled by AccountCommandHandler and FraudCheckService;
# with sharding it also counts duplicates of the cross-shard credit steps (same consumer name), which the log count
# missed, so sharded runs can show more than the earlier series did.
DUPLICATE_CONSUMERS = ("account-saga", "fraud-check")


def duplicate_commands(environment):
    """Sum of bank_messages_duplicates_total{consumer in DUPLICATE_CONSUMERS} over the running replicas."""
    total = 0.0
    for service in ("account-service", "fraud-service"):
        for container in rx.dc(environment, "ps", "-q", service).stdout.split():
            metrics = subprocess.run(["docker", "exec", container, "curl", "-fsS", "http://localhost:9090/actuator/prometheus"],
                                     capture_output=True, text=True).stdout
            for line in metrics.splitlines():
                if line.startswith("bank_messages_duplicates_total{") and any(
                        f'consumer="{consumer}"' in line for consumer in DUPLICATE_CONSUMERS):
                    total += float(line.rsplit(" ", 1)[1])
    return total


def recovery_seconds(series):
    before = [done for second, done, _ in series if -KILL_AT_S + 3 <= second < 0]
    if not before:
        return None, None
    level = statistics.mean(before)
    after = [(second, done) for second, done, _ in series if second >= 0]
    dip = min((done for second, done in after if second < 30), default=level)
    for index in range(len(after) - 2):
        if all(done >= RECOVERED_SHARE * level for _, done in after[index:index + 3]):
            return after[index][0], round(dip / level, 3) if level else None
    return None, round(dip / level, 3) if level else None


def session(policy, version, policy_env, rep):
    environment = rx.env(policy_env)
    service, replica = KILL.split(":")
    container = f"{rx.PROJECT}-{service}-{replica}"
    rx.log(f"=== failover {policy} rep {rep}: kill {container} at {KILL_AT_S} s of {DURATION_S} s at {RATE}/s")
    rx.dc(environment, "--profile", "apps", "down", "-v")
    rx.dc(environment, "--profile", "apps", "up", "-d", "--build", "--wait", "--wait-timeout", "400", check=True)
    c2, op = rx.token("client2"), rx.token("operator")
    rx.realistic_setup(environment, version, c2, op)

    name = f"failover_{policy}_r{rep}_{service}-{replica}"
    duplicates_before = duplicate_commands(environment)
    t0 = rx.db_now(environment)
    k6 = rx.run_k6(version, RATE, f"{DURATION_S}s", name)
    time.sleep(KILL_AT_S)
    kill_at = rx.db_now(environment)
    subprocess.run(["docker", "kill", container], capture_output=True)
    if DOWN_S > 0:
        threading.Timer(DOWN_S, lambda: subprocess.run(["docker", "start", container], capture_output=True)).start()
    k6.communicate()
    t1 = rx.db_now(environment)
    still_open = rx.drain(environment, t0, t1, limit=300)

    window = f"created_at >= '{t0}' AND created_at < '{t1}'"
    counts = dict(line.split("|") for line in rx.sql(environment, "transfer-db",
                  f"SELECT status, count(*) FROM transfers WHERE {window} GROUP BY 1").splitlines() if line)
    completed = rx.sql(environment, "transfer-db", f"SELECT id FROM transfers WHERE {window} AND status = 'COMPLETED'").split()
    others = rx.sql(environment, "transfer-db", f"SELECT id FROM transfers WHERE {window} AND status <> 'COMPLETED'").split()
    stats = rx.sql(environment, "transfer-db", f"""
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)),
               percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)),
               max(extract(epoch FROM completed_at - created_at)) FILTER (WHERE created_at BETWEEN '{kill_at}'::timestamptz - interval '10 s'
                                                                         AND '{kill_at}'::timestamptz + interval '20 s')
        FROM transfers WHERE {window} AND status = 'COMPLETED'""").split("|")

    # ledger: a completed transfer has exactly one debit and one credit (applied or pending), any other none
    # (over all shards: a transfer's debit and credit may be booked in different databases)
    entries = {}
    for account_db in rx.ACCOUNT_DBS:
        for line in rx.sql(environment, account_db, "SELECT transfer_id, direction, count(*) FROM ledger_entries "
                                                    "WHERE transfer_id IS NOT NULL GROUP BY 1, 2").splitlines():
            transfer_id, direction, count = line.split("|")
            entries[(transfer_id, direction)] = entries.get((transfer_id, direction), 0) + int(count)
    wrong_completed = sum(1 for tid in completed
                          if entries.get((tid, "DEBIT"), 0) != 1 or entries.get((tid, "CREDIT"), 0) != 1)
    booked_not_completed = sum(1 for tid in others if entries.get((tid, "DEBIT"), 0) or entries.get((tid, "CREDIT"), 0))
    money = rx.money_invariant(environment)
    # a replica killed and not restarted takes its counts with it (a lower bound then)
    duplicates_skipped = round(duplicate_commands(environment) - duplicates_before)
    errors = {svc: sum(1 for line in rx.dc(environment, "logs", "--no-color", svc).stdout.splitlines() if " ERROR " in line)
              for svc in ("api-gateway", "account-service", "transfer-service", "fraud-service")}
    k6 = rx.k6_result(name)

    series = timeline(environment, t0, kill_at)
    recovered_s, dip = recovery_seconds(series)
    for second, done, made in series:
        rx.append_csv("failover_timeline.csv", {"policy": policy, "rep": rep, "killed": f"{service}-{replica}",
                                                "second": second, "completed": done, "created": made})
    row = {"policy": policy, "rep": rep, "replicas": os.environ.get("SCALE_REPLICAS", "2"), "killed": f"{service}-{replica}",
           "rate": RATE, "transfers": sum(int(value) for value in counts.values()),
           "completed": int(counts.get("COMPLETED", 0)), "statuses": ";".join(f"{k}={v}" for k, v in sorted(counts.items())),
           "unsettled_after_drain": still_open, "completed_with_wrong_ledger": wrong_completed,
           "booked_but_not_completed": booked_not_completed, "money_balance_minus_deposits": money[0],
           "reservations_left": money[1], "money_in_transit": money[2], "down_s": DOWN_S,
           "duplicate_commands_skipped": duplicates_skipped,
           "duplicates_source": "metric bank.messages.duplicates{consumer=account-saga|fraud-check}",
           "http_accepted": k6.get("accepted"), "http_failed_share": k6.get("failedShare"),
           "e2e_p50_ms": round(float(stats[0]) * 1000, 1) if stats[0] else None,
           "e2e_p95_ms": round(float(stats[1]) * 1000, 1) if stats[1] else None,
           "max_e2e_around_kill_ms": round(float(stats[2]) * 1000, 1) if stats[2] else None,
           "recovered_after_s": recovered_s, "throughput_dip_share": dip, "errors": errors}
    rx.append_csv("failover.csv", row)
    rx.copy_csv(environment, "transfer-db", f"SELECT id, saga_version, saga_mode, status, reason, created_at, completed_at "
                                            f"FROM transfers WHERE {window} ORDER BY created_at",
                os.path.join(rx.RES, "raw", f"transfers_{name}.csv"))
    rx.log(f"=== {policy}: {row['statuses']}; wrong ledger {wrong_completed}, booked w/o completion {booked_not_completed}, "
           f"money {money}, recovered after {recovered_s} s, dip {dip}, duplicates skipped {duplicates_skipped}")
    rx.save_logs(environment, name)  # the killed container's last lines and the survivors' takeover
    rx.dc(environment, "--profile", "apps", "down", "-v")


def main():
    reps = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    for folder in ("k6", "raw", "done"):
        os.makedirs(os.path.join(rx.RES, folder), exist_ok=True)
    for rep in range(1, reps + 1):
        for policy, version, policy_env in rx.POLICIES:
            if policy not in rx.ONLY:
                continue
            marker = os.path.join(rx.RES, "done", f"failover_{policy}_{KILL.replace(':', '-')}_r{rep}")
            if os.path.exists(marker):
                continue
            try:
                session(policy, version, policy_env, rep)
            except Exception:
                folder = rx.save_logs(rx.env(policy_env), f"failover_{policy}_r{rep}_failed")
                rx.log(f"=== failover {policy} rep {rep}: FAILED, logs and container states in {folder}")
                rx.dc(rx.env(policy_env), "--profile", "apps", "down", "-v")
                raise
            open(marker, "w").close()
    rx.log("failover sessions done")


if __name__ == "__main__":
    main()
