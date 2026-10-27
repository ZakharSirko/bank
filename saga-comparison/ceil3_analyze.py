"""Ceiling, stage 3: 10 % tracing, step logs at DEBUG, fillfactor; compared with R3 (stage 2).

python saga-comparison/ceil3_analyze.py  ->  results-ceil3/ceil3.md, results-ceil3/charts/*.png
Input:
  R3      results-ceil2/r3      - stage 2 (DEFERRED + budget 8), 100 % tracing, INFO logs; 2 repeats
  R4      results-ceil3/final   - stage 3 with the current defaults
  A/B     results-ceil3/trace-100, trace-10   - v3: same build, 100 % vs 10 % tracing
  WAL     results-ceil3/diag-wal, diag-wal-ff - WAL per statement before and after fillfactor (v3, 500/s)
"""
import os
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "results-ceil3")
CH = os.path.join(OUT, "charts")
os.makedirs(CH, exist_ok=True)
R3 = os.path.join(HERE, "results-ceil2", "r3")
R4 = os.path.join(OUT, "final")
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive-thompson": "v3 RASS-TS"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive-thompson": "#2ca02c"}

out = []


def read(folder, name):
    path = os.path.join(folder, name)
    return pd.read_csv(path) if os.path.exists(path) else pd.DataFrame()


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


def fmt(value, digits=0):
    return "—" if value is None or pd.isna(value) else f"{value:.{digits}f}"


r3, r4 = read(R3, "runs.csv"), read(R4, "runs.csv")

# ---- ceiling: R3 is the mean of two repeats' ceilings; R4 is one repeat
out.append("## Стеля пропускної здатності, переказів/с\n")
rows = []
for policy in ORDER:
    c3 = r3[r3["policy"] == policy].groupby("rep")["throughput_completed_per_s"].max()
    d4 = r4[r4["policy"] == policy]
    best = d4.sort_values("throughput_completed_per_s").iloc[-1] if not d4.empty else None
    c4 = best["throughput_completed_per_s"] if best is not None else None
    rows.append([NAME[policy], f"{fmt(c3.mean(), 1)} ({' / '.join(fmt(ceiling, 1) for ceiling in c3)})",
                 f"**{fmt(c4, 1)}** (при {int(best['rate'])}/с)" if best is not None else "—",
                 f"{100 * (c4 / c3.mean() - 1):+.0f} %" if best is not None else "—"])
table(["Версія", "R3: середнє (повт. 1 / 2)", "R4", "Зміна"], rows)

# ---- per load level
out.append("**За рівнями навантаження** (R3 - середнє двох повторень; завершено/с; p50 / p95, мс; 429; CPU сума, %):\n")
rows = []
for policy in ORDER:
    for rate in (400, 500, 600, 700):
        before = r3[(r3["policy"] == policy) & (r3["rate"] == rate)]
        after = r4[(r4["policy"] == policy) & (r4["rate"] == rate)]
        def cell(frame, col, scale=1.0, dd=0):
            return fmt(frame[col].mean() * scale, dd) if not frame.empty else "—"
        rows.append([NAME[policy], rate,
                     f"{cell(before, 'throughput_completed_per_s', dd=1)} → {cell(after, 'throughput_completed_per_s', dd=1)}",
                     f"{cell(before, 'e2e_p50_ms')} / {cell(before, 'e2e_p95_ms')} → {cell(after, 'e2e_p50_ms')} / {cell(after, 'e2e_p95_ms')}",
                     f"{cell(before, 'http_error_share', 100)} → {cell(after, 'http_error_share', 100)} %",
                     f"{cell(before, 'cpu_total_pct')} → {cell(after, 'cpu_total_pct')}"])
table(["Версія", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429", "CPU сума, %"], rows)

# ---- CPU per transfer
rows = []
for policy in ORDER:
    for rate in (400, 500):
        before = r3[(r3["policy"] == policy) & (r3["rate"] == rate)]
        after = r4[(r4["policy"] == policy) & (r4["rate"] == rate)]
        ca = (before["cpu_total_pct"] * 10 / before["throughput_completed_per_s"]).mean() if not before.empty else None
        cb = (after["cpu_total_pct"] * 10 / after["throughput_completed_per_s"]).mean() if not after.empty else None
        rows.append([NAME[policy], rate, f"{fmt(ca, 1)} → {fmt(cb, 1)}"])
out.append("**CPU усіх контейнерів на один завершений переказ, мс** (R3 → R4):\n")
table(["Версія", "Навантаження/с", "CPU-мс на переказ"], rows)

# ---- invariant
out.append("**Інваріант грошей R4** (баланси + незгорнуті − депозити; активних резервів):\n")
table(["Версія", "Різниця", "Резервів", "ERROR у логах"],
      [[NAME.get(row["policy"], row["policy"]), row["money_balance_minus_deposits"], row["reservations_left"], row["errors"]]
       for _, row in read(R4, "sessions.csv").iterrows()])

# ---- tracing A/B (v3)
ab = []
for tag, folder in (("100 %", "trace-100"), ("10 %", "trace-10")):
    frame = read(os.path.join(OUT, folder), "runs.csv")
    for _, record in frame[frame["rate"] >= 500].iterrows():
        ab.append([tag, int(record["rate"]), fmt(record["throughput_completed_per_s"], 1), f"{fmt(record['e2e_p50_ms'])} / {fmt(record['e2e_p95_ms'])}",
                   fmt(100 * record["http_error_share"], 1) + " %", fmt(record["cpu_total_pct"]),
                   fmt(record["cpu_total_pct"] * 10 / record["throughput_completed_per_s"], 1)])
if ab:
    out.append("## A/B трасування (v3 RASS-TS, та сама збірка, 1 повторення)\n")
    table(["Трасування", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429", "CPU сума, %", "CPU-мс на переказ"], ab)

# ---- WAL per statement before/after fillfactor
for db in ("transfer-db", "account-db"):
    frames = []
    for tag, folder in (("до", "diag-wal"), ("fillfactor 70", "diag-wal-ff")):
        path = os.path.join(OUT, folder, "raw", f"statements_v3-adaptive-thompson_{db}_load500.csv")
        if not os.path.exists(path):
            continue
        statements = pd.read_csv(path)
        statements["k"] = statements["query"].str[:70]
        grouped = statements.groupby("k")[["wal_bytes", "calls"]].sum()
        frames.append((grouped["wal_bytes"] / grouped["calls"]).rename(tag))
    if len(frames) == 2:
        top = pd.concat(frames, axis=1).dropna().sort_values("до", ascending=False).head(6)
        out.append(f"**WAL на виклик запиту, байт ({db}, v3 при 500/с)**:\n")
        table(["Запит", "до", "fillfactor 70"], [["`" + statement.replace("|", "/") + "`", fmt(row["до"]), fmt(row["fillfactor 70"])]
                                                for statement, row in top.iterrows()])
rows = []
for tag, folder in (("до fillfactor", "diag-wal"), ("fillfactor 70", "diag-wal-ff"), ("R4 (усі зміни)", "final")):
    frame = read(os.path.join(OUT, folder), "diag_dbstats.csv")
    for _, record in frame[(frame["rate"] == 500)].iterrows():
        rows.append([tag, NAME.get(record["policy"], record["policy"]), record["db"], fmt(record["commits_per_transfer"], 2),
                     fmt(record["rows_inserted_per_transfer"], 1), fmt(record["rows_updated_per_transfer"], 1),
                     fmt(record["wal_bytes_per_transfer"] / 1024, 1), fmt(record["wal_syncs_per_transfer"], 2)])
if rows:
    out.append("**Витрати БД на переказ при 500/с** (різниця лічильників pg_stat_database і pg_stat_wal за фазу / переказів):\n")
    table(["Серія", "Версія", "БД", "Коміти", "Вставлено рядків", "Оновлено рядків", "WAL, КБ", "fsync WAL"], rows)


# ---- waits at 500/s (R4)
def activity_class(state, wtype, wevent):
    if state == "idle":
        return None
    if state.startswith("idle in transaction"):
        return "idle in transaction"
    if wtype == "Lock":
        return "Lock (замок рядка)"
    if wevent in ("WALWrite", "WALSync"):
        return "WALWrite / WALSync"
    if wtype == "CPU":
        return "active: виконання (CPU)"
    return f"{wtype}: {wevent}"


act, samples = read(R4, "diag_activity.csv"), read(R4, "diag_samples.csv")
if not act.empty:
    agg = defaultdict(float)
    keys = set()
    for (policy, db), group in act[act["rate"] == 500].groupby(["policy", "db"]):
        samples_count = samples[(samples["policy"] == policy) & (samples["db"] == db) & (samples["rate"] == 500)]["sample"].nunique() or 1
        for _, record in group.iterrows():
            activity = activity_class(str(record["state"]), str(record["wait_event_type"]), str(record["wait_event"]))
            if activity:
                agg[(policy, db, activity)] += record["count"] / samples_count
                keys.add(activity)
    cols = [(policy, db) for db in ("transfer-db", "account-db") for policy in ORDER]
    out.append("## Чого чекають з'єднання БД у R4 (500/с; середнє за зразок)\n")
    table(["Стан / очікування"] + [f"{db}, {NAME[policy]}" for policy, db in cols],
          [[key] + [fmt(agg.get((policy, db, key), 0), 1) for policy, db in cols] for key in sorted(keys)])

# ---- CPU per container at 500/s
res3, res4 = read(R3, "resources.csv"), read(R4, "resources.csv")
rows = []
for container in ["transfer-service", "transfer-db", "account-service", "account-db", "fraud-service", "fraud-db", "kafka",
          "api-gateway", "transaction-service", "jaeger"]:
    row = [container]
    for policy in ORDER:
        before = res3[(res3["policy"] == policy) & (res3["rate"] == 500) & (res3["container"] == container)]["cpu_avg_pct"].mean()
        after = res4[(res4["policy"] == policy) & (res4["rate"] == 500) & (res4["container"] == container)]["cpu_avg_pct"].mean()
        row.append(f"{fmt(before)} → {fmt(after)}")
    rows.append(row)
out.append("**CPU за контейнерами при 500/с, % одного ядра** (R3 → R4):\n")
table(["Контейнер"] + [NAME[policy] for policy in ORDER], rows)

# ---- chart
fig, axes = plt.subplots(1, 3, figsize=(15, 4.5), sharey=True)
for ax, policy in zip(axes, ORDER):
    before = r3[r3["policy"] == policy].groupby("rate")["throughput_completed_per_s"].mean()
    after = r4[r4["policy"] == policy].set_index("rate")["throughput_completed_per_s"].sort_index()
    ax.plot(before.index, before.values, "--", marker="o", color=COLOR[policy], label="R3 (етап 2, середнє 2 повторень)")
    ax.plot(after.index, after.values, "-", marker="o", color=COLOR[policy], label="R4 (етап 3)")
    ax.plot([100, 700], [100, 700], ":", color="grey", linewidth=0.8)
    ax.set_title(NAME[policy])
    ax.set_xlabel("Навантаження, переказів/с")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
axes[0].set_ylabel("Завершено переказів/с")
fig.tight_layout()
fig.savefig(os.path.join(CH, "ceil3_throughput.png"), dpi=150)
plt.close(fig)

text = "\n".join(out)
open(os.path.join(OUT, "ceil3.md"), "w", encoding="utf-8").write(text)
print(text)
