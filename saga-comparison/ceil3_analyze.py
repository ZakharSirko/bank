"""Підйом стелі, етап 3: трасування 10 %, покрокові логи DEBUG, fillfactor; порівняння з R3 (етап 2).

python saga-comparison/ceil3_analyze.py  ->  results-ceil3/ceil3.md, results-ceil3/charts/*.png
Вхід:
  R3      results-ceil2/r3      - етап 2 (DEFERRED + бюджет 8), трасування 100 %, INFO-логи; 2 повторення
  R4      results-ceil3/final   - етап 3 з поточними типовими значеннями
  A/B     results-ceil3/trace-100, trace-10   - v3: та сама збірка, трасування 100 % проти 10 %
  WAL     results-ceil3/diag-wal, diag-wal-ff - WAL на запит до і після fillfactor (v3, 500/с)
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


def read(d, name):
    p = os.path.join(d, name)
    return pd.read_csv(p) if os.path.exists(p) else pd.DataFrame()


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    out.append("")


def fmt(x, d=0):
    return "—" if x is None or pd.isna(x) else f"{x:.{d}f}"


r3, r4 = read(R3, "runs.csv"), read(R4, "runs.csv")

# ---- стеля: R3 - середнє двох повторень стелі кожного повторення; R4 - одне повторення
out.append("## Стеля пропускної здатності, переказів/с\n")
rows = []
for p in ORDER:
    c3 = r3[r3["policy"] == p].groupby("rep")["throughput_completed_per_s"].max()
    d4 = r4[r4["policy"] == p]
    best = d4.sort_values("throughput_completed_per_s").iloc[-1] if not d4.empty else None
    c4 = best["throughput_completed_per_s"] if best is not None else None
    rows.append([NAME[p], f"{fmt(c3.mean(), 1)} ({' / '.join(fmt(c, 1) for c in c3)})",
                 f"**{fmt(c4, 1)}** (при {int(best['rate'])}/с)" if best is not None else "—",
                 f"{100 * (c4 / c3.mean() - 1):+.0f} %" if best is not None else "—"])
table(["Версія", "R3: середнє (повт. 1 / 2)", "R4", "Зміна"], rows)

# ---- за рівнями
out.append("**За рівнями навантаження** (R3 - середнє двох повторень; завершено/с; p50 / p95, мс; 429; CPU сума, %):\n")
rows = []
for p in ORDER:
    for rate in (400, 500, 600, 700):
        a = r3[(r3["policy"] == p) & (r3["rate"] == rate)]
        b = r4[(r4["policy"] == p) & (r4["rate"] == rate)]
        def cell(d, col, k=1.0, dd=0):
            return fmt(d[col].mean() * k, dd) if not d.empty else "—"
        rows.append([NAME[p], rate,
                     f"{cell(a, 'throughput_completed_per_s', dd=1)} → {cell(b, 'throughput_completed_per_s', dd=1)}",
                     f"{cell(a, 'e2e_p50_ms')} / {cell(a, 'e2e_p95_ms')} → {cell(b, 'e2e_p50_ms')} / {cell(b, 'e2e_p95_ms')}",
                     f"{cell(a, 'http_error_share', 100)} → {cell(b, 'http_error_share', 100)} %",
                     f"{cell(a, 'cpu_total_pct')} → {cell(b, 'cpu_total_pct')}"])
table(["Версія", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429", "CPU сума, %"], rows)

# ---- CPU на переказ
rows = []
for p in ORDER:
    for rate in (400, 500):
        a = r3[(r3["policy"] == p) & (r3["rate"] == rate)]
        b = r4[(r4["policy"] == p) & (r4["rate"] == rate)]
        ca = (a["cpu_total_pct"] * 10 / a["throughput_completed_per_s"]).mean() if not a.empty else None
        cb = (b["cpu_total_pct"] * 10 / b["throughput_completed_per_s"]).mean() if not b.empty else None
        rows.append([NAME[p], rate, f"{fmt(ca, 1)} → {fmt(cb, 1)}"])
out.append("**CPU усіх контейнерів на один завершений переказ, мс** (R3 → R4):\n")
table(["Версія", "Навантаження/с", "CPU-мс на переказ"], rows)

# ---- інваріант
out.append("**Інваріант грошей R4** (баланси + незгорнуті − депозити; активних резервів):\n")
table(["Версія", "Різниця", "Резервів", "ERROR у логах"],
      [[NAME.get(r["policy"], r["policy"]), r["money_balance_minus_deposits"], r["reservations_left"], r["errors"]]
       for _, r in read(R4, "sessions.csv").iterrows()])

# ---- A/B трасування (v3)
ab = []
for tag, d in (("100 %", "trace-100"), ("10 %", "trace-10")):
    x = read(os.path.join(OUT, d), "runs.csv")
    for _, r in x[x["rate"] >= 500].iterrows():
        ab.append([tag, int(r["rate"]), fmt(r["throughput_completed_per_s"], 1), f"{fmt(r['e2e_p50_ms'])} / {fmt(r['e2e_p95_ms'])}",
                   fmt(100 * r["http_error_share"], 1) + " %", fmt(r["cpu_total_pct"]),
                   fmt(r["cpu_total_pct"] * 10 / r["throughput_completed_per_s"], 1)])
if ab:
    out.append("## A/B трасування (v3 RASS-TS, та сама збірка, 1 повторення)\n")
    table(["Трасування", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429", "CPU сума, %", "CPU-мс на переказ"], ab)

# ---- WAL на запит до/після fillfactor
for db in ("transfer-db", "account-db"):
    frames = []
    for tag, d in (("до", "diag-wal"), ("fillfactor 70", "diag-wal-ff")):
        p = os.path.join(OUT, d, "raw", f"statements_v3-adaptive-thompson_{db}_load500.csv")
        if not os.path.exists(p):
            continue
        s = pd.read_csv(p)
        s["k"] = s["query"].str[:70]
        g = s.groupby("k")[["wal_bytes", "calls"]].sum()
        frames.append((g["wal_bytes"] / g["calls"]).rename(tag))
    if len(frames) == 2:
        t = pd.concat(frames, axis=1).dropna().sort_values("до", ascending=False).head(6)
        out.append(f"**WAL на виклик запиту, байт ({db}, v3 при 500/с)**:\n")
        table(["Запит", "до", "fillfactor 70"], [["`" + k.replace("|", "/") + "`", fmt(r["до"]), fmt(r["fillfactor 70"])]
                                                for k, r in t.iterrows()])
rows = []
for tag, d in (("до fillfactor", "diag-wal"), ("fillfactor 70", "diag-wal-ff"), ("R4 (усі зміни)", "final")):
    x = read(os.path.join(OUT, d), "diag_dbstats.csv")
    for _, r in x[(x["rate"] == 500)].iterrows():
        rows.append([tag, NAME.get(r["policy"], r["policy"]), r["db"], fmt(r["commits_per_transfer"], 2),
                     fmt(r["rows_inserted_per_transfer"], 1), fmt(r["rows_updated_per_transfer"], 1),
                     fmt(r["wal_bytes_per_transfer"] / 1024, 1), fmt(r["wal_syncs_per_transfer"], 2)])
if rows:
    out.append("**Витрати БД на переказ при 500/с** (різниця лічильників pg_stat_database і pg_stat_wal за фазу / переказів):\n")
    table(["Серія", "Версія", "БД", "Коміти", "Вставлено рядків", "Оновлено рядків", "WAL, КБ", "fsync WAL"], rows)


# ---- очікування при 500/с (R4)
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
    for (p, db), g in act[act["rate"] == 500].groupby(["policy", "db"]):
        n = samples[(samples["policy"] == p) & (samples["db"] == db) & (samples["rate"] == 500)]["sample"].nunique() or 1
        for _, r in g.iterrows():
            k = activity_class(str(r["state"]), str(r["wait_event_type"]), str(r["wait_event"]))
            if k:
                agg[(p, db, k)] += r["count"] / n
                keys.add(k)
    cols = [(p, db) for db in ("transfer-db", "account-db") for p in ORDER]
    out.append("## Чого чекають з'єднання БД у R4 (500/с; середнє за зразок)\n")
    table(["Стан / очікування"] + [f"{db}, {NAME[p]}" for p, db in cols],
          [[k] + [fmt(agg.get((p, db, k), 0), 1) for p, db in cols] for k in sorted(keys)])

# ---- CPU за контейнерами при 500/с
res3, res4 = read(R3, "resources.csv"), read(R4, "resources.csv")
rows = []
for c in ["transfer-service", "transfer-db", "account-service", "account-db", "fraud-service", "fraud-db", "kafka",
          "api-gateway", "transaction-service", "jaeger"]:
    row = [c]
    for p in ORDER:
        a = res3[(res3["policy"] == p) & (res3["rate"] == 500) & (res3["container"] == c)]["cpu_avg_pct"].mean()
        b = res4[(res4["policy"] == p) & (res4["rate"] == 500) & (res4["container"] == c)]["cpu_avg_pct"].mean()
        row.append(f"{fmt(a)} → {fmt(b)}")
    rows.append(row)
out.append("**CPU за контейнерами при 500/с, % одного ядра** (R3 → R4):\n")
table(["Контейнер"] + [NAME[p] for p in ORDER], rows)

# ---- графік
fig, axes = plt.subplots(1, 3, figsize=(15, 4.5), sharey=True)
for ax, p in zip(axes, ORDER):
    a = r3[r3["policy"] == p].groupby("rate")["throughput_completed_per_s"].mean()
    b = r4[r4["policy"] == p].set_index("rate")["throughput_completed_per_s"].sort_index()
    ax.plot(a.index, a.values, "--", marker="o", color=COLOR[p], label="R3 (етап 2, середнє 2 повторень)")
    ax.plot(b.index, b.values, "-", marker="o", color=COLOR[p], label="R4 (етап 3)")
    ax.plot([100, 700], [100, 700], ":", color="grey", linewidth=0.8)
    ax.set_title(NAME[p])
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
