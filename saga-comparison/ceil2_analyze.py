"""Серії підйому стелі, етап 2: реалістичний профіль, бюджет рахунків пачки, відкладені зарахування.

python saga-comparison/ceil2_analyze.py  ->  results-ceil2/ceil2.md (таблиці для звіту), results-ceil2/charts/*.png
Серії (кожна - тека run_experiments.py):
  R0  results-ceil/s1000 + s1000-high  - попередній профіль (1 клієнт, 1000 відправників, 50 отримувачів), DIRECT
  R1  results-ceil2/r1  - реалістичний профіль, поточна поведінка (DIRECT, без бюджету)
  R2  results-ceil2/r2  - + бюджет рахунків пачки
  R3  results-ceil2/r3  - + відкладені зарахування (DEFERRED)
"""
import os
import re
from collections import Counter, defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "results-ceil2")
CH = os.path.join(OUT, "charts")
os.makedirs(CH, exist_ok=True)
SERIES = [
    ("R0", "попередній профіль", [os.path.join(HERE, "results-ceil", "s1000"), os.path.join(HERE, "results-ceil", "s1000-high")]),
    ("R1", "реалістичний, DIRECT", [os.path.join(OUT, "r1")]),
    ("R2", "+ бюджет пачки", [os.path.join(OUT, "r2")]),
    ("R3", "+ DEFERRED", [os.path.join(OUT, "r3")]),
]
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive-thompson": "v3 RASS-TS"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive-thompson": "#2ca02c"}
STYLE = {"R0": ":", "R1": "--", "R2": "-.", "R3": "-"}
DIAG = "v3-adaptive-thompson"
DIAG_RATE = 500

out = []


def read_all(dirs, name):
    frames = [pd.read_csv(os.path.join(d, name)) for d in dirs if os.path.exists(os.path.join(d, name))]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    out.append("")


def fmt(x, d=0):
    return "—" if x is None or pd.isna(x) else f"{x:.{d}f}"


runs = {}
all_reps = {}
for key, label, dirs in SERIES:
    df = read_all(dirs, "runs.csv")
    all_reps[key] = df
    if not df.empty:
        # основні таблиці - перше повторення (R2 має лише його); R0: рівні 400-600 - з окремої сесії s1000-high
        df = df[df["rep"] == 1].drop_duplicates(subset=["policy", "rate"], keep="first")
    runs[key] = df

# ---- стеля
out.append("## Стеля пропускної здатності, переказів/с (найбільше «завершено/с» серед рівнів)\n")
rows = []
for p in ORDER:
    row = [NAME[p]]
    for key, _, _ in SERIES:
        d = runs[key]
        d = d[d["policy"] == p] if not d.empty else d
        if d.empty:
            row.append("—")
            continue
        best = d.sort_values("throughput_completed_per_s").iloc[-1]
        row.append(f"**{fmt(best['throughput_completed_per_s'], 1)}** (при {int(best['rate'])}/с)")
    rows.append(row)
table(["Версія"] + [f"{k}: {label}" for k, label, _ in SERIES], rows)

# ---- повторення: стеля кожного повторення, середнє і розкид
rep_rows, rate_rows = [], []
for key, label, _ in SERIES:
    d = all_reps[key]
    if d.empty or d["rep"].nunique() < 2:
        continue
    for p in ORDER:
        dp = d[d["policy"] == p]
        if dp.empty:
            continue
        ceilings = dp.groupby("rep")["throughput_completed_per_s"].max()
        rep_rows.append([key, NAME[p], " / ".join(fmt(c, 1) for c in ceilings),
                         f"**{fmt(ceilings.mean(), 1)}**", f"{fmt(ceilings.max() - ceilings.min(), 1)} "
                         f"({fmt(100 * (ceilings.max() - ceilings.min()) / ceilings.mean(), 0)} %)"])
        for r, g in dp[dp["rate"] >= 300].groupby("rate"):
            rate_rows.append([key, NAME[p], int(r), " / ".join(fmt(x, 1) for x in g.sort_values("rep")["throughput_completed_per_s"]),
                              fmt(g["throughput_completed_per_s"].mean(), 1),
                              " / ".join(fmt(x) for x in g.sort_values("rep")["e2e_p95_ms"]),
                              " / ".join(fmt(100 * x, 0) + " %" for x in g.sort_values("rep")["http_error_share"])])
if rep_rows:
    out.append("## Два повторення: стеля (найбільше «завершено/с» кожного повторення)\n")
    table(["Серія", "Версія", "Повторення 1 / 2", "Середнє", "Розкид (max − min)"], rep_rows)
    out.append("**За рівнями, обидва повторення** (завершено/с; p95, мс; частка 429 — повторення 1 / 2):\n")
    table(["Серія", "Версія", "Навантаження/с", "Завершено/с", "Середнє", "p95, мс", "429"], rate_rows)

# ---- за рівнями
out.append("**За рівнями навантаження** (завершено/с; p50 / p95, мс; частка 429):\n")
rows = []
for p in ORDER:
    for key, label, _ in SERIES:
        d = runs[key]
        if d.empty:
            continue
        for _, r in d[(d["policy"] == p) & (d["rate"] >= 300)].sort_values("rate").iterrows():
            rows.append([NAME[p], key, int(r["rate"]), fmt(r["throughput_completed_per_s"], 1),
                         f"{fmt(r['e2e_p50_ms'])} / {fmt(r['e2e_p95_ms'])}", fmt(100 * (r["http_error_share"] or 0), 1) + " %",
                         fmt(r["cpu_total_pct"])])
table(["Версія", "Серія", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429", "CPU сума, %"], rows)

# ---- інваріант
out.append("**Інваріант грошей після кожної сесії** (баланси + незгорнуті зарахування − депозити; активних резервів):\n")
rows = []
for key, _, dirs in SERIES[1:]:
    s = read_all(dirs, "sessions.csv")
    for _, r in s.iterrows():
        rows.append([key, NAME.get(r["policy"], r["policy"]), r["rep"], r["money_balance_minus_deposits"], r["reservations_left"],
                     r["errors"]])
table(["Серія", "Версія", "Повторення", "Різниця", "Резервів", "ERROR у логах"], rows)

# ---- CPU за контейнерами при 500/с
rows = []
containers = ["transfer-service", "transfer-db", "account-service", "account-db", "fraud-service", "fraud-db", "kafka",
              "api-gateway", "keycloak"]
for c in containers:
    row = [c]
    for key, _, dirs in SERIES:
        res = read_all(dirs, "resources.csv")
        if res.empty:
            row.append("—")
            continue
        vals = [res[(res["policy"] == p) & (res["rate"] == DIAG_RATE) & (res["container"] == c)]["cpu_avg_pct"].mean()
                for p in ORDER]
        row.append(" / ".join(fmt(v) for v in vals))
    rows.append(row)
out.append(f"**CPU за контейнерами при {DIAG_RATE}/с, % одного ядра** (v1 / v2 / v3):\n")
table(["Контейнер"] + [k for k, _, _ in SERIES], rows)

# ---- графік
fig, axes = plt.subplots(1, 3, figsize=(15, 4.5), sharey=True)
for ax, p in zip(axes, ORDER):
    for key, label, _ in SERIES:
        d = runs[key]
        d = d[d["policy"] == p].sort_values("rate") if not d.empty else d
        if not d.empty:
            ax.plot(d["rate"], d["throughput_completed_per_s"], STYLE[key], marker="o", color=COLOR[p], label=f"{key}: {label}")
    ax.plot([100, 600], [100, 600], ":", color="grey", linewidth=0.8)
    ax.set_title(NAME[p])
    ax.set_xlabel("Навантаження, переказів/с")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=7)
axes[0].set_ylabel("Завершено переказів/с")
fig.tight_layout()
fig.savefig(os.path.join(CH, "ceil2_throughput.png"), dpi=150)
plt.close(fig)

# ---- профіль: кошики RASS і частка спекуляцій (v3, із сирих переказів)
rows = []
for key, _, dirs in SERIES:
    for d in dirs:
        p = os.path.join(d, "raw", f"transfers_{DIAG}_r1.csv")
        if not os.path.exists(p):
            continue
        t = pd.read_csv(p)
        t = t[t["risk_bucket"].notna()]
        if t.empty:
            continue
        mix = t["risk_bucket"].value_counts(normalize=True)
        spec = (t["saga_mode"] == "SPECULATIVE").mean()
        rows.append([key, len(t), "; ".join(f"{b} {100 * v:.0f} %" for b, v in mix.items()), f"{100 * spec:.0f} %"])
if rows:
    out.append("**Профіль переказів v3: кошики ризику RASS і частка спекулятивних саг** (усі перекази сесії):\n")
    table(["Серія", "Переказів", "Кошики", "Спекулятивних"], rows)


# ---- діагностика при DIAG_RATE
def activity_class(state, wtype, wevent):
    if state == "idle":
        return "idle (вільні з'єднання пулу)"
    if state.startswith("idle in transaction"):
        return "idle in transaction"
    if wtype == "Lock":
        return "Lock (замок рядка)"
    if wevent in ("WALWrite", "WALSync"):
        return "WALWrite / WALSync (скидання WAL)"
    if wtype == "CPU":
        return "active: виконання (CPU)"
    return f"{wtype}: {wevent}"


chart = {}
for key, _, dirs in SERIES:
    for d in dirs:
        act, samples = read_all([d], "diag_activity.csv"), read_all([d], "diag_samples.csv")
        if act.empty or DIAG_RATE not in set(act["rate"]):
            continue
        act, samples = act[act["rate"] == DIAG_RATE], samples[samples["rate"] == DIAG_RATE]
        for db in ("account-db", "transfer-db"):
            n = samples[samples["db"] == db]["sample"].nunique() or 1
            agg = defaultdict(float)
            for _, r in act[act["db"] == db].iterrows():
                agg[activity_class(str(r["state"]), str(r["wait_event_type"]), str(r["wait_event"]))] += r["count"] / n
            chart[(key, db)] = agg
keys = sorted({k for v in chart.values() for k in v}, key=lambda k: (k.startswith("idle ("), k))
cols = [(k, db) for db in ("account-db", "transfer-db") for k, _, _ in SERIES if (k, db) in chart]
if cols:
    out.append(f"## Чого чекають з'єднання БД ({NAME[DIAG]}, {DIAG_RATE}/с)\n")
    table(["Стан / очікування"] + [f"{db}, {k}" for k, db in cols], [[k] + [fmt(chart[c].get(k, 0), 1) for c in cols] for k in keys])

for db in ("account-db", "transfer-db"):
    rows = []
    for key, _, dirs in SERIES:
        for d in dirs:
            p = os.path.join(d, "raw", f"statements_{DIAG}_{db}_load{DIAG_RATE}.csv")
            if os.path.exists(p):
                for _, r in pd.read_csv(p).head(4).iterrows():
                    rows.append([key, r["calls"], fmt(r["total_ms"]), fmt(r["mean_ms"], 2),
                                 "`" + str(r["query"])[:90].replace("|", "/") + "`"])
    if rows:
        out.append(f"Найдорожчі запити {db} за фазу {DIAG_RATE}/с (pg_stat_statements; час включає очікування замків):\n")
        table(["Серія", "Викликів", "Сумарно, мс", "Середнє, мс", "Запит"], rows)


def thread_class(state, frames):
    text = "\n".join(frames)
    if "HikariPool.getConnection" in text:
        return "чекає з'єднання з пулу"
    if "org.postgresql" in text:
        return "чекає PostgreSQL"
    if re.search(r"Consumer\.poll|ConsumerNetworkClient\.poll", text):
        return "Kafka poll"
    if "CompletableFuture" in text:
        return "чекає підтвердження Kafka"
    if state == "BLOCKED":
        return "заблокований монітором JVM"
    if state in ("WAITING", "TIMED_WAITING"):
        return "простоює"
    return "виконує код (CPU)"


def parse_dumps(path):
    dumps, thread = [], None
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f.read().splitlines():
            if line.startswith("Full thread dump"):
                dumps.append([])
                continue
            if not dumps:
                continue
            m = re.match(r'^"([^"]+)"', line)
            if m:
                thread = {"name": m.group(1), "state": "", "frames": []}
                dumps[-1].append(thread)
            elif thread and "java.lang.Thread.State:" in line:
                thread["state"] = line.split("State:")[1].strip().split()[0]
            elif thread and line.strip().startswith("at "):
                thread["frames"].append(line.strip())
    return dumps


rows = []
for key, _, dirs in SERIES:
    for d in dirs:
        for service in ("transfer-service", "account-service"):
            p = os.path.join(d, "raw", f"threads_{DIAG}_{service}_load{DIAG_RATE}.txt")
            if not os.path.exists(p):
                continue
            dumps = parse_dumps(p)
            c, total = Counter(), 0
            for dump in dumps:
                for t in dump:
                    if re.search(r"-C-\d+$", t["name"]):
                        c[thread_class(t["state"], t["frames"])] += 1
                        total += 1
            if total:
                rows.append([key, service, len(dumps), "; ".join(f"{k} {100 * v / total:.0f} %" for k, v in c.most_common())])
if rows:
    out.append(f"Споживачі Kafka сервісів ({NAME[DIAG]}, {DIAG_RATE}/с; знімки kill -3):\n")
    table(["Серія", "Сервіс", "Знімків", "Розподіл станів"], rows)

text = "\n".join(out)
open(os.path.join(OUT, "ceil2.md"), "w", encoding="utf-8").write(text)
print(text)
