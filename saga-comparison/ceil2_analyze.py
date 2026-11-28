"""Ceiling series, stage 2: realistic profile, batch account budget, deferred credits.

python saga-comparison/ceil2_analyze.py  ->  results-ceil2/ceil2.md (report tables), results-ceil2/charts/*.png
Series (each a run_experiments.py folder):
  R0  results-ceil/s1000 + s1000-high  - previous profile (1 client, 1000 senders, 50 recipients), DIRECT
  R1  results-ceil2/r1  - realistic profile, behaviour at the time (DIRECT, no budget)
  R2  results-ceil2/r2  - + batch account budget
  R3  results-ceil2/r3  - + deferred credits (DEFERRED)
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
    frames = [pd.read_csv(os.path.join(folder, name)) for folder in dirs if os.path.exists(os.path.join(folder, name))]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


def fmt(value, digits=0):
    return "—" if value is None or pd.isna(value) else f"{value:.{digits}f}"


runs = {}
all_reps = {}
for key, label, dirs in SERIES:
    df = read_all(dirs, "runs.csv")
    all_reps[key] = df
    if not df.empty:
        # main tables use the first repeat (R2 has only that one); R0: levels 400-600 come from the separate session s1000-high
        df = df[df["rep"] == 1].drop_duplicates(subset=["policy", "rate"], keep="first")
    runs[key] = df

# ---- ceiling
out.append("## Стеля пропускної здатності, переказів/с (найбільше «завершено/с» серед рівнів)\n")
rows = []
for policy in ORDER:
    row = [NAME[policy]]
    for key, _, _ in SERIES:
        frame = runs[key]
        frame = frame[frame["policy"] == policy] if not frame.empty else frame
        if frame.empty:
            row.append("—")
            continue
        best = frame.sort_values("throughput_completed_per_s").iloc[-1]
        row.append(f"**{fmt(best['throughput_completed_per_s'], 1)}** (при {int(best['rate'])}/с)")
    rows.append(row)
table(["Версія"] + [f"{key}: {label}" for key, label, _ in SERIES], rows)

# ---- repeats: ceiling per repeat, mean and spread
rep_rows, rate_rows = [], []
for key, label, _ in SERIES:
    frame = all_reps[key]
    if frame.empty or frame["rep"].nunique() < 2:
        continue
    for policy in ORDER:
        dp = frame[frame["policy"] == policy]
        if dp.empty:
            continue
        ceilings = dp.groupby("rep")["throughput_completed_per_s"].max()
        rep_rows.append([key, NAME[policy], " / ".join(fmt(ceiling, 1) for ceiling in ceilings),
                         f"**{fmt(ceilings.mean(), 1)}**", f"{fmt(ceilings.max() - ceilings.min(), 1)} "
                         f"({fmt(100 * (ceilings.max() - ceilings.min()) / ceilings.mean(), 0)} %)"])
        for rate, group in dp[dp["rate"] >= 300].groupby("rate"):
            rate_rows.append([key, NAME[policy], int(rate), " / ".join(fmt(value, 1) for value in group.sort_values("rep")["throughput_completed_per_s"]),
                              fmt(group["throughput_completed_per_s"].mean(), 1),
                              " / ".join(fmt(value) for value in group.sort_values("rep")["e2e_p95_ms"]),
                              " / ".join(fmt(100 * value, 0) + " %" for value in group.sort_values("rep")["http_error_share"])])
if rep_rows:
    out.append("## Два повторення: стеля (найбільше «завершено/с» кожного повторення)\n")
    table(["Серія", "Версія", "Повторення 1 / 2", "Середнє", "Розкид (max − min)"], rep_rows)
    out.append("**За рівнями, обидва повторення** (завершено/с; p95, мс; частка 429 — повторення 1 / 2):\n")
    table(["Серія", "Версія", "Навантаження/с", "Завершено/с", "Середнє", "p95, мс", "429"], rate_rows)

# ---- per load level
out.append("**За рівнями навантаження** (завершено/с; p50 / p95, мс; частка 429):\n")
rows = []
for policy in ORDER:
    for key, label, _ in SERIES:
        frame = runs[key]
        if frame.empty:
            continue
        for _, record in frame[(frame["policy"] == policy) & (frame["rate"] >= 300)].sort_values("rate").iterrows():
            rows.append([NAME[policy], key, int(record["rate"]), fmt(record["throughput_completed_per_s"], 1),
                         f"{fmt(record['e2e_p50_ms'])} / {fmt(record['e2e_p95_ms'])}", fmt(100 * (record["http_error_share"] or 0), 1) + " %",
                         fmt(record["cpu_total_pct"])])
table(["Версія", "Серія", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429", "CPU сума, %"], rows)

# ---- invariant
out.append("**Інваріант грошей після кожної сесії** (баланси + незгорнуті зарахування − депозити; активних резервів):\n")
rows = []
for key, _, dirs in SERIES[1:]:
    sessions = read_all(dirs, "sessions.csv")
    for _, record in sessions.iterrows():
        rows.append([key, NAME.get(record["policy"], record["policy"]), record["rep"], record["money_balance_minus_deposits"], record["reservations_left"],
                     record["errors"]])
table(["Серія", "Версія", "Повторення", "Різниця", "Резервів", "ERROR у логах"], rows)

# ---- CPU per container at 500/s
rows = []
containers = ["transfer-service", "transfer-db", "account-service", "account-db", "fraud-service", "fraud-db", "kafka",
              "api-gateway", "keycloak"]
for container in containers:
    row = [container]
    for key, _, dirs in SERIES:
        res = read_all(dirs, "resources.csv")
        if res.empty:
            row.append("—")
            continue
        vals = [res[(res["policy"] == policy) & (res["rate"] == DIAG_RATE) & (res["container"] == container)]["cpu_avg_pct"].mean()
                for policy in ORDER]
        row.append(" / ".join(fmt(value) for value in vals))
    rows.append(row)
out.append(f"**CPU за контейнерами при {DIAG_RATE}/с, % одного ядра** (v1 / v2 / v3):\n")
table(["Контейнер"] + [key for key, _, _ in SERIES], rows)

# ---- chart
fig, axes = plt.subplots(1, 3, figsize=(15, 4.5), sharey=True)
for ax, policy in zip(axes, ORDER):
    for key, label, _ in SERIES:
        frame = runs[key]
        frame = frame[frame["policy"] == policy].sort_values("rate") if not frame.empty else frame
        if not frame.empty:
            ax.plot(frame["rate"], frame["throughput_completed_per_s"], STYLE[key], marker="o", color=COLOR[policy], label=f"{key}: {label}")
    ax.plot([100, 600], [100, 600], ":", color="grey", linewidth=0.8)
    ax.set_title(NAME[policy])
    ax.set_xlabel("Навантаження, переказів/с")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=7)
axes[0].set_ylabel("Завершено переказів/с")
fig.tight_layout()
fig.savefig(os.path.join(CH, "ceil2_throughput.png"), dpi=150)
plt.close(fig)

# ---- profile: RASS buckets and speculative share (v3, from raw transfers)
rows = []
for key, _, dirs in SERIES:
    for folder in dirs:
        path = os.path.join(folder, "raw", f"transfers_{DIAG}_r1.csv")
        if not os.path.exists(path):
            continue
        transfers = pd.read_csv(path)
        transfers = transfers[transfers["risk_bucket"].notna()]
        if transfers.empty:
            continue
        mix = transfers["risk_bucket"].value_counts(normalize=True)
        spec = (transfers["saga_mode"] == "SPECULATIVE").mean()
        rows.append([key, len(transfers), "; ".join(f"{bucket} {100 * share:.0f} %" for bucket, share in mix.items()), f"{100 * spec:.0f} %"])
if rows:
    out.append("**Профіль переказів v3: кошики ризику RASS і частка спекулятивних саг** (усі перекази сесії):\n")
    table(["Серія", "Переказів", "Кошики", "Спекулятивних"], rows)


# ---- diagnostics at DIAG_RATE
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
    for folder in dirs:
        act, samples = read_all([folder], "diag_activity.csv"), read_all([folder], "diag_samples.csv")
        if act.empty or DIAG_RATE not in set(act["rate"]):
            continue
        act, samples = act[act["rate"] == DIAG_RATE], samples[samples["rate"] == DIAG_RATE]
        for db in ("account-db", "transfer-db"):
            samples_count = samples[samples["db"] == db]["sample"].nunique() or 1
            agg = defaultdict(float)
            for _, record in act[act["db"] == db].iterrows():
                agg[activity_class(str(record["state"]), str(record["wait_event_type"]), str(record["wait_event"]))] += record["count"] / samples_count
            chart[(key, db)] = agg
keys = sorted({key for activity in chart.values() for key in activity}, key=lambda key: (key.startswith("idle ("), key))
cols = [(key, db) for db in ("account-db", "transfer-db") for key, _, _ in SERIES if (key, db) in chart]
if cols:
    out.append(f"## Чого чекають з'єднання БД ({NAME[DIAG]}, {DIAG_RATE}/с)\n")
    table(["Стан / очікування"] + [f"{db}, {key}" for key, db in cols], [[activity_key] + [fmt(chart[column].get(activity_key, 0), 1) for column in cols] for activity_key in keys])

for db in ("account-db", "transfer-db"):
    rows = []
    for key, _, dirs in SERIES:
        for folder in dirs:
            path = os.path.join(folder, "raw", f"statements_{DIAG}_{db}_load{DIAG_RATE}.csv")
            if os.path.exists(path):
                for _, record in pd.read_csv(path).head(4).iterrows():
                    rows.append([key, record["calls"], fmt(record["total_ms"]), fmt(record["mean_ms"], 2),
                                 "`" + str(record["query"])[:90].replace("|", "/") + "`"])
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
    with open(path, encoding="utf-8", errors="replace") as file:
        for line in file.read().splitlines():
            if line.startswith("Full thread dump"):
                dumps.append([])
                continue
            if not dumps:
                continue
            match = re.match(r'^"([^"]+)"', line)
            if match:
                thread = {"name": match.group(1), "state": "", "frames": []}
                dumps[-1].append(thread)
            elif thread and "java.lang.Thread.State:" in line:
                thread["state"] = line.split("State:")[1].strip().split()[0]
            elif thread and line.strip().startswith("at "):
                thread["frames"].append(line.strip())
    return dumps


rows = []
for key, _, dirs in SERIES:
    for folder in dirs:
        for service in ("transfer-service", "account-service"):
            path = os.path.join(folder, "raw", f"threads_{DIAG}_{service}_load{DIAG_RATE}.txt")
            if not os.path.exists(path):
                continue
            dumps = parse_dumps(path)
            counter, total = Counter(), 0
            for dump in dumps:
                for thread in dump:
                    if re.search(r"-C-\d+$", thread["name"]):
                        counter[thread_class(thread["state"], thread["frames"])] += 1
                        total += 1
            if total:
                rows.append([key, service, len(dumps), "; ".join(f"{key} {100 * value / total:.0f} %" for key, value in counter.most_common())])
if rows:
    out.append(f"Споживачі Kafka сервісів ({NAME[DIAG]}, {DIAG_RATE}/с; знімки kill -3):\n")
    table(["Серія", "Сервіс", "Знімків", "Розподіл станів"], rows)

text = "\n".join(out)
open(os.path.join(OUT, "ceil2.md"), "w", encoding="utf-8").write(text)
print(text)
