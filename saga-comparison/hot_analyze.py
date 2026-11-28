"""Analysis of the "hot accounts" series (results-hot): 10 vs 1000 sender accounts, commit_delay, wait diagnostics.

python saga-comparison/hot_analyze.py   ->  results-hot/hot.md (report tables), results-hot/charts/*.png
Input: results-hot/s10, s1000, s1000-commit-delay (each a run_experiments.py folder with SOURCES, DIAG_RATE).
"""
import os
import re
from collections import Counter, defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
HOT = os.path.join(HERE, "results-hot")
CH = os.path.join(HOT, "charts")
os.makedirs(CH, exist_ok=True)
SERIES = {"s10": "10 відправників", "s1000": "1000 відправників", "s1000-commit-delay": "1000, commit_delay=100 мкс"}
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive-thompson": "v3 RASS-TS"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive-thompson": "#2ca02c"}
DIAG_POLICY = "v3-adaptive-thompson"


def read(series, name):
    path = os.path.join(HOT, series, name)
    return pd.read_csv(path) if os.path.exists(path) else pd.DataFrame()


runs = {series: read(series, "runs.csv") for series in SERIES}
out = []


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


def fmt(value, digits=0):
    return "—" if value is None or pd.isna(value) else f"{value:.{digits}f}"


# ---- ceiling and latency: 10 vs 1000
out.append("## Пропускна здатність і затримка: 10 vs 1000 відправників\n")
rows = []
for policy in ORDER:
    for series in ("s10", "s1000"):
        frame = runs[series]
        frame = frame[frame["policy"] == policy] if not frame.empty else frame
        if frame.empty:
            continue
        best = frame.sort_values("throughput_completed_per_s").iloc[-1]
        rows.append([NAME[policy], SERIES[series], f"**{fmt(best['throughput_completed_per_s'], 1)}** (при {int(best['rate'])}/с)"]
                    + [fmt(frame[frame["rate"] == rate]["e2e_p50_ms"].mean()) + " / " + fmt(frame[frame["rate"] == rate]["e2e_p95_ms"].mean())
                       for rate in (100, 200, 300)]
                    + [fmt(100 * frame[frame["rate"] == 300]["http_error_share"].mean(), 1)])
table(["Версія", "Відправників", "Стеля, переказів/с", "p50 / p95 при 100/с, мс", "p50 / p95 при 200/с, мс",
       "p50 / p95 при 300/с, мс", "429 при 300/с, %"], rows)

out.append("**Усі рівні навантаження** (завершено переказів/с; частка 429; компенсацій на 1000):\n")
rows = []
for policy in ORDER:
    for series in SERIES:
        frame = runs[series]
        if frame.empty:
            continue
        frame = frame[frame["policy"] == policy]
        for _, row in frame.sort_values("rate").iterrows():
            rows.append([NAME[policy], SERIES[series], int(row["rate"]), row["transfers"], row["completed"], fmt(row["throughput_completed_per_s"], 1),
                         fmt(row["e2e_p50_ms"]), fmt(row["e2e_p95_ms"]), fmt(100 * (row["http_error_share"] or 0), 1),
                         fmt(row["compensations_per_1000"], 1), row["unsettled"], fmt(row["cpu_total_pct"]),
                         fmt(row["cpu_account_pct"]), fmt(row["cpu_transfer_pct"])])
table(["Версія", "Серія", "Навантаження/с", "Переказів", "Завершено", "Завершено/с", "p50, мс", "p95, мс", "429, %",
       "Компенсацій/1000", "Не завершено", "CPU сума, %", "CPU account, %", "CPU transfer, %"], rows)

# money invariant
out.append("**Інваріант грошей** (сума балансів − сума депозитів; активних резервів після сесії):\n")
rows = []
for series in SERIES:
    frame = read(series, "sessions.csv")
    for _, row in frame.iterrows():
        rows.append([SERIES[series], NAME.get(row["policy"], row["policy"]), row["money_balance_minus_deposits"], row["reservations_left"]])
table(["Серія", "Версія", "Різниця", "Резервів лишилось"], rows)

# ---- charts
for metric, label, fname in (("throughput_completed_per_s", "Завершено переказів/с", "hot_throughput.png"),
                             ("e2e_p50_ms", "Медіана e2e, мс", "hot_median.png")):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    for policy in ORDER:
        for series, style in (("s10", "--"), ("s1000", "-")):
            frame = runs[series]
            frame = frame[frame["policy"] == policy].sort_values("rate") if not frame.empty else frame
            if not frame.empty:
                ax.plot(frame["rate"], frame[metric], style, marker="o", color=COLOR[policy], label=f"{NAME[policy]}, {SERIES[series]}")
    if metric == "throughput_completed_per_s":
        ax.plot([100, 300], [100, 300], ":", color="grey", label="ідеал (= навантаження)")
    else:
        ax.set_yscale("log")
    ax.set_xlabel("Навантаження, переказів/с")
    ax.set_ylabel(label)
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, fname), dpi=150)
    plt.close(fig)

# ---- commit_delay
cd = runs["s1000-commit-delay"]
if not cd.empty:
    out.append("## commit_delay (v3 RASS-TS, 1000 відправників)\n")
    base = runs["s1000"]
    rows = []
    for rate in sorted(set(cd["rate"])):
        before = base[(base["policy"] == DIAG_POLICY) & (base["rate"] == rate)]
        after = cd[(cd["policy"] == DIAG_POLICY) & (cd["rate"] == rate)]
        if before.empty or after.empty:
            continue
        before, after = before.iloc[0], after.iloc[0]
        rows.append([int(rate)] + [f"{fmt(before[column], dd)} → {fmt(after[column], dd)}" for column, dd in
                                (("throughput_completed_per_s", 1), ("e2e_p50_ms", 0), ("e2e_p95_ms", 0),
                                 ("cpu_total_pct", 0))]
                    + [f"{fmt(100 * before['http_error_share'], 1)} → {fmt(100 * after['http_error_share'], 1)}"])
    table(["Навантаження/с", "Завершено/с", "p50, мс", "p95, мс", "CPU сума, %", "429, %"], rows)

# ---- wait diagnostics
out.append(f"## Чого чекають з'єднання БД ({NAME[DIAG_POLICY]}, фаза 200/с)\n")
out.append("Середня кількість з'єднань у кожному стані за зразок (pg_stat_activity, раз на ~2 с):\n")


def activity_class(state, wtype, wevent):
    if state == "idle":
        return "idle (з'єднання в пулі)"
    if state.startswith("idle in transaction"):
        return "idle in transaction (застосунок між запитами транзакції)"
    if wtype == "Lock":
        return f"Lock: {wevent} (замок рядка/транзакції)"
    if wtype == "CPU":
        return "active: виконання (CPU)"
    if wtype == "Client":
        return f"Client: {wevent}"
    return f"{wtype}: {wevent}"


chart = {}
for series in ("s10", "s1000"):
    act = read(series, "diag_activity.csv")
    samples = read(series, "diag_samples.csv")
    if act.empty:
        continue
    for db in ("account-db", "transfer-db"):
        activity = act[act["db"] == db]
        samples_count = samples[samples["db"] == db]["sample"].nunique() or 1
        agg = defaultdict(float)
        for _, row in activity.iterrows():
            agg[activity_class(str(row["state"]), str(row["wait_event_type"]), str(row["wait_event"]))] += row["count"] / samples_count
        chart[(series, db)] = agg
keys = sorted({key for activity in chart.values() for key in activity}, key=lambda key: (key.startswith("idle ("), key))
cols = [(series, db) for series in ("s10", "s1000") for db in ("account-db", "transfer-db") if (series, db) in chart]
if cols:
    table(["Стан / очікування"] + [f"{db}, {SERIES[series]}" for series, db in cols],
          [[key] + [fmt(chart[column].get(key, 0), 1) for column in cols] for key in keys])

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5), sharey=False)
    for ax, db in zip(axes, ("account-db", "transfer-db")):
        busy = [key for key in keys if not key.startswith("idle (")]
        positions = range(len(busy))
        for index, series in enumerate(("s10", "s1000")):
            if (series, db) in chart:
                ax.barh([position + index * 0.4 for position in positions], [chart[(series, db)].get(key, 0) for key in busy], height=0.4,
                        label=SERIES[series], color=["#d62728", "#1f77b4"][index])
        ax.set_yticks([position + 0.2 for position in positions])
        ax.set_yticklabels([key[:45] for key in busy], fontsize=7)
        ax.set_title(db)
        ax.set_xlabel("з'єднань (середнє за зразок)")
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "hot_wait_events.png"), dpi=150)
    plt.close(fig)

out.append("Очікувані замки (pg_locks, NOT granted), середнє за зразок:\n")
rows = []
for series in ("s10", "s1000"):
    lk, samples = read(series, "diag_locks.csv"), read(series, "diag_samples.csv")
    for db in ("account-db", "transfer-db"):
        samples_count = samples[samples["db"] == db]["sample"].nunique() if not samples.empty else 0
        waiting = lk[lk["db"] == db]["waiting"].sum() / samples_count if samples_count and not lk.empty else 0
        mx = lk[lk["db"] == db].groupby("sample")["waiting"].sum().max() if not lk.empty and (lk["db"] == db).any() else 0
        rows.append([SERIES[series], db, samples_count, fmt(waiting, 1), mx])
table(["Серія", "БД", "Зразків", "Очікує замка (середнє)", "Максимум"], rows)

# ---- most expensive statements
out.append("Найдорожчі запити account-db за фазу (pg_stat_statements; час виконання включає очікування замків):\n")
for series in ("s10", "s1000"):
    path = os.path.join(HOT, series, "raw", f"statements_{DIAG_POLICY}_account-db_load200.csv")
    if not os.path.exists(path):
        continue
    st = pd.read_csv(path).head(6)
    out.append(f"*{SERIES[series]}:*\n")
    table(["Викликів", "Сумарно, мс", "Середнє, мс", "Запит"],
          [[row["calls"], fmt(row["total_ms"]), fmt(row["mean_ms"], 2), "`" + str(row["query"])[:110].replace("|", "/") + "`"]
           for _, row in st.iterrows()])

# ---- account-service thread dumps
GROUPS = (("споживачі Kafka", re.compile(r"-C-\d+$")), ("смуги outbox", re.compile(r"^outbox-publisher-\d+$")),
          ("HTTP (Tomcat)", re.compile(r"^http-nio-.*exec-\d+$")))


def thread_class(state, frames):
    text = "\n".join(frames)
    if "HikariPool.getConnection" in text:
        return "чекає з'єднання з пулу"
    if "org.postgresql" in text:
        return "чекає відповіді PostgreSQL (запит, замок, коміт)"
    if re.search(r"(Kafka|Classic|Async|Legacy)Consumer\.poll|ConsumerNetworkClient\.poll|KafkaConsumer\.poll", text):
        return "Kafka poll (чекає записів)"
    if "CompletableFuture" in text and ("get" in text or "waitingGet" in text):
        return "чекає підтвердження Kafka"
    if state == "BLOCKED":
        return "заблокований монітором JVM"
    if state in ("WAITING", "TIMED_WAITING"):
        return "простоює (черга задач/таймер)"
    return "виконує код (CPU)"


def parse_dumps(path):
    with open(path, encoding="utf-8", errors="replace") as file:
        lines = [line.split("| ", 1)[1] if "| " in line else line for line in file.read().splitlines()]
    dumps, cur, thread = [], None, None
    for line in lines:
        if line.startswith("Full thread dump"):
            cur = []
            dumps.append(cur)
            continue
        if cur is None:
            continue
        match = re.match(r'^"([^"]+)"', line)
        if match:
            thread = {"name": match.group(1), "state": "", "frames": []}
            cur.append(thread)
        elif thread and "java.lang.Thread.State:" in line:
            thread["state"] = line.split("State:")[1].strip().split()[0]
        elif thread and line.strip().startswith("at "):
            thread["frames"].append(line.strip())
    return dumps


rows = []
for series in ("s10", "s1000"):
    path = os.path.join(HOT, series, "raw", f"threads_{DIAG_POLICY}_account-service_load200.txt")
    if not os.path.exists(path):
        continue
    dumps = parse_dumps(path)
    for gname, rx in GROUPS:
        counter = Counter()
        total = 0
        for dump in dumps:
            for thread in dump:
                if rx.search(thread["name"]):
                    counter[thread_class(thread["state"], thread["frames"])] += 1
                    total += 1
        if total:
            rows.append([SERIES[series], gname, len(dumps), f"{total / len(dumps):.0f}",
                         "; ".join(f"{key} {100 * value / total:.0f} %" for key, value in counter.most_common())])
if rows:
    out.append(f"Стани потоків account-service у фазі 200/с ({NAME[DIAG_POLICY]}; знімки kill -3):\n")
    table(["Серія", "Потоки", "Знімків", "Потоків у групі", "Розподіл станів"], rows)

text = "\n".join(out)
open(os.path.join(HOT, "hot.md"), "w", encoding="utf-8").write(text)
print(text)
