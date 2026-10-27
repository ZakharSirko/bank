"""Before/after the ceiling optimisation (batched RASS statistics + account-service batch transactions), 1000 senders.

python saga-comparison/ceil_analyze.py   ->  results-ceil/ceil.md (report tables), results-ceil/charts/*.png
"Before" is results-hot/s1000 (same run configuration), "after" results-ceil/s1000 (100-300/s) and
results-ceil/s1000-high (400-600/s: finding the new ceiling, diagnostics at 500/s).
"""
import os
import re
from collections import Counter, defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
BEFORE = os.path.join(HERE, "results-hot", "s1000")
AFTER = os.path.join(HERE, "results-ceil", "s1000")
HIGH = os.path.join(HERE, "results-ceil", "s1000-high")
OUT = os.path.join(HERE, "results-ceil")
CH = os.path.join(OUT, "charts")
os.makedirs(CH, exist_ok=True)
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive-thompson": "v3 RASS-TS"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive-thompson": "#2ca02c"}
DIAG = "v3-adaptive-thompson"
# diagnostics: (label, folder, load level of the phase)
DIAG_SETS = (("до, 200/с", BEFORE, 200), ("після, 200/с", AFTER, 200), ("після, 500/с", HIGH, 500))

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


rb = read(BEFORE, "runs.csv")
rh = read(HIGH, "runs.csv")
ra = pd.concat([read(AFTER, "runs.csv"), rh[rh["rate"] > 300] if not rh.empty else rh], ignore_index=True)


def at(df, policy, rate, col):
    subset = df[(df["policy"] == policy) & (df["rate"] == rate)]
    return subset[col].iloc[0] if not subset.empty else None


# ---- ceiling
out.append("## Стеля пропускної здатності (1000 відправників)\n")
rows = []
for policy in ORDER:
    cells = []
    for _, df in ((None, rb), (None, ra)):
        subset = df[df["policy"] == policy]
        best = subset.sort_values("throughput_completed_per_s").iloc[-1] if not subset.empty else None
        cells.append(f"{fmt(best['throughput_completed_per_s'], 1)} (при {int(best['rate'])}/с)" if best is not None else "—")
    before = rb[rb["policy"] == policy]["throughput_completed_per_s"].max()
    after = ra[ra["policy"] == policy]["throughput_completed_per_s"].max()
    rows.append([NAME[policy]] + cells + [f"{100 * (after / before - 1):+.0f} %" if before else "—"])
table(["Версія", "До", "Після", "Зміна"], rows)

# ---- per load level
out.append("**За рівнями навантаження** (до → після; рівні 250 і 400-600/с є лише «після»):\n")
rows = []
rates = sorted(set(rb["rate"]) | set(ra["rate"]))
for policy in ORDER:
    for load_rate in rates:
        if load_rate < 150:
            continue
        def pair(col, digits=0, scale=1):
            before, after = at(rb, policy, load_rate, col), at(ra, policy, load_rate, col)
            before = before * scale if before is not None else None
            after = after * scale if after is not None else None
            return f"{fmt(before, digits)} → {fmt(after, digits)}"
        rows.append([NAME[policy], int(load_rate), pair("throughput_completed_per_s", 1), pair("e2e_p50_ms"), pair("e2e_p95_ms"),
                     pair("http_error_share", 1, 100), pair("cpu_total_pct")])
table(["Версія", "Навантаження/с", "Завершено/с", "p50, мс", "p95, мс", "429, %", "CPU сума, %"], rows)

# ---- invariant
out.append("**Інваріант грошей після сесії** (сума балансів − депозити; активних резервів):\n")
table(["Серія", "Версія", "Різниця", "Резервів"],
      [[label, NAME.get(row["policy"], row["policy"]), row["money_balance_minus_deposits"], row["reservations_left"]]
       for label, folder in (("100-300/с", AFTER), ("400-600/с", HIGH)) for _, row in read(folder, "sessions.csv").iterrows()])

# ---- CPU per container at 300/s
resb, resa = read(BEFORE, "resources.csv"), read(AFTER, "resources.csv")
containers = ["transfer-service", "transfer-db", "account-service", "account-db", "fraud-service", "fraud-db", "kafka",
              "transaction-service", "api-gateway"]
rows = []
for container in containers:
    row = [container]
    for policy in ORDER:
        before = resb[(resb["policy"] == policy) & (resb["rate"] == 300) & (resb["container"] == container)]["cpu_avg_pct"].mean()
        after = resa[(resa["policy"] == policy) & (resa["rate"] == 300) & (resa["container"] == container)]["cpu_avg_pct"].mean()
        row.append(f"{fmt(before)} → {fmt(after)}")
    rows.append(row)
out.append("**CPU за контейнерами при 300/с, % одного ядра** (до → після):\n")
table(["Контейнер"] + [NAME[policy] for policy in ORDER], rows)

# ---- ceiling chart
fig, ax = plt.subplots(figsize=(8, 4.5))
for policy in ORDER:
    for tag, df, style in (("до", rb, "--"), ("після", ra, "-")):
        subset = df[df["policy"] == policy].sort_values("rate")
        if not subset.empty:
            ax.plot(subset["rate"], subset["throughput_completed_per_s"], style, marker="o", color=COLOR[policy], label=f"{NAME[policy]}, {tag}")
ax.plot([100, 600], [100, 600], ":", color="grey", label="ідеал (= навантаження)")
ax.set_xlabel("Навантаження, переказів/с")
ax.set_ylabel("Завершено переказів/с")
ax.set_title("1000 відправників: до і після оптимізації")
ax.grid(alpha=0.3)
ax.legend(fontsize=8)
fig.tight_layout()
fig.savefig(os.path.join(CH, "ceil_throughput.png"), dpi=150)
plt.close(fig)


# ---- connection waits
def activity_class(state, wtype, wevent):
    if state == "idle":
        return "idle (вільні з'єднання пулу)"
    if state.startswith("idle in transaction"):
        return "idle in transaction"
    if wtype == "Lock":
        return "Lock (замок рядка)"
    if wevent in ("WALWrite", "WALSync"):
        return "WALWrite / WALSync (скидання WAL на коміт)"
    if wtype == "CPU":
        return "active: виконання (CPU)"
    return f"{wtype}: {wevent}"


chart = {}
for tag, folder, _ in DIAG_SETS:
    act, samples = read(folder, "diag_activity.csv"), read(folder, "diag_samples.csv")
    if act.empty:
        continue
    for db in ("account-db", "transfer-db"):
        samples_count = samples[samples["db"] == db]["sample"].nunique() or 1
        agg = defaultdict(float)
        for _, record in act[act["db"] == db].iterrows():
            agg[activity_class(str(record["state"]), str(record["wait_event_type"]), str(record["wait_event"]))] += record["count"] / samples_count
        chart[(tag, db)] = agg
keys = sorted({key for activity in chart.values() for key in activity}, key=lambda key: (key.startswith("idle ("), key))
cols = [(tag, db) for db in ("account-db", "transfer-db") for tag, _, _ in DIAG_SETS if (tag, db) in chart]
if cols:
    out.append(f"## Чого чекають з'єднання БД ({NAME[DIAG]})\n")
    out.append("Середня кількість з'єднань у стані за зразок (pg_stat_activity, раз на ~2 с):\n")
    table(["Стан / очікування"] + [f"{db}, {tag}" for tag, db in cols], [[activity_key] + [fmt(chart[column].get(activity_key, 0), 1) for column in cols] for activity_key in keys])
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    busy = [key for key in keys if not key.startswith("idle (")]
    for ax, db in zip(axes, ("account-db", "transfer-db")):
        for index, (set_tag, _, _) in enumerate(DIAG_SETS):
            if (set_tag, db) in chart:
                ax.barh([position + index * 0.28 for position in range(len(busy))], [chart[(set_tag, db)].get(key, 0) for key in busy], height=0.28,
                        label=set_tag, color=["#d62728", "#1f77b4", "#2ca02c"][index])
        ax.set_yticks([position + 0.28 for position in range(len(busy))])
        ax.set_yticklabels([key[:42] for key in busy], fontsize=7)
        ax.set_title(db)
        ax.set_xlabel("з'єднань (середнє за зразок)")
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "ceil_wait_events.png"), dpi=150)
    plt.close(fig)

# ---- most expensive statements after
for db in ("transfer-db", "account-db"):
    rows = []
    for tag, folder, rate in DIAG_SETS:
        path = os.path.join(folder, "raw", f"statements_{DIAG}_{db}_load{rate}.csv")
        if os.path.exists(path):
            for _, record in pd.read_csv(path).head(5).iterrows():
                rows.append([tag, record["calls"], fmt(record["total_ms"]), fmt(record["mean_ms"], 2), "`" + str(record["query"])[:95].replace("|", "/") + "`"])
    if rows:
        out.append(f"Найдорожчі запити {db} за фазу (pg_stat_statements; час включає очікування замків):\n")
        table(["", "Викликів", "Сумарно, мс", "Середнє, мс", "Запит"], rows)


# ---- thread states
def thread_class(state, frames):
    text = "\n".join(frames)
    if "HikariPool.getConnection" in text:
        return "чекає з'єднання з пулу"
    if "org.postgresql" in text:
        return "чекає PostgreSQL (запит, замок, коміт)"
    if re.search(r"Consumer\.poll|ConsumerNetworkClient\.poll", text):
        return "Kafka poll (чекає записів)"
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


GROUPS = (("споживачі Kafka", re.compile(r"-C-\d+$")), ("смуги outbox", re.compile(r"^outbox-publisher-\d+$")),
          ("HTTP (Tomcat)", re.compile(r"^http-nio-.*exec-\d+$")), ("планувальник", re.compile(r"^scheduling-\d+$")))
rows = []
for tag, folder, rate in DIAG_SETS:
    for service in ("transfer-service", "account-service"):
        path = os.path.join(folder, "raw", f"threads_{DIAG}_{service}_load{rate}.txt")
        if not os.path.exists(path):
            continue
        dumps = parse_dumps(path)
        for gname, rx in GROUPS:
            counter, total = Counter(), 0
            for dump in dumps:
                for thread in dump:
                    if rx.search(thread["name"]):
                        counter[thread_class(thread["state"], thread["frames"])] += 1
                        total += 1
            if total:
                rows.append([tag, service, gname, len(dumps), f"{total / len(dumps):.0f}",
                             "; ".join(f"{key} {100 * value / total:.0f} %" for key, value in counter.most_common())])
if rows:
    out.append(f"Стани потоків сервісів ({NAME[DIAG]}; знімки kill -3):\n")
    table(["", "Сервіс", "Потоки", "Знімків", "Потоків", "Розподіл станів"], rows)

text = "\n".join(out)
open(os.path.join(OUT, "ceil.md"), "w", encoding="utf-8").write(text)
print(text)
