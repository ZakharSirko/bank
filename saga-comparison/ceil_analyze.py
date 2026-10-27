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


rb = read(BEFORE, "runs.csv")
rh = read(HIGH, "runs.csv")
ra = pd.concat([read(AFTER, "runs.csv"), rh[rh["rate"] > 300] if not rh.empty else rh], ignore_index=True)


def at(df, p, r, col):
    d = df[(df["policy"] == p) & (df["rate"] == r)]
    return d[col].iloc[0] if not d.empty else None


# ---- ceiling
out.append("## Стеля пропускної здатності (1000 відправників)\n")
rows = []
for p in ORDER:
    cells = []
    for _, df in ((None, rb), (None, ra)):
        d = df[df["policy"] == p]
        best = d.sort_values("throughput_completed_per_s").iloc[-1] if not d.empty else None
        cells.append(f"{fmt(best['throughput_completed_per_s'], 1)} (при {int(best['rate'])}/с)" if best is not None else "—")
    b = rb[rb["policy"] == p]["throughput_completed_per_s"].max()
    a = ra[ra["policy"] == p]["throughput_completed_per_s"].max()
    rows.append([NAME[p]] + cells + [f"{100 * (a / b - 1):+.0f} %" if b else "—"])
table(["Версія", "До", "Після", "Зміна"], rows)

# ---- per load level
out.append("**За рівнями навантаження** (до → після; рівні 250 і 400-600/с є лише «після»):\n")
rows = []
rates = sorted(set(rb["rate"]) | set(ra["rate"]))
for p in ORDER:
    for r in rates:
        if r < 150:
            continue
        def pair(col, d=0, scale=1):
            x, y = at(rb, p, r, col), at(ra, p, r, col)
            x = x * scale if x is not None else None
            y = y * scale if y is not None else None
            return f"{fmt(x, d)} → {fmt(y, d)}"
        rows.append([NAME[p], int(r), pair("throughput_completed_per_s", 1), pair("e2e_p50_ms"), pair("e2e_p95_ms"),
                     pair("http_error_share", 1, 100), pair("cpu_total_pct")])
table(["Версія", "Навантаження/с", "Завершено/с", "p50, мс", "p95, мс", "429, %", "CPU сума, %"], rows)

# ---- invariant
out.append("**Інваріант грошей після сесії** (сума балансів − депозити; активних резервів):\n")
table(["Серія", "Версія", "Різниця", "Резервів"],
      [[label, NAME.get(r["policy"], r["policy"]), r["money_balance_minus_deposits"], r["reservations_left"]]
       for label, d in (("100-300/с", AFTER), ("400-600/с", HIGH)) for _, r in read(d, "sessions.csv").iterrows()])

# ---- CPU per container at 300/s
resb, resa = read(BEFORE, "resources.csv"), read(AFTER, "resources.csv")
containers = ["transfer-service", "transfer-db", "account-service", "account-db", "fraud-service", "fraud-db", "kafka",
              "transaction-service", "api-gateway"]
rows = []
for c in containers:
    row = [c]
    for p in ORDER:
        x = resb[(resb["policy"] == p) & (resb["rate"] == 300) & (resb["container"] == c)]["cpu_avg_pct"].mean()
        y = resa[(resa["policy"] == p) & (resa["rate"] == 300) & (resa["container"] == c)]["cpu_avg_pct"].mean()
        row.append(f"{fmt(x)} → {fmt(y)}")
    rows.append(row)
out.append("**CPU за контейнерами при 300/с, % одного ядра** (до → після):\n")
table(["Контейнер"] + [NAME[p] for p in ORDER], rows)

# ---- ceiling chart
fig, ax = plt.subplots(figsize=(8, 4.5))
for p in ORDER:
    for tag, df, style in (("до", rb, "--"), ("після", ra, "-")):
        d = df[df["policy"] == p].sort_values("rate")
        if not d.empty:
            ax.plot(d["rate"], d["throughput_completed_per_s"], style, marker="o", color=COLOR[p], label=f"{NAME[p]}, {tag}")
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
for tag, d, _ in DIAG_SETS:
    act, samples = read(d, "diag_activity.csv"), read(d, "diag_samples.csv")
    if act.empty:
        continue
    for db in ("account-db", "transfer-db"):
        n = samples[samples["db"] == db]["sample"].nunique() or 1
        agg = defaultdict(float)
        for _, r in act[act["db"] == db].iterrows():
            agg[activity_class(str(r["state"]), str(r["wait_event_type"]), str(r["wait_event"]))] += r["count"] / n
        chart[(tag, db)] = agg
keys = sorted({k for v in chart.values() for k in v}, key=lambda k: (k.startswith("idle ("), k))
cols = [(t, db) for db in ("account-db", "transfer-db") for t, _, _ in DIAG_SETS if (t, db) in chart]
if cols:
    out.append(f"## Чого чекають з'єднання БД ({NAME[DIAG]})\n")
    out.append("Середня кількість з'єднань у стані за зразок (pg_stat_activity, раз на ~2 с):\n")
    table(["Стан / очікування"] + [f"{db}, {t}" for t, db in cols], [[k] + [fmt(chart[c].get(k, 0), 1) for c in cols] for k in keys])
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    busy = [k for k in keys if not k.startswith("idle (")]
    for ax, db in zip(axes, ("account-db", "transfer-db")):
        for i, (t, _, _) in enumerate(DIAG_SETS):
            if (t, db) in chart:
                ax.barh([j + i * 0.28 for j in range(len(busy))], [chart[(t, db)].get(k, 0) for k in busy], height=0.28,
                        label=t, color=["#d62728", "#1f77b4", "#2ca02c"][i])
        ax.set_yticks([j + 0.28 for j in range(len(busy))])
        ax.set_yticklabels([k[:42] for k in busy], fontsize=7)
        ax.set_title(db)
        ax.set_xlabel("з'єднань (середнє за зразок)")
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "ceil_wait_events.png"), dpi=150)
    plt.close(fig)

# ---- most expensive statements after
for db in ("transfer-db", "account-db"):
    rows = []
    for tag, d, rate in DIAG_SETS:
        p = os.path.join(d, "raw", f"statements_{DIAG}_{db}_load{rate}.csv")
        if os.path.exists(p):
            for _, r in pd.read_csv(p).head(5).iterrows():
                rows.append([tag, r["calls"], fmt(r["total_ms"]), fmt(r["mean_ms"], 2), "`" + str(r["query"])[:95].replace("|", "/") + "`"])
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
    with open(path, encoding="utf-8", errors="replace") as f:
        for l in f.read().splitlines():
            if l.startswith("Full thread dump"):
                dumps.append([])
                continue
            if not dumps:
                continue
            m = re.match(r'^"([^"]+)"', l)
            if m:
                thread = {"name": m.group(1), "state": "", "frames": []}
                dumps[-1].append(thread)
            elif thread and "java.lang.Thread.State:" in l:
                thread["state"] = l.split("State:")[1].strip().split()[0]
            elif thread and l.strip().startswith("at "):
                thread["frames"].append(l.strip())
    return dumps


GROUPS = (("споживачі Kafka", re.compile(r"-C-\d+$")), ("смуги outbox", re.compile(r"^outbox-publisher-\d+$")),
          ("HTTP (Tomcat)", re.compile(r"^http-nio-.*exec-\d+$")), ("планувальник", re.compile(r"^scheduling-\d+$")))
rows = []
for tag, d, rate in DIAG_SETS:
    for service in ("transfer-service", "account-service"):
        p = os.path.join(d, "raw", f"threads_{DIAG}_{service}_load{rate}.txt")
        if not os.path.exists(p):
            continue
        dumps = parse_dumps(p)
        for gname, rx in GROUPS:
            c, total = Counter(), 0
            for dump in dumps:
                for t in dump:
                    if rx.search(t["name"]):
                        c[thread_class(t["state"], t["frames"])] += 1
                        total += 1
            if total:
                rows.append([tag, service, gname, len(dumps), f"{total / len(dumps):.0f}",
                             "; ".join(f"{k} {100 * v / total:.0f} %" for k, v in c.most_common())])
if rows:
    out.append(f"Стани потоків сервісів ({NAME[DIAG]}; знімки kill -3):\n")
    table(["", "Сервіс", "Потоки", "Знімків", "Потоків", "Розподіл станів"], rows)

text = "\n".join(out)
open(os.path.join(OUT, "ceil.md"), "w", encoding="utf-8").write(text)
print(text)
