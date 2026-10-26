"""Аналіз серії «гарячих рахунків» (results-hot): 10 vs 1000 рахунків-відправників, commit_delay, діагностика очікувань.

python saga-comparison/hot_analyze.py   ->  results-hot/hot.md (таблиці для звіту), results-hot/charts/*.png
Вхід: results-hot/s10, s1000, s1000-commit-delay (кожна - тека run_experiments.py з SOURCES, DIAG_RATE).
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
    p = os.path.join(HOT, series, name)
    return pd.read_csv(p) if os.path.exists(p) else pd.DataFrame()


runs = {s: read(s, "runs.csv") for s in SERIES}
out = []


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    out.append("")


def fmt(x, d=0):
    return "—" if x is None or pd.isna(x) else f"{x:.{d}f}"


# ---- стеля і затримки: 10 vs 1000
out.append("## Пропускна здатність і затримка: 10 vs 1000 відправників\n")
rows = []
for p in ORDER:
    for s in ("s10", "s1000"):
        d = runs[s]
        d = d[d["policy"] == p] if not d.empty else d
        if d.empty:
            continue
        best = d.sort_values("throughput_completed_per_s").iloc[-1]
        rows.append([NAME[p], SERIES[s], f"**{fmt(best['throughput_completed_per_s'], 1)}** (при {int(best['rate'])}/с)"]
                    + [fmt(d[d["rate"] == r]["e2e_p50_ms"].mean()) + " / " + fmt(d[d["rate"] == r]["e2e_p95_ms"].mean())
                       for r in (100, 200, 300)]
                    + [fmt(100 * d[d["rate"] == 300]["http_error_share"].mean(), 1)])
table(["Версія", "Відправників", "Стеля, переказів/с", "p50 / p95 при 100/с, мс", "p50 / p95 при 200/с, мс",
       "p50 / p95 при 300/с, мс", "429 при 300/с, %"], rows)

out.append("**Усі рівні навантаження** (завершено переказів/с; частка 429; компенсацій на 1000):\n")
rows = []
for p in ORDER:
    for s in SERIES:
        d = runs[s]
        if d.empty:
            continue
        d = d[d["policy"] == p]
        for _, r in d.sort_values("rate").iterrows():
            rows.append([NAME[p], SERIES[s], int(r["rate"]), r["transfers"], r["completed"], fmt(r["throughput_completed_per_s"], 1),
                         fmt(r["e2e_p50_ms"]), fmt(r["e2e_p95_ms"]), fmt(100 * (r["http_error_share"] or 0), 1),
                         fmt(r["compensations_per_1000"], 1), r["unsettled"], fmt(r["cpu_total_pct"]),
                         fmt(r["cpu_account_pct"]), fmt(r["cpu_transfer_pct"])])
table(["Версія", "Серія", "Навантаження/с", "Переказів", "Завершено", "Завершено/с", "p50, мс", "p95, мс", "429, %",
       "Компенсацій/1000", "Не завершено", "CPU сума, %", "CPU account, %", "CPU transfer, %"], rows)

# інваріант грошей
out.append("**Інваріант грошей** (сума балансів − сума депозитів; активних резервів після сесії):\n")
rows = []
for s in SERIES:
    d = read(s, "sessions.csv")
    for _, r in d.iterrows():
        rows.append([SERIES[s], NAME.get(r["policy"], r["policy"]), r["money_balance_minus_deposits"], r["reservations_left"]])
table(["Серія", "Версія", "Різниця", "Резервів лишилось"], rows)

# ---- графіки
for metric, label, fname in (("throughput_completed_per_s", "Завершено переказів/с", "hot_throughput.png"),
                             ("e2e_p50_ms", "Медіана e2e, мс", "hot_median.png")):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    for p in ORDER:
        for s, style in (("s10", "--"), ("s1000", "-")):
            d = runs[s]
            d = d[d["policy"] == p].sort_values("rate") if not d.empty else d
            if not d.empty:
                ax.plot(d["rate"], d[metric], style, marker="o", color=COLOR[p], label=f"{NAME[p]}, {SERIES[s]}")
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
    for r in sorted(set(cd["rate"])):
        b = base[(base["policy"] == DIAG_POLICY) & (base["rate"] == r)]
        a = cd[(cd["policy"] == DIAG_POLICY) & (cd["rate"] == r)]
        if b.empty or a.empty:
            continue
        b, a = b.iloc[0], a.iloc[0]
        rows.append([int(r)] + [f"{fmt(b[c], dd)} → {fmt(a[c], dd)}" for c, dd in
                                (("throughput_completed_per_s", 1), ("e2e_p50_ms", 0), ("e2e_p95_ms", 0),
                                 ("cpu_total_pct", 0))]
                    + [f"{fmt(100 * b['http_error_share'], 1)} → {fmt(100 * a['http_error_share'], 1)}"])
    table(["Навантаження/с", "Завершено/с", "p50, мс", "p95, мс", "CPU сума, %", "429, %"], rows)

# ---- діагностика очікувань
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
for s in ("s10", "s1000"):
    act = read(s, "diag_activity.csv")
    samples = read(s, "diag_samples.csv")
    if act.empty:
        continue
    for db in ("account-db", "transfer-db"):
        a = act[act["db"] == db]
        n = samples[samples["db"] == db]["sample"].nunique() or 1
        agg = defaultdict(float)
        for _, r in a.iterrows():
            agg[activity_class(str(r["state"]), str(r["wait_event_type"]), str(r["wait_event"]))] += r["count"] / n
        chart[(s, db)] = agg
keys = sorted({k for v in chart.values() for k in v}, key=lambda k: (k.startswith("idle ("), k))
cols = [(s, db) for s in ("s10", "s1000") for db in ("account-db", "transfer-db") if (s, db) in chart]
if cols:
    table(["Стан / очікування"] + [f"{db}, {SERIES[s]}" for s, db in cols],
          [[k] + [fmt(chart[c].get(k, 0), 1) for c in cols] for k in keys])

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5), sharey=False)
    for ax, db in zip(axes, ("account-db", "transfer-db")):
        busy = [k for k in keys if not k.startswith("idle (")]
        x = range(len(busy))
        for i, s in enumerate(("s10", "s1000")):
            if (s, db) in chart:
                ax.barh([j + i * 0.4 for j in x], [chart[(s, db)].get(k, 0) for k in busy], height=0.4,
                        label=SERIES[s], color=["#d62728", "#1f77b4"][i])
        ax.set_yticks([j + 0.2 for j in x])
        ax.set_yticklabels([k[:45] for k in busy], fontsize=7)
        ax.set_title(db)
        ax.set_xlabel("з'єднань (середнє за зразок)")
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "hot_wait_events.png"), dpi=150)
    plt.close(fig)

out.append("Очікувані замки (pg_locks, NOT granted), середнє за зразок:\n")
rows = []
for s in ("s10", "s1000"):
    lk, samples = read(s, "diag_locks.csv"), read(s, "diag_samples.csv")
    for db in ("account-db", "transfer-db"):
        n = samples[samples["db"] == db]["sample"].nunique() if not samples.empty else 0
        w = lk[lk["db"] == db]["waiting"].sum() / n if n and not lk.empty else 0
        mx = lk[lk["db"] == db].groupby("sample")["waiting"].sum().max() if not lk.empty and (lk["db"] == db).any() else 0
        rows.append([SERIES[s], db, n, fmt(w, 1), mx])
table(["Серія", "БД", "Зразків", "Очікує замка (середнє)", "Максимум"], rows)

# ---- найдорожчі запити
out.append("Найдорожчі запити account-db за фазу (pg_stat_statements; час виконання включає очікування замків):\n")
for s in ("s10", "s1000"):
    p = os.path.join(HOT, s, "raw", f"statements_{DIAG_POLICY}_account-db_load200.csv")
    if not os.path.exists(p):
        continue
    st = pd.read_csv(p).head(6)
    out.append(f"*{SERIES[s]}:*\n")
    table(["Викликів", "Сумарно, мс", "Середнє, мс", "Запит"],
          [[r["calls"], fmt(r["total_ms"]), fmt(r["mean_ms"], 2), "`" + str(r["query"])[:110].replace("|", "/") + "`"]
           for _, r in st.iterrows()])

# ---- знімки потоків account-service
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
    with open(path, encoding="utf-8", errors="replace") as f:
        lines = [l.split("| ", 1)[1] if "| " in l else l for l in f.read().splitlines()]
    dumps, cur, thread = [], None, None
    for l in lines:
        if l.startswith("Full thread dump"):
            cur = []
            dumps.append(cur)
            continue
        if cur is None:
            continue
        m = re.match(r'^"([^"]+)"', l)
        if m:
            thread = {"name": m.group(1), "state": "", "frames": []}
            cur.append(thread)
        elif thread and "java.lang.Thread.State:" in l:
            thread["state"] = l.split("State:")[1].strip().split()[0]
        elif thread and l.strip().startswith("at "):
            thread["frames"].append(l.strip())
    return dumps


rows = []
for s in ("s10", "s1000"):
    p = os.path.join(HOT, s, "raw", f"threads_{DIAG_POLICY}_account-service_load200.txt")
    if not os.path.exists(p):
        continue
    dumps = parse_dumps(p)
    for gname, rx in GROUPS:
        c = Counter()
        total = 0
        for d in dumps:
            for t in d:
                if rx.search(t["name"]):
                    c[thread_class(t["state"], t["frames"])] += 1
                    total += 1
        if total:
            rows.append([SERIES[s], gname, len(dumps), f"{total / len(dumps):.0f}",
                         "; ".join(f"{k} {100 * v / total:.0f} %" for k, v in c.most_common())])
if rows:
    out.append(f"Стани потоків account-service у фазі 200/с ({NAME[DIAG_POLICY]}; знімки kill -3):\n")
    table(["Серія", "Потоки", "Знімків", "Потоків у групі", "Розподіл станів"], rows)

text = "\n".join(out)
open(os.path.join(HOT, "hot.md"), "w", encoding="utf-8").write(text)
print(text)
