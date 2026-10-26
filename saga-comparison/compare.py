"""Порівняння «до / після» оптимізації outbox і Kafka: дві теки результатів (кожна вже оброблена analyze.py).

python saga-comparison/compare.py [before-dir] [after-dir]   (типово results і results-opt)
->  <after>/compare.md (таблиці для звіту), <after>/compare_*.csv, <after>/charts/compare_*.png
Змінні: OUT (ім'я md-файлу і префікс графіків/CSV, типово compare), ALIAS=до=після (пара політик із різними назвами, напр.
v3-adaptive=v3-adaptive-thompson), OVERHEAD_RATE (рівень навантаження для таблиці витрат, типово 30 або найменший спільний).
"""
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
BEFORE = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "results")
AFTER = sys.argv[2] if len(sys.argv) > 2 else os.path.join(HERE, "results-opt")
ALL = ["v1", "v2", "v3-adaptive", "v3-adaptive-thompson", "v3-adaptive-epsilon", "v3-speculative", "v3-conservative"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive": "v3 RASS", "v3-adaptive-thompson": "v3 RASS-TS", "v3-adaptive-epsilon": "v3 RASS-ε",
        "v3-speculative": "v3 SPEC", "v3-conservative": "v3 CONS"}
OUT = os.environ.get("OUT", "compare")
# підпис графіків: що порівнюємо (типово - оптимізацію outbox і Kafka)
WHAT = os.environ.get("WHAT", "оптимізації outbox і Kafka")
ALIAS = dict(a.split("=") for a in os.environ["ALIAS"].split(",")) if os.environ.get("ALIAS") else {}
out = []


def ms(m, sd):
    if pd.isna(m):
        return "—"
    return f"{m:,.0f} ± {0 if pd.isna(sd) else sd:,.0f}".replace(",", " ")


def num(m, sd, d=1):
    if pd.isna(m):
        return "—"
    return f"{m:.{d}f} ± {0 if pd.isna(sd) else sd:.{d}f}"


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    out.append("")


lb = pd.read_csv(os.path.join(BEFORE, "summary_load.csv"))
la = pd.read_csv(os.path.join(AFTER, "summary_load.csv"))
rates = sorted(set(lb["rate"]) | set(la["rate"]))
# пари політик (до, після): однакові назви або пара з ALIAS; NAME - за назвою «після»
PAIRS = [(p, p) for p in ALL if p in set(lb["policy"]) and p in set(la["policy"])]
for b_name, a_name in ALIAS.items():
    if b_name in set(lb["policy"]) and a_name in set(la["policy"]):
        PAIRS.append((b_name, a_name))
PAIRS.sort(key=lambda pr: ALL.index(pr[1]))
ORDER = [a for _, a in PAIRS]
BEFORE_OF = {a: b for b, a in PAIRS}


def cell(df, p, r, col, fmt):
    if df is lb:
        p = BEFORE_OF.get(p, p)
    d = df[(df["policy"] == p) & (df["rate"] == r)]
    return fmt(d[f"{col}_mean"].iloc[0], d[f"{col}_sd"].iloc[0]) if not d.empty else "—"


for col, title, fmt in (("e2e_p50_ms", "Медіана e2e, мс", ms), ("e2e_p95_ms", "p95 e2e, мс", ms),
                        ("e2e_p99_ms", "p99 e2e, мс", ms),
                        ("throughput_completed_per_s", "Завершених переказів/с", num),
                        ("http_error_share", "Частка відхилених POST (429 допуску)", lambda m, s: num(m, s, 3))):
    out.append(f"**{title}** (до → після):\n")
    rows = []
    for p in ORDER:
        for tag, df in (("до", lb), ("після", la)):
            rows.append([f"{NAME[p]} {tag}"] + [cell(df, p, r, col, fmt) for r in rates])
    table(["Політика"] + [f"{r}/с" for r in rates], rows)

# стеля: найбільша пропускна здатність за всіма рівнями навантаження
rows = []
ceil = []
for p in ORDER:
    b = lb[lb["policy"] == BEFORE_OF[p]].sort_values("throughput_completed_per_s_mean").iloc[-1]
    a = la[la["policy"] == p].sort_values("throughput_completed_per_s_mean").iloc[-1]
    rows.append([NAME[p], f"{b['throughput_completed_per_s_mean']:.1f} (при {b['rate']:.0f}/с)",
                 f"{a['throughput_completed_per_s_mean']:.1f} (при {a['rate']:.0f}/с)",
                 f"×{a['throughput_completed_per_s_mean'] / b['throughput_completed_per_s_mean']:.2f}"])
    ceil.append({"policy": p, "before": b["throughput_completed_per_s_mean"], "before_rate": b["rate"],
                 "after": a["throughput_completed_per_s_mean"], "after_rate": a["rate"]})
out.append("**Стеля пропускної здатності** (найбільше завершених переказів/с серед рівнів навантаження):\n")
table(["Політика", "До", "Після", "Зміна"], rows)
pd.DataFrame(ceil).to_csv(os.path.join(AFTER, f"{OUT}_ceiling.csv"), index=False)

# накладні витрати на переказ при спільному рівні навантаження (типово 30/с: нижче насичення «до» в основних серіях)
common = sorted(set(lb["rate"]) & set(la["rate"]))
ORATE = int(os.environ.get("OVERHEAD_RATE", 30 if 30 in common else common[0]))
rows = []
for p in ORDER:
    r = []
    for col, f in (("saga_messages_per_transfer", lambda m, s: f"{m:.1f}"), ("all_messages_per_transfer", lambda m, s: f"{m:.1f}"),
                   ("db_rows_per_transfer", lambda m, s: f"{m:.1f}"), ("cpu_total_pct", lambda m, s: num(m, s, 0)),
                   ("cpu_kafka_pct", lambda m, s: num(m, s, 1))):
        r.append(f"{cell(lb, p, ORATE, col, f)} → {cell(la, p, ORATE, col, f)}")
    rows.append([NAME[p]] + r)
out.append(f"**Накладні витрати при {ORATE}/с** (до → після):\n")
table(["Політика", "Повідомлень саги", "Повідомлень усього", "Рядків БД", "CPU сумарно, %", "CPU Kafka, %"], rows)

# CPU за контейнерами при найбільшому спільному навантаженні (середнє за фазу, % одного ядра)
rb_path, ra_path = os.path.join(BEFORE, "resources.csv"), os.path.join(AFTER, "resources.csv")
if os.path.exists(rb_path) and os.path.exists(ra_path):
    top = common[-1]
    resb, resa = pd.read_csv(rb_path), pd.read_csv(ra_path)
    resb, resa = resb[(resb["experiment"] == "load") & (resb["rate"] == top)], resa[(resa["experiment"] == "load") & (resa["rate"] == top)]
    containers = ["transfer-service", "account-service", "fraud-service", "transaction-service", "kafka", "transfer-db",
                  "account-db", "fraud-db", "api-gateway"]
    rows = []
    for c in containers:
        r = [c]
        for p in ORDER:
            x = resb[(resb["policy"] == BEFORE_OF[p]) & (resb["container"] == c)]["cpu_avg_pct"].mean()
            y = resa[(resa["policy"] == p) & (resa["container"] == c)]["cpu_avg_pct"].mean()
            r.append(f"{x:.0f} → {y:.0f}" if not (pd.isna(x) or pd.isna(y)) else "—")
        rows.append(r)
    out.append(f"**CPU за контейнерами при {top}/с, % одного ядра** (середнє за фазу; до → після):\n")
    table(["Контейнер"] + [NAME[p] for p in ORDER], rows)

# дрейф: вартість J (лише якщо обидві серії мають дрейф)
if os.path.exists(os.path.join(BEFORE, "summary_drift_cost.csv")) and os.path.exists(os.path.join(AFTER, "summary_drift_cost.csv")):
  db = pd.read_csv(os.path.join(BEFORE, "summary_drift_cost.csv"))
  da = pd.read_csv(os.path.join(AFTER, "summary_drift_cost.csv"))
  phases = list(dict.fromkeys(db["phase"]))
  rows = []
  for p in ORDER:
      r = [NAME[p]]
      for ph in phases:
          b = db[(db["policy"] == BEFORE_OF[p]) & (db["phase"] == ph)]["J_ms_mean"]
          a = da[(da["policy"] == p) & (da["phase"] == ph)]["J_ms_mean"]
          r.append(f"{b.iloc[0]:.1f} → {a.iloc[0]:.1f}" if not b.empty and not a.empty else "—")
      rows.append(r)
  out.append("**Вартість J при дрейфі ризику, мс** (J = 0.2 · T + 1500 мс · частка компенсацій; до → після):\n")
  table(["Політика"] + phases, rows)
  rg = pd.read_csv(os.path.join(AFTER, "summary_drift_regret.csv"))
  rgb = pd.read_csv(os.path.join(BEFORE, "summary_drift_regret.csv"))
  rows = [[r["phase"], f"{rb['regret_pct']:+.1f} %", f"{r['regret_pct']:+.1f} %"] for (_, r), (_, rb) in zip(rg.iterrows(), rgb.iterrows())]
  out.append("**RASS відносно кращої фіксованої політики** (від'ємне - RASS дешевша):\n")
  table(["Фаза", "До", "Після"], rows)

# відновлення після збоїв (системні тести)
# «до» - старий код на тих самих (детермінованих) сценаріях, що й «після»; файл лежить поряд із результатами «після»
rb = os.path.join(AFTER, "resilience_before.csv")
if not os.path.exists(rb):
    rb = os.path.join(BEFORE, "resilience.csv")
ra = os.path.join(AFTER, "resilience.csv")
if os.path.exists(rb) and os.path.exists(ra):
    b = pd.read_csv(rb)
    a = pd.read_csv(ra)
    scen = list(dict.fromkeys(b["scenario"].str.replace(r" in (COMPLETING|SETTLING)", "", regex=True)))
    b["s"] = b["scenario"].str.replace(r" in (COMPLETING|SETTLING)", "", regex=True)
    a["s"] = a["scenario"].str.replace(r" in (COMPLETING|SETTLING)", "", regex=True)
    rows = []
    for s in scen:
        r = [s]
        for v in ("v1", "v2", "v3"):
            x = b[(b["version"] == v) & (b["s"] == s)]
            y = a[(a["version"] == v) & (a["s"] == s)]
            r.append(f"{x['settle_seconds_after_fault'].iloc[0]:.1f} → {y['settle_seconds_after_fault'].iloc[0]:.1f}"
                     if not x.empty and not y.empty else "—")
        rows.append(r)
    viol = int(a["invariant_violations"].sum())
    out.append(f"**Відновлення після збою, с** (системні тести; до → після; порушень інваріанта після: {viol}):\n")
    table(["Сценарій", "v1", "v2", "v3"], rows)

# графіки «до / після»: медіана за навантаженням і стеля пропускної здатності
CH = os.path.join(AFTER, "charts")
os.makedirs(CH, exist_ok=True)
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive": "#2ca02c", "v3-adaptive-thompson": "#2ca02c",
         "v3-adaptive-epsilon": "#bcbd22", "v3-speculative": "#9467bd", "v3-conservative": "#8c564b"}
fig, ax = plt.subplots(figsize=(8, 4.8))
for p in ORDER:
    for tag, df, style in (("до", lb, "--"), ("після", la, "-")):
        d = df[df["policy"] == (BEFORE_OF[p] if df is lb else p)].sort_values("rate")
        ax.plot(d["rate"], d["e2e_p50_ms_mean"], style, marker="o", color=COLOR[p], label=f"{NAME[p]} {tag}")
ax.set_yscale("log")
ax.set_xlabel("Подане навантаження, переказів/с")
ax.set_ylabel("Медіана тривалості саги, мс (лог. шкала)")
ax.set_title(f"Медіана e2e до (пунктир) і після (суцільна) {WHAT}")
ax.grid(alpha=0.3)
ax.legend(fontsize=7, ncol=2)
fig.tight_layout()
fig.savefig(os.path.join(CH, f"{OUT}_median.png"), dpi=150)
plt.close(fig)

cd = pd.DataFrame(ceil)
fig, ax = plt.subplots(figsize=(8, 4.2))
x = range(len(cd))
ax.bar([i - 0.2 for i in x], cd["before"], 0.4, label="до", color="#bbbbbb")
ax.bar([i + 0.2 for i in x], cd["after"], 0.4, label="після", color="#2ca02c")
for i, r in cd.iterrows():
    ax.text(i - 0.2, r["before"] + 1, f"{r['before']:.1f}", ha="center", fontsize=8)
    ax.text(i + 0.2, r["after"] + 1, f"{r['after']:.1f}", ha="center", fontsize=8)
ax.set_xticks(list(x), [NAME[p] for p in cd["policy"]])
ax.set_ylabel("Найбільше завершених переказів/с")
ax.set_title(f"Стеля пропускної здатності до і після {WHAT}")
ax.grid(axis="y", alpha=0.3)
ax.legend()
fig.tight_layout()
fig.savefig(os.path.join(CH, f"{OUT}_ceiling.png"), dpi=150)
plt.close(fig)

text = "\n".join(out)
open(os.path.join(AFTER, f"{OUT}.md"), "w", encoding="utf-8").write(text)
print(text)
