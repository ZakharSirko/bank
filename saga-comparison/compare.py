"""Порівняння «до / після» оптимізації outbox і Kafka: дві теки результатів (кожна вже оброблена analyze.py).

python saga-comparison/compare.py [before-dir] [after-dir]   (типово results і results-opt)
->  <after>/compare.md (таблиці для звіту), <after>/compare_*.csv
"""
import os
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
BEFORE = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "results")
AFTER = sys.argv[2] if len(sys.argv) > 2 else os.path.join(HERE, "results-opt")
ORDER = ["v1", "v2", "v3-adaptive", "v3-speculative", "v3-conservative"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive": "v3 RASS", "v3-speculative": "v3 SPEC", "v3-conservative": "v3 CONS"}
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


def cell(df, p, r, col, fmt):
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
    b = lb[lb["policy"] == p].sort_values("throughput_completed_per_s_mean").iloc[-1]
    a = la[la["policy"] == p].sort_values("throughput_completed_per_s_mean").iloc[-1]
    rows.append([NAME[p], f"{b['throughput_completed_per_s_mean']:.1f} (при {b['rate']:.0f}/с)",
                 f"{a['throughput_completed_per_s_mean']:.1f} (при {a['rate']:.0f}/с)",
                 f"×{a['throughput_completed_per_s_mean'] / b['throughput_completed_per_s_mean']:.2f}"])
    ceil.append({"policy": p, "before": b["throughput_completed_per_s_mean"], "before_rate": b["rate"],
                 "after": a["throughput_completed_per_s_mean"], "after_rate": a["rate"]})
out.append("**Стеля пропускної здатності** (найбільше завершених переказів/с серед рівнів навантаження):\n")
table(["Політика", "До", "Після", "Зміна"], rows)
pd.DataFrame(ceil).to_csv(os.path.join(AFTER, "compare_ceiling.csv"), index=False)

# накладні витрати на переказ при 30/с (обидві серії мають цей рівень і він нижче насичення «до»)
rows = []
for p in ORDER:
    r = []
    for col, f in (("saga_messages_per_transfer", lambda m, s: f"{m:.1f}"), ("all_messages_per_transfer", lambda m, s: f"{m:.1f}"),
                   ("db_rows_per_transfer", lambda m, s: f"{m:.1f}"), ("cpu_total_pct", lambda m, s: num(m, s, 0)),
                   ("cpu_kafka_pct", lambda m, s: num(m, s, 1))):
        r.append(f"{cell(lb, p, 30, col, f)} → {cell(la, p, 30, col, f)}")
    rows.append([NAME[p]] + r)
out.append("**Накладні витрати при 30/с** (до → після):\n")
table(["Політика", "Повідомлень саги", "Повідомлень усього", "Рядків БД", "CPU сумарно, %", "CPU Kafka, %"], rows)

# дрейф: вартість J
db = pd.read_csv(os.path.join(BEFORE, "summary_drift_cost.csv"))
da = pd.read_csv(os.path.join(AFTER, "summary_drift_cost.csv"))
phases = list(dict.fromkeys(db["phase"]))
rows = []
for p in ORDER:
    r = [NAME[p]]
    for ph in phases:
        b = db[(db["policy"] == p) & (db["phase"] == ph)]["J_ms_mean"]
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

text = "\n".join(out)
open(os.path.join(AFTER, "compare.md"), "w", encoding="utf-8").write(text)
print(text)
