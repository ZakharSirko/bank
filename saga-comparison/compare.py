""""Before / after" comparison of the outbox and Kafka optimisation: two results folders (each already processed by analyze.py).

python saga-comparison/compare.py [before-dir] [after-dir]   (default results and results-opt)
->  <after>/compare.md (report tables), <after>/compare_*.csv, <after>/charts/compare_*.png
Variables: OUT (md file name and chart/CSV prefix, default compare), ALIAS=before=after (a policy pair with different names,
e.g. v3-adaptive=v3-adaptive-thompson), OVERHEAD_RATE (load level of the overhead table, default 30 or the lowest common one).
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
# chart caption: what is compared (by default the outbox and Kafka optimisation)
WHAT = os.environ.get("WHAT", "оптимізації outbox і Kafka")
ALIAS = dict(pair.split("=") for pair in os.environ["ALIAS"].split(",")) if os.environ.get("ALIAS") else {}
out = []


def ms(mean, sd):
    if pd.isna(mean):
        return "—"
    return f"{mean:,.0f} ± {0 if pd.isna(sd) else sd:,.0f}".replace(",", " ")


def num(mean, sd, digits=1):
    if pd.isna(mean):
        return "—"
    return f"{mean:.{digits}f} ± {0 if pd.isna(sd) else sd:.{digits}f}"


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


lb = pd.read_csv(os.path.join(BEFORE, "summary_load.csv"))
la = pd.read_csv(os.path.join(AFTER, "summary_load.csv"))
rates = sorted(set(lb["rate"]) | set(la["rate"]))
# policy pairs (before, after): equal names or a pair from ALIAS; NAME by the "after" name
PAIRS = [(policy, policy) for policy in ALL if policy in set(lb["policy"]) and policy in set(la["policy"])]
for b_name, a_name in ALIAS.items():
    if b_name in set(lb["policy"]) and a_name in set(la["policy"]):
        PAIRS.append((b_name, a_name))
PAIRS.sort(key=lambda pr: ALL.index(pr[1]))
ORDER = [after for _, after in PAIRS]
BEFORE_OF = {after: before for before, after in PAIRS}


def cell(df, policy, rate, col, fmt):
    if df is lb:
        policy = BEFORE_OF.get(policy, policy)
    subset = df[(df["policy"] == policy) & (df["rate"] == rate)]
    return fmt(subset[f"{col}_mean"].iloc[0], subset[f"{col}_sd"].iloc[0]) if not subset.empty else "—"


for col, title, fmt in (("e2e_p50_ms", "Медіана e2e, мс", ms), ("e2e_p95_ms", "p95 e2e, мс", ms),
                        ("e2e_p99_ms", "p99 e2e, мс", ms),
                        ("throughput_completed_per_s", "Завершених переказів/с", num),
                        ("http_error_share", "Частка відхилених POST (429 допуску)", lambda mean, std: num(mean, std, 3))):
    out.append(f"**{title}** (до → після):\n")
    rows = []
    for policy in ORDER:
        for tag, df in (("до", lb), ("після", la)):
            rows.append([f"{NAME[policy]} {tag}"] + [cell(df, policy, rate, col, fmt) for rate in rates])
    table(["Політика"] + [f"{rate}/с" for rate in rates], rows)

# ceiling: the highest throughput over all load levels
rows = []
ceil = []
for policy in ORDER:
    before = lb[lb["policy"] == BEFORE_OF[policy]].sort_values("throughput_completed_per_s_mean").iloc[-1]
    after = la[la["policy"] == policy].sort_values("throughput_completed_per_s_mean").iloc[-1]
    rows.append([NAME[policy], f"{before['throughput_completed_per_s_mean']:.1f} (при {before['rate']:.0f}/с)",
                 f"{after['throughput_completed_per_s_mean']:.1f} (при {after['rate']:.0f}/с)",
                 f"×{after['throughput_completed_per_s_mean'] / before['throughput_completed_per_s_mean']:.2f}"])
    ceil.append({"policy": policy, "before": before["throughput_completed_per_s_mean"], "before_rate": before["rate"],
                 "after": after["throughput_completed_per_s_mean"], "after_rate": after["rate"]})
out.append("**Стеля пропускної здатності** (найбільше завершених переказів/с серед рівнів навантаження):\n")
table(["Політика", "До", "Після", "Зміна"], rows)
pd.DataFrame(ceil).to_csv(os.path.join(AFTER, f"{OUT}_ceiling.csv"), index=False)

# overhead per transfer at a common load level (default 30/s: below the "before" saturation in the main series)
common = sorted(set(lb["rate"]) & set(la["rate"]))
ORATE = int(os.environ.get("OVERHEAD_RATE", 30 if 30 in common else common[0]))
rows = []
for policy in ORDER:
    row = []
    for col, formatter in (("saga_messages_per_transfer", lambda mean, std: f"{mean:.1f}"), ("all_messages_per_transfer", lambda mean, std: f"{mean:.1f}"),
                   ("db_rows_per_transfer", lambda mean, std: f"{mean:.1f}"), ("cpu_total_pct", lambda mean, std: num(mean, std, 0)),
                   ("cpu_kafka_pct", lambda mean, std: num(mean, std, 1))):
        row.append(f"{cell(lb, policy, ORATE, col, formatter)} → {cell(la, policy, ORATE, col, formatter)}")
    rows.append([NAME[policy]] + row)
out.append(f"**Накладні витрати при {ORATE}/с** (до → після):\n")
table(["Політика", "Повідомлень саги", "Повідомлень усього", "Рядків БД", "CPU сумарно, %", "CPU Kafka, %"], rows)

# CPU per container at the highest common load (phase mean, % of one core)
rb_path, ra_path = os.path.join(BEFORE, "resources.csv"), os.path.join(AFTER, "resources.csv")
if os.path.exists(rb_path) and os.path.exists(ra_path):
    top = common[-1]
    resb, resa = pd.read_csv(rb_path), pd.read_csv(ra_path)
    resb, resa = resb[(resb["experiment"] == "load") & (resb["rate"] == top)], resa[(resa["experiment"] == "load") & (resa["rate"] == top)]
    containers = ["transfer-service", "account-service", "fraud-service", "transaction-service", "kafka", "transfer-db",
                  "account-db", "fraud-db", "api-gateway"]
    rows = []
    for container in containers:
        row = [container]
        for policy in ORDER:
            before = resb[(resb["policy"] == BEFORE_OF[policy]) & (resb["container"] == container)]["cpu_avg_pct"].mean()
            after = resa[(resa["policy"] == policy) & (resa["container"] == container)]["cpu_avg_pct"].mean()
            row.append(f"{before:.0f} → {after:.0f}" if not (pd.isna(before) or pd.isna(after)) else "—")
        rows.append(row)
    out.append(f"**CPU за контейнерами при {top}/с, % одного ядра** (середнє за фазу; до → після):\n")
    table(["Контейнер"] + [NAME[policy] for policy in ORDER], rows)

# drift: cost J (only when both series have a drift)
if os.path.exists(os.path.join(BEFORE, "summary_drift_cost.csv")) and os.path.exists(os.path.join(AFTER, "summary_drift_cost.csv")):
  db = pd.read_csv(os.path.join(BEFORE, "summary_drift_cost.csv"))
  da = pd.read_csv(os.path.join(AFTER, "summary_drift_cost.csv"))
  phases = list(dict.fromkeys(db["phase"]))
  rows = []
  for policy in ORDER:
      row = [NAME[policy]]
      for ph in phases:
          before = db[(db["policy"] == BEFORE_OF[policy]) & (db["phase"] == ph)]["J_ms_mean"]
          after = da[(da["policy"] == policy) & (da["phase"] == ph)]["J_ms_mean"]
          row.append(f"{before.iloc[0]:.1f} → {after.iloc[0]:.1f}" if not before.empty and not after.empty else "—")
      rows.append(row)
  out.append("**Вартість J при дрейфі ризику, мс** (J = 0.2 · T + 1500 мс · частка компенсацій; до → після):\n")
  table(["Політика"] + phases, rows)
  rg = pd.read_csv(os.path.join(AFTER, "summary_drift_regret.csv"))
  rgb = pd.read_csv(os.path.join(BEFORE, "summary_drift_regret.csv"))
  rows = [[row["phase"], f"{rb['regret_pct']:+.1f} %", f"{row['regret_pct']:+.1f} %"] for (_, row), (_, rb) in zip(rg.iterrows(), rgb.iterrows())]
  out.append("**RASS відносно кращої фіксованої політики** (від'ємне - RASS дешевша):\n")
  table(["Фаза", "До", "Після"], rows)

# recovery after failures (system tests)
# "before" is the old code on the same (deterministic) scenarios as "after"; the file sits next to the "after" results
rb = os.path.join(AFTER, "resilience_before.csv")
if not os.path.exists(rb):
    rb = os.path.join(BEFORE, "resilience.csv")
ra = os.path.join(AFTER, "resilience.csv")
if os.path.exists(rb) and os.path.exists(ra):
    before = pd.read_csv(rb)
    after = pd.read_csv(ra)
    scen = list(dict.fromkeys(before["scenario"].str.replace(r" in (COMPLETING|SETTLING)", "", regex=True)))
    before["s"] = before["scenario"].str.replace(r" in (COMPLETING|SETTLING)", "", regex=True)
    after["s"] = after["scenario"].str.replace(r" in (COMPLETING|SETTLING)", "", regex=True)
    rows = []
    for scenario in scen:
        row = [scenario]
        for version in ("v1", "v2", "v3"):
            before_subset = before[(before["version"] == version) & (before["s"] == scenario)]
            after_subset = after[(after["version"] == version) & (after["s"] == scenario)]
            row.append(f"{before_subset['settle_seconds_after_fault'].iloc[0]:.1f} → {after_subset['settle_seconds_after_fault'].iloc[0]:.1f}"
                     if not before_subset.empty and not after_subset.empty else "—")
        rows.append(row)
    viol = int(after["invariant_violations"].sum())
    out.append(f"**Відновлення після збою, с** (системні тести; до → після; порушень інваріанта після: {viol}):\n")
    table(["Сценарій", "v1", "v2", "v3"], rows)

# "before / after" charts: median by load and throughput ceiling
CH = os.path.join(AFTER, "charts")
os.makedirs(CH, exist_ok=True)
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive": "#2ca02c", "v3-adaptive-thompson": "#2ca02c",
         "v3-adaptive-epsilon": "#bcbd22", "v3-speculative": "#9467bd", "v3-conservative": "#8c564b"}
fig, ax = plt.subplots(figsize=(8, 4.8))
for policy in ORDER:
    for tag, df, style in (("до", lb, "--"), ("після", la, "-")):
        subset = df[df["policy"] == (BEFORE_OF[policy] if df is lb else policy)].sort_values("rate")
        ax.plot(subset["rate"], subset["e2e_p50_ms_mean"], style, marker="o", color=COLOR[policy], label=f"{NAME[policy]} {tag}")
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
positions = range(len(cd))
ax.bar([index - 0.2 for index in positions], cd["before"], 0.4, label="до", color="#bbbbbb")
ax.bar([index + 0.2 for index in positions], cd["after"], 0.4, label="після", color="#2ca02c")
for index, row in cd.iterrows():
    ax.text(index - 0.2, row["before"] + 1, f"{row['before']:.1f}", ha="center", fontsize=8)
    ax.text(index + 0.2, row["after"] + 1, f"{row['after']:.1f}", ha="center", fontsize=8)
ax.set_xticks(list(positions), [NAME[policy] for policy in cd["policy"]])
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
