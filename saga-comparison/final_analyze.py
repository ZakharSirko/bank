"""Final campaign (branch final-opt): summaries for FINAL-RESULTS-REPORT.md.

python saga-comparison/analyze.py saga-comparison/results-final/load
DRIFT_PHASE_S=30 python saga-comparison/analyze.py saga-comparison/results-final/risk
python saga-comparison/final_analyze.py   ->  results-final/final.md, results-final/charts/*.png
Input:
  results-final/load        - realistic profile, 100-700/s, v1 / v2 / v3 RASS-TS, 3 repeats
  results-final/risk        - drift, business failures, mixed buckets; fraud and reserve +300 ms; all policies, 2 repeats
  results-final/resilience  - failure scenarios (system-tests, Toxiproxy), 2 repeats
  results-ceil3/final       - R4 (stage 3), for the "before / after" of the final optimisation
"""
import glob
import json
import os
import shutil

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "results-final")
CH = os.path.join(OUT, "charts")
os.makedirs(CH, exist_ok=True)
LOAD, RISK = os.path.join(OUT, "load"), os.path.join(OUT, "risk")
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
ALL = ORDER + ["v3-adaptive-epsilon", "v3-adaptive-greedy", "v3-speculative", "v3-conservative"]
NAME = {"v1": "v1 оркестрація", "v2": "v2 хореографія", "v3-adaptive-thompson": "v3 RASS-TS",
        "v3-adaptive-epsilon": "v3 RASS ε-greedy", "v3-adaptive-greedy": "v3 RASS greedy (ε = 0)",
        "v3-speculative": "v3 завжди спекулятивна",
        "v3-conservative": "v3 завжди консервативна"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive-thompson": "#2ca02c"}
out = []


def read(*parts):
    path = os.path.join(*parts)
    return pd.read_csv(path) if os.path.exists(path) else pd.DataFrame()


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


def fmt(value, digits=0):
    return "—" if value is None or pd.isna(value) else f"{value:,.{digits}f}".replace(",", " ")


def ms(series, digits=0, scale=1.0):
    """mean ± standard deviation (over repeats)."""
    series = series.dropna() * scale
    if series.empty:
        return "—"
    return fmt(series.mean(), digits) if len(series) < 2 else f"{fmt(series.mean(), digits)} ± {fmt(series.std(), digits)}"


load = read(LOAD, "runs.csv")
load = load[load["experiment"] == "load"] if not load.empty else load

# ---- ceiling: max completed/s over levels in each repeat
out.append("## Стеля пропускної здатності (реалістичний профіль, 3 повторення)\n")
r4 = read(HERE, "results-ceil3", "final", "runs.csv")
rows, ceil = [], {}
for policy in ORDER:
    subset = load[load["policy"] == policy]
    per_rep = subset.loc[subset.groupby("rep")["throughput_completed_per_s"].idxmax()] if not subset.empty else subset
    ceil[policy] = per_rep["throughput_completed_per_s"]
    before = r4[r4["policy"] == policy]["throughput_completed_per_s"].max() if not r4.empty else None
    rows.append([NAME[policy], ms(per_rep["throughput_completed_per_s"], 1),
                 " / ".join(fmt(value, 1) for value in per_rep["throughput_completed_per_s"]),
                 ", ".join(str(int(rate)) for rate in per_rep["rate"]), fmt(before, 1),
                 f"{100 * (ceil[policy].mean() / before - 1):+.0f} %" if before else "—"])
table(["Версія", "Стеля, переказів/с (середнє ± σ)", "Повторення 1 / 2 / 3", "При навантаженні, /с",
       "R4 (етап 3)", "Зміна"], rows)

# ---- per load level
out.append("**За рівнями навантаження** (середнє ± σ трьох повторень):\n")
rows = []
for policy in ORDER:
    for rate in sorted(load["rate"].unique()):
        subset = load[(load["policy"] == policy) & (load["rate"] == rate)]
        rows.append([NAME[policy], int(rate), ms(subset["throughput_completed_per_s"], 1), ms(subset["e2e_p50_ms"]), ms(subset["e2e_p95_ms"]),
                     ms(subset["e2e_p99_ms"]), ms(subset["http_error_share"], 1, 100), ms(subset["cpu_total_pct"] * 10 / subset["throughput_completed_per_s"], 1),
                     ms(subset["speculative_share"], 2) if policy.startswith("v3") else "—"])
table(["Версія", "Навантаження/с", "Завершено/с", "p50, мс", "p95, мс", "p99, мс", "429, %", "CPU-мс на переказ",
       "Частка спекуляцій"], rows)

# ---- R4 (stage 3, 1 repeat) -> final (mean of 3 repeats) per level
rows = []
for policy in ORDER:
    for rate in (500, 600, 700):
        before = r4[(r4["policy"] == policy) & (r4["rate"] == rate)] if not r4.empty else r4
        after = load[(load["policy"] == policy) & (load["rate"] == rate)]
        if before.empty or after.empty:
            continue
        rows.append([NAME[policy], rate, f"{fmt(before['throughput_completed_per_s'].mean(), 1)} → {fmt(after['throughput_completed_per_s'].mean(), 1)}",
                     f"{fmt(before['e2e_p50_ms'].mean())} / {fmt(before['e2e_p95_ms'].mean())} → {fmt(after['e2e_p50_ms'].mean())} / {fmt(after['e2e_p95_ms'].mean())}",
                     f"{fmt(100 * before['http_error_share'].mean(), 1)} → {fmt(100 * after['http_error_share'].mean(), 1)}",
                     f"{fmt((before['cpu_total_pct'] * 10 / before['throughput_completed_per_s']).mean(), 1)} → "
                     f"{fmt((after['cpu_total_pct'] * 10 / after['throughput_completed_per_s']).mean(), 1)}"])
out.append("**R4 (етап 3, 1 повторення) → фінал (середнє 3 повторень)** при тому самому навантаженні:\n")
table(["Версія", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429, %", "CPU-мс на переказ"], rows)

# ---- load charts
for metric, ylabel, fname, log in (("throughput_completed_per_s", "Завершено переказів/с", "final_throughput.png", False),
                                   ("e2e_p95_ms", "p95 тривалості саги, мс", "final_p95.png", True),
                                   ("e2e_p50_ms", "p50 тривалості саги, мс", "final_p50.png", True)):
    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    for policy in ORDER:
        grouped = load[load["policy"] == policy].groupby("rate")[metric]
        mean, std = grouped.mean(), grouped.std()
        ax.errorbar(mean.index, mean.values, yerr=std.values, marker="o", capsize=3, color=COLOR[policy], label=NAME[policy])
    if metric == "throughput_completed_per_s":
        ax.plot([100, 700], [100, 700], ":", color="grey", linewidth=0.8, label="подане навантаження")
    if log:
        ax.set_yscale("log")
    ax.set_xlabel("Навантаження, переказів/с")
    ax.set_ylabel(ylabel)
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, fname), dpi=150)
    plt.close(fig)

# ---- ceiling history (values from earlier reports; the last column is this campaign)
HISTORY = [  # stage, report, v1, v2, v3
    ("до оптимізацій", "OUTBOX-KAFKA-OPT-REPORT.md («до»)", 28.1, 33.7, 29.3),
    ("outbox і Kafka", "OUTBOX-KAFKA-OPT-REPORT.md", 78.6, 75.7, 93.6),
    ("пропускна здатність", "THROUGHPUT-OPT-REPORT.md", 133, 150, 140),
    ("етап 1 стелі", "CEILING-OPT-REPORT.md", 400, 297, 298),
    ("етап 2 (R3)", "CEILING-OPT-2-REPORT.md", 378, 381, 424),
    ("етап 3 (R4)", "CEILING-OPT-3-REPORT.md", 450, 426, 545),
]
final = tuple(ceil[policy].mean() for policy in ORDER)
fig, ax = plt.subplots(figsize=(9, 4.5))
labels = [stage[0] for stage in HISTORY] + ["фінал"]
width = 0.27
for index, policy in enumerate(ORDER):
    vals = [stage[2 + index] for stage in HISTORY] + [final[index]]
    xs = [position + (index - 1) * width for position in range(len(labels))]
    ax.bar(xs, vals, width, color=COLOR[policy], label=NAME[policy])
ax.set_xticks(range(len(labels)))
ax.set_xticklabels(labels, fontsize=8, rotation=12)
ax.set_ylabel("Стеля, переказів/с (логарифмічна шкала)")
ax.set_yscale("log")
ax.set_yticks([25, 50, 100, 200, 300, 500])
ax.yaxis.set_major_formatter(matplotlib.ticker.ScalarFormatter())
ax.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
ax.grid(alpha=0.3, axis="y")
ax.legend(fontsize=8)
fig.tight_layout()
fig.savefig(os.path.join(CH, "final_ceiling_history.png"), dpi=150)
plt.close(fig)
out.append("**Історія стелі, переказів/с** (до етапу 3 - з відповідних звітів, профілі й тривалості фаз різні):\n")
table(["Етап", "Звіт", NAME["v1"], NAME["v2"], NAME["v3-adaptive-thompson"]],
      [[stage[0], stage[1], stage[2], stage[3], stage[4]] for stage in HISTORY] + [["**фінал**", "FINAL-RESULTS-REPORT.md"] +
                                                          [f"**{fmt(value)}**" for value in final]])

# ---- risk: analyze.py summaries
for name, title in (("summary_failmix.csv", "Бізнес-відмови (20 % антифрод + 10 % брак коштів, 20/с)"),
                    ("summary_drift_cost.csv", "Дрейф ризику: середня тривалість, компенсації, J"),
                    ("summary_drift_regret.csv", "Дрейф ризику: відставання від найкращої фіксованої політики"),
                    ("summary_drift_lag.csv", "Дрейф ризику: запізнення перемикання, с"),
                    ("summary_mixed.csv", "Змішані кошики"),
                    ("summary_mixed_regret.csv", "Змішані кошики: відставання від найкращої фіксованої")):
    summary = read(RISK, name)
    if summary.empty:
        continue
    out.append(f"**{title}** (`results-final/risk/{name}`):\n")
    summary = summary.copy()
    if "policy" in summary.columns:
        summary["policy"] = summary["policy"].map(lambda value: NAME.get(value, value))
    table(list(summary.columns), [[fmt(value, 2) if isinstance(value, float) else value for value in row] for row in summary.itertuples(index=False)])

# ---- money invariant and ERRORs in logs
out.append("## Інваріант грошей у кожній сесії\n")
rows = []
for tag, folder in (("навантаження", LOAD), ("ризик", RISK)):
    sessions = read(folder, "sessions.csv")
    for _, row in sessions.iterrows():
        rows.append([tag, NAME.get(row["policy"], row["policy"]), row["rep"], row["money_balance_minus_deposits"],
                     row["reservations_left"], sum(json.loads(row["errors"]).values())])
table(["Серія", "Політика", "Повт.", "Баланси + незгорнуті − депозити", "Активних резервів", "ERROR у логах (5 сервісів)"], rows)

# ---- failures
res = [pd.read_csv(path).assign(rep=index + 1) for index, path in enumerate(sorted(glob.glob(os.path.join(OUT, "resilience", "resilience_r*.csv"))))]
if res:
    resilience = pd.concat(res)
    resilience["scenario"] = resilience["scenario"].str.replace(r" in (COMPLETING|SETTLING)", " (між зарахуванням і списанням)", regex=True)
    grouped = resilience.groupby(["version", "scenario"], sort=False)
    totals = grouped.agg(transfers=("transfers", "sum"), completed=("completed", "sum"), settle=("settle_seconds_after_fault", "mean"),
              settle_min=("settle_seconds_after_fault", "min"), settle_max=("settle_seconds_after_fault", "max"),
              violations=("invariant_violations", "sum"), reps=("rep", "nunique")).reset_index()
    out.append(f"## Збої інфраструктури ({len(res)} повторення)\n")
    table(["Версія", "Сценарій", "Переказів (усього)", "Завершено", "Завершення після збою, с (середнє; мін–макс)",
           "Порушень інваріанта"],
          [[scenario.version, scenario.scenario, scenario.transfers, scenario.completed, f"{fmt(scenario.settle, 1)} ({fmt(scenario.settle_min, 1)}–{fmt(scenario.settle_max, 1)})",
            scenario.violations] for scenario in totals.itertuples()])

# ---- analyze.py charts -> results-final/charts
for folder, prefix in ((LOAD, "load_"), (RISK, "risk_")):
    for path in glob.glob(os.path.join(folder, "charts", "*.png")):
        name = os.path.basename(path)
        shutil.copy(path, os.path.join(CH, name if name.startswith(prefix) else prefix + name))

text = "\n".join(out)
open(os.path.join(OUT, "final.md"), "w", encoding="utf-8").write(text)
print(text)
