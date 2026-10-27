"""Фінальна кампанія (гілка final-opt): зведення для FINAL-RESULTS-REPORT.md.

python saga-comparison/analyze.py saga-comparison/results-final/load
DRIFT_PHASE_S=30 python saga-comparison/analyze.py saga-comparison/results-final/risk
python saga-comparison/final_analyze.py   ->  results-final/final.md, results-final/charts/*.png
Вхід:
  results-final/load        - реалістичний профіль, 100-700/с, v1 / v2 / v3 RASS-TS, 3 повторення
  results-final/risk        - дрейф, бізнес-відмови, змішані кошики; антифрод і резерв +300 мс; усі політики, 2 повторення
  results-final/resilience  - сценарії збоїв (system-tests, Toxiproxy), 2 повторення
  results-ceil3/final       - R4 (етап 3), для «до / після» фінальної оптимізації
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
ALL = ORDER + ["v3-adaptive-epsilon", "v3-speculative", "v3-conservative"]
NAME = {"v1": "v1 оркестрація", "v2": "v2 хореографія", "v3-adaptive-thompson": "v3 RASS-TS",
        "v3-adaptive-epsilon": "v3 RASS ε-greedy", "v3-speculative": "v3 завжди спекулятивна",
        "v3-conservative": "v3 завжди консервативна"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive-thompson": "#2ca02c"}
out = []


def read(*p):
    path = os.path.join(*p)
    return pd.read_csv(path) if os.path.exists(path) else pd.DataFrame()


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    out.append("")


def fmt(x, d=0):
    return "—" if x is None or pd.isna(x) else f"{x:,.{d}f}".replace(",", " ")


def ms(s, d=0, k=1.0):
    """середнє ± стандартне відхилення (за повтореннями)."""
    s = s.dropna() * k
    if s.empty:
        return "—"
    return fmt(s.mean(), d) if len(s) < 2 else f"{fmt(s.mean(), d)} ± {fmt(s.std(), d)}"


load = read(LOAD, "runs.csv")
load = load[load["experiment"] == "load"] if not load.empty else load

# ---- стеля: максимум завершених/с за рівнями в кожному повторенні
out.append("## Стеля пропускної здатності (реалістичний профіль, 3 повторення)\n")
r4 = read(HERE, "results-ceil3", "final", "runs.csv")
rows, ceil = [], {}
for p in ORDER:
    d = load[load["policy"] == p]
    per_rep = d.loc[d.groupby("rep")["throughput_completed_per_s"].idxmax()] if not d.empty else d
    ceil[p] = per_rep["throughput_completed_per_s"]
    b = r4[r4["policy"] == p]["throughput_completed_per_s"].max() if not r4.empty else None
    rows.append([NAME[p], ms(per_rep["throughput_completed_per_s"], 1),
                 " / ".join(fmt(x, 1) for x in per_rep["throughput_completed_per_s"]),
                 ", ".join(str(int(r)) for r in per_rep["rate"]), fmt(b, 1),
                 f"{100 * (ceil[p].mean() / b - 1):+.0f} %" if b else "—"])
table(["Версія", "Стеля, переказів/с (середнє ± σ)", "Повторення 1 / 2 / 3", "При навантаженні, /с",
       "R4 (етап 3)", "Зміна"], rows)

# ---- за рівнями
out.append("**За рівнями навантаження** (середнє ± σ трьох повторень):\n")
rows = []
for p in ORDER:
    for rate in sorted(load["rate"].unique()):
        d = load[(load["policy"] == p) & (load["rate"] == rate)]
        rows.append([NAME[p], int(rate), ms(d["throughput_completed_per_s"], 1), ms(d["e2e_p50_ms"]), ms(d["e2e_p95_ms"]),
                     ms(d["e2e_p99_ms"]), ms(d["http_error_share"], 1, 100), ms(d["cpu_total_pct"] * 10 / d["throughput_completed_per_s"], 1),
                     ms(d["speculative_share"], 2) if p.startswith("v3") else "—"])
table(["Версія", "Навантаження/с", "Завершено/с", "p50, мс", "p95, мс", "p99, мс", "429, %", "CPU-мс на переказ",
       "Частка спекуляцій"], rows)

# ---- R4 (етап 3, 1 повторення) -> фінал (середнє 3 повторень) за рівнями
rows = []
for p in ORDER:
    for rate in (500, 600, 700):
        a = r4[(r4["policy"] == p) & (r4["rate"] == rate)] if not r4.empty else r4
        b = load[(load["policy"] == p) & (load["rate"] == rate)]
        if a.empty or b.empty:
            continue
        rows.append([NAME[p], rate, f"{fmt(a['throughput_completed_per_s'].mean(), 1)} → {fmt(b['throughput_completed_per_s'].mean(), 1)}",
                     f"{fmt(a['e2e_p50_ms'].mean())} / {fmt(a['e2e_p95_ms'].mean())} → {fmt(b['e2e_p50_ms'].mean())} / {fmt(b['e2e_p95_ms'].mean())}",
                     f"{fmt(100 * a['http_error_share'].mean(), 1)} → {fmt(100 * b['http_error_share'].mean(), 1)}",
                     f"{fmt((a['cpu_total_pct'] * 10 / a['throughput_completed_per_s']).mean(), 1)} → "
                     f"{fmt((b['cpu_total_pct'] * 10 / b['throughput_completed_per_s']).mean(), 1)}"])
out.append("**R4 (етап 3, 1 повторення) → фінал (середнє 3 повторень)** при тому самому навантаженні:\n")
table(["Версія", "Навантаження/с", "Завершено/с", "p50 / p95, мс", "429, %", "CPU-мс на переказ"], rows)

# ---- графіки навантаження
for metric, ylabel, fname, log in (("throughput_completed_per_s", "Завершено переказів/с", "final_throughput.png", False),
                                   ("e2e_p95_ms", "p95 тривалості саги, мс", "final_p95.png", True),
                                   ("e2e_p50_ms", "p50 тривалості саги, мс", "final_p50.png", True)):
    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    for p in ORDER:
        g = load[load["policy"] == p].groupby("rate")[metric]
        m, s = g.mean(), g.std()
        ax.errorbar(m.index, m.values, yerr=s.values, marker="o", capsize=3, color=COLOR[p], label=NAME[p])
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

# ---- історія стелі (значення з попередніх звітів; останній стовпчик - ця кампанія)
HISTORY = [  # етап, звіт, v1, v2, v3
    ("до оптимізацій", "OUTBOX-KAFKA-OPT-REPORT.md («до»)", 28.1, 33.7, 29.3),
    ("outbox і Kafka", "OUTBOX-KAFKA-OPT-REPORT.md", 78.6, 75.7, 93.6),
    ("пропускна здатність", "THROUGHPUT-OPT-REPORT.md", 133, 150, 140),
    ("етап 1 стелі", "CEILING-OPT-REPORT.md", 400, 297, 298),
    ("етап 2 (R3)", "CEILING-OPT-2-REPORT.md", 378, 381, 424),
    ("етап 3 (R4)", "CEILING-OPT-3-REPORT.md", 450, 426, 545),
]
final = tuple(ceil[p].mean() for p in ORDER)
fig, ax = plt.subplots(figsize=(9, 4.5))
labels = [h[0] for h in HISTORY] + ["фінал"]
w = 0.27
for i, p in enumerate(ORDER):
    vals = [h[2 + i] for h in HISTORY] + [final[i]]
    xs = [x + (i - 1) * w for x in range(len(labels))]
    ax.bar(xs, vals, w, color=COLOR[p], label=NAME[p])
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
      [[h[0], h[1], h[2], h[3], h[4]] for h in HISTORY] + [["**фінал**", "FINAL-RESULTS-REPORT.md"] +
                                                          [f"**{fmt(v)}**" for v in final]])

# ---- ризик: зведення analyze.py
for name, title in (("summary_failmix.csv", "Бізнес-відмови (20 % антифрод + 10 % брак коштів, 20/с)"),
                    ("summary_drift_cost.csv", "Дрейф ризику: середня тривалість, компенсації, J"),
                    ("summary_drift_regret.csv", "Дрейф ризику: відставання від найкращої фіксованої політики"),
                    ("summary_drift_lag.csv", "Дрейф ризику: запізнення перемикання, с"),
                    ("summary_mixed.csv", "Змішані кошики"),
                    ("summary_mixed_regret.csv", "Змішані кошики: відставання від найкращої фіксованої")):
    s = read(RISK, name)
    if s.empty:
        continue
    out.append(f"**{title}** (`results-final/risk/{name}`):\n")
    s = s.copy()
    if "policy" in s.columns:
        s["policy"] = s["policy"].map(lambda x: NAME.get(x, x))
    table(list(s.columns), [[fmt(v, 2) if isinstance(v, float) else v for v in r] for r in s.itertuples(index=False)])

# ---- інваріант грошей і ERROR у логах
out.append("## Інваріант грошей у кожній сесії\n")
rows = []
for tag, d in (("навантаження", LOAD), ("ризик", RISK)):
    s = read(d, "sessions.csv")
    for _, r in s.iterrows():
        rows.append([tag, NAME.get(r["policy"], r["policy"]), r["rep"], r["money_balance_minus_deposits"],
                     r["reservations_left"], sum(json.loads(r["errors"]).values())])
table(["Серія", "Політика", "Повт.", "Баланси + незгорнуті − депозити", "Активних резервів", "ERROR у логах (5 сервісів)"], rows)

# ---- збої
res = [pd.read_csv(f).assign(rep=i + 1) for i, f in enumerate(sorted(glob.glob(os.path.join(OUT, "resilience", "resilience_r*.csv"))))]
if res:
    r = pd.concat(res)
    r["scenario"] = r["scenario"].str.replace(r" in (COMPLETING|SETTLING)", " (між зарахуванням і списанням)", regex=True)
    g = r.groupby(["version", "scenario"], sort=False)
    t = g.agg(transfers=("transfers", "sum"), completed=("completed", "sum"), settle=("settle_seconds_after_fault", "mean"),
              settle_min=("settle_seconds_after_fault", "min"), settle_max=("settle_seconds_after_fault", "max"),
              violations=("invariant_violations", "sum"), reps=("rep", "nunique")).reset_index()
    out.append(f"## Збої інфраструктури ({len(res)} повторення)\n")
    table(["Версія", "Сценарій", "Переказів (усього)", "Завершено", "Завершення після збою, с (середнє; мін–макс)",
           "Порушень інваріанта"],
          [[x.version, x.scenario, x.transfers, x.completed, f"{fmt(x.settle, 1)} ({fmt(x.settle_min, 1)}–{fmt(x.settle_max, 1)})",
            x.violations] for x in t.itertuples()])

# ---- графіки analyze.py -> results-final/charts
for d, prefix in ((LOAD, "load_"), (RISK, "risk_")):
    for f in glob.glob(os.path.join(d, "charts", "*.png")):
        name = os.path.basename(f)
        shutil.copy(f, os.path.join(CH, name if name.startswith(prefix) else prefix + name))

text = "\n".join(out)
open(os.path.join(OUT, "final.md"), "w", encoding="utf-8").write(text)
print(text)
