"""Control run after refactoring vs the final campaign (results-final/load, 3 repeats) and the same-day A/B.

python saga-comparison/control_compare.py   ->  prints a markdown table; reads results-refactor/control
"""
import os

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive-thompson": "v3 RASS-TS"}


def load(*p):
    d = pd.read_csv(os.path.join(HERE, *p, "runs.csv"))
    return d[d["experiment"] == "load"]


ctl, fin = load("results-refactor", "control"), load("results-final", "load")


def ceiling(d):
    return d.loc[d.groupby("rep")["throughput_completed_per_s"].idxmax()]["throughput_completed_per_s"]


print("| Версія | Стеля: контроль (при /с) | Стеля: фінал (середнє ± σ) | Зміна |")
print("|---|---|---|---|")
for p in ORDER:
    c, f = ctl[ctl["policy"] == p], ceiling(fin[fin["policy"] == p])
    best = c.loc[c["throughput_completed_per_s"].idxmax()]
    print(f"| {NAME[p]} | {best['throughput_completed_per_s']:.1f} ({int(best['rate'])}) | {f.mean():.0f} ± {f.std():.0f} "
          f"| {100 * (best['throughput_completed_per_s'] / f.mean() - 1):+.1f} % |")
print()
print("| Версія | /с | Завершено/с: контроль / фінал | p50, мс: контроль / фінал | p95, мс: контроль / фінал | 429, %: контроль / фінал | CPU-мс на переказ: контроль / фінал |")
print("|---|---|---|---|---|---|---|")
for p in ORDER:
    for r in sorted(ctl["rate"].unique()):
        c = ctl[(ctl["policy"] == p) & (ctl["rate"] == r)]
        f = fin[(fin["policy"] == p) & (fin["rate"] == r)]
        if c.empty or f.empty:
            continue
        cpu = lambda d: (d["cpu_total_pct"] * 10 / d["throughput_completed_per_s"]).mean()
        print(f"| {NAME[p]} | {int(r)} | {c['throughput_completed_per_s'].mean():.1f} / {f['throughput_completed_per_s'].mean():.1f} "
              f"| {c['e2e_p50_ms'].mean():.0f} / {f['e2e_p50_ms'].mean():.0f} ± {f['e2e_p50_ms'].std():.0f} "
              f"| {c['e2e_p95_ms'].mean():.0f} / {f['e2e_p95_ms'].mean():.0f} ± {f['e2e_p95_ms'].std():.0f} "
              f"| {100 * c['http_error_share'].mean():.1f} / {100 * f['http_error_share'].mean():.1f} "
              f"| {cpu(c):.1f} / {cpu(f):.1f} |")
print()
# same-day A/B (1 repeat each, 100/300/500 only): final-opt baseline, refactor, and this control run
ab, base = load("results-refactor", "ab"), load("results-refactor", "ab-baseline")
print("| Версія | /с | p50 / p95, мс: A/B final-opt | A/B refactor | контроль |")
print("|---|---|---|---|---|")
for p in ORDER:
    for r in (100, 300, 500):
        cells = []
        for d in (base, ab, ctl):
            x = d[(d["policy"] == p) & (d["rate"] == r)]
            cells.append(f"{x['e2e_p50_ms'].mean():.0f} / {x['e2e_p95_ms'].mean():.0f}" if not x.empty else "—")
        print(f"| {NAME[p]} | {r} | " + " | ".join(cells) + " |")
print()
s = pd.read_csv(os.path.join(HERE, "results-refactor", "control", "sessions.csv"))
print(s.to_string())
