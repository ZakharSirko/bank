"""Control run after refactoring vs the final campaign (results-final/load, 3 repeats) and the same-day A/B.

python saga-comparison/control_compare.py   ->  prints a markdown table; reads results-refactor/control
"""
import os

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ORDER = ["v1", "v2", "v3-adaptive-thompson"]
NAME = {"v1": "v1", "v2": "v2", "v3-adaptive-thompson": "v3 RASS-TS"}


def load(*parts):
    runs = pd.read_csv(os.path.join(HERE, *parts, "runs.csv"))
    return runs[runs["experiment"] == "load"]


ctl, fin = load("results-refactor", "control"), load("results-final", "load")


def ceiling(runs):
    return runs.loc[runs.groupby("rep")["throughput_completed_per_s"].idxmax()]["throughput_completed_per_s"]


print("| Версія | Стеля: контроль (при /с) | Стеля: фінал (середнє ± σ) | Зміна |")
print("|---|---|---|---|")
for policy in ORDER:
    control, final = ctl[ctl["policy"] == policy], ceiling(fin[fin["policy"] == policy])
    best = control.loc[control["throughput_completed_per_s"].idxmax()]
    print(f"| {NAME[policy]} | {best['throughput_completed_per_s']:.1f} ({int(best['rate'])}) | {final.mean():.0f} ± {final.std():.0f} "
          f"| {100 * (best['throughput_completed_per_s'] / final.mean() - 1):+.1f} % |")
print()
print("| Версія | /с | Завершено/с: контроль / фінал | p50, мс: контроль / фінал | p95, мс: контроль / фінал | 429, %: контроль / фінал | CPU-мс на переказ: контроль / фінал |")
print("|---|---|---|---|---|---|---|")
for policy in ORDER:
    for rate in sorted(ctl["rate"].unique()):
        control = ctl[(ctl["policy"] == policy) & (ctl["rate"] == rate)]
        final = fin[(fin["policy"] == policy) & (fin["rate"] == rate)]
        if control.empty or final.empty:
            continue
        cpu = lambda runs: (runs["cpu_total_pct"] * 10 / runs["throughput_completed_per_s"]).mean()
        print(f"| {NAME[policy]} | {int(rate)} | {control['throughput_completed_per_s'].mean():.1f} / {final['throughput_completed_per_s'].mean():.1f} "
              f"| {control['e2e_p50_ms'].mean():.0f} / {final['e2e_p50_ms'].mean():.0f} ± {final['e2e_p50_ms'].std():.0f} "
              f"| {control['e2e_p95_ms'].mean():.0f} / {final['e2e_p95_ms'].mean():.0f} ± {final['e2e_p95_ms'].std():.0f} "
              f"| {100 * control['http_error_share'].mean():.1f} / {100 * final['http_error_share'].mean():.1f} "
              f"| {cpu(control):.1f} / {cpu(final):.1f} |")
print()
# same-day A/B (1 repeat each, 100/300/500 only): final-opt baseline, refactor, and this control run
ab, base = load("results-refactor", "ab"), load("results-refactor", "ab-baseline")
print("| Версія | /с | p50 / p95, мс: A/B final-opt | A/B refactor | контроль |")
print("|---|---|---|---|---|")
for policy in ORDER:
    for rate in (100, 300, 500):
        cells = []
        for runs in (base, ab, ctl):
            subset = runs[(runs["policy"] == policy) & (runs["rate"] == rate)]
            cells.append(f"{subset['e2e_p50_ms'].mean():.0f} / {subset['e2e_p95_ms'].mean():.0f}" if not subset.empty else "—")
        print(f"| {NAME[policy]} | {rate} | " + " | ".join(cells) + " |")
print()
sessions = pd.read_csv(os.path.join(HERE, "results-refactor", "control", "sessions.csv"))
print(sessions.to_string())
