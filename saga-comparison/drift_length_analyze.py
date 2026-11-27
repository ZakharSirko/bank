"""Risk drift with different phase lengths: how the regret of RASS against the best fixed policy depends on the regime length.

python saga-comparison/drift_length_analyze.py  ->  results-final/drift_length.md, results-final/drift_length_*.csv,
                                                     results-final/charts/drift_*.png
Input (all on the old profile, 20 transfers/s, fraud and reserve +300 ms, blocklist 1 -> 15 -> 1 recipient):
  results-final/risk          - 30 s phases (the final risk series), 2 repeats
  results-final/drift-60      - 60 s phases, 2 repeats
  results-final/drift-120     - 120 s phases, 3 repeats
  results-final/drift-60-g95  - 60 s phases, RASS with γ = 0.95 (memory ~20 observations), 2 repeats
  results-final/drift-120-v12 - 120 s phases, v1 and v2 (reference), 1 repeat

The switching lag is measured from the raw data of every transfer at 1 s resolution: from the actual bound of the 30 %
phase (change point of the refusal share: the least sum of squares of two segments within ±15 s of the nominal bound)
until the speculative share (3 s moving average) crosses 0.5, and separately until the bucket's p̂ crosses p*. The
prediction comes from the Beta-Bernoulli model with forgetting (section 3.3):
  α_k + β_k = α0 + β0 + n,  n = 1 / (1 − γ);   p̂_k = (α0 + n·(a·p1 + (1 − a)·p2)) / (α0 + β0 + n),  a = γ^k
  p̂_k = p*  ->  a* = (n·p2 + α0 − p*·(α0 + β0 + n)) / (n·(p2 − p1)),  k* = ln a* / ln γ,  t* = k* / r + d
where p1, p2 are the bucket's refusal shares before and after the change, r the bucket's observations per second and d
the observation delay (saga time until the fraud outcome).
"""
import os
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "results-final")
CH = os.path.join(OUT, "charts")
os.makedirs(CH, exist_ok=True)
SERIES = [  # (tag, folder, phase length, γ)
    ("30 с", "risk", 30, 0.99),
    ("60 с", "drift-60", 60, 0.99),
    ("120 с", "drift-120", 120, 0.99),
    ("60 с, γ = 0.95", "drift-60-g95", 60, 0.95),
    ("120 с, v1/v2", "drift-120-v12", 120, 0.99),
]
TS, EPS, SPEC, CONS = "v3-adaptive-thompson", "v3-adaptive-epsilon", "v3-speculative", "v3-conservative"
GREEDY = "v3-adaptive-greedy"
NAME = {"v1": "v1 оркестрація", "v2": "v2 хореографія", TS: "RASS-TS", EPS: "RASS ε-greedy",
        SPEC: "завжди спекулятивна", CONS: "завжди консервативна",
        GREEDY: "RASS greedy (ε = 0)"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", TS: "#2ca02c", EPS: "#bcbd22", SPEC: "#9467bd", CONS: "#8c564b", GREEDY: "#17becf"}
LAMBDA, KAPPA_MS = 0.2, 1500.0                     # as in analyze.py: J = λ·duration + κ·compensation share
PRIOR_A, PRIOR_B = 1.0, 9.0
PHASES = ["1: 2 %", "2: 30 %", "3: 2 %"]
out = []


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for row in rows:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


def fmt(value, digits=1):
    return "—" if value is None or (isinstance(value, float) and np.isnan(value)) else f"{value:.{digits}f}"


def pm(series, digits=1):
    series = pd.Series(series).dropna()
    if series.empty:
        return "—"
    return fmt(series.mean(), digits) if len(series) < 2 else f"{fmt(series.mean(), digits)} ± {fmt(series.std(), digits)}"


def sessions(folder):
    path = os.path.join(OUT, folder, "runs.csv")
    if not os.path.exists(path):
        return []
    runs = pd.read_csv(path)
    res = []
    for _, run in runs[runs["experiment"] == "drift"].iterrows():
        raw = os.path.join(OUT, folder, "raw", f"transfers_{run['policy']}_r{run['rep']}.csv")
        if not os.path.exists(raw):
            continue
        transfers = pd.read_csv(raw, parse_dates=["created_at", "completed_at"], date_format="ISO8601")
        t0, t1 = pd.Timestamp(run["t0"]), pd.Timestamp(run["t1"])
        if t0.tzinfo is None:
            t0, t1 = t0.tz_localize("UTC"), t1.tz_localize("UTC")
        transfers = transfers[(transfers["created_at"] >= t0) & (transfers["created_at"] < t1)].copy()
        transfers["sec"] = (transfers["created_at"] - t0).dt.total_seconds()
        transfers["lat_ms"] = (transfers["completed_at"] - transfers["created_at"]).dt.total_seconds() * 1000
        transfers["comp"] = ((transfers["saga_mode"] == "SPECULATIVE") & transfers["fraud_outcome"].isin(["REJECTED", "REVIEW"])
                     & (transfers["funds_outcome"] == "RESERVED")) | (transfers["status"] == "FAILED")
        transfers["spec"] = (transfers["saga_mode"] == "SPECULATIVE").astype(float)
        transfers["fail"] = transfers["fraud_outcome"].isin(["REJECTED", "REVIEW"])
        res.append((run["policy"], int(run["rep"]), transfers))
    return res


def change_point(transfers, around):
    """When the refusal share changes within ±15 s: the split into two segments with the least sum of squared deviations."""
    window = transfers[transfers["sec"].between(around - 15, around + 15)].sort_values("sec")
    failures = window["fail"].to_numpy(float)
    if len(failures) < 20:
        return float(around)
    c1, c2 = np.cumsum(failures), np.cumsum(failures * failures)
    count = len(failures)
    best, idx = np.inf, count // 2
    for index in range(10, count - 10):
        left = c2[index - 1] - c1[index - 1] ** 2 / index
        right = (c2[-1] - c2[index - 1]) - (c1[-1] - c1[index - 1]) ** 2 / (count - index)
        if left + right < best:
            best, idx = left + right, index
    return float(window["sec"].iloc[idx])


def j_of(group):
    return LAMBDA * group["lat_ms"].mean() + KAPPA_MS * group["comp"].mean()


def threshold(transfers):
    """p* = λ·ΔL / C_comp from the decision reasons "... pC=<p·C><<λ·ΔL>" and p (p̂ for RULE, p~ for THOMPSON)."""
    vals = []
    for reason, phat in zip(transfers["decision_reason"].astype(str), transfers["risk_estimate"]):
        match = re.search(r"(?:p~=([0-9.]+) )?pC=([0-9.]+)[<>=]+([0-9.]+)", reason)
        if not match:
            continue
        risk_estimate = float(match.group(1)) if match.group(1) else float(phat)
        pc, gain = float(match.group(2)), float(match.group(3))
        if risk_estimate >= 0.05 and pc > 0:                  # pC is rounded to integers: relative error < 2 %
            vals.append(gain / (pc / risk_estimate))
    return float(np.median(vals)) if vals else np.nan


# ---------------------------------------------------------------- J per phase, regret, lag
jrows, lagrows, ts_rows = [], [], []
for tag, folder, phase_s, gamma in SERIES:
    for policy, rep, transfers in sessions(folder):
        transfers["phase"] = np.select([transfers["sec"] < phase_s, transfers["sec"] < 2 * phase_s], PHASES[:2], PHASES[2])
        row = {"series": tag, "T": phase_s, "gamma": gamma, "policy": policy, "rep": rep}
        for ph, group in transfers.groupby("phase"):
            row[f"J {ph}"] = j_of(group)
            row[f"spec {ph}"] = group["spec"].mean()
        row["J всього"] = j_of(transfers)
        row["comp_rate"] = transfers["comp"].mean()
        row["mean_latency_ms"] = transfers["lat_ms"].mean()
        jrows.append(row)
        if not policy.startswith("v3-adaptive"):
            continue
        # actual bounds of the 30 % phase: change points of the refusal share (almost all transfers of the old profile are in lt1k|known)
        known = transfers[transfers["risk_bucket"].astype(str).str.endswith("|known")]
        on, off = change_point(known, phase_s), change_point(known, 2 * phase_s)
        sec = transfers.assign(s=np.floor(transfers["sec"]).astype(int)).groupby("s").agg(spec=("spec", "mean"))
        sec = sec.reindex(range(int(transfers["sec"].max()) + 1)).interpolate()
        smooth = sec["spec"].rolling(3, center=True, min_periods=1).mean()
        kp = known.assign(s=np.floor(known["sec"]).astype(int)).groupby("s")["risk_estimate"].mean()
        kp = kp.reindex(range(int(transfers["sec"].max()) + 1)).interpolate()
        p_star = threshold(transfers)
        down = smooth[(smooth.index >= on) & (smooth < 0.5)].index
        up = smooth[(smooth.index > off) & (smooth >= 0.5)].index
        est_down = kp[(kp.index >= on) & (kp > p_star)].index
        est_up = kp[(kp.index > off) & (kp <= p_star)].index
        phase2 = known[(known["sec"] >= on) & (known["sec"] <= off)]
        stable1 = known[(known["sec"] < on) & (known["sec"] >= 5)]
        lagrows.append({
            "series": tag, "T": phase_s, "gamma": gamma, "policy": policy, "rep": rep, "p_star": p_star,
            "p1": stable1["fail"].mean(), "p2": phase2["fail"].mean(),
            "rate_per_s": len(phase2) / max(off - on, 1e-9), "obs_delay_s": known["lat_ms"].median() / 1000,
            "lag_down_s": (down.min() - on) if len(down) else np.nan,
            "lag_up_s": (up.min() - off) if len(up) else np.nan,
            "est_lag_down_s": (est_down.min() - on) if len(est_down) else np.nan,
            "est_lag_up_s": (est_up.min() - off) if len(est_up) else np.nan,
            "spec_share_phase2": transfers[(transfers["sec"] >= on) & (transfers["sec"] <= off)]["spec"].mean(),
            "spec_share_stable2": transfers[(transfers["sec"] >= on + 20) & (transfers["sec"] <= off)]["spec"].mean()})
        for second in range(len(smooth)):
            ts_rows.append({"series": tag, "T": phase_s, "policy": policy, "rep": rep, "t": second - on, "t_up": second - off,
                            "spec": sec["spec"].iloc[second], "p_hat_known": kp.iloc[second], "p_star": p_star})

jd, lag, tsd = pd.DataFrame(jrows), pd.DataFrame(lagrows), pd.DataFrame(ts_rows)
jd.to_csv(os.path.join(OUT, "drift_length_cost.csv"), index=False, float_format="%.4f")
lag.to_csv(os.path.join(OUT, "drift_length_lag.csv"), index=False, float_format="%.4f")


def predicted_lag(p1, p2, p_star, gamma, rate, delay):
    memory = 1 / (1 - gamma)
    a_star = (memory * p2 + PRIOR_A - p_star * (PRIOR_A + PRIOR_B + memory)) / (memory * (p2 - p1))
    if not 0 < a_star < 1:
        return np.nan
    return np.log(a_star) / np.log(gamma) / rate + delay


# ---------------------------------------------------------------- J and regret table
out.append("## J за фазами, мс (середнє ± σ за повтореннями)\n")
rows, regret = [], []
for tag, folder, phase_s, gamma in SERIES:
    summary = jd[jd["series"] == tag]
    if summary.empty:
        continue
    fixed = jd[(jd["T"] == phase_s) & (jd["gamma"] == 0.99) & jd["policy"].isin([SPEC, CONS])]
    mean = lambda policy, col, src=summary: src[src["policy"] == policy][col].mean()  # noqa: E731
    best_total = min(mean(SPEC, "J всього", fixed), mean(CONS, "J всього", fixed))
    oracle = np.mean([min(mean(SPEC, f"J {ph}", fixed), mean(CONS, f"J {ph}", fixed)) for ph in PHASES])
    for policy in [candidate for candidate in ["v1", "v2", SPEC, CONS, TS, EPS, GREEDY] if candidate in set(summary["policy"])]:
        subset = summary[summary["policy"] == policy]
        rows.append([tag, NAME[policy], len(subset)] + [pm(subset[f"J {ph}"]) for ph in PHASES] + [pm(subset["J всього"]),
                    pm(100 * (subset["J всього"] / best_total - 1), 1) if policy.startswith("v3-adaptive") else "—",
                    pm(100 * (subset["J всього"] / oracle - 1), 1) if policy.startswith("v3-adaptive") else "—"])
        if policy.startswith("v3-adaptive"):
            for _, row in subset.iterrows():
                regret.append({"series": tag, "T": phase_s, "gamma": gamma, "policy": policy, "rep": row["rep"],
                               "vs_best_fixed_pct": 100 * (row["J всього"] / best_total - 1),
                               "vs_oracle_pct": 100 * (row["J всього"] / oracle - 1),
                               "best_fixed": best_total, "oracle": oracle})
table(["Фази", "Політика", "Повт.", "J фаза 1 (2 %)", "J фаза 2 (30 %)", "J фаза 3 (2 %)", "J усього",
       "Від кращої фіксованої, %", "Від оракула, %"], rows)
rg = pd.DataFrame(regret)
rg.to_csv(os.path.join(OUT, "drift_length_regret.csv"), index=False, float_format="%.3f")

# ---------------------------------------------------------------- lag: measured and predicted
out.append("## Запізнення перемикання, с: виміряне (1 с) і прогноз моделі забування\n")
rows = []
for (tag, policy), group in lag.groupby(["series", "policy"], sort=False):
    gamma = group["gamma"].iloc[0]
    ps, p1, p2, rate, dly = group["p_star"].mean(), group["p1"].mean(), group["p2"].mean(), group["rate_per_s"].mean(), group["obs_delay_s"].mean()
    rows.append([tag, NAME[policy], len(group), fmt(ps, 3), f"{fmt(p1, 3)} → {fmt(p2, 3)}", fmt(rate, 1), fmt(dly, 2),
                 fmt(predicted_lag(p1, p2, ps, gamma, rate, dly)), pm(group["est_lag_down_s"]), pm(group["lag_down_s"]),
                 fmt(predicted_lag(p2, p1, ps, gamma, rate, dly)), pm(group["est_lag_up_s"]), pm(group["lag_up_s"]),
                 pm(group["spec_share_phase2"], 3), pm(group["spec_share_stable2"], 3)])
table(["Фази", "Політика", "Повт.", "p*", "p кошика: 2 % → 30 %", "Спостережень/с", "Затримка спостереження, с",
       "Прогноз ↓, с", "p̂ перетнув p* ↓, с", "Рішення ↓ (частка спекуляцій < 0.5), с",
       "Прогноз ↑, с", "p̂ ↑, с", "Рішення ↑, с", "Частка спекуляцій у фазі 30 %", "… без перших 20 с"], rows)

# ---------------------------------------------------------------- chart 1: regret vs phase length + prediction
main = rg[rg["gamma"] == 0.99]
if not main.empty:
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    Ts = np.linspace(20, 240, 100)
    for ax, col, title in ((axes[0], "vs_best_fixed_pct", "Відносно кращої фіксованої політики"),
                           (axes[1], "vs_oracle_pct", "Відносно оракула (краща фіксована в кожній фазі)")):
        for policy in (TS, EPS):
            grouped = main[main["policy"] == policy].groupby("T")[col]
            ax.errorbar(grouped.mean().index, grouped.mean().values, yerr=grouped.std().fillna(0).values, marker="o", capsize=3,
                        color=COLOR[policy], label=NAME[policy] + " (виміряно)")
        # prediction: only the cost of the lag, t↓·(J_S2 − J_C2) + t↑·(J_C3 − J_S3) over 3T transfer-seconds
        fx = jd[(jd["gamma"] == 0.99) & jd["policy"].isin([SPEC, CONS])]
        if not fx.empty and not lag.empty:
            fixed_cost = lambda policy, ph: fx[fx["policy"] == policy][f"J {ph}"].mean()  # noqa: E731
            lg = lag[(lag["gamma"] == 0.99) & (lag["policy"] == TS)]
            ps, p1, p2 = lg["p_star"].mean(), lg["p1"].mean(), lg["p2"].mean()
            rate, dly = lg["rate_per_s"].mean(), lg["obs_delay_s"].mean()
            td, tu = predicted_lag(p1, p2, ps, 0.99, rate, dly), predicted_lag(p2, p1, ps, 0.99, rate, dly)
            jo = np.mean([min(fixed_cost(SPEC, ph), fixed_cost(CONS, ph)) for ph in PHASES])
            extra = (td * (fixed_cost(SPEC, PHASES[1]) - fixed_cost(CONS, PHASES[1])) + tu * max(fixed_cost(CONS, PHASES[2]) - fixed_cost(SPEC, PHASES[2]), 0)) / (3 * Ts)
            if col == "vs_oracle_pct":
                ax.plot(Ts, 100 * extra / jo, "--", color="grey", label=f"прогноз: лише запізнення (t↓ ≈ {td:.1f} с, t↑ ≈ {tu:.1f} с)")
            else:
                jb = min(np.mean([fixed_cost(SPEC, ph) for ph in PHASES]), np.mean([fixed_cost(CONS, ph) for ph in PHASES]))
                ax.plot(Ts, 100 * (jo + extra - jb) / jb, "--", color="grey", label="прогноз: оракул + запізнення")
        ax.axhline(0, color="black", linewidth=0.8)
        ax.set_xlabel("Тривалість фази, с")
        ax.set_ylabel("Відставання J, %")
        ax.set_title(title, fontsize=10)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=7)
    fig.suptitle("Дрейф 2 → 30 → 2 % відмов: відставання RASS залежно від тривалості фази")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "drift_regret_vs_phase.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- chart 2: 1-second series at the bounds of the 30 % phase
if not tsd.empty:
    fig, axes = plt.subplots(2, 2, figsize=(12, 7), sharey="row")
    lg = lag[(lag["series"] == "120 с") & (lag["policy"] == TS)]
    pred = {}
    if not lg.empty:
        ps, p1, p2 = lg["p_star"].mean(), lg["p1"].mean(), lg["p2"].mean()
        rate, dly = lg["rate_per_s"].mean(), lg["obs_delay_s"].mean()
        pred = {"t": predicted_lag(p1, p2, ps, 0.99, rate, dly), "t_up": predicted_lag(p2, p1, ps, 0.99, rate, dly)}
    for col, (tcol, title) in enumerate((("t", "Початок фази 30 % (t = 0 - точка зміни частки відмов)"),
                                         ("t_up", "Кінець фази 30 % (t = 0 - точка зміни частки відмов)"))):
        for tag, ls in (("120 с", "-"), ("60 с, γ = 0.95", ":")):
            for policy in (TS, EPS):
                subset = tsd[(tsd["series"] == tag) & (tsd["policy"] == policy) & tsd[tcol].between(-10, 30)]
                if subset.empty:
                    continue
                means = subset.groupby(tcol)[["spec", "p_hat_known", "p_star"]].mean()
                axes[0, col].plot(means.index, means["spec"], ls, color=COLOR[policy], label=f"{NAME[policy]}, {tag}")
                axes[1, col].plot(means.index, means["p_hat_known"], ls, color=COLOR[policy], label=f"p̂, {NAME[policy]}, {tag}")
                if policy == TS and tag == "120 с":
                    axes[1, col].plot(means.index, means["p_star"], "--", color="grey", label="поріг p*")
        axes[0, col].set_title(title, fontsize=10)
        for ax in axes[:, col]:
            ax.axvline(0, color="red", alpha=0.3)
            if tcol in pred and not np.isnan(pred[tcol]):
                ax.axvline(pred[tcol], color="grey", linestyle=":", label=f"прогноз t* = {pred[tcol]:.1f} с (γ = 0.99)")
            ax.grid(alpha=0.3)
            ax.legend(fontsize=7)
        axes[1, col].set_xlabel("Секунди від межі фази (1-секундні інтервали, середнє повторень)")
    axes[0, 0].set_ylabel("Частка спекулятивних рішень")
    axes[1, 0].set_ylabel("p̂ «відомого» кошика")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "drift_switch_1s.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- chart 3: J per phase at 120 s; chart 4: γ
for tag, fname, title in (("120 с", "drift_J_phases_120.png", "J за фазами, фази по 120 с"),):
    summary = jd[jd["T"] == 120]
    pols = [policy for policy in ["v1", "v2", SPEC, CONS, TS, EPS, GREEDY] if policy in set(summary["policy"])]
    if pols:
        fig, ax = plt.subplots(figsize=(10, 4.5))
        width = 0.8 / len(pols)
        for index, policy in enumerate(pols):
            subset = summary[summary["policy"] == policy]
            vals = [subset[f"J {ph}"].mean() for ph in PHASES] + [subset["J всього"].mean()]
            errs = [subset[f"J {ph}"].std() for ph in PHASES] + [subset["J всього"].std()]
            ax.bar([position + (index - (len(pols) - 1) / 2) * width for position in range(4)], vals, width, yerr=np.nan_to_num(errs),
                   capsize=2, color=COLOR[policy], label=NAME[policy])
        ax.set_xticks(range(4))
        ax.set_xticklabels(PHASES + ["усього"])
        ax.set_ylabel("J = 0.2·тривалість + 1500·частка компенсацій, мс")
        ax.set_title(title)
        ax.grid(alpha=0.3, axis="y")
        ax.legend(fontsize=7, ncol=3)
        fig.tight_layout()
        fig.savefig(os.path.join(CH, fname), dpi=150)
        plt.close(fig)

g60 = jd[(jd["T"] == 60) & jd["policy"].isin([TS, EPS])]
if set(g60["gamma"]) >= {0.99, 0.95}:
    fig, ax = plt.subplots(figsize=(9, 4.5))
    labels = PHASES + ["усього"]
    combos = [(policy, gm) for policy in (TS, EPS) for gm in (0.99, 0.95)]
    width = 0.8 / len(combos)
    for index, (policy, gm) in enumerate(combos):
        subset = g60[(g60["policy"] == policy) & (g60["gamma"] == gm)]
        vals = [subset[f"J {ph}"].mean() for ph in PHASES] + [subset["J всього"].mean()]
        ax.bar([position + (index - 1.5) * width for position in range(4)], vals, width, color=COLOR[policy], alpha=1.0 if gm == 0.99 else 0.5,
               hatch="" if gm == 0.99 else "//", label=f"{NAME[policy]}, γ = {gm}")
    ax.set_xticks(range(4))
    ax.set_xticklabels(labels)
    ax.set_ylabel("J, мс")
    ax.set_title("Пам'ять моделі ризику: γ = 0.99 (~100 спостережень) проти 0.95 (~20), фази по 60 с")
    ax.grid(alpha=0.3, axis="y")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "drift_gamma.png"), dpi=150)
    plt.close(fig)

text = "\n".join(out)
open(os.path.join(OUT, "drift_length.md"), "w", encoding="utf-8").write(text)
print(text)
