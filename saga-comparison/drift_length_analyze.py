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
NAME = {"v1": "v1 оркестрація", "v2": "v2 хореографія", TS: "RASS-TS", EPS: "RASS ε-greedy",
        SPEC: "завжди спекулятивна", CONS: "завжди консервативна"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", TS: "#2ca02c", EPS: "#bcbd22", SPEC: "#9467bd", CONS: "#8c564b"}
LAMBDA, KAPPA_MS = 0.2, 1500.0                     # as in analyze.py: J = λ·duration + κ·compensation share
PRIOR_A, PRIOR_B = 1.0, 9.0
PHASES = ["1: 2 %", "2: 30 %", "3: 2 %"]
out = []


def table(header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    out.append("")


def fmt(x, d=1):
    return "—" if x is None or (isinstance(x, float) and np.isnan(x)) else f"{x:.{d}f}"


def pm(s, d=1):
    s = pd.Series(s).dropna()
    if s.empty:
        return "—"
    return fmt(s.mean(), d) if len(s) < 2 else f"{fmt(s.mean(), d)} ± {fmt(s.std(), d)}"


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
        d = pd.read_csv(raw, parse_dates=["created_at", "completed_at"], date_format="ISO8601")
        t0, t1 = pd.Timestamp(run["t0"]), pd.Timestamp(run["t1"])
        if t0.tzinfo is None:
            t0, t1 = t0.tz_localize("UTC"), t1.tz_localize("UTC")
        d = d[(d["created_at"] >= t0) & (d["created_at"] < t1)].copy()
        d["sec"] = (d["created_at"] - t0).dt.total_seconds()
        d["lat_ms"] = (d["completed_at"] - d["created_at"]).dt.total_seconds() * 1000
        d["comp"] = ((d["saga_mode"] == "SPECULATIVE") & d["fraud_outcome"].isin(["REJECTED", "REVIEW"])
                     & (d["funds_outcome"] == "RESERVED")) | (d["status"] == "FAILED")
        d["spec"] = (d["saga_mode"] == "SPECULATIVE").astype(float)
        d["fail"] = d["fraud_outcome"].isin(["REJECTED", "REVIEW"])
        res.append((run["policy"], int(run["rep"]), d))
    return res


def change_point(d, around):
    """When the refusal share changes within ±15 s: the split into two segments with the least sum of squared deviations."""
    w = d[d["sec"].between(around - 15, around + 15)].sort_values("sec")
    x = w["fail"].to_numpy(float)
    if len(x) < 20:
        return float(around)
    c1, c2 = np.cumsum(x), np.cumsum(x * x)
    n = len(x)
    best, idx = np.inf, n // 2
    for i in range(10, n - 10):
        left = c2[i - 1] - c1[i - 1] ** 2 / i
        right = (c2[-1] - c2[i - 1]) - (c1[-1] - c1[i - 1]) ** 2 / (n - i)
        if left + right < best:
            best, idx = left + right, i
    return float(w["sec"].iloc[idx])


def j_of(g):
    return LAMBDA * g["lat_ms"].mean() + KAPPA_MS * g["comp"].mean()


def threshold(d):
    """p* = λ·ΔL / C_comp from the decision reasons "... pC=<p·C><<λ·ΔL>" and p (p̂ for RULE, p~ for THOMPSON)."""
    vals = []
    for reason, phat in zip(d["decision_reason"].astype(str), d["risk_estimate"]):
        m = re.search(r"(?:p~=([0-9.]+) )?pC=([0-9.]+)[<>=]+([0-9.]+)", reason)
        if not m:
            continue
        p = float(m.group(1)) if m.group(1) else float(phat)
        pc, gain = float(m.group(2)), float(m.group(3))
        if p >= 0.05 and pc > 0:                  # pC is rounded to integers: relative error < 2 %
            vals.append(gain / (pc / p))
    return float(np.median(vals)) if vals else np.nan


# ---------------------------------------------------------------- J per phase, regret, lag
jrows, lagrows, ts_rows = [], [], []
for tag, folder, T, gamma in SERIES:
    for policy, rep, d in sessions(folder):
        d["phase"] = np.select([d["sec"] < T, d["sec"] < 2 * T], PHASES[:2], PHASES[2])
        row = {"series": tag, "T": T, "gamma": gamma, "policy": policy, "rep": rep}
        for ph, g in d.groupby("phase"):
            row[f"J {ph}"] = j_of(g)
            row[f"spec {ph}"] = g["spec"].mean()
        row["J всього"] = j_of(d)
        row["comp_rate"] = d["comp"].mean()
        row["mean_latency_ms"] = d["lat_ms"].mean()
        jrows.append(row)
        if not policy.startswith("v3-adaptive"):
            continue
        # actual bounds of the 30 % phase: change points of the refusal share (almost all transfers of the old profile are in lt1k|known)
        known = d[d["risk_bucket"].astype(str).str.endswith("|known")]
        on, off = change_point(known, T), change_point(known, 2 * T)
        sec = d.assign(s=np.floor(d["sec"]).astype(int)).groupby("s").agg(spec=("spec", "mean"))
        sec = sec.reindex(range(int(d["sec"].max()) + 1)).interpolate()
        smooth = sec["spec"].rolling(3, center=True, min_periods=1).mean()
        kp = known.assign(s=np.floor(known["sec"]).astype(int)).groupby("s")["risk_estimate"].mean()
        kp = kp.reindex(range(int(d["sec"].max()) + 1)).interpolate()
        p_star = threshold(d)
        down = smooth[(smooth.index >= on) & (smooth < 0.5)].index
        up = smooth[(smooth.index > off) & (smooth >= 0.5)].index
        est_down = kp[(kp.index >= on) & (kp > p_star)].index
        est_up = kp[(kp.index > off) & (kp <= p_star)].index
        phase2 = known[(known["sec"] >= on) & (known["sec"] <= off)]
        stable1 = known[(known["sec"] < on) & (known["sec"] >= 5)]
        lagrows.append({
            "series": tag, "T": T, "gamma": gamma, "policy": policy, "rep": rep, "p_star": p_star,
            "p1": stable1["fail"].mean(), "p2": phase2["fail"].mean(),
            "rate_per_s": len(phase2) / max(off - on, 1e-9), "obs_delay_s": known["lat_ms"].median() / 1000,
            "lag_down_s": (down.min() - on) if len(down) else np.nan,
            "lag_up_s": (up.min() - off) if len(up) else np.nan,
            "est_lag_down_s": (est_down.min() - on) if len(est_down) else np.nan,
            "est_lag_up_s": (est_up.min() - off) if len(est_up) else np.nan,
            "spec_share_phase2": d[(d["sec"] >= on) & (d["sec"] <= off)]["spec"].mean(),
            "spec_share_stable2": d[(d["sec"] >= on + 20) & (d["sec"] <= off)]["spec"].mean()})
        for s in range(len(smooth)):
            ts_rows.append({"series": tag, "T": T, "policy": policy, "rep": rep, "t": s - on, "t_up": s - off,
                            "spec": sec["spec"].iloc[s], "p_hat_known": kp.iloc[s], "p_star": p_star})

jd, lag, tsd = pd.DataFrame(jrows), pd.DataFrame(lagrows), pd.DataFrame(ts_rows)
jd.to_csv(os.path.join(OUT, "drift_length_cost.csv"), index=False, float_format="%.4f")
lag.to_csv(os.path.join(OUT, "drift_length_lag.csv"), index=False, float_format="%.4f")


def predicted_lag(p1, p2, p_star, gamma, rate, delay):
    n = 1 / (1 - gamma)
    a = (n * p2 + PRIOR_A - p_star * (PRIOR_A + PRIOR_B + n)) / (n * (p2 - p1))
    if not 0 < a < 1:
        return np.nan
    return np.log(a) / np.log(gamma) / rate + delay


# ---------------------------------------------------------------- J and regret table
out.append("## J за фазами, мс (середнє ± σ за повтореннями)\n")
rows, regret = [], []
for tag, folder, T, gamma in SERIES:
    s = jd[jd["series"] == tag]
    if s.empty:
        continue
    fixed = jd[(jd["T"] == T) & (jd["gamma"] == 0.99) & jd["policy"].isin([SPEC, CONS])]
    mean = lambda p, col, src=s: src[src["policy"] == p][col].mean()  # noqa: E731
    best_total = min(mean(SPEC, "J всього", fixed), mean(CONS, "J всього", fixed))
    oracle = np.mean([min(mean(SPEC, f"J {ph}", fixed), mean(CONS, f"J {ph}", fixed)) for ph in PHASES])
    for p in [x for x in ["v1", "v2", SPEC, CONS, TS, EPS] if x in set(s["policy"])]:
        g = s[s["policy"] == p]
        rows.append([tag, NAME[p], len(g)] + [pm(g[f"J {ph}"]) for ph in PHASES] + [pm(g["J всього"]),
                    pm(100 * (g["J всього"] / best_total - 1), 1) if p.startswith("v3-adaptive") else "—",
                    pm(100 * (g["J всього"] / oracle - 1), 1) if p.startswith("v3-adaptive") else "—"])
        if p.startswith("v3-adaptive"):
            for _, r in g.iterrows():
                regret.append({"series": tag, "T": T, "gamma": gamma, "policy": p, "rep": r["rep"],
                               "vs_best_fixed_pct": 100 * (r["J всього"] / best_total - 1),
                               "vs_oracle_pct": 100 * (r["J всього"] / oracle - 1),
                               "best_fixed": best_total, "oracle": oracle})
table(["Фази", "Політика", "Повт.", "J фаза 1 (2 %)", "J фаза 2 (30 %)", "J фаза 3 (2 %)", "J усього",
       "Від кращої фіксованої, %", "Від оракула, %"], rows)
rg = pd.DataFrame(regret)
rg.to_csv(os.path.join(OUT, "drift_length_regret.csv"), index=False, float_format="%.3f")

# ---------------------------------------------------------------- lag: measured and predicted
out.append("## Запізнення перемикання, с: виміряне (1 с) і прогноз моделі забування\n")
rows = []
for (tag, p), g in lag.groupby(["series", "policy"], sort=False):
    gamma = g["gamma"].iloc[0]
    ps, p1, p2, r, dly = g["p_star"].mean(), g["p1"].mean(), g["p2"].mean(), g["rate_per_s"].mean(), g["obs_delay_s"].mean()
    rows.append([tag, NAME[p], len(g), fmt(ps, 3), f"{fmt(p1, 3)} → {fmt(p2, 3)}", fmt(r, 1), fmt(dly, 2),
                 fmt(predicted_lag(p1, p2, ps, gamma, r, dly)), pm(g["est_lag_down_s"]), pm(g["lag_down_s"]),
                 fmt(predicted_lag(p2, p1, ps, gamma, r, dly)), pm(g["est_lag_up_s"]), pm(g["lag_up_s"]),
                 pm(g["spec_share_phase2"], 3), pm(g["spec_share_stable2"], 3)])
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
        for p in (TS, EPS):
            g = main[main["policy"] == p].groupby("T")[col]
            ax.errorbar(g.mean().index, g.mean().values, yerr=g.std().fillna(0).values, marker="o", capsize=3,
                        color=COLOR[p], label=NAME[p] + " (виміряно)")
        # prediction: only the cost of the lag, t↓·(J_S2 − J_C2) + t↑·(J_C3 − J_S3) over 3T transfer-seconds
        fx = jd[(jd["gamma"] == 0.99) & jd["policy"].isin([SPEC, CONS])]
        if not fx.empty and not lag.empty:
            m = lambda p, ph: fx[fx["policy"] == p][f"J {ph}"].mean()  # noqa: E731
            lg = lag[(lag["gamma"] == 0.99) & (lag["policy"] == TS)]
            ps, p1, p2 = lg["p_star"].mean(), lg["p1"].mean(), lg["p2"].mean()
            r, dly = lg["rate_per_s"].mean(), lg["obs_delay_s"].mean()
            td, tu = predicted_lag(p1, p2, ps, 0.99, r, dly), predicted_lag(p2, p1, ps, 0.99, r, dly)
            jo = np.mean([min(m(SPEC, ph), m(CONS, ph)) for ph in PHASES])
            extra = (td * (m(SPEC, PHASES[1]) - m(CONS, PHASES[1])) + tu * max(m(CONS, PHASES[2]) - m(SPEC, PHASES[2]), 0)) / (3 * Ts)
            if col == "vs_oracle_pct":
                ax.plot(Ts, 100 * extra / jo, "--", color="grey", label=f"прогноз: лише запізнення (t↓ ≈ {td:.1f} с, t↑ ≈ {tu:.1f} с)")
            else:
                jb = min(np.mean([m(SPEC, ph) for ph in PHASES]), np.mean([m(CONS, ph) for ph in PHASES]))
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
        r, dly = lg["rate_per_s"].mean(), lg["obs_delay_s"].mean()
        pred = {"t": predicted_lag(p1, p2, ps, 0.99, r, dly), "t_up": predicted_lag(p2, p1, ps, 0.99, r, dly)}
    for col, (tcol, title) in enumerate((("t", "Початок фази 30 % (t = 0 - точка зміни частки відмов)"),
                                         ("t_up", "Кінець фази 30 % (t = 0 - точка зміни частки відмов)"))):
        for tag, ls in (("120 с", "-"), ("60 с, γ = 0.95", ":")):
            for p in (TS, EPS):
                g = tsd[(tsd["series"] == tag) & (tsd["policy"] == p) & tsd[tcol].between(-10, 30)]
                if g.empty:
                    continue
                m = g.groupby(tcol)[["spec", "p_hat_known", "p_star"]].mean()
                axes[0, col].plot(m.index, m["spec"], ls, color=COLOR[p], label=f"{NAME[p]}, {tag}")
                axes[1, col].plot(m.index, m["p_hat_known"], ls, color=COLOR[p], label=f"p̂, {NAME[p]}, {tag}")
                if p == TS and tag == "120 с":
                    axes[1, col].plot(m.index, m["p_star"], "--", color="grey", label="поріг p*")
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
    s = jd[jd["T"] == 120]
    pols = [p for p in ["v1", "v2", SPEC, CONS, TS, EPS] if p in set(s["policy"])]
    if pols:
        fig, ax = plt.subplots(figsize=(10, 4.5))
        w = 0.8 / len(pols)
        for i, p in enumerate(pols):
            g = s[s["policy"] == p]
            vals = [g[f"J {ph}"].mean() for ph in PHASES] + [g["J всього"].mean()]
            errs = [g[f"J {ph}"].std() for ph in PHASES] + [g["J всього"].std()]
            ax.bar([x + (i - (len(pols) - 1) / 2) * w for x in range(4)], vals, w, yerr=np.nan_to_num(errs),
                   capsize=2, color=COLOR[p], label=NAME[p])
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
    combos = [(p, gm) for p in (TS, EPS) for gm in (0.99, 0.95)]
    w = 0.8 / len(combos)
    for i, (p, gm) in enumerate(combos):
        g = g60[(g60["policy"] == p) & (g60["gamma"] == gm)]
        vals = [g[f"J {ph}"].mean() for ph in PHASES] + [g["J всього"].mean()]
        ax.bar([x + (i - 1.5) * w for x in range(4)], vals, w, color=COLOR[p], alpha=1.0 if gm == 0.99 else 0.5,
               hatch="" if gm == 0.99 else "//", label=f"{NAME[p]}, γ = {gm}")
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
