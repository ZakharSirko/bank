"""Analysis of the saga comparison results: summary tables (mean ± standard deviation over repeats) and charts.

python saga-comparison/analyze.py [results-dir]   ->  <results>/summary_*.csv, <results>/charts/*.png
"""
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RES = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "results")
CH = os.path.join(RES, "charts")
os.makedirs(CH, exist_ok=True)

ORDER = ["v1", "v2", "v3-adaptive", "v3-adaptive-thompson", "v3-adaptive-epsilon", "v3-adaptive-greedy",
         "v3-speculative", "v3-conservative"]
LABEL = {"v1": "v1 оркестрація", "v2": "v2 хореографія", "v3-adaptive": "v3 RASS (адаптивна)",
         "v3-adaptive-thompson": "v3 RASS, Thompson", "v3-adaptive-epsilon": "v3 RASS, ε-greedy",
         "v3-adaptive-greedy": "v3 RASS greedy (ε = 0)",
         "v3-speculative": "v3 завжди спекулятивна", "v3-conservative": "v3 завжди консервативна"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive": "#2ca02c", "v3-adaptive-thompson": "#2ca02c",
         "v3-adaptive-epsilon": "#bcbd22", "v3-adaptive-greedy": "#17becf", "v3-speculative": "#9467bd", "v3-conservative": "#8c564b"}
ADAPTIVE = ["v3-adaptive", "v3-adaptive-thompson", "v3-adaptive-epsilon", "v3-adaptive-greedy"]
# J = λ·duration + κ·compensation share; κ ≈ RASS C_comp (release + wasted hold + messages), ms
KAPPA_MS = 1500.0
LAMBDA = 0.2  # RASS λ (saga.v3.lambda): weight of latency relative to the compensation cost

runs = pd.read_csv(os.path.join(RES, "runs.csv"))
policies = [policy for policy in ORDER if policy in set(runs["policy"])]
adaptive = [policy for policy in ADAPTIVE if policy in policies]


def window(run):
    """Transfers of one run (raw session data within t0..t1) with the time to terminal state and a compensation flag."""
    path = os.path.join(RES, "raw", f"transfers_{run['policy']}_r{run['rep']}.csv")
    if not os.path.exists(path):
        path += ".gz"  # raw data is gzip -9 compressed in the repository
    if not os.path.exists(path):
        return None
    raw = pd.read_csv(path, parse_dates=["created_at", "completed_at"], date_format="ISO8601")
    t0, t1 = pd.Timestamp(run["t0"]), pd.Timestamp(run["t1"])
    if t0.tzinfo is None:
        t0, t1 = t0.tz_localize("UTC"), t1.tz_localize("UTC")
    frame = raw[(raw["created_at"] >= t0) & (raw["created_at"] < t1)].copy()
    frame["lat_ms"] = (frame["completed_at"] - frame["created_at"]).dt.total_seconds() * 1000
    frame["comp"] = ((frame["saga_mode"] == "SPECULATIVE") & frame["fraud_outcome"].isin(["REJECTED", "REVIEW"])
                 & (frame["funds_outcome"] == "RESERVED")) | (frame["status"] == "FAILED")
    frame["sec"] = (frame["created_at"] - t0).dt.total_seconds()
    return frame


def cost_rows(group_key, groups, run):
    out = []
    for key, group in groups:
        lat = group["lat_ms"].mean()
        out.append({"policy": run["policy"], "rep": run["rep"], group_key: key, "transfers": len(group),
                    "mean_latency_ms": lat, "comp_rate": group["comp"].mean(),
                    "spec_share": (group["saga_mode"] == "SPECULATIVE").mean(),
                    "reject_share": (group["status"] == "REJECTED").mean(),
                    "J_ms": LAMBDA * lat + KAPPA_MS * group["comp"].mean()})
    return out


def regret_table(s_j, key, keys, weights):
    """J of the fixed and adaptive policies per group (phases / buckets), regret against the best fixed policy and
    against the oracle that picks the best fixed policy in each group separately (weights: group shares)."""
    def cost_of(policy, group_name):
        costs = s_j[(s_j["policy"] == policy) & (s_j[key] == group_name)]["J_ms_mean"]
        return float(costs.iloc[0]) if not costs.empty else np.nan
    rows = []
    for group_name in keys:
        js, jc = cost_of("v3-speculative", group_name), cost_of("v3-conservative", group_name)
        best = min((cost for cost in (js, jc) if not np.isnan(cost)), default=np.nan)
        row = {key: group_name, "J_speculative": js, "J_conservative": jc, "J_best_fixed": best}
        for index, adaptive_policy in enumerate(adaptive):
            ja = cost_of(adaptive_policy, group_name)
            if index == 0:  # the main adaptive policy keeps the old column names (compare.py)
                row.update({"J_adaptive": ja, "regret_ms": ja - best,
                            "regret_pct": 100 * (ja - best) / best if best else np.nan})
            row[f"J_{adaptive_policy}"] = ja
            row[f"regret_pct_{adaptive_policy}"] = 100 * (ja - best) / best if best else np.nan
        rows.append(row)
    groups = [row for row in rows if row[key] != "всього"]
    tot = next((row for row in rows if row[key] == "всього"), None)
    if tot and groups and not any(np.isnan(group["J_best_fixed"]) for group in groups) and weights is not None:
        oracle = sum(group["J_best_fixed"] * weights.get(group[key], 0) for group in groups) / sum(weights.get(group[key], 0) for group in groups)
        row = {key: "оракул за групами", "J_best_fixed": oracle}
        for index, adaptive_policy in enumerate(adaptive):
            ja = tot.get(f"J_{adaptive_policy}", np.nan)
            if index == 0:
                row.update({"J_adaptive": ja, "regret_ms": ja - oracle, "regret_pct": 100 * (ja - oracle) / oracle})
            row[f"J_{adaptive_policy}"] = ja
            row[f"regret_pct_{adaptive_policy}"] = 100 * (ja - oracle) / oracle
        rows.append(row)
    return pd.DataFrame(rows)


def mean_sd(df, keys, cols):
    grouped = df.groupby(keys)[cols]
    means = grouped.mean().add_suffix("_mean")
    deviations = grouped.std(ddof=1).add_suffix("_sd")
    repeats = grouped.size().rename("reps")
    out = pd.concat([means, deviations, repeats], axis=1).reset_index()
    return out


# ---------------------------------------------------------------- load
load = runs[runs["experiment"] == "load"].copy()
load_cols = ["e2e_p50_ms", "e2e_p95_ms", "e2e_p99_ms", "e2e_avg_ms", "throughput_completed_per_s", "accept_p50_ms",
             "accept_p95_ms", "accept_p99_ms", "http_error_share", "saga_messages_per_transfer", "all_messages_per_transfer",
             "db_rows_per_transfer", "cpu_total_pct", "mem_total_mb", "cpu_transfer_pct", "cpu_account_pct", "cpu_kafka_pct",
             "speculative_share", "unsettled"]
s_load = mean_sd(load, ["policy", "rate"], load_cols)
s_load.to_csv(os.path.join(RES, "summary_load.csv"), index=False, float_format="%.3f")


def line_chart(metric, ylabel, fname, title, log=False):
    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    if log:
        ax.set_yscale("log")
    for policy in policies:
        frame = s_load[s_load["policy"] == policy].sort_values("rate")
        ax.errorbar(frame["rate"], frame[f"{metric}_mean"], yerr=frame[f"{metric}_sd"].fillna(0), marker="o", capsize=3,
                    label=LABEL[policy], color=COLOR[policy])
    ax.set_xlabel("Подане навантаження, переказів/с")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, fname), dpi=150)
    plt.close(fig)


if not load.empty:
    line_chart("e2e_p50_ms", "мс", "load_e2e_p50.png", "Тривалість саги end-to-end, медіана (лог. шкала)", log=True)
    line_chart("e2e_p95_ms", "мс", "load_e2e_p95.png", "Тривалість саги end-to-end, p95 (лог. шкала)", log=True)
    line_chart("throughput_completed_per_s", "завершених переказів/с", "load_throughput.png", "Пропускна здатність")
    line_chart("accept_p95_ms", "мс", "load_accept_p95.png", "Прийняття переказу (POST), p95")
    line_chart("cpu_total_pct", "% CPU (сума контейнерів)", "load_cpu.png", "Використання CPU")

    fig, ax = plt.subplots(figsize=(7.5, 4))
    positions = np.arange(len(policies))
    msg = [s_load[(s_load["policy"] == policy)]["saga_messages_per_transfer_mean"].mean() for policy in policies]
    rows = [s_load[(s_load["policy"] == policy)]["db_rows_per_transfer_mean"].mean() for policy in policies]
    ax.bar(positions - 0.2, msg, 0.4, label="Kafka-повідомлень саги на переказ")
    ax.bar(positions + 0.2, rows, 0.4, label="записів у БД на переказ")
    ax.set_xticks(positions, [LABEL[policy] for policy in policies], rotation=15, fontsize=8)
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    ax.set_title("Накладні витрати на один успішний переказ")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "overhead_per_transfer.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- outbox throughput
# Each service published its outbox in batches of <= 100 every 500 ms (fixedDelay after a batch) -> ceiling < 200 messages/s per service.
# Messages per transfer by publishing service (load without refusals); transfer.choreography in v2: 1 event of transfer-service
# (TransferRequested), 1 of fraud-service (decision), the rest account-service.
OUTBOX_CAP = 200.0
msgs_path = os.path.join(RES, "messages.csv")
if os.path.exists(msgs_path):
    mm = pd.read_csv(msgs_path)
    mm = mm[mm["experiment"] == "load"].groupby("policy").sum(numeric_only=True)
    rows = []
    for policy in [policy for policy in policies if policy in mm.index]:
        messages_row = mm.loc[policy]
        transfers = messages_row["transfers"]
        ch = messages_row.get("transfer.choreography", 0) / transfers
        per = {"transfer-service": (messages_row["account.commands"] + messages_row["fraud.commands"] + messages_row["transfer.events"]) / transfers + (1 if ch else 0),
               "account-service": (messages_row["account.replies"] + messages_row["transaction.events"] + messages_row["account.events"]) / transfers + (ch - 2 if ch else 0),
               "fraud-service": messages_row["fraud.events"] / transfers + (1 if ch else 0)}
        for svc, messages_per_transfer in per.items():
            rows.append({"policy": policy, "service": svc, "outbox_messages_per_transfer": round(messages_per_transfer, 3),
                         "saturation_rate_upper_bound_per_s": round(OUTBOX_CAP / messages_per_transfer, 1) if messages_per_transfer else None})
    pd.DataFrame(rows).to_csv(os.path.join(RES, "summary_outbox.csv"), index=False)

# ---------------------------------------------------------------- failure mix
fm = runs[runs["experiment"] == "failmix"].copy()
if not fm.empty:
    fm["reject_share"] = fm["rejected"] / fm["transfers"]
    fm["J_ms"] = LAMBDA * fm["e2e_all_terminal_avg_ms"] + KAPPA_MS * fm["compensations"] / fm["transfers"]
    s_fm = mean_sd(fm, ["policy"], ["compensations_per_1000", "wasted_reservations", "e2e_all_terminal_avg_ms", "e2e_p95_ms",
                                    "reject_share", "saga_messages_per_transfer", "db_rows_per_transfer", "speculative_share",
                                    "J_ms", "cpu_total_pct"])
    s_fm.to_csv(os.path.join(RES, "summary_failmix.csv"), index=False, float_format="%.3f")
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    order = [policy for policy in policies if policy in set(s_fm["policy"])]
    for ax, col, title in ((axes[0], "compensations_per_1000", "Компенсацій на 1000 переказів"),
                           (axes[1], "e2e_all_terminal_avg_ms", "Середня тривалість до кінцевого стану, мс")):
        vals = [s_fm[s_fm["policy"] == policy][f"{col}_mean"].iloc[0] for policy in order]
        errs = [s_fm[s_fm["policy"] == policy][f"{col}_sd"].fillna(0).iloc[0] for policy in order]
        ax.bar(range(len(order)), vals, yerr=errs, color=[COLOR[policy] for policy in order], capsize=3)
        ax.set_xticks(range(len(order)), [LABEL[policy] for policy in order], rotation=20, fontsize=7)
        ax.set_title(title, fontsize=10)
        ax.grid(axis="y", alpha=0.3)
    fig.suptitle("20 % відмов антифроду + 10 % браку коштів, 20 переказів/с")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "failmix.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- drift
ts_path = os.path.join(RES, "drift_timeseries.csv")
if os.path.exists(ts_path):
    ts = pd.read_csv(ts_path)
    # drift phase length: DRIFT_PHASE_S as in the driver; otherwise from the series length (main series 3x60 s, pilot 3x20 s)
    phase_len = int(os.environ["DRIFT_PHASE_S"]) if os.environ.get("DRIFT_PHASE_S") else (60 if ts["t_s"].max() >= 150 else 20)
    ts["phase"] = np.select([ts["t_s"] < phase_len, ts["t_s"] < 2 * phase_len], ["1: 2 %", "2: 30 %"], "3: 2 %")
    ts["comp"] = ts["compensations_per_1000"] * ts["transfers"] / 1000
    by = ts.groupby(["policy", "rep", "phase"]).agg(transfers=("transfers", "sum"), comp=("comp", "sum"),
                                                     spec=("speculative_share", "mean"), p95=("e2e_p95_ms", "mean"),
                                                     risk=("risk_estimate", "mean"), reject=("reject_share", "mean")).reset_index()
    by["comp_per_1000"] = by["comp"] * 1000 / by["transfers"]
    s_dr = mean_sd(by, ["policy", "phase"], ["spec", "risk", "p95", "comp_per_1000", "reject"])
    s_dr.to_csv(os.path.join(RES, "summary_drift.csv"), index=False, float_format="%.4f")

    # "pointwise minimum": J = λ·E[time to terminal state] + C·compensation share, the same cost the RASS rule minimises
    # (p̂·C < λ·ΔL). Computed from the raw data of every transfer, per drift phase and for the whole run.
    drift_runs = runs[runs["experiment"] == "drift"]
    jrows = []
    for _, run in drift_runs.iterrows():
        frame = window(run)
        if frame is None:
            continue
        frame["phase"] = np.select([frame["sec"] < phase_len, frame["sec"] < 2 * phase_len], ["1: 2 %", "2: 30 %"], "3: 2 %")
        jrows += cost_rows("phase", list(frame.groupby("phase")) + [("всього", frame)], run)
    if jrows:
        jd = pd.DataFrame(jrows)
        s_j = mean_sd(jd, ["policy", "phase"], ["mean_latency_ms", "comp_rate", "J_ms"])
        s_j.to_csv(os.path.join(RES, "summary_drift_cost.csv"), index=False, float_format="%.4f")
        ref = adaptive[0] if adaptive else "v3-conservative"
        weights = jd[(jd["policy"] == ref) & (jd["phase"] != "всього")].groupby("phase")["transfers"].mean()
        rt = regret_table(s_j, "phase", sorted(jd["phase"].unique()), weights)
        rt["phase"] = rt["phase"].replace({"оракул за групами": "оракул за фазами"})
        rt.to_csv(os.path.join(RES, "summary_drift_regret.csv"), index=False, float_format="%.2f")

        # sensitivity to the compensation cost: J of the whole run for other κ (only the ratio κ/λ matters)
        tot = jd[jd["phase"] == "всього"].groupby("policy")[["mean_latency_ms", "comp_rate"]].mean()
        sens = []
        for kappa in (250, 500, 1000, 1500, 3000, 6000):
            cost = LAMBDA * tot["mean_latency_ms"] + kappa * tot["comp_rate"]
            row = {"kappa_ms": kappa, **{f"J_{policy}": round(cost[policy], 1) for policy in tot.index}}
            fixed = [cost[policy] for policy in ("v3-speculative", "v3-conservative") if policy in cost]
            for index, adaptive_policy in enumerate(adaptive):
                if adaptive_policy in cost and fixed:
                    col = "adaptive_vs_best_fixed_pct" if index == 0 else f"{adaptive_policy}_vs_best_fixed_pct"
                    row[col] = round(100 * (cost[adaptive_policy] - min(fixed)) / min(fixed), 2)
            sens.append(row)
        pd.DataFrame(sens).to_csv(os.path.join(RES, "summary_drift_sensitivity.csv"), index=False)

    # adaptation lag: seconds after the change of the refusal share until the speculative share crosses 0.5
    lag_rows = []
    for (policy, rep), group in ts[ts["policy"].isin(adaptive)].groupby(["policy", "rep"]):
        group = group.sort_values("t_s")
        down = group[(group["t_s"] >= phase_len) & (group["speculative_share"] < 0.5)]["t_s"]
        up = group[(group["t_s"] >= 2 * phase_len) & (group["speculative_share"] >= 0.5)]["t_s"]
        lag_rows.append({"policy": policy, "rep": rep, "to_conservative_s": (down.min() - phase_len + 10) if not down.empty else np.nan,
                         "back_to_speculative_s": (up.min() - 2 * phase_len + 10) if not up.empty else np.nan})
    if lag_rows:
        pd.DataFrame(lag_rows).to_csv(os.path.join(RES, "summary_drift_lag.csv"), index=False)

    mean_ts = ts.groupby(["policy", "t_s"]).agg(spec=("speculative_share", "mean"), risk=("risk_estimate", "mean"),
                                                p95=("e2e_p95_ms", "mean"), comp=("compensations_per_1000", "mean")).reset_index()
    fig, axes = plt.subplots(4, 1, figsize=(9, 11), sharex=True)
    for policy in policies:
        frame = mean_ts[mean_ts["policy"] == policy].sort_values("t_s")
        if policy.startswith("v3"):
            axes[0].plot(frame["t_s"], frame["spec"], marker=".", label=LABEL[policy], color=COLOR[policy])
        if policy in adaptive:
            axes[1].plot(frame["t_s"], frame["risk"], marker=".", label=f"p̂ ({LABEL[policy]})", color=COLOR[policy])
        axes[2].plot(frame["t_s"], frame["p95"], marker=".", label=LABEL[policy], color=COLOR[policy])
        axes[3].plot(frame["t_s"], frame["comp"], marker=".", label=LABEL[policy], color=COLOR[policy])
    true_rate = [0.02 if second < phase_len or second >= 2 * phase_len else 0.30 for second in sorted(mean_ts["t_s"].unique())]
    axes[1].step(sorted(mean_ts["t_s"].unique()), true_rate, where="post", color="grey", linestyle="--", label="задана частка відмов")
    titles = ["Частка спекулятивних рішень", "Оцінка ризику p̂ і справжня частка відмов", "p95 тривалості саги, мс",
              "Компенсацій на 1000 переказів"]
    for ax, panel_title in zip(axes, titles):
        ax.set_title(panel_title, fontsize=10)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=7)
        for boundary in (phase_len, 2 * phase_len):
            ax.axvline(boundary, color="red", alpha=0.3)
    axes[3].set_xlabel("Час від початку прогону, с (10-секундні інтервали)")
    fig.suptitle("Дрейф ризику: 2 % -> 30 % -> 2 % відмов антифроду, 20 переказів/с")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "drift.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- mixed buckets (heterogeneous risk, claim 1)
mixed_runs = runs[runs["experiment"] == "mixed"]
mrows = []
for _, run in mixed_runs.iterrows():
    frame = window(run)
    if frame is None:
        continue
    frame["risk_bucket"] = frame["risk_bucket"].fillna("—")  # v1, v2: no buckets
    mrows += cost_rows("bucket", list(frame.groupby("risk_bucket")) + [("всього", frame)], run)
if mrows:
    md = pd.DataFrame(mrows)
    s_m = mean_sd(md, ["policy", "bucket"], ["transfers", "spec_share", "reject_share", "mean_latency_ms", "comp_rate", "J_ms"])
    s_m.to_csv(os.path.join(RES, "summary_mixed.csv"), index=False, float_format="%.4f")
    ref = adaptive[0] if adaptive else "v3-conservative"
    v3 = md[(md["policy"] == ref) & (md["bucket"] != "всього") & (md["bucket"] != "—")]
    weights = v3.groupby("bucket")["transfers"].mean()
    weights = weights[weights >= 20]  # warm-up buckets (a handful of transfers) are left out of the oracle
    rt = regret_table(s_m, "bucket", list(weights.index) + ["всього"], weights)
    rt["bucket"] = rt["bucket"].replace({"оракул за групами": "оракул за кошиками"})
    rt.to_csv(os.path.join(RES, "summary_mixed_regret.csv"), index=False, float_format="%.2f")

    # J per bucket for the v3 policies and the oracle line (best fixed policy per bucket, weighted by bucket share)
    buckets = list(weights.index) + ["всього"]
    pol = [policy for policy in ORDER if policy.startswith("v3") and policy in set(s_m["policy"])]
    fig, ax = plt.subplots(figsize=(9, 4.5))
    width = 0.8 / len(pol)
    for index, policy in enumerate(pol):
        vals = [s_m[(s_m["policy"] == policy) & (s_m["bucket"] == bucket)]["J_ms_mean"].mean() for bucket in buckets]
        errs = [s_m[(s_m["policy"] == policy) & (s_m["bucket"] == bucket)]["J_ms_sd"].fillna(0).mean() for bucket in buckets]
        ax.bar([position + (index - (len(pol) - 1) / 2) * width for position in range(len(buckets))], vals, width, yerr=errs, capsize=3,
               label=LABEL[policy], color=COLOR[policy])
    oracle = rt[rt["bucket"] == "оракул за кошиками"]["J_best_fixed"]
    if not oracle.empty:
        ax.hlines(float(oracle.iloc[0]), len(buckets) - 1.45, len(buckets) - 0.55, colors="black", linestyles="--",
                  label=f"оракул за кошиками ({float(oracle.iloc[0]):.1f})")
    labels = {bucket: f"{bucket}\n({weights[bucket] / weights.sum():.0%} переказів)" for bucket in weights.index}
    ax.set_xticks(range(len(buckets)), [labels.get(bucket, "усі перекази") for bucket in buckets])
    ax.set_ylabel("J = 0.2·T + 1500 мс·частка компенсацій, мс")
    ax.set_yscale("log")
    ax.set_title("Змішані кошики: 2 % і 40 % відмов одночасно")
    ax.grid(axis="y", alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "mixed_buckets.png"), dpi=150)
    plt.close(fig)

print("written to", RES)
for path in sorted(os.listdir(RES)):
    if path.startswith("summary_"):
        print(" ", path)
