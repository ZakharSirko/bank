"""Аналіз результатів порівняння саг: зведені таблиці (середнє ± стандартне відхилення за повтореннями) і графіки.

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

ORDER = ["v1", "v2", "v3-adaptive", "v3-speculative", "v3-conservative"]
LABEL = {"v1": "v1 оркестрація", "v2": "v2 хореографія", "v3-adaptive": "v3 RASS (адаптивна)",
         "v3-speculative": "v3 завжди спекулятивна", "v3-conservative": "v3 завжди консервативна"}
COLOR = {"v1": "#1f77b4", "v2": "#ff7f0e", "v3-adaptive": "#2ca02c", "v3-speculative": "#9467bd", "v3-conservative": "#8c564b"}
# J = λ·тривалість + κ·частка компенсацій; κ ≈ C_comp RASS (зняття резерву + марне утримання + повідомлення), мс
KAPPA_MS = 1500.0
LAMBDA = 0.2  # λ RASS (saga.v3.lambda): вага затримки відносно вартості компенсації

runs = pd.read_csv(os.path.join(RES, "runs.csv"))
policies = [p for p in ORDER if p in set(runs["policy"])]


def mean_sd(df, keys, cols):
    g = df.groupby(keys)[cols]
    m = g.mean().add_suffix("_mean")
    s = g.std(ddof=1).add_suffix("_sd")
    n = g.size().rename("reps")
    out = pd.concat([m, s, n], axis=1).reset_index()
    return out


# ---------------------------------------------------------------- навантаження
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
    for p in policies:
        d = s_load[s_load["policy"] == p].sort_values("rate")
        ax.errorbar(d["rate"], d[f"{metric}_mean"], yerr=d[f"{metric}_sd"].fillna(0), marker="o", capsize=3,
                    label=LABEL[p], color=COLOR[p])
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
    x = np.arange(len(policies))
    msg = [s_load[(s_load["policy"] == p)]["saga_messages_per_transfer_mean"].mean() for p in policies]
    rows = [s_load[(s_load["policy"] == p)]["db_rows_per_transfer_mean"].mean() for p in policies]
    ax.bar(x - 0.2, msg, 0.4, label="Kafka-повідомлень саги на переказ")
    ax.bar(x + 0.2, rows, 0.4, label="записів у БД на переказ")
    ax.set_xticks(x, [LABEL[p] for p in policies], rotation=15, fontsize=8)
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    ax.set_title("Накладні витрати на один успішний переказ")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "overhead_per_transfer.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- пропускна здатність outbox
# Кожен сервіс публікує свій outbox пачками ≤ 100 раз на 500 мс (fixedDelay після пачки) -> стеля < 200 повідомлень/с на сервіс.
# Повідомлення на переказ за сервісом-видавцем (load без відмов); transfer.choreography у v2: 1 подія transfer-service
# (TransferRequested), 1 - fraud-service (рішення), решта - account-service.
OUTBOX_CAP = 200.0
msgs_path = os.path.join(RES, "messages.csv")
if os.path.exists(msgs_path):
    mm = pd.read_csv(msgs_path)
    mm = mm[mm["experiment"] == "load"].groupby("policy").sum(numeric_only=True)
    rows = []
    for p in [p for p in policies if p in mm.index]:
        r = mm.loc[p]
        n = r["transfers"]
        ch = r.get("transfer.choreography", 0) / n
        per = {"transfer-service": (r["account.commands"] + r["fraud.commands"] + r["transfer.events"]) / n + (1 if ch else 0),
               "account-service": (r["account.replies"] + r["transaction.events"] + r["account.events"]) / n + (ch - 2 if ch else 0),
               "fraud-service": r["fraud.events"] / n + (1 if ch else 0)}
        for svc, k in per.items():
            rows.append({"policy": p, "service": svc, "outbox_messages_per_transfer": round(k, 3),
                         "saturation_rate_upper_bound_per_s": round(OUTBOX_CAP / k, 1) if k else None})
    pd.DataFrame(rows).to_csv(os.path.join(RES, "summary_outbox.csv"), index=False)

# ---------------------------------------------------------------- частка відмов
fm = runs[runs["experiment"] == "failmix"].copy()
if not fm.empty:
    fm["reject_share"] = fm["rejected"] / fm["transfers"]
    fm["J_ms"] = LAMBDA * fm["e2e_all_terminal_avg_ms"] + KAPPA_MS * fm["compensations"] / fm["transfers"]
    s_fm = mean_sd(fm, ["policy"], ["compensations_per_1000", "wasted_reservations", "e2e_all_terminal_avg_ms", "e2e_p95_ms",
                                    "reject_share", "saga_messages_per_transfer", "db_rows_per_transfer", "speculative_share",
                                    "J_ms", "cpu_total_pct"])
    s_fm.to_csv(os.path.join(RES, "summary_failmix.csv"), index=False, float_format="%.3f")
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    order = [p for p in policies if p in set(s_fm["policy"])]
    for ax, col, title in ((axes[0], "compensations_per_1000", "Компенсацій на 1000 переказів"),
                           (axes[1], "e2e_all_terminal_avg_ms", "Середня тривалість до кінцевого стану, мс")):
        vals = [s_fm[s_fm["policy"] == p][f"{col}_mean"].iloc[0] for p in order]
        errs = [s_fm[s_fm["policy"] == p][f"{col}_sd"].fillna(0).iloc[0] for p in order]
        ax.bar(range(len(order)), vals, yerr=errs, color=[COLOR[p] for p in order], capsize=3)
        ax.set_xticks(range(len(order)), [LABEL[p] for p in order], rotation=20, fontsize=7)
        ax.set_title(title, fontsize=10)
        ax.grid(axis="y", alpha=0.3)
    fig.suptitle("20 % відмов антифроду + 10 % браку коштів, 20 переказів/с")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "failmix.png"), dpi=150)
    plt.close(fig)

# ---------------------------------------------------------------- дрейф
ts_path = os.path.join(RES, "drift_timeseries.csv")
if os.path.exists(ts_path):
    ts = pd.read_csv(ts_path)
    phase_len = 60 if ts["t_s"].max() >= 150 else 20  # повний прогін 3×60 с, пілот 3×20 с
    ts["phase"] = np.select([ts["t_s"] < phase_len, ts["t_s"] < 2 * phase_len], ["1: 2 %", "2: 30 %"], "3: 2 %")
    ts["comp"] = ts["compensations_per_1000"] * ts["transfers"] / 1000
    by = ts.groupby(["policy", "rep", "phase"]).agg(transfers=("transfers", "sum"), comp=("comp", "sum"),
                                                     spec=("speculative_share", "mean"), p95=("e2e_p95_ms", "mean"),
                                                     risk=("risk_estimate", "mean"), reject=("reject_share", "mean")).reset_index()
    by["comp_per_1000"] = by["comp"] * 1000 / by["transfers"]
    s_dr = mean_sd(by, ["policy", "phase"], ["spec", "risk", "p95", "comp_per_1000", "reject"])
    s_dr.to_csv(os.path.join(RES, "summary_drift.csv"), index=False, float_format="%.4f")

    # «поточковий мінімум»: J = λ·E[тривалість до кінцевого стану] + C·частка компенсацій - та сама вартість, яку мінімізує
    # правило RASS (p̂·C < λ·ΔL). Рахується з сирих даних кожного переказу, окремо за фазами дрейфу і за весь прогін.
    drift_runs = runs[runs["experiment"] == "drift"]
    jrows = []
    for _, run in drift_runs.iterrows():
        path = os.path.join(RES, "raw", f"transfers_{run['policy']}_r{run['rep']}.csv")
        if not os.path.exists(path):
            path += ".gz"  # у репозиторії сирі дані стиснуті (gzip -9)
        if not os.path.exists(path):
            continue
        raw = pd.read_csv(path, parse_dates=["created_at", "completed_at"], date_format="ISO8601")
        t0, t1 = pd.Timestamp(run["t0"]), pd.Timestamp(run["t1"])
        if t0.tzinfo is None:
            t0, t1 = t0.tz_localize("UTC"), t1.tz_localize("UTC")
        d = raw[(raw["created_at"] >= t0) & (raw["created_at"] < t1)].copy()
        d["lat_ms"] = (d["completed_at"] - d["created_at"]).dt.total_seconds() * 1000
        d["comp"] = ((d["saga_mode"] == "SPECULATIVE") & d["fraud_outcome"].isin(["REJECTED", "REVIEW"])
                     & (d["funds_outcome"] == "RESERVED")) | (d["status"] == "FAILED")
        sec = (d["created_at"] - t0).dt.total_seconds()
        d["phase"] = np.select([sec < phase_len, sec < 2 * phase_len], ["1: 2 %", "2: 30 %"], "3: 2 %")
        for phase, g in list(d.groupby("phase")) + [("всього", d)]:
            lat = g["lat_ms"].mean()
            jrows.append({"policy": run["policy"], "rep": run["rep"], "phase": phase, "transfers": len(g),
                          "mean_latency_ms": lat, "comp_rate": g["comp"].mean(),
                          "J_ms": LAMBDA * lat + KAPPA_MS * g["comp"].mean()})
    if jrows:
        jd = pd.DataFrame(jrows)
        s_j = mean_sd(jd, ["policy", "phase"], ["mean_latency_ms", "comp_rate", "J_ms"])
        s_j.to_csv(os.path.join(RES, "summary_drift_cost.csv"), index=False, float_format="%.4f")
        rows = []
        for phase in sorted(jd["phase"].unique()):
            def j(p):
                v = s_j[(s_j["policy"] == p) & (s_j["phase"] == phase)]["J_ms_mean"]
                return float(v.iloc[0]) if not v.empty else np.nan
            js, jc, ja = j("v3-speculative"), j("v3-conservative"), j("v3-adaptive")
            best = min((v for v in (js, jc) if not np.isnan(v)), default=np.nan)
            rows.append({"phase": phase, "J_speculative": js, "J_conservative": jc, "J_adaptive": ja, "J_best_fixed": best,
                         "regret_ms": ja - best, "regret_pct": 100 * (ja - best) / best if best else np.nan})
        # оракул «за фазами» - найкраща фіксована політика окремо в кожній фазі (нижня межа для будь-якої з двох дій)
        ph = [r for r in rows if r["phase"] != "всього"]
        tot = next((r for r in rows if r["phase"] == "всього"), None)
        if tot and ph and not any(np.isnan(r["J_best_fixed"]) for r in ph):
            n = jd[(jd["policy"] == "v3-adaptive") & (jd["phase"] != "всього")].groupby("phase")["transfers"].mean()
            oracle = sum(r["J_best_fixed"] * n.get(r["phase"], 0) for r in ph) / n.sum()
            rows.append({"phase": "оракул за фазами", "J_best_fixed": oracle, "J_adaptive": tot["J_adaptive"],
                         "regret_ms": tot["J_adaptive"] - oracle, "regret_pct": 100 * (tot["J_adaptive"] - oracle) / oracle})
        pd.DataFrame(rows).to_csv(os.path.join(RES, "summary_drift_regret.csv"), index=False, float_format="%.2f")

        # чутливість до вартості компенсації: J за весь прогін для інших κ (важить лише відношення κ/λ)
        tot = jd[jd["phase"] == "всього"].groupby("policy")[["mean_latency_ms", "comp_rate"]].mean()
        sens = []
        for kappa in (250, 500, 1000, 1500, 3000, 6000):
            j = LAMBDA * tot["mean_latency_ms"] + kappa * tot["comp_rate"]
            row = {"kappa_ms": kappa, **{f"J_{p}": round(j[p], 1) for p in tot.index}}
            fixed = [j[p] for p in ("v3-speculative", "v3-conservative") if p in j]
            if "v3-adaptive" in j and fixed:
                row["adaptive_vs_best_fixed_pct"] = round(100 * (j["v3-adaptive"] - min(fixed)) / min(fixed), 2)
            sens.append(row)
        pd.DataFrame(sens).to_csv(os.path.join(RES, "summary_drift_sensitivity.csv"), index=False)

    # запізнення адаптації: скільки секунд після зміни частки відмов частка спекуляцій перетинає 0.5
    lag_rows = []
    for (p, rep), g in ts[ts["policy"] == "v3-adaptive"].groupby(["policy", "rep"]):
        g = g.sort_values("t_s")
        down = g[(g["t_s"] >= phase_len) & (g["speculative_share"] < 0.5)]["t_s"]
        up = g[(g["t_s"] >= 2 * phase_len) & (g["speculative_share"] >= 0.5)]["t_s"]
        lag_rows.append({"rep": rep, "to_conservative_s": (down.min() - phase_len + 10) if not down.empty else np.nan,
                         "back_to_speculative_s": (up.min() - 2 * phase_len + 10) if not up.empty else np.nan})
    if lag_rows:
        pd.DataFrame(lag_rows).to_csv(os.path.join(RES, "summary_drift_lag.csv"), index=False)

    mean_ts = ts.groupby(["policy", "t_s"]).agg(spec=("speculative_share", "mean"), risk=("risk_estimate", "mean"),
                                                p95=("e2e_p95_ms", "mean"), comp=("compensations_per_1000", "mean")).reset_index()
    fig, axes = plt.subplots(4, 1, figsize=(9, 11), sharex=True)
    for p in policies:
        d = mean_ts[mean_ts["policy"] == p].sort_values("t_s")
        if p.startswith("v3"):
            axes[0].plot(d["t_s"], d["spec"], marker=".", label=LABEL[p], color=COLOR[p])
        if p == "v3-adaptive":
            axes[1].plot(d["t_s"], d["risk"], marker=".", label="p̂ (оцінка RASS)", color=COLOR[p])
        axes[2].plot(d["t_s"], d["p95"], marker=".", label=LABEL[p], color=COLOR[p])
        axes[3].plot(d["t_s"], d["comp"], marker=".", label=LABEL[p], color=COLOR[p])
    true_rate = [0.02 if t < phase_len or t >= 2 * phase_len else 0.30 for t in sorted(mean_ts["t_s"].unique())]
    axes[1].step(sorted(mean_ts["t_s"].unique()), true_rate, where="post", color="grey", linestyle="--", label="задана частка відмов")
    titles = ["Частка спекулятивних рішень", "Оцінка ризику p̂ і справжня частка відмов", "p95 тривалості саги, мс",
              "Компенсацій на 1000 переказів"]
    for ax, t in zip(axes, titles):
        ax.set_title(t, fontsize=10)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=7)
        for x in (phase_len, 2 * phase_len):
            ax.axvline(x, color="red", alpha=0.3)
    axes[3].set_xlabel("Час від початку прогону, с (10-секундні інтервали)")
    fig.suptitle("Дрейф ризику: 2 % -> 30 % -> 2 % відмов антифроду, 20 переказів/с")
    fig.tight_layout()
    fig.savefig(os.path.join(CH, "drift.png"), dpi=150)
    plt.close(fig)

print("written to", RES)
for f in sorted(os.listdir(RES)):
    if f.startswith("summary_"):
        print(" ", f)
