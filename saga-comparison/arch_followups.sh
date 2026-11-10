#!/usr/bin/env bash
# Follow-up measurements after the arch-review ceiling runs (prepared, run on demand from the repository root):
#   bash saga-comparison/arch_followups.sh outage    shard 1's database down 10 s under 150/s, two shards x two replicas
#                                                    (compare with results-shards/shard-outage*, measured before the
#                                                    shard isolation, fail-fast and per-shard admission)
#   bash saga-comparison/arch_followups.sh long-b    two shards x two replicas, 60 s phases at 600 and 700/s, every
#                                                    session's container logs kept (the collapse seen at 700/s)
#   bash saga-comparison/arch_followups.sh profile   C2 (1 CPU per replica and per database) at 200/s (PROFILE_RATE) with JFR on
#                                                    account- and transfer-service (profiles in RESULTS_DIR/raw)
# Realistic profile as in the final campaign; raw results in saga-comparison/results-arch-followups/ (OUT).
set -u
cd "$(dirname "$0")/.." || exit 1
export PYTHONIOENCODING=utf-8
export CLIENTS=1000 SOURCES_PER_CLIENT=1 DESTINATIONS=10000 DEST_DIST=zipf ZIPF_S=1.0 \
       AMOUNTS=lt1k:0.7,1k-10k:0.2,10k-50k:0.1 KNOWN_SHARE=0.5 KNOWN_PER_CLIENT=2
export COMPOSE_FILES=docker-compose.yml,docker-compose.scale.yml,docker-compose.shards.yml SCALE_REPLICAS=2 \
       ACCOUNT_DBS=account-db,account-db-2
OUT=${OUT:-results-arch-followups}

case "${1:-}" in
  outage)
    RESULTS_DIR=$OUT/shard-outage POLICIES=v1,v2,v3-adaptive-thompson KILL=account-db-2:1 DOWN_S=10 \
      RATE=150 DURATION_S=60 KILL_AT_S=20 python saga-comparison/failover.py 1
    ;;
  long-b)
    SAVE_LOGS=1 EXPERIMENTS=load LOAD_S=60 SWEEP_RATES=600,700 RESULTS_DIR=$OUT/long-b \
      POLICIES=v3-adaptive-thompson python saga-comparison/run_experiments.py 2
    ;;
  profile)
    # JFR: a recording written when the JVM stops; the driver stops the services gracefully and copies the files out.
    # MSYS2_ENV_CONV_EXCL: Git Bash on Windows would rewrite /tmp/profile.jfr in the variable into a Windows path
    MSYS2_ENV_CONV_EXCL=PROFILE_JFR_OPTS ACCOUNT_SERVICE_CPUS=1 TRANSFER_SERVICE_CPUS=1 FRAUD_SERVICE_CPUS=1 TRANSACTION_SERVICE_CPUS=1 ACCOUNT_DB_CPUS=1 \
      PROFILE_JFR_OPTS="-XX:StartFlightRecording=settings=profile,dumponexit=true,filename=/tmp/profile.jfr" \
      JFR_SERVICES=account-service,transfer-service SAVE_LOGS=1 EXPERIMENTS=load LOAD_S=60 SWEEP_RATES=${PROFILE_RATE:-200} \
      RESULTS_DIR=$OUT/profile-c2 POLICIES=v3-adaptive-thompson python saga-comparison/run_experiments.py 1
    ;;
  *)
    echo "usage: $0 outage | long-b | profile" >&2
    exit 2
    ;;
esac
