#!/usr/bin/env bash
# Render the SQL files and submit them to the session cluster as one job.
#
# Idempotent: if a job named "riptide" is already running, nothing is submitted.
# If retained checkpoints exist on the shared volume (the cluster was restarted), the job
# resumes from the most recent one, unless RIPTIDE_RESUME=false.
set -euo pipefail

: "${KAFKA_BOOTSTRAP:?KAFKA_BOOTSTRAP is required}"
: "${SCHEMA_REGISTRY_URL:?SCHEMA_REGISTRY_URL is required}"
FLINK_REST_URL="${FLINK_REST_URL:-http://flink-jobmanager:8081}"
export WATERMARK_BOUND_SECONDS="${WATERMARK_BOUND_SECONDS:-2}"
export SOURCE_IDLE_TIMEOUT="${SOURCE_IDLE_TIMEOUT:-10 s}"
CHECKPOINT_DIR="${CHECKPOINT_DIR:-/flink-data/checkpoints}"
ROOT=/opt/riptide
RENDERED=/tmp/riptide-job.sql

log() { echo "[submit] $*"; }

job_state() {
  # Prints the state of the newest job named "riptide", or nothing.
  curl -fsS "${FLINK_REST_URL}/jobs/overview" 2>/dev/null \
    | tr '{' '\n' | grep '"name":"riptide"' | grep -o '"state":"[A-Z]*"' | cut -d'"' -f4 \
    | grep -E 'RUNNING|CREATED|INITIALIZING|RESTARTING' | head -n1 || true
}

log "waiting for the JobManager at ${FLINK_REST_URL}"
for _ in $(seq 1 90); do
  slots=$(curl -fsS "${FLINK_REST_URL}/overview" 2>/dev/null | grep -o '"slots-total":[0-9]*' | cut -d: -f2 || true)
  if [ "${slots:-0}" -ge 1 ]; then break; fi
  sleep 2
done
if [ "${slots:-0}" -lt 1 ]; then
  log "no TaskManager slot after 180 s, giving up"
  exit 1
fi

state=$(job_state)
if [ -n "${state}" ]; then
  log "job riptide is already ${state}, nothing to do"
  exit 0
fi

# Avro schemas go into single quoted SQL strings: one line each, and no apostrophe allowed.
schema() {
  local text
  text=$(tr -d '\n' < "${ROOT}/schemas/$1.avsc" | sed -e 's/  */ /g')
  case "${text}" in *"'"*) log "schema $1 contains an apostrophe"; exit 1 ;; esac
  printf '%s' "${text}"
}
TRADE_AVSC=$(schema trade)
CANDLE_AVSC=$(schema candle)
SPREAD_AVSC=$(schema spread)
ANOMALY_AVSC=$(schema anomaly)
LATE_TRADE_AVSC=$(schema late_trade)
export TRADE_AVSC CANDLE_AVSC SPREAD_AVSC ANOMALY_AVSC LATE_TRADE_AVSC

: > "${RENDERED}"
if [ "${RIPTIDE_RESUME:-true}" = "true" ] && [ -d "${CHECKPOINT_DIR}" ]; then
  latest=$(ls -1dt "${CHECKPOINT_DIR}"/*/chk-*/_metadata 2>/dev/null | head -n1 || true)
  if [ -n "${latest}" ]; then
    log "resuming from checkpoint $(dirname "${latest}")"
    echo "SET 'execution.state-recovery.path' = 'file://$(dirname "${latest}")';" >> "${RENDERED}"
  fi
fi
# Only the listed variables are substituted; anything else that looks like ${...} is left alone.
cat "${ROOT}"/sql/*.sql | envsubst \
  '${KAFKA_BOOTSTRAP} ${SCHEMA_REGISTRY_URL} ${WATERMARK_BOUND_SECONDS} ${SOURCE_IDLE_TIMEOUT} ${TRADE_AVSC} ${CANDLE_AVSC} ${SPREAD_AVSC} ${ANOMALY_AVSC} ${LATE_TRADE_AVSC}' \
  >> "${RENDERED}"

log "submitting (watermark bound ${WATERMARK_BOUND_SECONDS} s, idle timeout ${SOURCE_IDLE_TIMEOUT})"
/opt/flink/bin/sql-client.sh -f "${RENDERED}" 2>&1 | tee /tmp/sql-client.log
if grep -q '\[ERROR\]' /tmp/sql-client.log; then
  log "the SQL client reported an error"
  exit 1
fi

for _ in $(seq 1 30); do
  if [ "$(job_state)" = "RUNNING" ]; then
    log "job riptide is RUNNING"
    exit 0
  fi
  sleep 2
done
log "job riptide did not reach RUNNING within 60 s"
exit 1
