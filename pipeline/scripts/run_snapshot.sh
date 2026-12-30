#!/bin/bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV="staging" EXECUTE="false" CONFIRM_PROD="false" FORCE="false"
SKIP_BQ_LOAD="false" SKIP_PUBLISH="false" REGION="us-central1" BQ_LOCATION="US" POLL_INTERVAL="60"
SPANNER_PROJECT="" INSTANCE_ID="" DATABASE_ID="" OUTPUT_BASE="" DATAFLOW_PROJECT=""
TEMP_LOCATION="" BQ_PROJECT="" BQ_DATASET_PREFIX="" TABLES="" EXCLUDE_TABLES=""
SNAPSHOT_TIME="" LAST_SNAPSHOT_TIME="" FLEX_TEMPLATE_GCS="" SERVICE_ACCOUNT="" SUBNETWORK=""
JAR_PATH="${SCRIPT_DIR}/../export/target/export-bundled-0.1-SNAPSHOT.jar"

usage() {
  cat <<'EOF'
Manual runner for Cloud Spanner KG snapshot exports (dry-run by default).
Usage: ./pipeline/scripts/run_snapshot.sh [options]

Required:
  --spanner-project=PROJECT    GCP project ID hosting Cloud Spanner
  --instance=INSTANCE          Cloud Spanner instance ID
  --database=DATABASE          Cloud Spanner database ID
  --output-base=GS_URI         Base GCS prefix (<base>/<snapshotId>/tables/)
  --bq-dataset-prefix=PREFIX   BigQuery dataset prefix (required unless --skip-bq-load)

Optional:
  --env=staging|prod           Target environment (default: staging)
  --execute                    Execute jobs (without this flag, prints commands only)
  --confirm-prod               Required with --env=prod --execute
  --dataflow-project=PROJECT   Dataflow project (default: --spanner-project)
  --region=REGION              Dataflow region (default: us-central1)
  --temp-location=GS_URI       Dataflow temp GCS path (default: <output-base>/_dataflow_tmp)
  --bq-project=PROJECT         BigQuery project (default: --spanner-project)
  --bq-location=LOCATION       BigQuery location (default: US)
  --tables=LIST                Comma-separated list of table names (forces --skip-publish)
  --exclude-tables=LIST        Comma-separated list of table names to exclude (forces --skip-publish)
  --snapshot-time=RFC3339      Explicit snapshot timestamp override
  --last-snapshot-time=RFC3339 Previous snapshot timestamp for skip-when-unchanged
  --force                      Export even with no new SUCCESS ingestion
  --skip-bq-load               Validate GCS exports only; skip BigQuery load and views
  --skip-publish               Skip _latest views and _SNAPSHOT_SUMMARY.json
  --flex-template-gcs=GS_URI   Launch via Flex Template (default: direct shaded JAR)
  --jar=PATH                   Shaded export JAR (default: pipeline/export/target/...)
  --service-account=EMAIL      Dataflow worker service account email
  --subnetwork=SUBNETWORK      VPC subnetwork (automatically disables public IPs)
  --poll-interval=SECONDS      Positive integer Dataflow poll interval in seconds (default: 60)
  -h, --help                   Show this help message
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --env=*) ENV="${1#*=}" ;;
    --execute) EXECUTE="true" ;;
    --confirm-prod) CONFIRM_PROD="true" ;;
    --spanner-project=*) SPANNER_PROJECT="${1#*=}" ;;
    --instance=*) INSTANCE_ID="${1#*=}" ;;
    --database=*) DATABASE_ID="${1#*=}" ;;
    --output-base=*) OUTPUT_BASE="${1#*=}" ;;
    --dataflow-project=*) DATAFLOW_PROJECT="${1#*=}" ;;
    --region=*) REGION="${1#*=}" ;;
    --temp-location=*) TEMP_LOCATION="${1#*=}" ;;
    --bq-project=*) BQ_PROJECT="${1#*=}" ;;
    --bq-dataset-prefix=*) BQ_DATASET_PREFIX="${1#*=}" ;;
    --bq-location=*) BQ_LOCATION="${1#*=}" ;;
    --tables=*) TABLES="${1#*=}" ;;
    --exclude-tables=*) EXCLUDE_TABLES="${1#*=}" ;;
    --snapshot-time=*) SNAPSHOT_TIME="${1#*=}" ;;
    --last-snapshot-time=*) LAST_SNAPSHOT_TIME="${1#*=}" ;;
    --force) FORCE="true" ;;
    --skip-bq-load) SKIP_BQ_LOAD="true" ;;
    --skip-publish) SKIP_PUBLISH="true" ;;
    --flex-template-gcs=*) FLEX_TEMPLATE_GCS="${1#*=}" ;;
    --jar=*) JAR_PATH="${1#*=}" ;;
    --service-account=*) SERVICE_ACCOUNT="${1#*=}" ;;
    --subnetwork=*) SUBNETWORK="${1#*=}" ;;
    --poll-interval=*) POLL_INTERVAL="${1#*=}" ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

ENV_LC="$(printf '%s' "${ENV}" | LC_ALL=C tr '[:upper:]' '[:lower:]')"
case "${ENV_LC}" in
  staging|prod) ;;
  *) echo "Error: --env must be staging or prod (got '${ENV}')." >&2; exit 2 ;;
esac
if ! printf '%s' "${POLL_INTERVAL}" | grep -Eq '^[1-9][0-9]*$'; then
  echo "Error: --poll-interval must be a positive integer (got '${POLL_INTERVAL}')." >&2; exit 2
fi
if [ "${EXECUTE}" = "true" ] && [ "${ENV_LC}" = "prod" ] && [ "${CONFIRM_PROD}" != "true" ]; then
  echo "Error: --env=prod with --execute requires --confirm-prod." >&2; exit 1
fi
for req in SPANNER_PROJECT INSTANCE_ID DATABASE_ID OUTPUT_BASE; do
  [ -n "${!req}" ] || { echo "Error: missing required ${req}. Run --help." >&2; exit 2; }
done
if [ "${SKIP_BQ_LOAD}" != "true" ] && [ -z "${BQ_DATASET_PREFIX}" ]; then
  echo "Error: missing required BQ_DATASET_PREFIX (or pass --skip-bq-load)." >&2; exit 2
fi

DATAFLOW_PROJECT="${DATAFLOW_PROJECT:-${SPANNER_PROJECT}}"
BQ_PROJECT="${BQ_PROJECT:-${SPANNER_PROJECT}}"
OUTPUT_BASE="${OUTPUT_BASE%/}"
TEMP_LOCATION="${TEMP_LOCATION:-${OUTPUT_BASE}/_dataflow_tmp}"
if { [ -n "${TABLES}" ] || [ -n "${EXCLUDE_TABLES}" ]; } && [ "${SKIP_PUBLISH}" != "true" ]; then
  echo "Notice: partial snapshot (--tables or --exclude-tables specified); forcing --skip-publish to protect _latest views."
  SKIP_PUBLISH="true"
fi

csv_contains_ci() {
  local needle hay
  needle="$(printf '%s' "$1" | LC_ALL=C tr '[:upper:]' '[:lower:]')"
  hay=",$(printf '%s' "$2" | LC_ALL=C tr '[:upper:]' '[:lower:]' | tr -d ' '),"
  case "${hay}" in *,"${needle}",*) return 0 ;; *) return 1 ;; esac
}

filter_csv_tables() {
  local out="" item old_ifs="${IFS}"
  IFS=','
  for item in $1; do
    item="$(printf '%s' "${item}" | tr -d ' ')"
    [ -z "${item}" ] && continue
    if [ -n "$2" ] && csv_contains_ci "${item}" "$2"; then continue; fi
    out="${out:+${out},}${item}"
  done
  IFS="${old_ifs}"
  printf '%s' "${out}"
}

json_field() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import json,sys; v=json.load(open(sys.argv[1]))
for k in sys.argv[2].split("."): v=v.get(k) if isinstance(v,dict) else None
print(",".join(v) if isinstance(v,list) else ("" if v is None else v))' "$1" "$2"
  elif command -v jq >/dev/null 2>&1; then
    jq -r ".$2 | if type == \"array\" then join(\",\") else (. // \"\") end" "$1"
  else
    echo "Error: python3 or jq is required to parse pick-time JSON." >&2; exit 1
  fi
}

TMP_DIR=""
if [ "${EXECUTE}" = "true" ]; then
  TMP_DIR="$(mktemp -d)"
  trap 'rm -rf "${TMP_DIR}"' EXIT
fi

JOB_IDS=()
launch_export_job() {
  local tier="$1" machine="$2" max_workers="$3" tier_tables="$4" tier_excludes="$5"
  local job_name="spanner-export-${tier}-$(printf '%s' "${SNAPSHOT_ID}" | tr '_' '-')" cmd=() job_id=""
  if [ -n "${FLEX_TEMPLATE_GCS}" ]; then
    local params="^;^spannerProjectId=${SPANNER_PROJECT};instanceId=${INSTANCE_ID};databaseId=${DATABASE_ID};snapshotTime=${SNAPSHOT_TIME_UTC};outputPrefix=${OUTPUT_PREFIX}"
    [ -n "${tier_tables}" ] && params="${params};tables=${tier_tables}"
    [ -n "${tier_excludes}" ] && params="${params};excludeTables=${tier_excludes}"
    cmd=(gcloud dataflow flex-template run "${job_name}" "--project=${DATAFLOW_PROJECT}" "--region=${REGION}"
      "--template-file-gcs-location=${FLEX_TEMPLATE_GCS}" "--worker-machine-type=${machine}"
      "--max-workers=${max_workers}" "--temp-location=${TEMP_LOCATION}" "--parameters=${params}"
      "--format=value(job.id)")
    [ -n "${SERVICE_ACCOUNT}" ] && cmd+=("--service-account-email=${SERVICE_ACCOUNT}")
    [ -n "${SUBNETWORK}" ] && cmd+=("--subnetwork=${SUBNETWORK}" "--disable-public-ips")
  else
    cmd=(java -cp "${JAR_PATH}" org.datacommons.export.SpannerExporterMain "--runner=DataflowRunner"
      "--project=${DATAFLOW_PROJECT}" "--region=${REGION}" "--jobName=${job_name}"
      "--workerMachineType=${machine}" "--maxNumWorkers=${max_workers}" "--tempLocation=${TEMP_LOCATION}"
      "--spannerProjectId=${SPANNER_PROJECT}" "--instanceId=${INSTANCE_ID}" "--databaseId=${DATABASE_ID}"
      "--snapshotTime=${SNAPSHOT_TIME_UTC}" "--outputPrefix=${OUTPUT_PREFIX}")
    [ -n "${tier_tables}" ] && cmd+=("--tables=${tier_tables}")
    [ -n "${tier_excludes}" ] && cmd+=("--excludeTables=${tier_excludes}")
    [ -n "${SERVICE_ACCOUNT}" ] && cmd+=("--serviceAccount=${SERVICE_ACCOUNT}")
    [ -n "${SUBNETWORK}" ] && cmd+=("--subnetwork=${SUBNETWORK}" "--usePublicIps=false")
  fi
  if [ "${EXECUTE}" != "true" ]; then echo "[DRY-RUN] ${cmd[*]}"; return 0; fi
  echo "Launching ${tier} export (${job_name})..."
  if [ -n "${FLEX_TEMPLATE_GCS}" ]; then
    job_id="$("${cmd[@]}")"
  else
    local log_file="${TMP_DIR}/${tier}.log"
    if ! "${cmd[@]}" >"${log_file}" 2>&1; then
      cat "${log_file}" >&2; exit 1
    fi
    cat "${log_file}"
    job_id="$(sed -n 's/.*Submitted job: \([A-Za-z0-9_-]*\).*/\1/p' "${log_file}" | tail -n 1)"
    if [ -z "${job_id}" ]; then
      job_id="$(gcloud dataflow jobs list "--project=${DATAFLOW_PROJECT}" "--region=${REGION}" \
        --status=all "--sort-by=~creationTime" "--filter=name=${job_name}" "--format=value(id)" --limit=1)"
    fi
  fi
  [ -n "${job_id}" ] || { echo "Error: missing Dataflow job ID for ${job_name}." >&2; exit 1; }
  echo "Submitted ${tier} job ID: ${job_id}"
  JOB_IDS+=("${job_id}")
}

PICK_CMD=(java -cp "${JAR_PATH}" org.datacommons.export.SnapshotHelperMain pick-time
  "--spannerProjectId=${SPANNER_PROJECT}" "--instanceId=${INSTANCE_ID}" "--databaseId=${DATABASE_ID}")
[ -n "${TABLES}" ] && PICK_CMD+=("--tables=${TABLES}")
[ -n "${EXCLUDE_TABLES}" ] && PICK_CMD+=("--excludeTables=${EXCLUDE_TABLES}")
[ -n "${SNAPSHOT_TIME}" ] && PICK_CMD+=("--snapshotTime=${SNAPSHOT_TIME}")
[ -n "${LAST_SNAPSHOT_TIME}" ] && PICK_CMD+=("--lastSnapshotTime=${LAST_SNAPSHOT_TIME}")
[ "${FORCE}" = "true" ] && PICK_CMD+=("--force")

RESOLVED_TABLES=""
if [ "${EXECUTE}" != "true" ]; then
  echo "=== DRY-RUN (env=${ENV_LC}; pass --execute to run) ==="
  echo "[DRY-RUN] ${PICK_CMD[*]}"
  SNAPSHOT_ID="<SNAPSHOT_ID>" SNAPSHOT_TIME_UTC="<SNAPSHOT_TIME_UTC>"
  if [ -n "${TABLES}" ]; then
    RESOLVED_TABLES="$(filter_csv_tables "${TABLES}" "${EXCLUDE_TABLES}")"
    [ -n "${RESOLVED_TABLES}" ] || { echo "Error: no tables remaining after exclusions." >&2; exit 2; }
  else
    OBS_TABLES="Observation" TS_TABLES="TimeSeries" OTHER_TABLES="other"
    [ -n "${EXCLUDE_TABLES}" ] && csv_contains_ci "Observation" "${EXCLUDE_TABLES}" && OBS_TABLES=""
    [ -n "${EXCLUDE_TABLES}" ] && csv_contains_ci "TimeSeries" "${EXCLUDE_TABLES}" && TS_TABLES=""
  fi
else
  [ -f "${JAR_PATH}" ] || { echo "Error: JAR not found at ${JAR_PATH}." >&2; exit 1; }
  PICK_JSON="${TMP_DIR}/pick.json"
  echo "Step 1/3: Resolving snapshot timestamp (env=${ENV_LC})..."
  "${PICK_CMD[@]}" "--outputFile=${PICK_JSON}" >/dev/null
  if [ "$(json_field "${PICK_JSON}" "status")" = "NO_NEW_DATA" ]; then
    echo "No new data to snapshot: $(json_field "${PICK_JSON}" "reason")"; exit 0
  fi
  SNAPSHOT_ID="$(json_field "${PICK_JSON}" "snapshot_id")"
  SNAPSHOT_TIME_UTC="$(json_field "${PICK_JSON}" "snapshot_time_utc")"
  RESOLVED_TABLES="$(json_field "${PICK_JSON}" "tables")"
  OBS_TABLES="$(json_field "${PICK_JSON}" "tiers.observation")"
  TS_TABLES="$(json_field "${PICK_JSON}" "tiers.time_series")"
  OTHER_TABLES="$(json_field "${PICK_JSON}" "tiers.other_tables")"
  echo "Resolved snapshot_id=${SNAPSHOT_ID} snapshot_time_utc=${SNAPSHOT_TIME_UTC}"
fi

OUTPUT_PREFIX="${OUTPUT_BASE}/${SNAPSHOT_ID}"
if [ -n "${TABLES}" ]; then
  launch_export_job "custom" "n2-standard-8" "64" "${RESOLVED_TABLES}" ""
else
  [ -n "${OBS_TABLES}" ] && launch_export_job "observation" "n2-standard-16" "128" "${OBS_TABLES}" ""
  [ -n "${TS_TABLES}" ] && launch_export_job "timeseries" "n2-standard-8" "64" "${TS_TABLES}" ""
  if [ -n "${OTHER_TABLES}" ]; then
    EXTRA_EXCL="$(filter_csv_tables "${EXCLUDE_TABLES}" "Observation,TimeSeries")"
    TIER3_EXCL="Observation,TimeSeries${EXTRA_EXCL:+,${EXTRA_EXCL}}"
    launch_export_job "other" "n2-standard-8" "32" "" "${TIER3_EXCL}"
  fi
fi

DESCRIBE_FAILURES=0
MAX_DESCRIBE_FAILURES=5
while [ "${EXECUTE}" = "true" ] && [ "${#JOB_IDS[@]}" -gt 0 ]; do
  PENDING=()
  for jid in "${JOB_IDS[@]}"; do
    if state="$(gcloud dataflow jobs describe "${jid}" "--project=${DATAFLOW_PROJECT}" \
      "--region=${REGION}" "--format=value(currentState)")"; then
      DESCRIBE_FAILURES=0
    else
      DESCRIBE_FAILURES=$((DESCRIBE_FAILURES + 1))
      echo "Warning: gcloud describe failed for ${jid} (${DESCRIBE_FAILURES}/${MAX_DESCRIBE_FAILURES}); retrying." >&2
      if [ "${DESCRIBE_FAILURES}" -ge "${MAX_DESCRIBE_FAILURES}" ]; then
        echo "Error: exceeded ${MAX_DESCRIBE_FAILURES} consecutive describe failures." >&2; exit 1
      fi
      PENDING+=("${jid}")
      continue
    fi
    echo "Job ${jid}: ${state}"
    case "${state}" in
      JOB_STATE_DONE) ;;
      JOB_STATE_FAILED|JOB_STATE_CANCELLED|JOB_STATE_UPDATED|JOB_STATE_DRAINED|JOB_STATE_STOPPED)
        echo "Error: Dataflow job ${jid} ended in ${state}." >&2; exit 1 ;;
      *) PENDING+=("${jid}") ;;
    esac
  done
  JOB_IDS=(${PENDING[@]+"${PENDING[@]}"})
  [ "${#JOB_IDS[@]}" -gt 0 ] && sleep "${POLL_INTERVAL}"
done

LOAD_CMD=(java -cp "${JAR_PATH}" org.datacommons.export.SnapshotHelperMain load-and-publish
  "--outputPrefix=${OUTPUT_PREFIX}" "--snapshotId=${SNAPSHOT_ID}" "--bqLocation=${BQ_LOCATION}")
if [ "${SKIP_BQ_LOAD}" != "true" ]; then
  LOAD_CMD+=("--bqProjectId=${BQ_PROJECT}" "--bqDatasetPrefix=${BQ_DATASET_PREFIX}")
fi
[ -n "${RESOLVED_TABLES}" ] && LOAD_CMD+=("--tables=${RESOLVED_TABLES}")
[ "${SKIP_BQ_LOAD}" = "true" ] && LOAD_CMD+=("--skipBqLoad")
[ "${SKIP_PUBLISH}" = "true" ] && LOAD_CMD+=("--skipPublish")

if [ "${EXECUTE}" != "true" ]; then
  echo "[DRY-RUN] ${LOAD_CMD[*]}"
else
  echo "Step 3/3: Loading into BigQuery and publishing snapshot..."
  "${LOAD_CMD[@]}"
fi
