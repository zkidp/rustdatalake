#!/usr/bin/env bash
# Launch an isolated, on-demand Google Cloud c3-standard-8 VM to run one full
# rustdatalake cloud benchmark (`rdl bench all --profile cloud`), download the
# results into results/cloud/<run-id>/, write run-info.json, and delete every
# cloud resource created for the run (including on error or Ctrl-C).
#
# Never creates or modifies cloud resources when invoked with --dry-run.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
STARTUP_SCRIPT="${SCRIPT_DIR}/startup.sh"

# Fixed benchmark specifications (docs/tasks/T16-gcp-run-scripts.md)
MACHINE_TYPE="c3-standard-8"
PROVISIONING_MODEL="STANDARD"
BOOT_DISK_SIZE="100GB"
BOOT_DISK_TYPE="pd-balanced"
IMAGE_PROJECT="ubuntu-os-cloud"
IMAGE_FAMILY="ubuntu-2404-lts-amd64"
IAP_SOURCE_RANGE="35.235.240.0/20"
SUBNET_RANGE="10.240.0.0/24"
LABEL_PROJECT="rustdatalake"

# Configurable parameters
REGION="${RDL_GCP_REGION:-us-central1}"
ZONE="${RDL_GCP_ZONE:-us-central1-a}"
PROJECT_ID="${GCP_PROJECT_ID:-}"
BENCH_STACK="all"
BENCH_SEED=""
MAX_RUN_DURATION="8h"
POLL_INTERVAL="30"
DRY_RUN=0
REPEAT=0

usage() {
  cat <<'EOF'
Usage: deploy/gcp/run.sh [OPTIONS]

Provision a fresh, isolated Google Cloud c3-standard-8 on-demand VM, run
`rdl bench all --profile cloud` at the current pushed git commit, retrieve the
results to results/cloud/<run-id>/, and tear down all created resources.

Options:
  --dry-run                  Print gcloud commands without modifying cloud resources
  --repeat                   Launch a reproducibility repeat run on a new VM
                             (stored alongside prior runs under results/cloud/)
  --project <id>             GCP project ID (default: $GCP_PROJECT_ID or gcloud config)
  --region <region>          GCP region (default: us-central1)
  --zone <zone>              GCP zone (default: us-central1-a)
  --stack <all|r|j|m>        Stack selection for `rdl bench` (default: all)
  --seed <uint64>            Optional seed override for `rdl bench`
  --max-run-duration <dur>   Hard VM lifetime limit (default: 8h)
  --poll-interval <secs>     Guest-attribute polling interval in seconds (default: 30)
  -h, --help                 Show this help message

Environment variables:
  GCP_PROJECT_ID             Default GCP project ID
  GCP_BILLING_ACCOUNT_ID     Optional billing account ID (for console report link)
  RDL_GCP_REGION             Default region (us-central1)
  RDL_GCP_ZONE               Default zone (us-central1-a)
  RDL_GCP_SPEND_CONFIRMED=1  Skip interactive <$15 monthly spend confirmation
  RDL_GCP_BILLING_BQ_TABLE   Optional BigQuery billing export table for read-only
                             gross spend check (e.g. proj.dataset.gcp_billing_export_v1_...)
  RDL_REPO_URL               Override HTTPS git clone URL used by the VM
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --repeat)
      REPEAT=1
      shift
      ;;
    --project)
      [[ $# -ge 2 ]] || { echo "error: --project requires a value" >&2; exit 2; }
      PROJECT_ID="$2"
      shift 2
      ;;
    --region)
      [[ $# -ge 2 ]] || { echo "error: --region requires a value" >&2; exit 2; }
      REGION="$2"
      shift 2
      ;;
    --zone)
      [[ $# -ge 2 ]] || { echo "error: --zone requires a value" >&2; exit 2; }
      ZONE="$2"
      shift 2
      ;;
    --stack)
      [[ $# -ge 2 ]] || { echo "error: --stack requires a value" >&2; exit 2; }
      BENCH_STACK="$2"
      shift 2
      ;;
    --seed)
      [[ $# -ge 2 ]] || { echo "error: --seed requires a value" >&2; exit 2; }
      BENCH_SEED="$2"
      shift 2
      ;;
    --max-run-duration)
      [[ $# -ge 2 ]] || { echo "error: --max-run-duration requires a value" >&2; exit 2; }
      MAX_RUN_DURATION="$2"
      shift 2
      ;;
    --poll-interval)
      [[ $# -ge 2 ]] || { echo "error: --poll-interval requires a value" >&2; exit 2; }
      POLL_INTERVAL="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "$BENCH_STACK" in
  all|r|j|m) ;;
  *)
    echo "error: invalid --stack '${BENCH_STACK}' (expected: all, r, j, or m)" >&2
    exit 2
    ;;
esac

if [[ -n "$BENCH_SEED" && ! "$BENCH_SEED" =~ ^[0-9]+$ ]]; then
  echo "error: --seed must be an unsigned integer" >&2
  exit 2
fi

if [[ ! "$POLL_INTERVAL" =~ ^[0-9]+$ || "$POLL_INTERVAL" -lt 5 ]]; then
  echo "error: --poll-interval must be an integer >= 5" >&2
  exit 2
fi

if [[ "$ZONE" != "${REGION}-"* ]]; then
  echo "error: zone '${ZONE}' does not belong to region '${REGION}'" >&2
  exit 2
fi

if [[ ! -f "$STARTUP_SCRIPT" ]]; then
  echo "error: startup script not found at ${STARTUP_SCRIPT}" >&2
  exit 1
fi

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

print_cmd() {
  printf '+ '
  printf '%q ' "$@"
  printf '\n'
}

run_or_print() {
  print_cmd "$@"
  if [[ "$DRY_RUN" -eq 0 ]]; then
    "$@"
  fi
}

json_escape() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  s="${s//$'\n'/\\n}"
  s="${s//$'\r'/\\r}"
  s="${s//$'\t'/\\t}"
  printf '%s' "$s"
}

normalize_clone_url() {
  local raw="$1"
  if [[ "$raw" =~ ^git@github\.com:(.+)$ ]]; then
    printf 'https://github.com/%s\n' "${BASH_REMATCH[1]}"
  elif [[ "$raw" =~ ^ssh://git@github\.com/(.+)$ ]]; then
    printf 'https://github.com/%s\n' "${BASH_REMATCH[1]}"
  else
    printf '%s\n' "$raw"
  fi
}

to_host_path() {
  local p="$1"
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -m "$p"
  else
    printf '%s\n' "$p"
  fi
}

# Build lowercase GCP-label-safe run ID (only [a-z0-9_-]).
RUN_TS="$(date -u +%Y%m%dt%H%M%Sz)"
if [[ "$REPEAT" -eq 1 ]]; then
  RUN_ID="${RUN_TS}-repeat"
else
  RUN_ID="${RUN_TS}"
fi

RES_PREFIX="rdl-${RUN_ID}"
NET_NAME="${RES_PREFIX}-net"
SUBNET_NAME="${RES_PREFIX}-subnet"
FW_NAME="${RES_PREFIX}-allow-iap-ssh"
VM_NAME="${RES_PREFIX}-vm"
VM_TAG="${RES_PREFIX}"
LABELS="project=${LABEL_PROJECT},run-id=${RUN_ID}"
LOCAL_RUN_DIR="${REPO_ROOT}/results/cloud/${RUN_ID}"

# Track whether cloud resources may have been created so trap cleans them up.
RESOURCES_TOUCHED=0
CLEANUP_DONE=0
GCLOUD_AUTHENTICATED=0

has_gcloud_auth() {
  if ! command -v gcloud >/dev/null 2>&1; then
    return 1
  fi
  local acct
  acct="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' 2>/dev/null | tr -d '\r' || true)"
  [[ -n "$acct" ]]
}

if has_gcloud_auth; then
  GCLOUD_AUTHENTICATED=1
fi

# --- Resolve git repository metadata ---
if ! command -v git >/dev/null 2>&1; then
  echo "error: git not found in PATH" >&2
  exit 1
fi

COMMIT_SHA="$(git -C "$REPO_ROOT" rev-parse HEAD)"
ORIGIN_URL="${RDL_REPO_URL:-$(git -C "$REPO_ROOT" remote get-url origin 2>/dev/null || true)}"
if [[ -z "$ORIGIN_URL" ]]; then
  if [[ "$DRY_RUN" -eq 1 ]]; then
    ORIGIN_URL="<RDL_REPO_URL>"
  else
    echo "error: could not determine 'origin' remote URL (set RDL_REPO_URL to override)" >&2
    exit 1
  fi
fi
REPO_URL="$(normalize_clone_url "$ORIGIN_URL")"

# --- Pre-flight checks ---
log "=== Pre-flight checks (run-id=${RUN_ID}, repeat=${REPEAT}, dry-run=${DRY_RUN}) ==="

# 1. gcloud authentication and project resolution
if [[ "$GCLOUD_AUTHENTICATED" -eq 1 ]]; then
  if [[ -z "$PROJECT_ID" ]]; then
    PROJECT_ID="$(gcloud config get-value project 2>/dev/null | tr -d '\r' || true)"
    if [[ "$PROJECT_ID" == "(unset)" ]]; then
      PROJECT_ID=""
    fi
  fi
fi

if [[ -z "$PROJECT_ID" ]]; then
  if [[ "$DRY_RUN" -eq 1 ]]; then
    PROJECT_ID="<GCP_PROJECT_ID>"
    log "[dry-run] gcloud not logged in or project unset; using placeholder project=${PROJECT_ID}"
  else
    echo "error: GCP project is not set (pass --project, set GCP_PROJECT_ID, or run 'gcloud config set project <id>')" >&2
    exit 1
  fi
fi

if [[ "$DRY_RUN" -eq 0 && "$GCLOUD_AUTHENTICATED" -eq 0 ]]; then
  echo "error: gcloud is missing or not authenticated; run 'gcloud auth login' first" >&2
  exit 1
fi

# 2. Local git cleanliness and pushed commit check
git_dirty="$(git -C "$REPO_ROOT" status --porcelain)"
commit_on_origin="$(git -C "$REPO_ROOT" branch -r --contains "$COMMIT_SHA" 2>/dev/null | grep -E '^[[:space:]]*origin/' || true)"
if [[ "$DRY_RUN" -eq 1 ]]; then
  if [[ -n "$git_dirty" ]]; then
    log "[dry-run] note: local working tree has uncommitted changes (live run would reject this)"
  fi
  if [[ -z "$commit_on_origin" ]]; then
    log "[dry-run] note: commit ${COMMIT_SHA} is not yet on origin (live run would reject this)"
  fi
else
  if [[ -n "$git_dirty" ]]; then
    echo "error: local git working tree is dirty; commit or stash changes before running cloud benchmark" >&2
    git -C "$REPO_ROOT" status --short >&2
    exit 1
  fi
  if [[ -z "$commit_on_origin" ]]; then
    echo "error: current commit ${COMMIT_SHA} is not pushed to 'origin'" >&2
    echo "hint: push this commit to origin first so the GCP VM can clone it" >&2
    exit 1
  fi
fi

if [[ "$REPEAT" -eq 1 ]]; then
  prior_runs="$(find "${REPO_ROOT}/results/cloud" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | sort || true)"
  if [[ -z "$prior_runs" ]]; then
    log "note: --repeat specified, but no previous runs found in results/cloud/ yet; proceeding with a fresh VM run."
  else
    log "Existing runs under results/cloud/:"
    printf '%s\n' "$prior_runs"
  fi
fi

# 3. Read-only gcloud checks (APIs, C3 quota, residual resources, latest Ubuntu 24.04 image)
RESOLVED_IMAGE="<${IMAGE_PROJECT}/${IMAGE_FAMILY}-latest>"

if [[ "$GCLOUD_AUTHENTICATED" -eq 1 ]]; then
  print_cmd gcloud services list --enabled "--project=${PROJECT_ID}" "--format=value(config.name)"
  enabled_services="$(gcloud services list --enabled "--project=${PROJECT_ID}" "--format=value(config.name)" 2>/dev/null | tr -d '\r' || true)"
  for required_api in compute.googleapis.com iap.googleapis.com; do
    if ! printf '%s\n' "$enabled_services" | grep -qx "$required_api"; then
      if [[ "$DRY_RUN" -eq 1 ]]; then
        log "[dry-run] note: API ${required_api} is not enabled on ${PROJECT_ID}"
      else
        echo "error: required API '${required_api}' is not enabled on project '${PROJECT_ID}'" >&2
        echo "hint: gcloud services enable compute.googleapis.com iap.googleapis.com --project=${PROJECT_ID}" >&2
        exit 1
      fi
    fi
  done

  # C3_CPUS quota check (need >= 8 available)
  print_cmd gcloud compute regions describe "${REGION}" "--project=${PROJECT_ID}" \
    "--flatten=quotas[]" "--filter=quotas.metric=C3_CPUS" "--format=csv[no-heading](quotas.limit,quotas.usage)"
  quota_line="$(gcloud compute regions describe "${REGION}" "--project=${PROJECT_ID}" \
    "--flatten=quotas[]" "--filter=quotas.metric=C3_CPUS" "--format=csv[no-heading](quotas.limit,quotas.usage)" 2>/dev/null | tr -d '\r' || true)"
  if [[ -z "$quota_line" ]]; then
    if [[ "$DRY_RUN" -eq 1 ]]; then
      log "[dry-run] note: could not read C3_CPUS quota for ${REGION}"
    else
      echo "error: C3_CPUS quota not found in region ${REGION}; c3-standard-8 may be unavailable or quota is 0" >&2
      exit 1
    fi
  else
    quota_limit="${quota_line%%,*}"
    quota_usage="${quota_line##*,}"
    quota_avail="$(awk -v l="$quota_limit" -v u="$quota_usage" 'BEGIN { printf "%.0f", (l - u) }')"
    log "Region ${REGION} C3_CPUS quota: limit=${quota_limit}, usage=${quota_usage}, available=${quota_avail}"
    if [[ "$quota_avail" -lt 8 ]]; then
      if [[ "$DRY_RUN" -eq 1 ]]; then
        log "[dry-run] note: available C3_CPUS (${quota_avail}) < 8 required for ${MACHINE_TYPE}"
      else
        echo "error: insufficient C3_CPUS quota in ${REGION} (available=${quota_avail}, need >= 8)" >&2
        exit 1
      fi
    fi
  fi

  # Residual resource check (by label project=rustdatalake or name prefix rdl-)
  print_cmd gcloud compute instances list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^rdl-" "--format=value(name,zone)"
  leftover_vms="$(gcloud compute instances list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^rdl-" "--format=value(name,zone)" 2>/dev/null | tr -d '\r' || true)"
  print_cmd gcloud compute disks list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^rdl-" "--format=value(name,zone)"
  leftover_disks="$(gcloud compute disks list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^rdl-" "--format=value(name,zone)" 2>/dev/null | tr -d '\r' || true)"
  print_cmd gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name)"
  leftover_fws="$(gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
  print_cmd gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name,region)"
  leftover_subnets="$(gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name,region)" 2>/dev/null | tr -d '\r' || true)"
  print_cmd gcloud compute networks list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name)"
  leftover_nets="$(gcloud compute networks list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"

  if [[ -n "$leftover_vms" || -n "$leftover_disks" || -n "$leftover_fws" || -n "$leftover_subnets" || -n "$leftover_nets" ]]; then
    echo "Residual rustdatalake GCP resources detected:" >&2
    [[ -n "$leftover_vms" ]] && printf '  VMs:\n%s\n' "$leftover_vms" >&2
    [[ -n "$leftover_disks" ]] && printf '  Disks:\n%s\n' "$leftover_disks" >&2
    [[ -n "$leftover_fws" ]] && printf '  Firewall rules:\n%s\n' "$leftover_fws" >&2
    [[ -n "$leftover_subnets" ]] && printf '  Subnets:\n%s\n' "$leftover_subnets" >&2
    [[ -n "$leftover_nets" ]] && printf '  Networks:\n%s\n' "$leftover_nets" >&2
    if [[ "$DRY_RUN" -eq 0 ]]; then
      echo "error: clean up existing resources first with: deploy/gcp/cleanup.sh" >&2
      exit 1
    fi
  fi

  # Read-only lookup of the current latest image in the Ubuntu 24.04 LTS family
  print_cmd gcloud compute images describe-from-family "${IMAGE_FAMILY}" \
    "--project=${IMAGE_PROJECT}" "--format=value(name)"
  queried_image="$(gcloud compute images describe-from-family "${IMAGE_FAMILY}" \
    "--project=${IMAGE_PROJECT}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
  if [[ -n "$queried_image" ]]; then
    RESOLVED_IMAGE="projects/${IMAGE_PROJECT}/global/images/${queried_image}"
  fi
else
  # Dry-run fallback when gcloud is not installed or not authenticated
  log "[dry-run] gcloud is not logged in; printing read-only pre-flight commands with placeholders:"
  print_cmd gcloud services list --enabled "--project=${PROJECT_ID}" "--format=value(config.name)"
  print_cmd gcloud compute regions describe "${REGION}" "--project=${PROJECT_ID}" \
    "--flatten=quotas[]" "--filter=quotas.metric=C3_CPUS" "--format=csv[no-heading](quotas.limit,quotas.usage)"
  print_cmd gcloud compute instances list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^rdl-" "--format=value(name,zone)"
  print_cmd gcloud compute disks list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^rdl-" "--format=value(name,zone)"
  print_cmd gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name)"
  print_cmd gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name,region)"
  print_cmd gcloud compute networks list "--project=${PROJECT_ID}" "--filter=name~^rdl-" "--format=value(name)"
  print_cmd gcloud compute images describe-from-family "${IMAGE_FAMILY}" \
    "--project=${IMAGE_PROJECT}" "--format=value(name)"
fi

log "Resolved image family (${IMAGE_PROJECT}/${IMAGE_FAMILY}): ${RESOLVED_IMAGE}"

# 4. Monthly spend confirmation (< $15 gross spend before credits)
BILLING_URL="https://console.cloud.google.com/billing?project=${PROJECT_ID}"
echo ""
echo "=== Monthly Spend Check (G4 budget cap: \$20 USD gross, before credits) ==="
echo "Google Cloud Billing console: ${BILLING_URL}"
if [[ -n "${GCP_BILLING_ACCOUNT_ID:-}" ]]; then
  echo "Billing reports direct link:  https://console.cloud.google.com/billing/${GCP_BILLING_ACCOUNT_ID}/reports"
fi

if [[ -n "${RDL_GCP_BILLING_BQ_TABLE:-}" ]]; then
  bq_sql="SELECT ROUND(IFNULL(SUM(cost), 0), 2) AS gross_usd FROM \`${RDL_GCP_BILLING_BQ_TABLE}\` WHERE project.id = '${PROJECT_ID}' AND invoice.month = FORMAT_DATE('%Y%m', CURRENT_DATE())"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    print_cmd bq query --use_legacy_sql=false --format=csv "$bq_sql"
  elif command -v bq >/dev/null 2>&1; then
    print_cmd bq query --use_legacy_sql=false --format=csv "$bq_sql"
    bq_usd="$(bq query --quiet --use_legacy_sql=false --format=csv "$bq_sql" 2>/dev/null | tr -d '\r' | tail -n 1 || true)"
    if [[ -n "$bq_usd" && "$bq_usd" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      log "BigQuery billing export gross month-to-date spend for ${PROJECT_ID}: \$${bq_usd} USD"
      if awk -v s="$bq_usd" 'BEGIN { exit !(s >= 15.0) }'; then
        echo "error: month-to-date gross spend (\$${bq_usd}) is already >= \$15 USD; aborting to stay under G4 \$20 cap" >&2
        exit 1
      fi
    else
      log "note: BigQuery billing export query returned no numeric value; relying on manual confirmation."
    fi
  else
    log "note: RDL_GCP_BILLING_BQ_TABLE is set but 'bq' CLI was not found; relying on manual confirmation."
  fi
fi

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Would require RDL_GCP_SPEND_CONFIRMED=1 or interactive 'yes' confirming gross monthly spend < \$15 USD."
elif [[ "${RDL_GCP_SPEND_CONFIRMED:-0}" == "1" ]]; then
  log "Monthly spend < \$15 USD confirmed via RDL_GCP_SPEND_CONFIRMED=1."
else
  printf "Confirm this project gross spend (before credits) this month is below \$15 USD? Type yes to continue: "
  read -r spend_ack
  if [[ "$spend_ack" != "yes" ]]; then
    echo "Aborted: monthly spend confirmation not granted." >&2
    exit 1
  fi
fi

# --- Cleanup helper (guaranteed on EXIT / INT / TERM in live mode) ---
cleanup_resources() {
  if [[ "$CLEANUP_DONE" -eq 1 ]]; then
    return 0
  fi
  CLEANUP_DONE=1

  log "=== Cleaning up resources for run ${RUN_ID} ==="
  # 1. Delete VM (auto-deletes boot disk)
  run_or_print gcloud compute instances delete "${VM_NAME}" \
    "--project=${PROJECT_ID}" \
    "--zone=${ZONE}" \
    --quiet || true

  # 2. Defensive check: delete boot disk if still present
  if [[ "$DRY_RUN" -eq 1 ]]; then
    print_cmd gcloud compute disks delete "${VM_NAME}" \
      "--project=${PROJECT_ID}" \
      "--zone=${ZONE}" \
      --quiet
  else
    if gcloud compute disks describe "${VM_NAME}" "--project=${PROJECT_ID}" "--zone=${ZONE}" >/dev/null 2>&1; then
      run_or_print gcloud compute disks delete "${VM_NAME}" \
        "--project=${PROJECT_ID}" \
        "--zone=${ZONE}" \
        --quiet || true
    fi
  fi

  # 3. Delete IAP-only firewall rule
  run_or_print gcloud compute firewall-rules delete "${FW_NAME}" \
    "--project=${PROJECT_ID}" \
    --quiet || true

  # 4. Delete isolated subnet
  run_or_print gcloud compute networks subnets delete "${SUBNET_NAME}" \
    "--project=${PROJECT_ID}" \
    "--region=${REGION}" \
    --quiet || true

  # 5. Delete isolated VPC network
  run_or_print gcloud compute networks delete "${NET_NAME}" \
    "--project=${PROJECT_ID}" \
    --quiet || true

  # 6. Post-cleanup verification
  log "=== Post-cleanup residual resource verification ==="
  local rem_vms="" rem_disks="" rem_fws="" rem_subnets="" rem_nets=""
  if [[ "$DRY_RUN" -eq 1 ]]; then
    print_cmd gcloud compute instances list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^${RES_PREFIX}" "--format=value(name,zone)"
    print_cmd gcloud compute disks list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^${RES_PREFIX}" "--format=value(name,zone)"
    print_cmd gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=name~^${RES_PREFIX}" "--format=value(name)"
    print_cmd gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=name~^${RES_PREFIX}" "--format=value(name,region)"
    print_cmd gcloud compute networks list "--project=${PROJECT_ID}" "--filter=name~^${RES_PREFIX}" "--format=value(name)"
    return 0
  fi

  rem_vms="$(gcloud compute instances list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^${RES_PREFIX}" "--format=value(name,zone)" 2>/dev/null | tr -d '\r' || true)"
  rem_disks="$(gcloud compute disks list "--project=${PROJECT_ID}" "--filter=labels.project=${LABEL_PROJECT} OR name~^${RES_PREFIX}" "--format=value(name,zone)" 2>/dev/null | tr -d '\r' || true)"
  rem_fws="$(gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=name~^${RES_PREFIX}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
  rem_subnets="$(gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=name~^${RES_PREFIX}" "--format=value(name,region)" 2>/dev/null | tr -d '\r' || true)"
  rem_nets="$(gcloud compute networks list "--project=${PROJECT_ID}" "--filter=name~^${RES_PREFIX}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"

  if [[ -z "$rem_vms" && -z "$rem_disks" && -z "$rem_fws" && -z "$rem_subnets" && -z "$rem_nets" ]]; then
    log "Verification passed: 0 residual VMs, disks, firewall rules, subnets, or VPC networks."
  else
    echo "WARNING: residual resources remain after cleanup; run 'deploy/gcp/cleanup.sh' manually:" >&2
    [[ -n "$rem_vms" ]] && printf '  VMs:\n%s\n' "$rem_vms" >&2
    [[ -n "$rem_disks" ]] && printf '  Disks:\n%s\n' "$rem_disks" >&2
    [[ -n "$rem_fws" ]] && printf '  Firewall rules:\n%s\n' "$rem_fws" >&2
    [[ -n "$rem_subnets" ]] && printf '  Subnets:\n%s\n' "$rem_subnets" >&2
    [[ -n "$rem_nets" ]] && printf '  Networks:\n%s\n' "$rem_nets" >&2
  fi
}

on_exit() {
  local rc="$?"
  if [[ "$DRY_RUN" -eq 0 && "$RESOURCES_TOUCHED" -eq 1 ]]; then
    cleanup_resources
  fi
  exit "$rc"
}

on_signal() {
  log "Interrupted by signal; initiating resource cleanup..."
  exit 130
}

if [[ "$DRY_RUN" -eq 0 ]]; then
  trap on_exit EXIT
  trap on_signal INT TERM
fi

# --- Provision isolated network + IAP-only firewall + VM ---
STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
RESOURCES_TOUCHED=1

log "=== Provisioning isolated VPC, subnet, IAP firewall rule, and VM ==="
run_or_print gcloud compute networks create "${NET_NAME}" \
  "--project=${PROJECT_ID}" \
  "--subnet-mode=custom" \
  "--bgp-routing-mode=regional"

run_or_print gcloud compute networks subnets create "${SUBNET_NAME}" \
  "--project=${PROJECT_ID}" \
  "--region=${REGION}" \
  "--network=${NET_NAME}" \
  "--range=${SUBNET_RANGE}"

run_or_print gcloud compute firewall-rules create "${FW_NAME}" \
  "--project=${PROJECT_ID}" \
  "--network=${NET_NAME}" \
  "--direction=INGRESS" \
  "--priority=1000" \
  "--action=ALLOW" \
  "--rules=tcp:22" \
  "--source-ranges=${IAP_SOURCE_RANGE}" \
  "--target-tags=${VM_TAG}"

VM_METADATA="enable-guest-attributes=TRUE,rdl-repo-url=${REPO_URL},rdl-commit=${COMMIT_SHA},rdl-run-id=${RUN_ID},rdl-bench-stack=${BENCH_STACK}"
if [[ -n "$BENCH_SEED" ]]; then
  VM_METADATA="${VM_METADATA},rdl-bench-seed=${BENCH_SEED}"
fi
STARTUP_SCRIPT_HOST="$(to_host_path "$STARTUP_SCRIPT")"

run_or_print gcloud compute instances create "${VM_NAME}" \
  "--project=${PROJECT_ID}" \
  "--zone=${ZONE}" \
  "--machine-type=${MACHINE_TYPE}" \
  "--provisioning-model=${PROVISIONING_MODEL}" \
  "--subnet=${SUBNET_NAME}" \
  "--tags=${VM_TAG}" \
  "--no-service-account" \
  "--no-scopes" \
  "--image-project=${IMAGE_PROJECT}" \
  "--image-family=${IMAGE_FAMILY}" \
  "--boot-disk-size=${BOOT_DISK_SIZE}" \
  "--boot-disk-type=${BOOT_DISK_TYPE}" \
  "--boot-disk-auto-delete" \
  "--max-run-duration=${MAX_RUN_DURATION}" \
  "--instance-termination-action=DELETE" \
  "--labels=${LABELS}" \
  "--metadata=${VM_METADATA}" \
  "--metadata-from-file=startup-script=${STARTUP_SCRIPT_HOST}"

# --- Polling & Download ---
read_guest_attr() {
  local key="$1"
  local raw
  raw="$(gcloud compute instances get-guest-attributes "${VM_NAME}" \
    "--project=${PROJECT_ID}" \
    "--zone=${ZONE}" \
    "--query-path=rdl/${key}" \
    "--format=value(value,queryValue.items[0].value,variableValue)" 2>/dev/null || true)"
  # Strip tabs/CR/LF and take first non-empty line.
  printf '%s\n' "$raw" | tr '\t' '\n' | tr -d '\r' | awk 'NF { print; exit }'
}

if [[ "$DRY_RUN" -eq 1 ]]; then
  log "=== Polling progress (dry-run) ==="
  print_cmd gcloud compute instances get-guest-attributes "${VM_NAME}" \
    "--project=${PROJECT_ID}" \
    "--zone=${ZONE}" \
    "--query-path=rdl/state" \
    "--format=value(value,queryValue.items[0].value,variableValue)"
  print_cmd gcloud compute instances get-guest-attributes "${VM_NAME}" \
    "--project=${PROJECT_ID}" \
    "--zone=${ZONE}" \
    "--query-path=rdl/phase" \
    "--format=value(value,queryValue.items[0].value,variableValue)"

  log "=== Retrieving results via IAP SCP (dry-run) ==="
  dry_local_archive="$(to_host_path "${LOCAL_RUN_DIR}/results-${RUN_ID}.tar.gz")"
  print_cmd gcloud compute scp --tunnel-through-iap \
    "--project=${PROJECT_ID}" \
    "--zone=${ZONE}" \
    "${VM_NAME}:/var/lib/rdl-bench/results-${RUN_ID}.tar.gz" \
    "${dry_local_archive}"
  log "[dry-run] Would extract results to ${LOCAL_RUN_DIR}/ and write ${LOCAL_RUN_DIR}/run-info.json"

  cleanup_resources
  log "[dry-run] Complete. No Google Cloud resources were created or modified."
  exit 0
fi

log "=== Polling VM progress via guest attributes (interval=${POLL_INTERVAL}s, hard timeout=${MAX_RUN_DURATION}) ==="
LAST_REPORT=""
STATE=""
PHASE=""
DETAIL=""

while true; do
  vm_status="$(gcloud compute instances describe "${VM_NAME}" \
    "--project=${PROJECT_ID}" \
    "--zone=${ZONE}" \
    "--format=value(status)" 2>/dev/null | tr -d '\r' || true)"

  if [[ -z "$vm_status" ]]; then
    echo "error: VM ${VM_NAME} no longer exists (likely deleted after reaching --max-run-duration=${MAX_RUN_DURATION})" >&2
    exit 1
  fi

  STATE="$(read_guest_attr "state")"
  PHASE="$(read_guest_attr "phase")"
  DETAIL="$(read_guest_attr "detail")"
  report="vm=${vm_status} state=${STATE:-booting} phase=${PHASE:-booting} detail=${DETAIL:-waiting}"

  if [[ "$report" != "$LAST_REPORT" ]]; then
    log "Progress: ${report}"
    LAST_REPORT="$report"
  fi

  if [[ "$STATE" == "succeeded" ]]; then
    log "Benchmark succeeded on VM ${VM_NAME}."
    break
  fi

  if [[ "$STATE" == "failed" ]]; then
    echo "error: benchmark failed on VM ${VM_NAME} (phase=${PHASE}, detail=${DETAIL})" >&2
    mkdir -p "${LOCAL_RUN_DIR}/failed-logs"
    log "Attempting best-effort log download via IAP..."
    gcloud compute scp --tunnel-through-iap \
      "--project=${PROJECT_ID}" \
      "--zone=${ZONE}" \
      "${VM_NAME}:/var/log/rdl-bench-startup.log" \
      "$(to_host_path "${LOCAL_RUN_DIR}/failed-logs/startup.log")" || true
    gcloud compute scp --tunnel-through-iap \
      "--project=${PROJECT_ID}" \
      "--zone=${ZONE}" \
      "${VM_NAME}:/var/lib/rdl-bench/bench.log" \
      "$(to_host_path "${LOCAL_RUN_DIR}/failed-logs/bench.log")" || true
    exit 1
  fi

  if [[ "$vm_status" == "TERMINATED" || "$vm_status" == "STOPPING" || "$vm_status" == "STOPPED" ]]; then
    echo "error: VM ${VM_NAME} entered status '${vm_status}' before completing benchmark" >&2
    exit 1
  fi

  sleep "$POLL_INTERVAL"
done

# Collect metadata from guest attributes before downloading/deleting VM
VM_CPU_MODEL="$(read_guest_attr "cpu_model")"
VM_IMAGE_NAME="$(read_guest_attr "image_name")"
VM_STARTED_AT="$(read_guest_attr "started_at")"
VM_FINISHED_AT="$(read_guest_attr "finished_at")"
ARCHIVE_PATH="$(read_guest_attr "archive_path")"
if [[ -z "$ARCHIVE_PATH" ]]; then
  ARCHIVE_PATH="/var/lib/rdl-bench/results-${RUN_ID}.tar.gz"
fi

# Download results tarball via IAP (no public SSH port required)
mkdir -p "$LOCAL_RUN_DIR"
LOCAL_ARCHIVE="${LOCAL_RUN_DIR}/results-${RUN_ID}.tar.gz"

log "=== Downloading results archive via IAP ==="
run_or_print gcloud compute scp --tunnel-through-iap \
  "--project=${PROJECT_ID}" \
  "--zone=${ZONE}" \
  "${VM_NAME}:${ARCHIVE_PATH}" \
  "$(to_host_path "${LOCAL_ARCHIVE}")"

tar -xzf "$LOCAL_ARCHIVE" -C "$LOCAL_RUN_DIR"
if [[ -d "${LOCAL_RUN_DIR}/output" ]]; then
  # Hoist benchmark output files directly into results/cloud/<run-id>/
  cp -a "${LOCAL_RUN_DIR}/output/." "${LOCAL_RUN_DIR}/"
  rm -rf "${LOCAL_RUN_DIR}/output"
fi
rm -f "$LOCAL_ARCHIVE"

# Fall back to vm-meta.env if any guest attribute was empty
if [[ -f "${LOCAL_RUN_DIR}/vm-meta.env" ]]; then
  # shellcheck source=/dev/null
  source "${LOCAL_RUN_DIR}/vm-meta.env"
  [[ -z "$VM_CPU_MODEL" && -n "${CPU_MODEL:-}" ]] && VM_CPU_MODEL="$CPU_MODEL"
  [[ -z "$VM_IMAGE_NAME" && -n "${IMAGE_NAME:-}" ]] && VM_IMAGE_NAME="$IMAGE_NAME"
  [[ -z "$VM_STARTED_AT" && -n "${STARTED_AT:-}" ]] && VM_STARTED_AT="$STARTED_AT"
  [[ -z "$VM_FINISHED_AT" && -n "${FINISHED_AT:-}" ]] && VM_FINISHED_AT="$FINISHED_AT"
fi

FINISHED_AT="${VM_FINISHED_AT:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"
FINAL_STARTED_AT="${VM_STARTED_AT:-$STARTED_AT}"
FINAL_IMAGE_NAME="${VM_IMAGE_NAME:-$RESOLVED_IMAGE}"
FINAL_CPU_MODEL="${VM_CPU_MODEL:-unknown}"
REPEAT_JSON="false"
if [[ "$REPEAT" -eq 1 ]]; then
  REPEAT_JSON="true"
fi

# Write run-info.json with full provenance
RUN_INFO_PATH="${LOCAL_RUN_DIR}/run-info.json"
cat > "$RUN_INFO_PATH" <<EOF
{
  "run_id": "$(json_escape "$RUN_ID")",
  "repeat": ${REPEAT_JSON},
  "machine_type": "$(json_escape "$MACHINE_TYPE")",
  "provisioning_model": "$(json_escape "$PROVISIONING_MODEL")",
  "boot_disk_type": "$(json_escape "$BOOT_DISK_TYPE")",
  "boot_disk_size": "$(json_escape "$BOOT_DISK_SIZE")",
  "region": "$(json_escape "$REGION")",
  "zone": "$(json_escape "$ZONE")",
  "image_family": "$(json_escape "${IMAGE_PROJECT}/${IMAGE_FAMILY}")",
  "image_name": "$(json_escape "$FINAL_IMAGE_NAME")",
  "cpu_model": "$(json_escape "$FINAL_CPU_MODEL")",
  "git_commit": "$(json_escape "$COMMIT_SHA")",
  "started_at": "$(json_escape "$FINAL_STARTED_AT")",
  "finished_at": "$(json_escape "$FINISHED_AT")"
}
EOF

log "Saved run metadata to ${RUN_INFO_PATH}"

# Explicitly tear down resources now (trap is idempotent via CLEANUP_DONE)
cleanup_resources

log "=== Cloud benchmark run complete ==="
log "Results directory: ${LOCAL_RUN_DIR}"
if [[ "$REPEAT" -eq 1 ]]; then
  log "All cloud runs under results/cloud/:"
  find "${REPO_ROOT}/results/cloud" -mindepth 1 -maxdepth 1 -type d | sort
  log "Compare warm-round medians across runs (target deviation <= 15%)."
fi
