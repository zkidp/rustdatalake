#!/usr/bin/env bash
# One-time setup: create a $20 USD monthly Google Cloud Billing budget for
# rustdatalake cloud benchmarks, excluding all credits (promotional credits are
# not deducted from spend thresholds) and alerting at 50%, 75% ($15), and 100%.
#
# Required environment variables (never hardcoded in repo):
#   GCP_BILLING_ACCOUNT_ID  Google Cloud Billing Account ID (e.g. 012345-6789AB-CDEF01)
#   GCP_PROJECT_ID          Google Cloud Project ID dedicated to rustdatalake benchmarks
#
# Optional environment variables:
#   GCP_ALERT_EMAIL         Extra email address for a Cloud Monitoring notification channel
#                           (default billing account admins/users always receive alerts)
#   BUDGET_DISPLAY_NAME     Custom budget name (default: rustdatalake-cloud-bench-20usd)

set -euo pipefail

DRY_RUN=0
BUDGET_AMOUNT="20USD"
BUDGET_DISPLAY_NAME="${BUDGET_DISPLAY_NAME:-rustdatalake-cloud-bench-20usd}"

usage() {
  cat <<'EOF'
Usage: deploy/gcp/budget.sh [--dry-run] [-h|--help]

Create a one-time $20 USD monthly Google Cloud Billing budget for this project
with alerts at 50% ($10), 75% ($15), and 100% ($20) of gross spend
(--credit-types-treatment=exclude-all-credits).

Environment variables:
  GCP_BILLING_ACCOUNT_ID  (required) Billing account ID
  GCP_PROJECT_ID          (required) Project ID to filter budget scope
  GCP_ALERT_EMAIL         (optional) Additional email alert via Cloud Monitoring
  BUDGET_DISPLAY_NAME     (optional) Budget display name
                                     (default: rustdatalake-cloud-bench-20usd)

Options:
  --dry-run   Print gcloud commands without executing any mutating calls
  -h, --help  Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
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

BILLING_ACCOUNT_ID="${GCP_BILLING_ACCOUNT_ID:-}"
PROJECT_ID="${GCP_PROJECT_ID:-}"
ALERT_EMAIL="${GCP_ALERT_EMAIL:-}"

if [[ "$DRY_RUN" -eq 1 ]]; then
  if [[ -z "$BILLING_ACCOUNT_ID" ]]; then
    BILLING_ACCOUNT_ID="<GCP_BILLING_ACCOUNT_ID>"
  fi
  if [[ -z "$PROJECT_ID" ]]; then
    PROJECT_ID="<GCP_PROJECT_ID>"
  fi
else
  if ! command -v gcloud >/dev/null 2>&1; then
    echo "error: gcloud CLI not found in PATH" >&2
    exit 1
  fi
  if [[ -z "$BILLING_ACCOUNT_ID" ]]; then
    echo "error: GCP_BILLING_ACCOUNT_ID environment variable is required" >&2
    exit 2
  fi
  if [[ -z "$PROJECT_ID" ]]; then
    echo "error: GCP_PROJECT_ID environment variable is required" >&2
    exit 2
  fi

  active_account="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' 2>/dev/null | tr -d '\r' || true)"
  if [[ -z "$active_account" ]]; then
    echo "error: no active gcloud account; run 'gcloud auth login' first" >&2
    exit 1
  fi

  enabled_services="$(gcloud services list --enabled --project="${PROJECT_ID}" --format='value(config.name)' 2>/dev/null | tr -d '\r' || true)"
  if ! printf '%s\n' "$enabled_services" | grep -qx 'billingbudgets.googleapis.com'; then
    echo "error: billingbudgets.googleapis.com is not enabled on project ${PROJECT_ID}" >&2
    echo "hint: gcloud services enable billingbudgets.googleapis.com --project=${PROJECT_ID}" >&2
    exit 1
  fi
  if [[ -n "$ALERT_EMAIL" ]] && ! printf '%s\n' "$enabled_services" | grep -qx 'monitoring.googleapis.com'; then
    echo "error: monitoring.googleapis.com is required when GCP_ALERT_EMAIL is set" >&2
    echo "hint: gcloud services enable monitoring.googleapis.com --project=${PROJECT_ID}" >&2
    exit 1
  fi

  existing_budget="$(gcloud billing budgets list \
    --billing-account="${BILLING_ACCOUNT_ID}" \
    --filter="displayName=${BUDGET_DISPLAY_NAME}" \
    --format='value(name)' 2>/dev/null | tr -d '\r' || true)"
  if [[ -n "$existing_budget" ]]; then
    echo "Budget '${BUDGET_DISPLAY_NAME}' already exists (${existing_budget}); skipping creation."
    exit 0
  fi
fi

CHANNEL_RESOURCE=""
if [[ -n "$ALERT_EMAIL" ]]; then
  channel_cmd=(
    gcloud beta monitoring channels create
    "--project=${PROJECT_ID}"
    "--display-name=rustdatalake-budget-alert"
    "--description=Email alerts for rustdatalake GCP benchmark budget"
    "--type=email"
    "--channel-labels=email_address=${ALERT_EMAIL}"
    "--format=value(name)"
  )
  if [[ "$DRY_RUN" -eq 1 ]]; then
    print_cmd "${channel_cmd[@]}"
    CHANNEL_RESOURCE="projects/${PROJECT_ID}/notificationChannels/<CHANNEL_ID>"
  else
    print_cmd "${channel_cmd[@]}"
    CHANNEL_RESOURCE="$("${channel_cmd[@]}" | tr -d '\r')"
    if [[ -z "$CHANNEL_RESOURCE" ]]; then
      echo "error: failed to create Cloud Monitoring notification channel" >&2
      exit 1
    fi
    echo "Created notification channel: ${CHANNEL_RESOURCE}"
  fi
fi

budget_cmd=(
  gcloud billing budgets create
  "--billing-account=${BILLING_ACCOUNT_ID}"
  "--display-name=${BUDGET_DISPLAY_NAME}"
  "--budget-amount=${BUDGET_AMOUNT}"
  "--calendar-period=month"
  "--filter-projects=projects/${PROJECT_ID}"
  "--credit-types-treatment=exclude-all-credits"
  "--threshold-rule=percent=0.5,basis=current-spend"
  "--threshold-rule=percent=0.75,basis=current-spend"
  "--threshold-rule=percent=1.0,basis=current-spend"
)

if [[ -n "$CHANNEL_RESOURCE" ]]; then
  budget_cmd+=("--notifications-rule-monitoring-notification-channels=${CHANNEL_RESOURCE}")
fi

run_or_print "${budget_cmd[@]}"

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] No Google Cloud resources were created or modified."
else
  echo "Budget '${BUDGET_DISPLAY_NAME}' (${BUDGET_AMOUNT}, exclude-all-credits) created."
  echo "Alerts will be sent at 50% (\$10), 75% (\$15), and 100% (\$20) of gross spend."
fi
