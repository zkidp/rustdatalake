#!/usr/bin/env bash
# Fallback cleanup script: discover and delete all residual Google Cloud
# resources created by rustdatalake cloud benchmarks, identified by label
# `project=rustdatalake` and/or resource name prefix `rdl-`.
#
# Deletes resources in strict dependency order:
#   1. Compute Engine VMs
#   2. Persistent Disks
#   3. Firewall Rules
#   4. Subnets
#   5. VPC Networks
#
# Default mode lists all matching resources and prompts for confirmation.
# Pass --yes to skip confirmation, or --dry-run to inspect commands without
# modifying any cloud resources.

set -euo pipefail

LABEL_PROJECT="rustdatalake"
NAME_PREFIX="rdl-"
PROJECT_ID="${GCP_PROJECT_ID:-}"
DRY_RUN=0
AUTO_YES=0

usage() {
  cat <<'EOF'
Usage: deploy/gcp/cleanup.sh [OPTIONS]

Find and delete residual rustdatalake Google Cloud resources (VMs, disks,
firewall rules, subnets, VPC networks) matching label `project=rustdatalake`
or name prefix `rdl-`.

Options:
  --project <id>   GCP project ID (default: $GCP_PROJECT_ID or gcloud config)
  --yes            Skip interactive confirmation prompt
  --dry-run        Print discovery and deletion commands without modifying cloud resources
  -h, --help       Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project)
      [[ $# -ge 2 ]] || { echo "error: --project requires a value" >&2; exit 2; }
      PROJECT_ID="$2"
      shift 2
      ;;
    --yes)
      AUTO_YES=1
      shift
      ;;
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

GCLOUD_AUTHENTICATED=0
if command -v gcloud >/dev/null 2>&1; then
  active_account="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' 2>/dev/null | tr -d '\r' || true)"
  if [[ -n "$active_account" ]]; then
    GCLOUD_AUTHENTICATED=1
    if [[ -z "$PROJECT_ID" ]]; then
      PROJECT_ID="$(gcloud config get-value project 2>/dev/null | tr -d '\r' || true)"
      if [[ "$PROJECT_ID" == "(unset)" ]]; then
        PROJECT_ID=""
      fi
    fi
  fi
fi

if [[ -z "$PROJECT_ID" ]]; then
  if [[ "$DRY_RUN" -eq 1 ]]; then
    PROJECT_ID="<GCP_PROJECT_ID>"
  else
    echo "error: GCP project is not set (pass --project, set GCP_PROJECT_ID, or run 'gcloud config set project <id>')" >&2
    exit 1
  fi
fi

if [[ "$DRY_RUN" -eq 0 && "$GCLOUD_AUTHENTICATED" -eq 0 ]]; then
  echo "error: gcloud is missing or not authenticated; run 'gcloud auth login' first" >&2
  exit 1
fi

VM_FILTER="labels.project=${LABEL_PROJECT} OR name~^${NAME_PREFIX}"
DISK_FILTER="labels.project=${LABEL_PROJECT} OR name~^${NAME_PREFIX}"
NAME_FILTER="name~^${NAME_PREFIX}"

echo "=== Scanning for residual rustdatalake resources in project ${PROJECT_ID} ==="

VMS=""
DISKS=""
FIREWALLS=""
SUBNETS=""
NETWORKS=""

if [[ "$GCLOUD_AUTHENTICATED" -eq 1 ]]; then
  print_cmd gcloud compute instances list "--project=${PROJECT_ID}" "--filter=${VM_FILTER}" "--format=csv[no-heading](name,zone)"
  VMS="$(gcloud compute instances list "--project=${PROJECT_ID}" "--filter=${VM_FILTER}" "--format=csv[no-heading](name,zone)" 2>/dev/null | tr -d '\r' || true)"

  print_cmd gcloud compute disks list "--project=${PROJECT_ID}" "--filter=${DISK_FILTER}" "--format=csv[no-heading](name,zone)"
  DISKS="$(gcloud compute disks list "--project=${PROJECT_ID}" "--filter=${DISK_FILTER}" "--format=csv[no-heading](name,zone)" 2>/dev/null | tr -d '\r' || true)"

  print_cmd gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)"
  FIREWALLS="$(gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"

  print_cmd gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=csv[no-heading](name,region)"
  SUBNETS="$(gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=csv[no-heading](name,region)" 2>/dev/null | tr -d '\r' || true)"

  print_cmd gcloud compute networks list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)"
  NETWORKS="$(gcloud compute networks list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
else
  echo "[dry-run] gcloud is not logged in; showing discovery queries and placeholder deletion commands:"
  print_cmd gcloud compute instances list "--project=${PROJECT_ID}" "--filter=${VM_FILTER}" "--format=csv[no-heading](name,zone)"
  print_cmd gcloud compute disks list "--project=${PROJECT_ID}" "--filter=${DISK_FILTER}" "--format=csv[no-heading](name,zone)"
  print_cmd gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)"
  print_cmd gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=csv[no-heading](name,region)"
  print_cmd gcloud compute networks list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)"

  # Use placeholders in unauthenticated dry-run to illustrate the exact deletion sequence.
  VMS="rdl-<run-id>-vm,<zone>"
  DISKS="rdl-<run-id>-vm,<zone>"
  FIREWALLS="rdl-<run-id>-allow-iap-ssh"
  SUBNETS="rdl-<run-id>-subnet,<region>"
  NETWORKS="rdl-<run-id>-net"
fi

if [[ -z "$VMS" && -z "$DISKS" && -z "$FIREWALLS" && -z "$SUBNETS" && -z "$NETWORKS" ]]; then
  echo "No residual rustdatalake resources found in project ${PROJECT_ID}."
  exit 0
fi

echo ""
echo "Resources scheduled for deletion (in dependency order):"
if [[ -n "$VMS" ]]; then
  echo "  [1] VMs:"
  while IFS=',' read -r name zone; do
    [[ -n "$name" ]] && echo "      - ${name} (zone=${zone##*/})"
  done <<< "$VMS"
fi
if [[ -n "$DISKS" ]]; then
  echo "  [2] Disks:"
  while IFS=',' read -r name zone; do
    [[ -n "$name" ]] && echo "      - ${name} (zone=${zone##*/})"
  done <<< "$DISKS"
fi
if [[ -n "$FIREWALLS" ]]; then
  echo "  [3] Firewall rules:"
  while IFS= read -r name; do
    [[ -n "$name" ]] && echo "      - ${name}"
  done <<< "$FIREWALLS"
fi
if [[ -n "$SUBNETS" ]]; then
  echo "  [4] Subnets:"
  while IFS=',' read -r name region; do
    [[ -n "$name" ]] && echo "      - ${name} (region=${region##*/})"
  done <<< "$SUBNETS"
fi
if [[ -n "$NETWORKS" ]]; then
  echo "  [5] VPC Networks:"
  while IFS= read -r name; do
    [[ -n "$name" ]] && echo "      - ${name}"
  done <<< "$NETWORKS"
fi
echo ""

if [[ "$DRY_RUN" -eq 0 && "$AUTO_YES" -eq 0 ]]; then
  printf 'Delete all listed resources in project %s? Type yes to confirm: ' "$PROJECT_ID"
  read -r confirm
  if [[ "$confirm" != "yes" ]]; then
    echo "Aborted; no resources were deleted."
    exit 1
  fi
fi

# 1. Delete VMs
if [[ -n "$VMS" ]]; then
  while IFS=',' read -r name zone; do
    [[ -z "$name" ]] && continue
    zone="${zone##*/}"
    run_or_print gcloud compute instances delete "$name" \
      "--project=${PROJECT_ID}" \
      "--zone=${zone}" \
      --quiet
  done <<< "$VMS"
fi

# 2. Delete remaining disks (auto-deleted boot disks may already be gone)
if [[ -n "$DISKS" ]]; then
  while IFS=',' read -r name zone; do
    [[ -z "$name" ]] && continue
    zone="${zone##*/}"
    if [[ "$DRY_RUN" -eq 1 ]]; then
      run_or_print gcloud compute disks delete "$name" \
        "--project=${PROJECT_ID}" \
        "--zone=${zone}" \
        --quiet
    elif gcloud compute disks describe "$name" "--project=${PROJECT_ID}" "--zone=${zone}" >/dev/null 2>&1; then
      run_or_print gcloud compute disks delete "$name" \
        "--project=${PROJECT_ID}" \
        "--zone=${zone}" \
        --quiet
    fi
  done <<< "$DISKS"
fi

# 3. Delete firewall rules
if [[ -n "$FIREWALLS" ]]; then
  while IFS= read -r name; do
    [[ -z "$name" ]] && continue
    run_or_print gcloud compute firewall-rules delete "$name" \
      "--project=${PROJECT_ID}" \
      --quiet
  done <<< "$FIREWALLS"
fi

# 4. Delete subnets
if [[ -n "$SUBNETS" ]]; then
  while IFS=',' read -r name region; do
    [[ -z "$name" ]] && continue
    region="${region##*/}"
    run_or_print gcloud compute networks subnets delete "$name" \
      "--project=${PROJECT_ID}" \
      "--region=${region}" \
      --quiet
  done <<< "$SUBNETS"
fi

# 5. Delete VPC networks
if [[ -n "$NETWORKS" ]]; then
  while IFS= read -r name; do
    [[ -z "$name" ]] && continue
    run_or_print gcloud compute networks delete "$name" \
      "--project=${PROJECT_ID}" \
      --quiet
  done <<< "$NETWORKS"
fi

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Complete. No Google Cloud resources were deleted."
  exit 0
fi

# Re-verify zero leftovers
echo "=== Verifying zero remaining resources ==="
rem_vms="$(gcloud compute instances list "--project=${PROJECT_ID}" "--filter=${VM_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
rem_disks="$(gcloud compute disks list "--project=${PROJECT_ID}" "--filter=${DISK_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
rem_fws="$(gcloud compute firewall-rules list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
rem_subnets="$(gcloud compute networks subnets list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"
rem_nets="$(gcloud compute networks list "--project=${PROJECT_ID}" "--filter=${NAME_FILTER}" "--format=value(name)" 2>/dev/null | tr -d '\r' || true)"

if [[ -z "$rem_vms" && -z "$rem_disks" && -z "$rem_fws" && -z "$rem_subnets" && -z "$rem_nets" ]]; then
  echo "Cleanup verified: 0 residual rustdatalake resources remain in project ${PROJECT_ID}."
else
  echo "WARNING: some resources still exist; inspect in the Google Cloud Console." >&2
  exit 1
fi
