#!/usr/bin/env bash
# Compute Engine VM startup script for rustdatalake cloud benchmarks (Ubuntu 24.04 LTS).
# Passed via --metadata-from-file=startup-script=deploy/gcp/startup.sh by run.sh.
#
# Expected instance metadata attributes:
#   rdl-repo-url     Git repository URL to clone
#   rdl-commit       Exact git commit SHA to check out and benchmark
#   rdl-run-id       Run identifier (e.g. 20261207t120000z)
#   rdl-bench-stack  Stack selection for `rdl bench` (default: all)
#   rdl-bench-seed   Optional seed override (empty = use bench/profiles/cloud.toml default)
#
# Progress and status are published both to Compute Engine guest attributes
# (namespace `rdl/`) and to /var/lib/rdl-bench/state.env.

set -euo pipefail

WORK_DIR="/var/lib/rdl-bench"
REPO_DIR="/opt/rustdatalake"
OUT_DIR="${WORK_DIR}/output"
LOG_DIR="${WORK_DIR}/logs"
STARTUP_LOG="/var/log/rdl-bench-startup.log"
BENCH_LOG="${WORK_DIR}/bench.log"
STATE_FILE="${WORK_DIR}/state.env"
META_FILE="${WORK_DIR}/vm-meta.env"
METADATA_BASE="http://metadata.google.internal/computeMetadata/v1/instance"

mkdir -p "$WORK_DIR" "$OUT_DIR" "$LOG_DIR"
chmod 0755 "$WORK_DIR" "$OUT_DIR" "$LOG_DIR"
touch "$STARTUP_LOG"
chmod 0644 "$STARTUP_LOG"
exec > >(tee -a "$STARTUP_LOG") 2>&1

CURRENT_PHASE="init"
STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
RUN_ID="unknown"
COMMIT_SHA="unknown"
CPU_MODEL="unknown"
IMAGE_NAME="unknown"

get_metadata() {
  local path="$1"
  curl -fsSL -H "Metadata-Flavor: Google" "${METADATA_BASE}/${path}" 2>/dev/null || true
}

put_guest_attr() {
  local key="$1"
  local val="$2"
  curl -fsSL -X PUT --data-binary "$val" \
    -H "Metadata-Flavor: Google" \
    "${METADATA_BASE}/guest-attributes/rdl/${key}" >/dev/null 2>&1 || true
}

write_state() {
  local state="$1"
  local phase="$2"
  local detail="${3:-}"
  local now
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  put_guest_attr "state" "$state"
  put_guest_attr "phase" "$phase"
  put_guest_attr "updated_at" "$now"
  if [[ -n "$detail" ]]; then
    put_guest_attr "detail" "$detail"
  fi
  {
    printf 'STATE=%q\n' "$state"
    printf 'PHASE=%q\n' "$phase"
    printf 'UPDATED_AT=%q\n' "$now"
    printf 'DETAIL=%q\n' "$detail"
  } > "${STATE_FILE}.tmp"
  chmod 0644 "${STATE_FILE}.tmp"
  mv "${STATE_FILE}.tmp" "$STATE_FILE"
}

on_error() {
  local exit_code="$?"
  local line_no="${BASH_LINENO[0]:-unknown}"
  local finished_at
  finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "ERROR: startup script failed in phase '${CURRENT_PHASE}' at line ${line_no} (exit=${exit_code})"
  put_guest_attr "finished_at" "$finished_at"
  put_guest_attr "exit_code" "$exit_code"
  write_state "failed" "$CURRENT_PHASE" "failed at line ${line_no} (exit ${exit_code})"
  cp -f "$STARTUP_LOG" "${LOG_DIR}/startup.log" 2>/dev/null || true
  cp -f "$BENCH_LOG" "${LOG_DIR}/bench.log" 2>/dev/null || true
  chmod 0644 "${LOG_DIR}"/*.log 2>/dev/null || true
  exit "$exit_code"
}

trap on_error ERR

wait_for_apt() {
  local attempt
  for attempt in $(seq 1 60); do
    if ! fuser /var/lib/dpkg/lock-frontend /var/lib/apt/lists/lock /var/cache/apt/archives/lock >/dev/null 2>&1; then
      return 0
    fi
    echo "Waiting for apt lock (attempt ${attempt}/60)..."
    sleep 5
  done
}

extract_versions_lock_image() {
  local key="$1"
  local file="$2"
  awk -F'=' -v k="$key" '
    /^[[:space:]]*\[images\][[:space:]]*$/ { in_images=1; next }
    /^[[:space:]]*\[/ { in_images=0 }
    in_images && $1 ~ "^[[:space:]]*" k "[[:space:]]*$" {
      val=$2
      sub(/^[[:space:]]*"/, "", val)
      sub(/".*$/, "", val)
      print val
      exit
    }
  ' "$file"
}

extract_rust_channel() {
  local file="$1"
  awk -F'=' '
    $1 ~ /^[[:space:]]*channel[[:space:]]*$/ {
      val=$2
      sub(/^[[:space:]]*"/, "", val)
      sub(/".*$/, "", val)
      print val
      exit
    }
  ' "$file"
}

echo "=== rustdatalake GCP benchmark startup (${STARTED_AT}) ==="

REPO_URL="$(get_metadata 'attributes/rdl-repo-url')"
COMMIT_SHA="$(get_metadata 'attributes/rdl-commit')"
RUN_ID="$(get_metadata 'attributes/rdl-run-id')"
BENCH_STACK="$(get_metadata 'attributes/rdl-bench-stack')"
BENCH_SEED="$(get_metadata 'attributes/rdl-bench-seed')"
IMAGE_NAME="$(get_metadata 'image')"
CPU_MODEL="$(awk -F':[[:space:]]*' '/^model name[[:space:]]*:/ { print $2; exit }' /proc/cpuinfo || true)"

if [[ -z "$BENCH_STACK" ]]; then
  BENCH_STACK="all"
fi
if [[ -z "$CPU_MODEL" ]]; then
  CPU_MODEL="unknown"
fi
if [[ -z "$IMAGE_NAME" ]]; then
  IMAGE_NAME="unknown"
fi

put_guest_attr "started_at" "$STARTED_AT"
put_guest_attr "run_id" "$RUN_ID"
put_guest_attr "git_commit" "$COMMIT_SHA"
put_guest_attr "cpu_model" "$CPU_MODEL"
put_guest_attr "image_name" "$IMAGE_NAME"
write_state "running" "init" "metadata loaded; cpu=${CPU_MODEL}"

if [[ -z "$REPO_URL" || -z "$COMMIT_SHA" || -z "$RUN_ID" ]]; then
  echo "ERROR: missing required instance metadata (rdl-repo-url, rdl-commit, rdl-run-id)"
  exit 1
fi

echo "Run ID:     ${RUN_ID}"
echo "Repo URL:   ${REPO_URL}"
echo "Commit SHA: ${COMMIT_SHA}"
echo "Stack:      ${BENCH_STACK}"
echo "Seed:       ${BENCH_SEED:-<profile default>}"
echo "Image:      ${IMAGE_NAME}"
echo "CPU model:  ${CPU_MODEL}"

# --- Phase 1: Install Docker Engine + Compose v2 ---
CURRENT_PHASE="install-docker"
write_state "running" "$CURRENT_PHASE" "installing Docker Engine and prerequisites"

export DEBIAN_FRONTEND=noninteractive
wait_for_apt
apt-get update -y
wait_for_apt
apt-get install -y --no-install-recommends \
  ca-certificates \
  curl \
  git \
  gnupg \
  gzip \
  tar

install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc

# shellcheck source=/dev/null
source /etc/os-release
printf 'deb [arch=%s signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu %s stable\n' \
  "$(dpkg --print-architecture)" \
  "${VERSION_CODENAME}" \
  > /etc/apt/sources.list.d/docker.list

wait_for_apt
apt-get update -y
wait_for_apt
apt-get install -y --no-install-recommends \
  docker-ce \
  docker-ce-cli \
  containerd.io \
  docker-compose-plugin

systemctl enable --now docker
docker info >/dev/null
docker compose version
if [[ ! -f /sys/fs/cgroup/cgroup.controllers ]]; then
  echo "ERROR: cgroup v2 is required for accurate benchmark sampling"
  exit 1
fi
echo "cgroup v2 verified: $(cat /sys/fs/cgroup/cgroup.controllers)"

# --- Phase 2: Clone repository at exact commit ---
CURRENT_PHASE="clone-repo"
write_state "running" "$CURRENT_PHASE" "cloning ${REPO_URL} @ ${COMMIT_SHA}"

rm -rf "$REPO_DIR"
git clone "$REPO_URL" "$REPO_DIR"
git config --global --add safe.directory "$REPO_DIR"
git -C "$REPO_DIR" checkout --detach "$COMMIT_SHA"
actual_commit="$(git -C "$REPO_DIR" rev-parse HEAD)"
if [[ "$actual_commit" != "$COMMIT_SHA" ]]; then
  echo "ERROR: checked out commit ${actual_commit} does not match expected ${COMMIT_SHA}"
  exit 1
fi

# --- Phase 3: Build release rdl binary ---
# Build inside the digest-pinned Debian bookworm Rust builder image from
# versions.lock (glibc 2.36) so the resulting binary runs cleanly both on this
# Ubuntu 24.04 host (glibc 2.39) and inside rdl_runtime (debian:bookworm-slim,
# glibc 2.36) when `rdl bench` spawns cgroup-constrained DataFusion workers.
CURRENT_PHASE="build-rdl"
BUILDER_IMAGE="$(extract_versions_lock_image "compactor_builder" "${REPO_DIR}/versions.lock")"
RUNTIME_IMAGE="$(extract_versions_lock_image "rdl_runtime" "${REPO_DIR}/versions.lock")"
RUST_CHANNEL="$(extract_rust_channel "${REPO_DIR}/rust-toolchain.toml")"

if [[ -z "$BUILDER_IMAGE" || -z "$RUNTIME_IMAGE" || -z "$RUST_CHANNEL" ]]; then
  echo "ERROR: failed to read compactor_builder/rdl_runtime from versions.lock or channel from rust-toolchain.toml"
  exit 1
fi

write_state "running" "$CURRENT_PHASE" "building release rdl (rust ${RUST_CHANNEL} in bookworm builder)"
echo "Builder image: ${BUILDER_IMAGE}"
echo "Runtime image: ${RUNTIME_IMAGE}"
echo "Rust channel:  ${RUST_CHANNEL}"

docker pull "$BUILDER_IMAGE"
docker run --rm \
  -v "${REPO_DIR}:/workspace" \
  -w /workspace \
  -e "RUST_CHANNEL=${RUST_CHANNEL}" \
  -e "CARGO_TERM_COLOR=never" \
  "$BUILDER_IMAGE" \
  bash -euo pipefail -c '
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -y
    apt-get install -y --no-install-recommends ca-certificates cmake g++ git pkg-config
    rustup toolchain install "${RUST_CHANNEL}" --profile minimal --no-self-update
    rustup default "${RUST_CHANNEL}"
    cargo build --release --locked --bin rdl
  '

RDL_BIN="${REPO_DIR}/target/release/rdl"
if [[ ! -x "$RDL_BIN" ]]; then
  echo "ERROR: expected release binary not found at ${RDL_BIN}"
  exit 1
fi

# Verify binary runs both on the host OS and inside the pinned rdl_runtime image.
"$RDL_BIN" --help >/dev/null
docker pull "$RUNTIME_IMAGE"
docker run --rm \
  -v "${RDL_BIN}:/usr/local/bin/rdl:ro" \
  "$RUNTIME_IMAGE" \
  /usr/local/bin/rdl --help >/dev/null
echo "Verified rdl binary executes on host and inside ${RUNTIME_IMAGE}."

# Free builder image space before running SF1 + SF10 benchmarks.
docker rmi "$BUILDER_IMAGE" >/dev/null 2>&1 || true

# Verify git tree is still clean so manifest.json records git_dirty=false.
if [[ -n "$(git -C "$REPO_DIR" status --porcelain)" ]]; then
  echo "WARNING: repository working tree is dirty after build:"
  git -C "$REPO_DIR" status --short
fi

df -h /

# Brief cool-down so compilation load does not affect the first stack's cold start.
CURRENT_PHASE="settle-load"
write_state "running" "$CURRENT_PHASE" "waiting for host load average to settle before benchmark"
for attempt in $(seq 1 18); do
  load1="$(awk '{print $1}' /proc/loadavg)"
  if awk -v l="$load1" 'BEGIN { exit !(l < 1.0) }'; then
    echo "Host 1m load average settled at ${load1}."
    break
  fi
  echo "Waiting for load to settle (load1=${load1}, attempt ${attempt}/18)..."
  sleep 10
done

# --- Phase 4: Execute cloud benchmark ---
CURRENT_PHASE="run-bench"
write_state "running" "$CURRENT_PHASE" "running rdl bench ${BENCH_STACK} --profile cloud"

bench_cmd=(
  "$RDL_BIN"
  --project-dir "$REPO_DIR"
  bench "$BENCH_STACK"
  --profile cloud
  --output "$OUT_DIR"
)
if [[ -n "$BENCH_SEED" ]]; then
  bench_cmd+=(--seed "$BENCH_SEED")
fi

echo "Executing: ${bench_cmd[*]}"
touch "$BENCH_LOG"
chmod 0644 "$BENCH_LOG"
"${bench_cmd[@]}" 2>&1 | tee "$BENCH_LOG"

# --- Phase 5: Package results ---
CURRENT_PHASE="package-results"
write_state "running" "$CURRENT_PHASE" "packaging results tarball"

FINISHED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
put_guest_attr "finished_at" "$FINISHED_AT"

{
  printf 'RUN_ID=%q\n' "$RUN_ID"
  printf 'GIT_COMMIT=%q\n' "$COMMIT_SHA"
  printf 'CPU_MODEL=%q\n' "$CPU_MODEL"
  printf 'IMAGE_NAME=%q\n' "$IMAGE_NAME"
  printf 'STARTED_AT=%q\n' "$STARTED_AT"
  printf 'FINISHED_AT=%q\n' "$FINISHED_AT"
} > "$META_FILE"
chmod 0644 "$META_FILE"

cp -f "$BENCH_LOG" "${LOG_DIR}/bench.log"
cp -f "$STARTUP_LOG" "${LOG_DIR}/startup.log"
chmod 0644 "${LOG_DIR}"/*.log

ARCHIVE_PATH="${WORK_DIR}/results-${RUN_ID}.tar.gz"
tar -C "$WORK_DIR" -czf "${ARCHIVE_PATH}.tmp" output logs vm-meta.env
chmod 0644 "${ARCHIVE_PATH}.tmp"
mv "${ARCHIVE_PATH}.tmp" "$ARCHIVE_PATH"

put_guest_attr "archive_path" "$ARCHIVE_PATH"
write_state "succeeded" "done" "results packaged at ${ARCHIVE_PATH}"
echo "=== rustdatalake GCP benchmark completed (${FINISHED_AT}) ==="
