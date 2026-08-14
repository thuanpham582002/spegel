#!/usr/bin/env bash
set -euo pipefail

# Regression test for imported containerd content being advertised by Spegel.
# It deliberately uses an RFC-reserved .invalid registry so a successful pull
# cannot fall back to an upstream registry.
#
# Required:
#   SPEGEL_E2E_A_IP=<first local IPv4>
#   SPEGEL_E2E_B_IP=<second local IPv4>
#   SPEGEL_E2E_OCI_ARCHIVE=/path/to/image.tar
# Optional:
#   SPEGEL_E2E_IMAGE_REF=example.invalid/spegel-test:1
#   SPEGEL_E2E_BIN=/path/to/spegel
#   SPEGEL_E2E_PORT_BASE=36100

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
a_ip=${SPEGEL_E2E_A_IP:?set SPEGEL_E2E_A_IP to a local IPv4 address}
b_ip=${SPEGEL_E2E_B_IP:?set SPEGEL_E2E_B_IP to a different local IPv4 address}
archive=${SPEGEL_E2E_OCI_ARCHIVE:?set SPEGEL_E2E_OCI_ARCHIVE to an OCI/Docker archive}
image_ref=${SPEGEL_E2E_IMAGE_REF:-example.invalid/spegel-test:1}
spegel_bin=${SPEGEL_E2E_BIN:-$repo_root/bin/spegel}
port_base=${SPEGEL_E2E_PORT_BASE:-36100}

[[ "$a_ip" != "$b_ip" ]]
[[ "$image_ref" == *.invalid/* ]]
[[ -x "$spegel_bin" ]]
[[ -s "$archive" ]]
command -v containerd >/dev/null
command -v ctr >/dev/null
command -v curl >/dev/null
command -v systemd-run >/dev/null

registry=${image_ref%%/*}
work_root=$(mktemp -d /tmp/spegel-ctr-import-p2p.XXXXXX)
units=()

cleanup() {
  if ((${#units[@]})); then
    systemctl stop "${units[@]}" >/dev/null 2>&1 || true
    systemctl reset-failed "${units[@]}" >/dev/null 2>&1 || true
  fi
  rm -rf "$work_root"
}
trap cleanup EXIT

wait_socket() {
  local socket=$1
  for _ in $(seq 1 100); do
    [[ -S "$socket" ]] && return 0
    sleep 0.1
  done
  return 1
}

wait_http_ok() {
  local url=$1
  for _ in $(seq 1 200); do
    [[ $(curl -sS -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true) == 200 ]] && return 0
    sleep 0.1
  done
  return 1
}

run_scenario() {
  local mode=$1
  local offset=$2
  local reg_port=$((port_base + offset))
  local router_port=$((reg_port + 1))
  local bootstrap_port=$((reg_port + 2))
  local metrics_port=$((reg_port + 3))
  local id="spegel-import-${mode//_/-}-$$"
  local dir="$work_root/$mode"
  local run="/run/$id"
  local ctrd_a="$id-ctrd-a.service"
  local ctrd_b="$id-ctrd-b.service"
  local spegel_a="$id-a.service"
  local spegel_b="$id-b.service"
  units+=("$spegel_b" "$spegel_a" "$ctrd_b" "$ctrd_a")

  mkdir -p "$dir"/runtime/{a,b}/{root,spegel} "$dir"/certs-b "$dir"/evidence "$run"/{a,b}

  systemd-run --unit="${ctrd_a%.service}" --property=Restart=no -- \
    "$(command -v containerd)" \
    --address "$run/a/containerd.sock" \
    --root "$dir/runtime/a/root" \
    --state "$run/a/state" \
    --log-level warn >/dev/null
  systemd-run --unit="${ctrd_b%.service}" --property=Restart=no -- \
    "$(command -v containerd)" \
    --address "$run/b/containerd.sock" \
    --root "$dir/runtime/b/root" \
    --state "$run/b/state" \
    --log-level warn >/dev/null
  wait_socket "$run/a/containerd.sock"
  wait_socket "$run/b/containerd.sock"

  if [[ "$mode" == startup_import ]]; then
    ctr --address "$run/a/containerd.sock" --namespace k8s.io images import "$archive" \
      >"$dir/evidence/import-a.txt"
  fi

  "$spegel_bin" configuration \
    --containerd-registry-config-path "$dir/certs-b" \
    --mirrored-registries "https://$registry" \
    --mirror-targets "http://$b_ip:$reg_port" \
    --resolve-tags=true >/dev/null

  systemd-run --unit="${spegel_a%.service}" --property=Restart=no -- \
    "$spegel_bin" registry \
    --containerd-sock "$run/a/containerd.sock" \
    --containerd-namespace k8s.io \
    --containerd-content-path "$dir/runtime/a/root/io.containerd.content.v1.content" \
    --data-dir "$dir/runtime/a/spegel" \
    --registry-addr "$a_ip:$reg_port" \
    --router-addr "$a_ip:$router_port" \
    --metrics-addr "$a_ip:$metrics_port" \
    --bootstrap-kind http \
    --http-bootstrap-addr "$a_ip:$bootstrap_port" \
    --http-bootstrap-url "http://$a_ip:$bootstrap_port/id" \
    --mirrored-registries "https://$registry" \
    --mirror-resolve-timeout 200ms \
    --mirror-resolve-retries 10 \
    --debug-web-enabled=false >/dev/null

  wait_http_ok "http://$a_ip:$bootstrap_port/id"

  systemd-run --unit="${spegel_b%.service}" --property=Restart=no -- \
    "$spegel_bin" registry \
    --containerd-sock "$run/b/containerd.sock" \
    --containerd-namespace k8s.io \
    --containerd-content-path "$dir/runtime/b/root/io.containerd.content.v1.content" \
    --data-dir "$dir/runtime/b/spegel" \
    --registry-addr "$b_ip:$reg_port" \
    --router-addr "$b_ip:$router_port" \
    --metrics-addr "$b_ip:$metrics_port" \
    --bootstrap-kind http \
    --http-bootstrap-url "http://$a_ip:$bootstrap_port/id" \
    --mirrored-registries "https://$registry" \
    --mirror-resolve-timeout 200ms \
    --mirror-resolve-retries 10 \
    --debug-web-enabled=false >/dev/null

  wait_http_ok "http://$a_ip:$reg_port/readyz"
  wait_http_ok "http://$b_ip:$reg_port/readyz"

  if [[ "$mode" == live_import ]]; then
    ctr --address "$run/a/containerd.sock" --namespace k8s.io images import "$archive" \
      >"$dir/evidence/import-a.txt"
  fi

  # Allow the provider record to propagate before asking the consumer to pull.
  sleep 2
  ctr --address "$run/b/containerd.sock" --namespace k8s.io images pull \
    --hosts-dir "$dir/certs-b" "$image_ref" >"$dir/evidence/pull-b.txt" 2>&1
  ctr --address "$run/b/containerd.sock" --namespace k8s.io images list \
    >"$dir/evidence/images-b.txt"
  grep -F "$image_ref" "$dir/evidence/images-b.txt" >/dev/null

  curl -fsS "http://$b_ip:$metrics_port/metrics" >"$dir/evidence/metrics-b.txt"
  grep -F "cache=\"hit\",registry=\"$registry\"" "$dir/evidence/metrics-b.txt" >/dev/null

  systemctl stop "$spegel_b" "$spegel_a" "$ctrd_b" "$ctrd_a" >/dev/null
  systemctl reset-failed "$spegel_b" "$spegel_a" "$ctrd_b" "$ctrd_a" >/dev/null 2>&1 || true
  printf '%s: PASS\n' "$mode"
}

run_scenario startup_import 0
run_scenario live_import 10
printf 'ctr-import-p2p: PASS\n'
