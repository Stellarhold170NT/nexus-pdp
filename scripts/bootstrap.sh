#!/usr/bin/env bash
# Idempotent environment bootstrap for nexus-pdp (Linux x86_64 sandbox / dev host).
# Installs missing governance CLIs, squad runner, secret scanner, and git hooks.
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT"

SUDO=""
if [ "$(id -u)" -ne 0 ] && command -v sudo >/dev/null 2>&1; then
  SUDO="sudo"
fi

VANGUARD_VERSION="0.5.2"
VANGUARD_SHA256="54c8f5a24bff46cb376e428097a83815b7dbce59a7b27d34dfa585bd3a1d9864"
GITLEAKS_VERSION="8.24.2"

echo "==> [1/6] Checking Node.js / npm"
if ! command -v npm >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    $SUDO env DEBIAN_FRONTEND=noninteractive apt-get update -qq
    $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl ca-certificates nodejs npm
  else
    echo "ERROR: npm not found and apt-get unavailable. Install Node.js >= 20 manually." >&2
    exit 1
  fi
fi

echo "==> [2/6] Checking vanguard (${VANGUARD_VERSION})"
if ! command -v vanguard >/dev/null 2>&1; then
  tmp_vg="$(mktemp)"
  curl -fSL --retry 3 -o "$tmp_vg" \
    "https://github.com/vanguard-lint/vanguard-spec/releases/download/v${VANGUARD_VERSION}/vanguard-${VANGUARD_VERSION}-linux-amd64"
  echo "${VANGUARD_SHA256}  ${tmp_vg}" | sha256sum -c -
  $SUDO install -m 0755 "$tmp_vg" /usr/local/bin/vanguard
  rm -f "$tmp_vg"
fi

echo "==> [3/6] Checking @vanguard-lint/ledger & @vanguard-lint/copybara"
if ! command -v ledger >/dev/null 2>&1; then
  $SUDO npm install -g @vanguard-lint/ledger@latest
fi
if ! command -v copybara >/dev/null 2>&1; then
  $SUDO npm install -g @vanguard-lint/copybara@latest
fi

echo "==> [4/6] Checking @opencode/cli"
if ! command -v opencode >/dev/null 2>&1; then
  $SUDO npm install -g @opencode/cli
fi

echo "==> [5/6] Checking gitleaks (${GITLEAKS_VERSION})"
if ! command -v gitleaks >/dev/null 2>&1; then
  tmp_dir="$(mktemp -d)"
  curl -fSL --retry 3 -o "${tmp_dir}/gitleaks.tar.gz" \
    "https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}/gitleaks_${GITLEAKS_VERSION}_linux_x64.tar.gz"
  tar -xzf "${tmp_dir}/gitleaks.tar.gz" -C "$tmp_dir" gitleaks
  $SUDO install -m 0755 "${tmp_dir}/gitleaks" /usr/local/bin/gitleaks
  rm -rf "$tmp_dir"
fi

echo "==> [6/6] Configuring repository git hooks"
git config core.hooksPath scripts/hooks

echo ""
echo "==> Environment ready:"
printf "  %-10s %s\n" "cargo:"    "$(cargo --version 2>/dev/null || echo MISSING)"
printf "  %-10s %s\n" "vanguard:" "$(vanguard --version 2>/dev/null || echo MISSING)"
printf "  %-10s %s\n" "ledger:"   "$(ledger --version 2>/dev/null || echo MISSING)"
printf "  %-10s %s\n" "copybara:" "$(copybara --version 2>/dev/null || echo MISSING)"
printf "  %-10s %s\n" "opencode:" "$(opencode --version 2>/dev/null || echo MISSING)"
printf "  %-10s %s\n" "gitleaks:" "$(gitleaks version 2>/dev/null || echo MISSING)"

for bin in cargo vanguard ledger copybara opencode gitleaks; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "ERROR: required tool '$bin' is still missing after bootstrap." >&2
    exit 1
  fi
done
echo "All required tools verified."
