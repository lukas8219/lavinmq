#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.elan/bin:$PATH"

FORCE_LEAN=0
GIT_DIFF_REF=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --force-lean)
      FORCE_LEAN=1
      shift
      ;;
    --git-diff)
      GIT_DIFF_REF="${2:-}"
      shift 2
      ;;
    --git-diff=*)
      GIT_DIFF_REF="${1#--git-diff=}"
      shift
      ;;
    *)
      echo "Usage: $0 [--force-lean] [--git-diff <ref>]" >&2
      exit 1
      ;;
  esac
done

VERIFIER="${CRYSTAL_VERIFIER:-}"
if [[ -z "$VERIFIER" ]]; then
  if command -v crystal-verifier >/dev/null 2>&1; then
    VERIFIER="$(command -v crystal-verifier)"
  elif [[ -x "/home/antigravity/lukas8219/crystal-verifier/bin/crystal-verifier" ]]; then
    VERIFIER="/home/antigravity/lukas8219/crystal-verifier/bin/crystal-verifier"
  else
    echo "[verify] ERROR: crystal-verifier binary not found (set CRYSTAL_VERIFIER)" >&2
    exit 1
  fi
fi

AUDIT_SCRIPT="${AUDIT_AXIOMS_SCRIPT:-}"
if [[ -z "$AUDIT_SCRIPT" ]]; then
  CANDIDATE="$(cd "$(dirname "$VERIFIER")/.." && pwd)/scripts/audit_axioms.sh"
  if [[ -x "$CANDIDATE" ]]; then
    AUDIT_SCRIPT="$CANDIDATE"
  fi
fi

CRYSTAL_PATH_ARG="${REPO_ROOT}/lib:$(crystal env CRYSTAL_PATH)"

SWEEP_ARGS=(-m "${REPO_ROOT}/formal/verifier.toml" --baseline "${REPO_ROOT}/formal/mt_baseline.json" --crystal-path "$CRYSTAL_PATH_ARG")
if [[ -n "$GIT_DIFF_REF" ]]; then
  SWEEP_ARGS+=(--git-diff "$GIT_DIFF_REF")
fi

echo "[verify] Running static sweep ratchet ..."
"$VERIFIER" sweep "${SWEEP_ARGS[@]}"

echo "[verify] Checking verified-slice drift lock ..."
DRIFT_RC=0
"$VERIFIER" drift -m "${REPO_ROOT}/formal/verifier.toml" \
  --check \
  --crystal-path "$CRYSTAL_PATH_ARG" || DRIFT_RC=$?

if [[ "$DRIFT_RC" -ne 0 && "$DRIFT_RC" -ne 2 ]]; then
  exit "$DRIFT_RC"
fi

if [[ "$FORCE_LEAN" -eq 1 || "$DRIFT_RC" -eq 2 ]]; then
  if [[ "$DRIFT_RC" -eq 2 ]]; then
    echo "[verify] Slice drift detected (exit 2); rebuilding and auditing formal/lean ..."
  else
    echo "[verify] --force-lean set; rebuilding and auditing formal/lean ..."
  fi
  (cd "${REPO_ROOT}/formal/lean" && lake build)
  if [[ -n "$AUDIT_SCRIPT" && -x "$AUDIT_SCRIPT" ]]; then
    AUDIT_LEAN_DIR="${REPO_ROOT}/formal/lean" "$AUDIT_SCRIPT"
  fi
  if [[ "$DRIFT_RC" -eq 2 ]]; then
    echo "[verify] NOTE: proofs audited, but drift.lock differs from source. Review proofs and run:"
    echo "  $VERIFIER drift -m formal/verifier.toml --update --crystal-path \"$CRYSTAL_PATH_ARG\""
    exit 2
  fi
else
  echo "[verify] Drift lock clean; skipping Lean rebuild (use --force-lean to override)."
fi
