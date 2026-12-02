#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CLIENT_GO_DIR="${CLIENT_GO_DIR:-$REPO_ROOT/../client-go}"
EXPECTED_COMMIT="c3b50791b9fb02f3a880508867d804a37da98e01"

GO_BIN="${GO_BIN:-$(command -v go || echo "$HOME/sdk/go1.25.12/bin/go")}"
if [[ ! -x "$GO_BIN" ]]; then
  echo "error: Go binary not found (set GO_BIN or add go to PATH)" >&2
  exit 1
fi

ACTUAL_COMMIT="$(git -C "$CLIENT_GO_DIR" rev-parse HEAD)"
if [[ "$ACTUAL_COMMIT" != "$EXPECTED_COMMIT" ]]; then
  echo "error: $CLIENT_GO_DIR is at $ACTUAL_COMMIT, expected $EXPECTED_COMMIT" >&2
  exit 1
fi

CHECK_MODE=0
if [[ "${1:-}" == "--check" ]]; then
  CHECK_MODE=1
elif [[ $# -gt 0 ]]; then
  echo "usage: $0 [--check]" >&2
  exit 2
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
cp "$SCRIPT_DIR/go.mod" "$TMP_DIR/go.mod"
cp "$CLIENT_GO_DIR/go.sum" "$TMP_DIR/go.sum"
printf '\nreplace github.com/tikv/client-go/v2 => %s\n' "$CLIENT_GO_DIR" >>"$TMP_DIR/go.mod"

VECTORS_DIR="$REPO_ROOT/tests/vectors/client_go_v2"
cd "$SCRIPT_DIR"
GOWORK=off "$GO_BIN" mod tidy -modfile="$TMP_DIR/go.mod"

if [[ "$CHECK_MODE" -eq 1 ]]; then
  OUT_DIR="$TMP_DIR/out"
  GOWORK=off "$GO_BIN" run -modfile="$TMP_DIR/go.mod" . --out "$OUT_DIR"
  diff -ru "$VECTORS_DIR" "$OUT_DIR"
  echo "govec --check: vectors match pinned client-go ($EXPECTED_COMMIT) byte-for-byte."
else
  GOWORK=off "$GO_BIN" run -modfile="$TMP_DIR/go.mod" . --out "$VECTORS_DIR"
fi
