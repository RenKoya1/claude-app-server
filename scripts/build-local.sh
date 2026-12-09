#!/usr/bin/env bash
# Local build pipeline: produces dist/sidecar/ + dist/bin/<platform>/ from
# this checkout. Used by `npm run build`, by scripts/release.mjs, and when
# developing against a checked-out package (no postinstall download needed).
#
# dist/sidecar/ holds compiled JS only. The Claude Agent SDK is a regular
# runtime dependency of the root package, so npm installs it (with the
# platform-specific native CLI) on the user's machine and dist/sidecar/index.js
# resolves it by Node's normal upward node_modules lookup.
#
# Must leave the git tree clean: release.mjs checks cleanliness before the
# build and `npm version` refuses to run on a dirty tree afterwards. `npm ci`
# never rewrites package-lock.json; everything else written here is ignored.

set -euo pipefail

PKG_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PKG_ROOT"

echo "==> Installing root deps (npm ci --ignore-scripts)"
npm ci --ignore-scripts --no-audit --no-fund

echo "==> Compiling TS sidecar"
rm -rf sidecar/dist
npx tsc -p sidecar/tsconfig.json

echo "==> Building Rust binary"
cargo build --release -p claude-app-server

echo "==> Staging dist/"

# Sidecar: compiled JS only (no node_modules, no tests, no sourcemaps; the
# maps point at sidecar/src/*.ts, which is not shipped).
rm -rf dist/sidecar
mkdir -p dist/sidecar
for f in sidecar/dist/*.js; do
  case "$f" in
    *.test.js) ;;
    *) cp "$f" dist/sidecar/ ;;
  esac
done

# Rust binary for the current platform
UNAME_OS="$(uname -s)"
UNAME_ARCH="$(uname -m)"
case "$UNAME_OS" in
  Darwin) PLATFORM_OS="darwin" ;;
  Linux)  PLATFORM_OS="linux" ;;
  *) echo "unsupported OS $UNAME_OS" >&2; exit 1 ;;
esac
case "$UNAME_ARCH" in
  x86_64|amd64) PLATFORM_ARCH="x64" ;;
  arm64|aarch64) PLATFORM_ARCH="arm64" ;;
  *) echo "unsupported arch $UNAME_ARCH" >&2; exit 1 ;;
esac

TRIPLE="${PLATFORM_OS}-${PLATFORM_ARCH}"
TARGET_DIR="dist/bin/$TRIPLE"
mkdir -p "$TARGET_DIR"
cp target/release/claude-app-server "$TARGET_DIR/claude-app-server"
chmod +x "$TARGET_DIR/claude-app-server"

echo "==> Done"
echo "    sidecar:  dist/sidecar/index.js"
echo "    binary:   $TARGET_DIR/claude-app-server"
