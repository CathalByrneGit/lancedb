#!/bin/sh
# Try to download a prebuilt liblancedb_r static library for this platform.
#
# Usage: tools/fetch-prebuilt.sh <dest-dir> [triple]
#
# Exit status 0: library placed at <dest-dir>/liblancedb_r.a
# Exit status 1: not available / failed -> caller should build from source.
#
# Environment:
#   LANCEDB_BUILD_FROM_SOURCE=true   skip the download entirely
#   LANCEDB_PREBUILT_BASE_URL=...    override the release download URL
#                                    (file:// URLs work, used for testing)

DEST="$1"
TRIPLE="$2"

# The marker tells Makevars to link the downloaded library instead of running
# cargo. Reset it so a failed or skipped download falls back to a source build.
rm -f "$DEST/.prebuilt"

if [ "${LANCEDB_BUILD_FROM_SOURCE:-}" = "true" ]; then
  echo "* LANCEDB_BUILD_FROM_SOURCE=true: skipping prebuilt download"
  exit 1
fi

# ── Package version (tag = v<Version>) ───────────────────────────────────────
VERSION="$(sed -n 's/^Version:[[:space:]]*//p' DESCRIPTION | head -n 1 | tr -d '[:space:]')"
[ -n "$VERSION" ] || exit 1

# ── Platform triple ──────────────────────────────────────────────────────────
if [ -z "$TRIPLE" ]; then
  OS="$(uname -s)"; ARCH="$(uname -m)"
  case "$ARCH" in arm64) ARCH=aarch64 ;; amd64) ARCH=x86_64 ;; esac
  case "$OS" in
    Linux)  TRIPLE="${ARCH}-unknown-linux-gnu" ;;
    Darwin) TRIPLE="${ARCH}-apple-darwin" ;;
    *)      exit 1 ;;
  esac
fi

BASE="${LANCEDB_PREBUILT_BASE_URL:-https://github.com/CathalByrneGit/lancedb/releases/download/v${VERSION}}"
NAME="liblancedb_r-${TRIPLE}.a.gz"

command -v curl >/dev/null 2>&1 || { echo "* curl not found: cannot fetch prebuilt library"; exit 1; }
command -v gzip >/dev/null 2>&1 || exit 1

TMP="$(mktemp -d 2>/dev/null || echo "./.prebuilt-tmp")"
mkdir -p "$TMP"
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT

echo "* Looking for prebuilt library: ${NAME} (v${VERSION})"
if ! curl -fsSL --retry 2 -o "$TMP/$NAME" "$BASE/$NAME" 2>/dev/null; then
  echo "* No prebuilt library available for ${TRIPLE}"
  exit 1
fi
if ! curl -fsSL --retry 2 -o "$TMP/$NAME.sha256" "$BASE/$NAME.sha256" 2>/dev/null; then
  echo "* Checksum file missing: refusing to use unverified download"
  exit 1
fi

# ── Verify checksum ──────────────────────────────────────────────────────────
EXPECTED="$(awk '{print $1}' "$TMP/$NAME.sha256")"
if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL="$(sha256sum "$TMP/$NAME" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL="$(shasum -a 256 "$TMP/$NAME" | awk '{print $1}')"
else
  echo "* No sha256 tool available: refusing to use unverified download"
  exit 1
fi
if [ -z "$EXPECTED" ] || [ "$EXPECTED" != "$ACTUAL" ]; then
  echo "* Checksum mismatch for ${NAME}: refusing to use it"
  exit 1
fi

mkdir -p "$DEST"
if ! gzip -dc "$TMP/$NAME" > "$DEST/liblancedb_r.a" 2>/dev/null; then
  rm -f "$DEST/liblancedb_r.a"
  echo "* Failed to unpack prebuilt library"
  exit 1
fi
: > "$DEST/.prebuilt"
echo "* Using prebuilt library for ${TRIPLE}"
exit 0
