#!/usr/bin/env bash
# Build the Playground's files into OUT:
#
#   disk/          an ext4 image holding R, arrow, dplyr and lancedb for arm64,
#                  cut into 1 MiB pieces and gzipped. The page fetches a piece
#                  the first time R reads from it.
#   unkernel/      the Linux kernel (WebAssembly) that runs it.
#   recorded.json  the output of every R block of site/demo.Rmd.
#
# Runs on an arm64 Linux host: R and its libraries are prebuilt conda-forge
# packages pinned in the lock file, and lancedb is compiled against them without
# cloud storage.
#
# Needs: cargo, protoc, node 24+, python3, readelf, mke2fs, curl, micromamba
# ($MICROMAMBA), and write access to /opt/lancedb-demo.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); repo=$(cd "$here/../.." && pwd)
out=${1:?usage: build-disk.sh OUT}; mkdir -p "$out"; out=$(cd "$out" && pwd)
work=${WORK:-$(mktemp -d)}; mkdir -p "$work"
mm=${MICROMAMBA:-micromamba}; node=${NODE:-node}
unkernel_version=$(cat "$here/unkernel-version.txt")
export SOURCE_DATE_EPOCH=1767225600 E2FSPROGS_FAKE_TIME=1767225600
uuid=6d2b4c0e-7a51-4f5e-9c39-d01711730002
[ "$(uname -m)" = aarch64 ] || { echo "build-disk.sh needs an arm64 Linux host" >&2; exit 1; }

echo "== unkernel $unkernel_version"
(cd "$work" && npm init -y >/dev/null && npm install --silent --no-save --ignore-scripts "unkernel@$unkernel_version")
uk=$work/node_modules/unkernel

echo "== R for arm64"
# The prefix is written into the installed files, so it must be the path the
# guest mounts it at.
export MAMBA_ROOT_PREFIX=$work/mamba
prefix=/opt/lancedb-demo
if [ ! -e "$prefix/lib/R" ]; then
  "$mm" create -y -q -p "$prefix" --platform linux-aarch64 -f "$here/conda-linux-aarch64.lock"
fi

echo "== lancedb, without cloud storage"
lib=$work/rlib; rm -rf "$lib"; mkdir -p "$lib"
# Every byte of the library is downloaded by visitors, so this build (only this
# one) optimises for size and lets the linker drop unused code.
printf 'LDFLAGS += -Wl,--gc-sections -Wl,--exclude-libs,ALL\n' > "$work/Makevars.size"
# --preclean: never pick up objects left by a build against another R.
(cd "$repo" && PATH="$prefix/bin:$PATH" \
  R_MAKEVARS_USER="$work/Makevars.size" \
  CARGO_PROFILE_RELEASE_OPT_LEVEL=z CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
  LANCEDB_BUILD_FROM_SOURCE=true LANCEDB_CARGO_FLAGS=--no-default-features \
  CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/cargo-target}" \
  "$prefix/bin/R" CMD INSTALL --preclean --no-docs --no-test-load \
    --built-timestamp='2026-01-01 00:00:00 UTC' -l "$lib" .)
"$prefix/bin/aarch64-conda-linux-gnu-strip" --strip-unneeded "$lib/lancedb/libs/lancedb.so"
du -h "$lib/lancedb/libs/lancedb.so"
tar cf "$work/lancedb.tar" -C "$lib" lancedb

echo "== slim root"
stage=$(mktemp -d /dev/shm/lancedb-demo.XXXXXX)/root
trap 'rm -rf "$(dirname "$stage")"' EXIT
python3 "$here/slim.py" "$prefix" "$work/lancedb.tar" "$work/root" "$stage"
du -sh --apparent-size "$stage"
size=$(( $(du -sm --apparent-size "$stage" | cut -f1) * 13 / 10 + 16 ))
rm -f "$work/demo.img"
mke2fs -q -t ext4 -O ^has_journal -m 0 -U "$uuid" -E "hash_seed=$uuid,root_owner=0:0" -d "$stage" "$work/demo.img" "${size}M"

echo "== pack"
python3 "$here/pack.py" "$work/demo.img" "$out/disk"
rm -rf "$out/unkernel"; mkdir -p "$out/unkernel/_chunks"
cp "$uk/dist/web.mjs" "$uk/dist/unkernel.wasm" "$out/unkernel/"
# .txt, so that litedown does not render them as pages.
cp "$uk/LICENSE" "$out/unkernel/LICENSE.txt"; cp "$uk/LICENSE-MIT" "$out/unkernel/LICENSE-MIT.txt"
cp "$uk/THIRD-PARTY.md" "$out/unkernel/THIRD-PARTY.txt"
cp "$uk"/dist/_chunks/*.mjs "$out/unkernel/_chunks/"

echo "== check"
"$node" "$here/check.mjs" "$uk/dist/node.mjs" "$out"
du -sh "$out/disk" "$out/unkernel"
