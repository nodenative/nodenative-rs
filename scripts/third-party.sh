#!/usr/bin/env bash
# Writes THIRD_PARTY.md: the crates that nodenative-rs links, by license, from Cargo.lock. CI checks the file with
#   scripts/third-party.sh | diff THIRD_PARTY.md -
set -euo pipefail
export LC_ALL=C # the same order everywhere
cd "$(dirname "$0")/.."

# Normal dependencies of every crate of the workspace, default features, every platform; not the dev-dependencies, the
# build scripts' or the proc-macros, which a binary doesn't contain
crates=$(cargo tree --workspace --locked --color never --target all -e normal,no-proc-macro --prefix none --format '{p}|{l}' |
    sed -E 's/ \(\*\)$//' | grep -v '^nodenative' | grep . | sed -E 's/^([^ ]+) v[^|]*\|/\1|/' | sort -u | sort -t'|' -k1,1)

cat <<'TEXT'
# Crates that nodenative-rs uses

A program built with nodenative-rs links these crates, from crates.io. Each keeps its own license, all of them
permissive and compatible with the AGPLv3 of nodenative-rs. A binary that contains them carries their copyright
notices: the license files in each crate's source.

The list has the normal dependencies of the workspace's crates, with their default features, on every platform. The
dev-dependencies (benches and tests), the build scripts' and the proc-macros are not in a binary, and not listed.
`scripts/third-party.sh > THIRD_PARTY.md` writes it again from `Cargo.lock`, and CI checks that it is up to date.

| License | Crates |
|---|---|
TEXT
# One row for each license, as the crates declare it
awk -F'|' '{ crates[$2] = ($2 in crates) ? crates[$2] ", `" $1 "`" : "`" $1 "`" } END { for (l in crates) print l "|" crates[l] }' \
    <<<"$crates" | sort | awk -F'|' '{ print "| " $1 " | " $2 " |" }'
