#!/usr/bin/env bash
#
# Refuse SQL strings that start a transaction by themselves.
#
# A transaction started with sqlx's own begin is counted by sqlx, which ends
# it when its Transaction is dropped. One started by sending BEGIN or START
# TRANSACTION as SQL is not counted, so nothing ends it if its caller goes
# away, and its connection would go back to the pool inside it. Use
# `pool.begin()` or `Connection::begin` instead.
#
# Upper case only, as the engine writes its SQL. Allowed: a line marked `raw-begin: allow` (on it or the line before), for
# a test that does this on purpose. The migration runner runs migration files
# (.sql), which this check does not read.
#
#   scripts/check-raw-begin.sh [root]     # default: this repository

set -euo pipefail
root="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"

files=()
while IFS= read -r -d '' f; do files+=("$f"); done < <(
  find "$root/crates" "$root/services" -name '*.rs' -not -path '*/target/*' -print0
)

perl -0777 -ne '
  while (/"\s*(?:BEGIN|START\s+TRANSACTION)\b/g) {
    my $start = $-[0];
    my $line_start = rindex($_, "\n", $start) + 1;
    my $line_end = index($_, "\n", $start);
    $line_end = length($_) if $line_end < 0;
    my $line = substr($_, $line_start, $line_end - $line_start);
    next if $line =~ m{^\s*//};
    my $prev_start = $line_start > 0 ? rindex($_, "\n", $line_start - 2) + 1 : 0;
    my $prev = $line_start > 0 ? substr($_, $prev_start, $line_start - 1 - $prev_start) : "";
    next if $line =~ /raw-begin: allow/ || $prev =~ /raw-begin: allow/;
    my $n = (substr($_, 0, $start) =~ tr/\n//) + 1;
    $line =~ s/^\s+//;
    print "$ARGV:$n: $line\n";
    $found = 1;
  }
  END { exit($found ? 1 : 0) }
' "${files[@]}" && exit 0

echo >&2
echo "SQL above starts a transaction by itself: use pool.begin() or Connection::begin." >&2
exit 1
