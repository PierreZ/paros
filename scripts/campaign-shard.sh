#!/usr/bin/env bash
# Run one shard of the campaigns from a nextest archive: the `journal-sim`
# jobs of `.github/workflows/campaigns.yml`.
#
#   FILTER=<nextest filter of the campaigns> scripts/campaign-shard.sh <archive> <k> <n>
#
# `scripts/campaign-shards.py` deals the tests of the archive that FILTER
# selects out over the n shards. The filter of shard k names each of its tests.
# The script fails when nextest finds another number of tests than the deal
# gives the shard, so a test that the filter does not reach is a red.
# `--list` stops before the run.
set -euo pipefail

archive=$1 k=$2 n=$3
tests=$(mktemp)
trap 'rm -f "$tests"' EXIT
cargo nextest list --archive-file "$archive" -E "$FILTER" --message-format oneline > "$tests"
shard=$(scripts/campaign-shards.py filter "$k" "$n" < "$tests")
dealt=$(scripts/campaign-shards.py count "$k" "$n" < "$tests")
found=$(cargo nextest list --archive-file "$archive" -E "$shard" --message-format oneline | wc -l)
if [ "$found" != "$dealt" ]; then
  echo "campaign-shard: the deal gives shard $k/$n $dealt tests, and nextest finds $found" >&2
  exit 1
fi
echo "campaign-shard: shard $k/$n runs $found of $(wc -l < "$tests") campaigns"
[ "${4:-}" = --list ] && exit 0
exec cargo nextest run --profile ci --archive-file "$archive" -E "$shard"
