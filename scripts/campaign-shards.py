#!/usr/bin/env python3
"""Deal the campaigns out over the `journal-sim` shards of `campaigns.yml`.

The slowest shard sets the time that a pull request waits, and one campaign
takes from 1 second to 25 minutes. So a shard does not take every n-th test:
this script gives each shard the same sum of measured seconds.

A campaign draws new seeds in each run, and its time changes by a quarter from
one run to the next, so the seconds of a test are its mean over several runs.
No deal makes a shard shorter than its longest campaign.

    campaign-shards.py filter <k> <n> < list   # the nextest filter of shard k of n
    campaign-shards.py count <k> <n> < list    # how many tests shard k of n runs
    campaign-shards.py learn < logs            # write the seconds from job logs
    campaign-shards.py self-test

`list` is the output of `cargo nextest list --message-format oneline` with the
filter of the campaigns: one line `<binary id> <test>` for each test. Every
shard reads the same list from the same archive, so the shards agree on the
deal: each test of the list is in exactly one shard.

The seconds are in `scripts/campaign-seconds.txt`, one line `<seconds> <binary
id> <test>` for each test. A test that the file does not name counts as the
median, so a new campaign needs no line. The deal puts the slowest test that is
left in the shard with the smallest sum, and ties go by name, so it depends
only on the list and on the file.

To measure again, give `learn` the logs of the ten shards of several runs (the
file holds the mean of seven):

    for id in <job ids>; do gh api repos/PierreZ/paros/actions/jobs/$id/logs; done \\
      | scripts/campaign-shards.py learn
"""

from __future__ import annotations

import re
import statistics
import sys
from pathlib import Path

SECONDS = Path(__file__).resolve().parent / "campaign-seconds.txt"

Test = tuple[str, str]


def read_seconds(text: str) -> dict[Test, float]:
    """The measured seconds of each test that the file names."""
    seconds = {}
    for line in text.splitlines():
        if line.strip() and not line.startswith("#"):
            time, binary, test = line.split()
            seconds[(binary, test)] = float(time)
    return seconds


def plain(text: str) -> str:
    """`text` without the color codes of a terminal."""
    return re.sub(r"\x1b\[[0-9;]*m", "", text)


def read_list(text: str) -> list[Test]:
    """The tests of a `cargo nextest list --message-format oneline`.

    CI sets `CARGO_TERM_COLOR=always`, so nextest colors each name: the colors
    are not part of a name.
    """
    tests = []
    for line in plain(text).splitlines():
        if line.strip():
            binary, test = line.split()
            tests.append((binary, test))
    if len(set(tests)) != len(tests):
        sys.exit("campaign-shards: the list names a test twice")
    return tests


def deal(tests: list[Test], seconds: dict[Test, float], shards: int) -> list[list[Test]]:
    """The tests of each shard: every test of `tests` in exactly one shard."""
    median = statistics.median(seconds.values()) if seconds else 1.0
    cost = {test: seconds.get(test, median) for test in tests}
    sums = [0.0] * shards
    dealt: list[list[Test]] = [[] for _ in range(shards)]
    for test in sorted(tests, key=lambda test: (-cost[test], test)):
        shard = min(range(shards), key=lambda shard: (sums[shard], shard))
        sums[shard] += cost[test]
        dealt[shard].append(test)
    assert sorted(test for shard in dealt for test in shard) == sorted(tests)
    return dealt


def shard_of(args: list[str]) -> list[Test]:
    """The tests of the shard `k` of `n` that the arguments name, from stdin."""
    k, n = int(args[0]), int(args[1])
    if not 1 <= k <= n:
        sys.exit(f"campaign-shards: no shard {k} of {n}")
    tests = deal(read_list(sys.stdin.read()), read_seconds(SECONDS.read_text()), n)[k - 1]
    if not tests:
        sys.exit(f"campaign-shards: the shard {k} of {n} has no test")
    return tests


def learn(logs: str) -> str:
    """The lines of the seconds file: the mean of the `PASS` lines of each test."""
    found: dict[Test, list[float]] = {}
    for match in re.finditer(r"PASS \[\s*([\d.]+)s\]\s+\(\s*\d+/\d+\)\s+(\S+)\s+(\S+)", logs):
        found.setdefault((match[2], match[3]), []).append(float(match[1]))
    if not found:
        sys.exit("campaign-shards: no PASS line in the logs")
    return "".join(
        f"{statistics.mean(times):.0f} {binary} {test}\n" for (binary, test), times in sorted(found.items())
    )


def self_test() -> None:
    tests = [("a::campaigns", f"t{i}") for i in range(23)]
    seconds = {test: float(10 * i + 1) for i, test in enumerate(tests[:20])}
    dealt = deal(tests, seconds, 4)
    assert sorted(test for shard in dealt for test in shard) == sorted(tests), "each test once"
    assert dealt == deal(list(reversed(tests)), seconds, 4), "the order of the list does not count"
    sums = [sum(seconds.get(test, 96.0) for test in shard) for shard in dealt]
    assert max(sums) - min(sums) <= 100, sums
    # The slowest test is alone at the start of its shard, and a test with no
    # line counts as the median.
    assert dealt[0][0] == tests[19]
    two_runs = "x PASS [  12.4s] ( 3/20) a::b c::d\ny PASS [  20.0s] ( 1/20) a::b c::d\n"
    assert read_seconds(learn(two_runs)) == {("a::b", "c::d"): 16.0}, "the mean of the runs"
    assert read_list("a::b c\na::b d\n") == [("a::b", "c"), ("a::b", "d")]
    assert read_list("\x1b[35;1ma::b\x1b[0m \x1b[34;1mc\x1b[0m\n") == [("a::b", "c")], "colors are no name"
    print("campaign-shards: the deal is right")


def main() -> None:
    match sys.argv[1:]:
        case ["filter", *args] if len(args) == 2:
            print(" | ".join(f"(binary_id(={binary}) & test(={test}))" for binary, test in shard_of(args)))
        case ["count", *args] if len(args) == 2:
            print(len(shard_of(args)))
        case ["learn"]:
            SECONDS.write_text(learn(plain(sys.stdin.read())))
        case ["self-test"]:
            self_test()
        case _:
            sys.exit(__doc__)


if __name__ == "__main__":
    main()
