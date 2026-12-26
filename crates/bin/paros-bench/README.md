# paros-bench

The load generator of a parosd cell. It writes records at a fixed rate, measures
how long each one takes, and reads all of them back.

```
$ export PAROS_CELL=127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,127.0.0.1:4504,127.0.0.1:4505

$ paros-bench run --max-rate 200 --warmup 2s --duration 8s --expect 'errors == 0'
Writes bench/default/append-only-1-efc09d875d98d42c for 10s
append-only, 1 writer, 200 records/s of 512 bytes, 8s after 2s of warm-up
Run with seed 1:
  journals  bench/default/append-only-1-efc09d875d98d42c
  nodes     127.0.0.1:4501, 127.0.0.1:4502, 127.0.0.1:4503, 127.0.0.1:4504, 127.0.0.1:4505
  commit    d44c20dcf51aa97691e683e313421f77e81ff1ad-dirty
  host      Intel(R) Xeon(R) Processor @ 2.10GHz, 4 threads, 15 GiB, linux x86_64

     records    records/s       MB/s     p50 ms     p90 ms     p99 ms   p99.9 ms     max ms
        1600        199.9      0.102      6.529     10.461     16.548     24.592     25.395

No errors.
Read back: 2000 records, all right.
errors == 0: holds, 0
```

This is one short run, with five nodes on one host and one disk. It shows the
text of a report and says nothing about the speed of paros.

## The load

`--load append-only` is the one load now. Each of `--writers` appends to a journal of
its own, and they share `--max-rate`.

- **The rate decides when a record goes, and the journal does not.** The latency
  of a record counts from its planned time to the answer of its write. So a stop
  of one second shows in every record that waited, and not in one slow call.
- **A journal takes one write of its writer at a time.** A writer that is behind puts
  every record that waits in its next write, up to the limits of the cell.
- **After the last planned time**, a writer has 30 seconds to send what waits. A record
  that is left counts as an error, `NotWritten`, and as slower than every other one:
  a latency that falls on such a record is `never`, and no upper limit on it holds.
- **After a write with no answer**, the writer claims the journal again, which says
  whether the records are there, and sends them again when they are not. The lost
  answer counts as an error, and no record is there two times.
- **The records of the warm-up** are written and checked, and are not in the latencies.
  Their errors count.

A record has a header of 28 bytes and bytes that come from `--seed`. After the
writes, the program reads each journal and compares every record. A record that is
wrong, missing, there two times or out of its order fails the run, and the report
names it. This is no proof that paros is correct: the simulations judge that.

The rate of a report is the number of records that got their answer between the end
of the warm-up and the end of the plan, divided by that time. It is a little above or
below `--max-rate` in a good run, because an answer comes after its record. A run that asks for more
than the journal takes says so: its rate is below the one that it asked for.

## The limits of a run

`--expect` takes a name, an operator (`<`, `<=`, `>`, `>=`, `==`) and a value. The option can be there many
times. A limit that does not hold ends the program with code 1, after the
report.

| Name | What it is | Value |
| --- | --- | --- |
| `errors` | the answers that are not `Ok`, and the records that are not written | a count |
| `write.rate` | the records of each second | a count |
| `write.throughput` | the bytes of each second | `B`, `KB`, `MB`, `GB` |
| `write.p50`, `write.p90`, `write.p99`, `write.p99.9`, `write.max` | the latency | `us`, `ms`, `s` |

The exit code is 1 for a run that failed, a writer that had to stop, a wrong record or
a limit that does not hold, and 2 for a wrong command line. Errors alone give 0: a
cell can lose a node and go on. Records that are left after the 30 seconds are errors
too. `--expect 'errors == 0'` refuses them.

## Several programs

One program has one thread. For more load, start several with `--json FILE`, each
with a `--seed` of its own, at the same time. Then
`paros-bench report FILE...` adds them. The files keep the count of each latency, so a
percentile of the sum is right. Only runs with the same options add, and a run does not
add to itself.

## What stays in the cell

A run creates the tenant `bench` when it is missing, and one journal for each
writer. It changes nothing else. A cell deletes no journal yet, so the journals of
old runs stay there, with their records on the disks. Do not run it on a cell
that you want to keep small.

`--cell`, `--cell-id` and `--listen` are the ones of `parosctl`, with the same variables.
