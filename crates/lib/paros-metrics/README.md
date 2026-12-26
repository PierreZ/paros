# paros-metrics

The numbers of a program behind a small interface. The code that does the work
records counters, levels and gauges into a `Metrics`, and it does not know where
they go:

- `NoMetrics` drops them;
- `MemoryMetrics` keeps them: for the judges of a simulation, for tests, and for
  an endpoint such as the one of `paros-metrics-prometheus`;
- an adapter crate can give them to another system, such as OpenTelemetry.
  To change the system changes no code that records.

To record never fails, never waits, answers nothing and draws no random value.
A label value is a `&'static str`, so the name of a tenant or a journal cannot
become a label. There is no histogram: record a time as a counter of
nanoseconds beside a counter of events, and count the slow events. The reasons
are in [A Practical Guide to Application Metrics](https://pierrezemb.fr/posts/practical-guide-to-application-metrics/).

Each output runs `contract::check` from a test of its own crate, and a program
runs `check_definitions` on all of its metrics.

The crate is pure (layer 0 of `scripts/layers.sh`): no runtime, no I/O, no
clock and no dependency.

## Reading order

1. `examples/record.rs`: a store that records its writes.
2. `src/lib.rs`: the interface.
3. `src/contract.rs`: what each output keeps.
