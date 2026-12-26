# paros-metrics-prometheus

The Prometheus side of `paros-metrics` (#1428). Layer 6 of `scripts/layers.sh`.

- The text is written here, with no `prometheus` crate: each value stays a whole
  number until it is text, so a time loses no digit.
- `src/endpoint.rs` uses the local traits of moonpool-core
  (`LocalNetworkProvider`, `LocalTimeProvider`), because parosd runs on one
  thread. No hyper: it is not deterministic in a simulation.
- A new limit gets its place in `Limits`, and a test that is red without it.
