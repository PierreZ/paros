# paros-metrics

The interface of the metrics (#1428). Layer 0 of `scripts/layers.sh`: pure, no
dependency, below `paros-journal`, which records with it.

- `paros-consensus` and `paros-controller` never record: the core observes
  through its probes only.
- A rule of `Metrics` that changes gets its line in `src/contract.rs` and its
  break in `tests/contract.rs`.
- No histogram and no label value from a client: the reasons are in the module doc.
