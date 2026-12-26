# paros-metrics-prometheus

The numbers of [`paros-metrics`](../paros-metrics) for Prometheus. A program
records into a `MemoryMetrics` and runs `serve` beside its work. A server
scrapes `GET /metrics`.

- **Names.** `paros.store.write.time` in nanoseconds becomes
  `paros_store_write_time_seconds_total`: `_` for each dot, the base unit, then
  `total` for a counter.
- **It never hurts the program.** A request, a connection and the number of
  connections have a limit (`Limits`), and a new connection closes the oldest
  one when there is no place. When the endpoint cannot listen, it logs
  it, waits and tries again.
- **It has no credential.** Open it only at an address that the person who runs
  the program gives.

The endpoint runs on the network and the clock of moonpool, so the same code
runs on real sockets and in a simulation. It is an adapter (layer 6 of
`scripts/layers.sh`).

## Reading order

1. `examples/endpoint.rs`: a program with its endpoint, and one scrape.
2. `src/text.rs`: the names and the text.
3. `src/endpoint.rs`: the endpoint and its limits.
4. `tests/endpoint.rs`: scrapers that do harm, under network faults and
   restarts.
