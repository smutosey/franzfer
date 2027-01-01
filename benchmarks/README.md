# Franzfer benchmarks

## Current Kafka comparison

Start with the [directory-to-directory comparison](clients.md) and [raw observations](evidence/clients.jsonl). Each result belongs to a specific build, storage layout and observer.

## Reproduce a workload

Use the [shared scenarios](runner/README.md) and [independent observer](../tests/acceptance/observer.py). Keep the seed, file sizes, resource limits and delivery policy constant. Record the time to verified output separately from process startup. A matching final hash does not exclude an earlier partial read.

## Engineering measurements

- [Receiver grouping and verification](q4-q7.md)
- [Memory use and queue limits](k51.md)
- [State store selection](journal-choice.md)
- [Fault recovery and sidecar checks](k60.md)

Historical measurements in [evidence](evidence/) include different builds and delivery policies. Keep them separate from the current client comparison.
