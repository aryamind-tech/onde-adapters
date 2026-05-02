# Onde Adapters

External event-source adapters and sinks. Future Onde Witness building
blocks. Originally part of `onde-connect`; relocated here per spec v2.3
§"Onde Modular Architecture" alignment (audit D7-CRIT-1, see
SPEC_DECISIONS.md D22).

## Status

Post-v1 parking. Commercial — BUSL 1.1 licensed.

These adapters are Onde Witness building blocks. They will be activated
when Onde Witness ships (currently planned for week 6 per the strategic
review). For now, this repo holds the code in maintenance state —
buildable but not actively developed.

## License

Business Source License 1.1. Converts to Apache License 2.0 on the
Change Date. See LICENSE.txt for parameters (to be added in a follow-up
commit per SPEC_DECISIONS.md D23).

## Standalone operation

Each adapter module works standalone. Build and test individual adapters
with `onde-protocol` and `onde-verify` available locally:

```
cd ~/projects/onde-protocol && mvn install
cd ~/projects/onde-verify  && mvn install
cd ~/projects/onde-adapters/adapters-postgres-cdc && mvn -o clean verify
```

Each adapter does not require the others to be present. None of them
require Onde Store, Onde Witness, or Onde Connect to be deployed.

## Modules

- `adapters-core` — `OndeConnector` lifecycle interface
- `adapters-postgres-cdc` — Debezium-based CDC for PostgreSQL
- `adapters-kafka-bridge` — bidirectional Kafka bridge
- `adapters-s3-sink` — S3 archival sink

## Relationship to other Onde modules

- This repo is **not** Onde Connect (cross-org protocol — that lives
  in `onde-connect` after the 2026-05-02 repositioning).
- This repo is **not** Onde Witness yet (Witness is the service that
  will consume these adapters when built).
- This repo **is** the existing adapter framework, preserved for
  future Witness work.

Per spec v2.3 §"Onde Modular Architecture":

- `onde-protocol` (Apache 2.0) — protocol/event engine, dependency
- `onde-verify` (Apache 2.0) — verification library, dependency
- **`onde-adapters` (this repo, BUSL)** — adapter framework
- `onde-witness` (BUSL) — proof-generation service that will consume
  these adapters when implementation lands

## History

Originally these four modules lived as `connect-core`,
`connect-postgres-cdc`, `connect-kafka-bridge`, `connect-s3-sink` in
`onde-connect`. Audit D7-CRIT-1 flagged the mismatch between that
content and the spec v2.3 definition of "Onde Connect" (cross-org
protocol). On 2026-05-02 the adapter content was relocated to this
repository under `io.onde.adapters.*` and `onde-connect` was emptied
out and re-populated with the cross-org placeholder structure.
