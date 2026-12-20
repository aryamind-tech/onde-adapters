> ⚠️ **DECOMMISSIONED 2026-05-15.** Onde was retired as a product line; its
> architectural ideas and byte-identity cross-implementation harness were
> carried forward into [CarveTrace](https://github.com/aryamind-tech/carvetrace).
> This repo is preserved read-only for git-archaeology. No new work.

# Onde Adapters

External event-source adapters and sinks. Future Onde Witness building
blocks. Originally part of `onde-connect`; relocated here per spec v2.3
§"Onde Modular Architecture" alignment (audit D7-CRIT-1, see
SPEC_DECISIONS.md D22).

## Status

Commercial-tier. Proprietary commercial license. Kafka adapter shipped at
v0.1.0 alongside Onde Witness; Postgres CDC, S3 polling, webhooks
post-MVP, customer-driven.

## License

Proprietary commercial license — see [`LICENSE`](LICENSE). Source-available
to paying customers under NDA; redistribution prohibited; no auto-conversion
to open source.

## Standalone operation

Each adapter module works standalone. Build and test individual adapters
with the Apache 2.0 prerequisites installed locally:

```
cd ~/projects/onde-protocol         && mvn install
cd ~/projects/onde-verify           && mvn install
cd ~/projects/onde-sdk-java         && mvn install   # publishes onde-sdk-java-core
cd ~/projects/onde-witness/witness-core && mvn install  # only kafka-bridge needs this
cd ~/projects/onde-adapters/adapters-postgres-cdc && mvn -o clean verify
```

Each adapter does not require the other adapter modules to be present.
None of them require Onde Store, the Onde Witness server, or Onde
Connect to be deployed.

## Modules

- `adapters-core` — `OndeConnector` lifecycle interface
- `adapters-postgres-cdc` — Debezium-based CDC for PostgreSQL
- `adapters-kafka-bridge` — Kafka `EventSource` for the Onde Witness server
- `adapters-s3-sink` — S3 archival sink

## SDK dependency

After the SDK split (prompt 07.06, 2026-05-07) `onde-sdk-java` was
renamed to `onde-sdk-java-core`. Adapters that need to construct or
sign Onde events depend on **`io.onde:onde-sdk-java-core`** (Apache
2.0) — currently `adapters-postgres-cdc` and `adapters-s3-sink`
declare the dep against the day they wire actual producer-side event
emission; `adapters-core` and `adapters-kafka-bridge` do not consume
the SDK directly today.

The full per-symbol audit lives in
[`SDK_DEPENDENCY_AUDIT.md`](SDK_DEPENDENCY_AUDIT.md) — produced for
prompt 07.06.1 (2026-05-07) — which records:

- which `io.onde.sdk.*` imports each adapter uses (today: none),
- the license-direction check (proprietary adapters → Apache `core` and
  proprietary `pro` are both permitted),
- discrepancies between the 07.06.1 prompt template (groupId,
  STRATEGY_DECISIONS.md, module count) and current repo state.

**Maven Central note:** `onde-sdk-java-core` will be available on
Maven Central via prompt 07.01; until then it resolves from the
local Maven repository. `onde-sdk-java-pro` is delivered privately
and is not — and must never be — promoted to Central.

Production-grade SDK features — fluent producer with batching, causal
context propagation, consumer-side reorder buffer, lifecycle API,
aggregation runtime — live in the proprietary
**`io.onde:onde-sdk-java-pro`** module bundled with commercial Onde
licenses. The adapters in this proprietary repo are permitted to depend on
`onde-sdk-java-pro` when a future adapter needs those features; add
the dependency explicitly per-module rather than promoting it via the
parent's `dependencyManagement` so the choice stays auditable.

```xml
<!-- Apache 2.0 core (already wired; pulled in by postgres-cdc and s3-sink) -->
<dependency>
    <groupId>io.onde</groupId>
    <artifactId>onde-sdk-java-core</artifactId>
</dependency>

<!-- Proprietary pro (NOT currently wired — opt-in per adapter as needed) -->
<dependency>
    <groupId>io.onde</groupId>
    <artifactId>onde-sdk-java-pro</artifactId>
    <version>0.1.0-SNAPSHOT</version>  <!-- not yet versioned via the parent -->
</dependency>
```

License compatibility: proprietary commercial → Apache 2.0 is one-way
compatible (Apache 2.0 grants are sufficient for any downstream license),
and proprietary adapters consuming proprietary `onde-sdk-java-pro` is
internally consistent — both are commercial Aryamind code.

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
- **`onde-adapters` (this repo, proprietary commercial)** — adapter framework
- `onde-witness` (proprietary commercial) — proof-generation service that consumes
  these adapters at runtime

## History

Originally these four modules lived as `connect-core`,
`connect-postgres-cdc`, `connect-kafka-bridge`, `connect-s3-sink` in
`onde-connect`. Audit D7-CRIT-1 flagged the mismatch between that
content and the spec v2.3 definition of "Onde Connect" (cross-org
protocol). On 2026-05-02 the adapter content was relocated to this
repository under `io.onde.adapters.*` and `onde-connect` was emptied
out and re-populated with the cross-org placeholder structure.
