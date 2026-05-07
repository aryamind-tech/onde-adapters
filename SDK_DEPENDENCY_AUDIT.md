# Adapter SDK Dependency Audit

Per prompt 07.06.1 — produced 2026-05-07. Records which Onde SDK APIs each adapter uses, so the
core/pro split (07.06) can be applied with the correct license boundary in each module.

## Methodology

Static analysis: `grep -hE "^import io\\.onde\\.sdk\\." $(find adapters-*/src -name "*.java")`,
classified per-symbol against the categorization in
[`../onde-sdk-java/SDK_SPLIT_DECISION.md`](../onde-sdk-java/SDK_SPLIT_DECISION.md).

## Per-module audit

The repo has **four** Maven modules: one SPI (`adapters-core`) and three connector modules. The
prompt's "three adapter modules" phrasing maps to the connectors; `adapters-core` is the
`OndeConnector` lifecycle interface, no SDK dep.

### adapters-core

```text
io.onde.sdk imports: NONE
```

Pure SPI module. The single source file is `OndeConnector.java`, the lifecycle interface every
connector implements. No SDK dependency declared, none needed.

### adapters-postgres-cdc

```text
io.onde.sdk imports: NONE
```

- Uses **core (declared, not yet referenced)**: dep on `io.onde:onde-sdk-java-core` declared in
  pom.xml so future producer-side wiring (Debezium → OndeEvent emission) can compile against the
  SDK without another pom edit.
- (no pro dependencies)

**Finding:** the SDK dep is reserved/forward-looking. The current source uses only
`io.onde.adapters.core.OndeConnector` — the implementation that bridges Debezium output onto an
Onde producer chain hasn't been written yet (per `README.md` this repo is "post-v1 parking").
Per the prompt's explicit instruction, *not* refactoring; keeping the dep so the next prompt
that wires the producer logic doesn't need to re-edit the pom.

### adapters-kafka-bridge

```text
io.onde.sdk imports: NONE
```

- (no SDK dependencies — neither core nor pro)
- Uses `io.onde:witness-core` (the EventSource SPI) instead. The kafka bridge is an
  *EventSource* for the Onde Witness server, not an Onde producer client. Witness consumes Kafka
  events and produces .owp proofs externally; the bridge does not directly construct Onde events
  via the SDK.

### adapters-s3-sink

```text
io.onde.sdk imports: NONE
```

- Uses **core (declared, not yet referenced)**: same forward-looking dep as
  `adapters-postgres-cdc`. The current source is a 1-file placeholder.
- (no pro dependencies)

## Findings worth surfacing

1. **No adapter currently imports any `io.onde.sdk.*` symbol.** The dep migration done in 07.06.1
   is therefore a clean rename: `onde-sdk-java` → `onde-sdk-java-core`, with no API impact. There
   is no adapter currently using a moved-to-pro API that would need re-attribution per the
   prompt's "Notes" — this is a forward-clean repo today.

2. **No adapter currently needs `onde-sdk-java-pro`.** The `${onde.sdk.pro.version}` property
   and the `onde-sdk-java-pro` entry in `dependencyManagement` are pre-positioned so when the
   first connector wires real producer-side emission (likely fluent producer / batching from
   pro), it's an opt-in `<dependency>` declaration in that one connector's pom rather than a
   parent-pom change.

3. **Architectural note (no action this prompt):** when the connectors do wire actual emission,
   the natural API would be `io.onde.sdk.pro.producer.EventProducer` (pro). A purely-core
   connector implementation is possible — the connector could hand-build `OndeEvent` records
   via `onde-protocol` primitives — but that is a re-design, not the kind of "fix" this prompt
   sanctions. Captured here as future work for whoever implements connector emission.

## Dependency-direction license check

| from                                                          | to                                              | direction           | verdict |
|---------------------------------------------------------------|-------------------------------------------------|---------------------|---------|
| `onde-adapters` (BUSL/proprietary)                            | `onde-sdk-java-core` (Apache 2.0)               | commercial → Apache | **OK**: Apache 2.0 grants are sufficient for any downstream license. |
| `onde-adapters` (BUSL/proprietary)                            | `onde-sdk-java-pro` (proprietary, not yet wired) | commercial → commercial | **OK**: same-license-tier dependency. |
| any Apache 2.0 module                                          | `onde-sdk-java-pro` (proprietary)               | Apache → commercial | **FORBIDDEN**: not present in current dep tree (verified via `mvn dependency:tree` 2026-05-07). |

Verification command:

```bash
( cd onde-adapters && mvn dependency:tree 2>&1 | grep onde-sdk-java )
# Expected output: only onde-sdk-java-core lines under postgres-cdc and s3-sink modules.
# Forbidden: any line containing the bare "onde-sdk-java" artifactId without the -core/-pro suffix.
```

Run on 2026-05-07 (post-rename): two `io.onde:onde-sdk-java-core:0.1.0-SNAPSHOT:compile` lines
under postgres-cdc and s3-sink; no other matches. Clean.

## Discrepancies between prompt template and current repo state

These are documented for the prompt template's maintainer; no fix made in this turn.

1. **groupId**: the prompt prescribes `<groupId>ma.aryamind.onde</groupId>` for the SDK
   artifacts. The actual published groupId in `onde-sdk-java/pom.xml` (and consumed by
   `onde-cli`, `onde-witness`, etc.) is `io.onde`. Switching the SDK groupId would propagate
   changes across every Onde consumer repo — explicitly out of scope for this prompt. **The
   adapter poms therefore declare `<groupId>io.onde</groupId>`** to match the actual artifact.
   If the canonical groupId should change to `ma.aryamind.onde`, that is a separate, repo-wide
   migration tracked as future work.

2. **STRATEGY_DECISIONS.md**: the prompt's "Spec references" cite this file. It does not exist
   in `/home/othman/projects/`. The functionally equivalent decision record is
   [`../onde-sdk-java/SDK_SPLIT_DECISION.md`](../onde-sdk-java/SDK_SPLIT_DECISION.md), produced
   in prompt 07.06. Treated as authoritative for license boundaries.

3. **Module count**: the prompt says "three adapter modules"; the repo has **four**
   (`adapters-core` is an SPI module). The audit covers all four — `adapters-core` simply has
   nothing to migrate. Not a blocker, just a count mismatch.

4. **Module name spelling**: prompt uses `adapter-kafka` / `adapter-postgres-cdc` /
   `adapter-s3-sink`; actual modules are `adapters-kafka-bridge` / `adapters-postgres-cdc` /
   `adapters-s3-sink` (plural prefix, and the kafka module is named `-kafka-bridge`). Used
   actual names throughout this audit.
