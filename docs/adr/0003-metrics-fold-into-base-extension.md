# ADR-0003: fold Micrometer metrics into the base extension

Status: accepted (2026-12-19)
Context: spec #42 (fold Micrometer metrics into the base extension with an optional Micrometer dependency)

## Context

Lock metrics were delivered by a separate opt-in extension pair (`quarkus-distributed-lock-metrics` and its deployment artifact). That layout had two costs. First, an application developer who already used the base `quarkus-distributed-lock` extension and Quarkus Micrometer still had to discover and add a second distributed-lock artifact to get lock metrics, even though Micrometer was already on the classpath. Second, the separate extension declared a non-optional dependency on `io.quarkus:quarkus-micrometer`, so adding it always pulled Micrometer in — while an application using only the base extension should not be forced to carry Micrometer at all. Metrics are an optional observability integration on the Lock Listener extension point, and the base extension is the single entry point for Lock Registries, Lock Keys, leases, and the listener.

## Decision

Fold Micrometer metrics into the base extension:

- The base runtime module carries the Micrometer Lock Listener and its `quarkus.lock.metrics` runtime configuration; the base deployment module carries the conditional registration build step.
- The base runtime POM declares `io.quarkus:quarkus-micrometer` as **optional**: it is available to compile and test the integration, but it is not transitively added to consumers — applications without Micrometer get no transitive Micrometer dependency, and locking, Renewal, Lease Loss, Wait Timeout, and Skip behavior remain unchanged.
- Build-time registration checks Quarkus's build-time metrics capability (`MetricsCapabilityBuildItem`, `MetricsFactory.MICROMETER`) and registers the listener only when it is present — any extension that provides a `MeterRegistry` activates metrics, not a hard-coded exporter. Without the capability no listener bean is registered.
- The separate `distributed-lock-metrics` Quarkus feature was removed; the base extension keeps its existing feature identity. Metrics are conditional wiring inside one feature, not a second feature.
- The former `quarkus-distributed-lock-metrics` and `quarkus-distributed-lock-metrics-deployment` artifacts were removed from the Maven reactor and their module directories deleted. Meter names, tags, meanings, and export options are unchanged, and `quarkus.lock.metrics.enabled` (default `true`) remains the runtime switch for turning recording off.

Rejected alternatives: keep the separate opt-in metrics module — it preserves the discovery cost for applications that already have Micrometer and forces a non-optional Micrometer dependency on anyone who adopts it. Publish deprecated compatibility alias artifacts for the old coordinates — it would keep two supported ways to obtain lock metrics and perpetuate the split extension identity this ADR removes; not worth it on an experimental snapshot line.

## Consequences

+ Single feature identity: one artifact, one lifecycle for locking and its built-in observability; applications with any `MeterRegistry` get lock meters automatically, and existing meter names and meanings keep dashboards and alerts working.
+ Consumers without Micrometer lose nothing: no transitive Micrometer dependency, clean build and startup, unchanged locking behavior.
− Breaking change on the experimental snapshot line: the `quarkus-distributed-lock-metrics[-deployment]` artifacts are gone; upgrading applications remove the old dependency and rely on their existing Micrometer setup. No migration shim is provided beyond this documentation (README, AGENTS.md, design.md §7/§8).
− The base extension now declares an optional dependency on `quarkus-micrometer`, which brings the third-party Micrometer library onto the module's own compile/test classpath — an accepted exception to "core stays free of third-party dependencies" (design.md §8); the optionality is what keeps consumers clean.
