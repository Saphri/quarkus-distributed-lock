# Quarkus Distributed Lock

Distributed locks for Quarkus with pluggable backends. It ships an in-JVM default and a NATS JetStream KV backend. The design is in [docs/design.md](docs/design.md), and the NATS spike behind the protocol is in [docs/spike-nats.md](docs/spike-nats.md).

Status: experimental.

## Supported Quarkus lines

`main` targets Quarkus 4 and JDK 21 or newer. The `3.40.x` maintenance branch targets Quarkus 3.40 and JDK 17, and is maintained through March 31, 2027. After that, the planned LTS maintenance target is Quarkus 4.2.x; this follows the upstream plan and is subject to verification. Each line uses its Quarkus BOM to manage platform and Jackson versions; do not pin Jackson independently. CI builds each branch with its matching JDK and runs native validation on both lines. New features target `main`; bug and security fixes are eligible for backport to `3.40.x`.

## Releases

Releases are published to [GitHub Packages](https://github.com/Saphri/quarkus-distributed-lock/packages) and [GitHub Releases](https://github.com/Saphri/quarkus-distributed-lock/releases). GitHub Packages requires authentication even for public packages.

| Release line | Branch | Version | Quarkus | Java |
|---|---|---|---|---|
| 4.x | `main` | `4.x.y` | 4.x | 21 or newer |
| 3.40.x | `3.40.x` | `3.40.z` | 3.40.x | 17 or newer |

### Consuming from GitHub Packages

Add the repository to the consuming project's `pom.xml`:

```xml
<repositories>
  <repository>
    <id>github</id>
    <url>https://maven.pkg.github.com/Saphri/quarkus-distributed-lock</url>
  </repository>
</repositories>

<dependency>
  <groupId>io.quarkiverse.lock</groupId>
  <artifactId>quarkus-distributed-lock</artifactId>
  <version>4.0.0</version>
</dependency>
```

Use `quarkus-distributed-lock-nats` as well for the NATS backend.

Authenticate in `~/.m2/settings.xml` with a GitHub token that has the `read:packages` scope:

```xml
<settings>
  <servers>
    <server>
      <id>github</id>
      <username>YOUR_GITHUB_USERNAME</username>
      <password>${env.GITHUB_PACKAGES_TOKEN}</password>
      <repositoryOrigins>
        <repositoryOrigin>https://maven.pkg.github.com</repositoryOrigin>
      </repositoryOrigins>
    </server>
  </servers>
</settings>
```

### Publishing a release

Release from `main` or `3.40.x` with the `Release` workflow, either from Actions or the GitHub CLI:

```shell
gh workflow run release.yml --ref main -f version=4.0.0 -f dry_run=true
gh workflow run release.yml --ref 3.40.x -f version=3.40.0 -f dry_run=true
```

`dry_run` defaults to `true`. A dry run validates the version, waits for the latest `Build` run for the branch commit to succeed, builds and tests the versioned source, and publishes nothing. Set `dry_run=false` to publish the parent and extension modules to GitHub Packages, push the `vX.Y.Z` tag, and create the GitHub Release. Release commits exist only on the tag; `main` and `3.40.x` stay at `999-SNAPSHOT`.

## Modules

| Artifact | What it is |
|---|---|
| `io.quarkiverse.lock:quarkus-distributed-lock` | `LockRegistry` API, `@Locked` interceptor, SPI, in-JVM backend (`in-memory`), Micrometer metrics via a Lock Listener (activates with any `MeterRegistry`; see [Metrics](#metrics)) |
| `io.quarkiverse.lock:quarkus-distributed-lock-nats` | NATS JetStream KV backend (`nats`), on top of `quarkus-nats-jetstream-client` |

## Usage

```java
@Inject LockRegistry locks;

String r = locks.executeLocked("someLockKey", () -> someExclusiveResourceCall());   // default wait from config
locks.runLocked("someLockKey", Duration.ofSeconds(5), () -> doSomething());
Optional<String> maybe = locks.tryExecuteLocked("someLockKey", Duration.ZERO, () -> "ran"); // skip if busy
Uni<String> u = locks.executeLockedAsync("someLockKey", () -> client.callAsync());   // released when the Uni terminates
```

```java
@Locked(value = "invoice-{id}", waitTimeout = "10s")
public void bill(@LockKey("id") long id) { ... }

@Locked(value = "nightly-report", waitTimeout = "0s", onTimeout = OnTimeout.SKIP, registry = "jobs")
@Scheduled(cron = "0 0 2 * * ?")
void report() { ... }
```

Every call follows one rule: entering acquires the lock or waits for it, and exiting (return, throw, or `Uni` termination) releases it.

- On timeout the call throws `LockTimeoutException`. `tryExecuteLocked` returns `Optional.empty()` instead, and `OnTimeout.SKIP` skips the method.
- The task's exceptions are rethrown unchanged. Checked exceptions are wrapped in `LockedExecutionException`.
- Locks are reentrant per thread. Async acquisitions are not reentrant.
- Blocking calls throw on an event-loop thread; use `executeLockedAsync` or a `Uni`-returning `@Locked` method there.
- `@Locked` keys and their `{placeholders}`, `waitTimeout` and `onTimeout` are validated at build time.
- The low-level API is `locks.obtain(key)`, which returns a `java.util.concurrent.locks.Lock` with `tryLock(Duration)`, `token()` and `isHeldByCurrentThread()`.

### Leases and fencing

A backend lock is a lease that the extension renews in the background every third of the lease. If a holder stops renewing, for example because it crashed, the lock frees up after the lease. If a renewal fails, the lease is marked lost: `isHeldByCurrentThread()` turns false and a `LockLostEvent` CDI event fires.

Code already inside the critical section keeps running, so a lease alone does not make a resource safe. Pass `lock.token().get().fencing()` to the protected resource and have it reject writes that carry a lower token than the highest it has seen. Set `quarkus.lock.fail-on-lost-lease=true` to make the release throw `LockLostException`.

## Configuration

```properties
quarkus.lock.type=nats                  # backend of the default registry and default for named ones; in-memory if absent
quarkus.lock.wait-timeout=30s           # default wait (no "forever"; 0s = single attempt)
quarkus.lock.fail-on-lost-lease=false
quarkus.lock.jobs.type=nats             # named registry "jobs"; inherits from quarkus.lock.* when not set
quarkus.lock.jobs.wait-timeout=0s

# NATS backend: quarkus.lock.nats.* for the default registry (and defaults), quarkus.lock."name".nats.* per registry
quarkus.lock.nats.lease=30s             # = bucket max age; whole seconds
quarkus.lock.nats.replicas=3            # when the bucket is created
quarkus.lock.nats.storage=file          # file | memory
quarkus.lock.nats.datasource=default    # quarkus-nats-jetstream-client datasource
quarkus.lock.jobs.nats.bucket=locks_jobs  # defaults: "locks" / "locks_<registry>"
quarkus.lock.jobs.nats.lease=10s
```

Inject a named registry with `@Inject @LockRegistryName("jobs") LockRegistry jobs;`.

## NATS backend

There is one KV bucket per registry, with `history=1` and `max_age` equal to the lease. Limit markers are turned on when the server is NATS 2.11 or newer.

| Operation | KV call |
|---|---|
| Acquire | `create(key)`. The revision is the fencing token. |
| Renew | `update(key, rev)`. This resets the age on the server. |
| Release | `delete(key, rev)` |
| Crash | No renewals, so the server ages the key out. No client clocks are involved. |

Waiters are woken by a bucket watcher on deletes and, with limit markers, on age-outs. They also poll with a 100ms to 1s backoff.

At startup the extension creates the bucket if it is missing. Startup fails if an existing bucket has a different max age than the configured lease.

## Metrics

Metrics are built into the base extension as a Lock Listener against Micrometer. They activate automatically at build time whenever a `MeterRegistry` is present in the application — from `quarkus-micrometer` directly or via a registry or bridge extension — and are completely inert otherwise: no transitive Micrometer dependency for applications without it, no build failure, no warning spam. Set `quarkus.lock.metrics.enabled=false` (default `true`) to turn lock metrics off at runtime without removing Micrometer.

Export is your choice, and a registry extension or the OpenTelemetry bridge is required for export:

- **Prometheus**: add `io.quarkus:quarkus-micrometer-registry-prometheus` and scrape `/q/metrics`.
- **OTLP**: add `io.quarkus:quarkus-micrometer-opentelemetry`, which exports the Micrometer API via the OpenTelemetry SDK.

When a metrics backend is present, the lock meters appear on the Dev UI Observability dashboard for free.

| Meter | Type | Tags | Meaning |
|---|---|---|---|
| `lock.acquisitions` | counter | `registry`, `backend`, `outcome` | acquisition outcomes: `acquired`, `wait_timeout`, `error`, `skipped`; reentrant re-acquisitions count as `acquired` |
| `lock.acquire.wait` | timer | `registry`, `backend` | wait time of successful acquisitions only; a timed-out acquisition's wait is the configured Wait Timeout, carried by the counter |
| `lock.hold` | timer | `registry`, `backend` | acquire to release duration; the key signal for right-sizing the Lease |
| `lock.lease.loss` | counter | `registry`, `backend` | Leases lost before their Owner released them |
| `lock.renewals` | counter | `registry`, `backend`, `outcome` | Renewal outcomes: `success` \| `failure` |
| `lock.active.keys` | gauge | `registry`, `backend` | Lock Keys with live local state in the registry (held or waited on) |

Tags are bounded to `registry`, `backend` and — where listed — `outcome`. A meter never carries the Lock Key.

The outcomes are not exclusive: a Skipped `@Locked(onTimeout = SKIP)` invocation increments both `lock.acquisitions{outcome=wait_timeout}` (the registry observes the Wait Timeout deadline) and `lock.acquisitions{outcome=skipped}` (the interceptor observes the Skip), so for SKIP methods `skipped` ⊆ `wait_timeout`.

## Building

Use JDK 21 or newer on `main` (Quarkus 4) and JDK 17 on `3.40.x` (Quarkus 3.40). The full reactor build includes the consuming-app integration tests and needs Docker for dev services. Native validation runs on both lines with the same JDK policy and needs GraalVM/container build support.

```shell
./mvnw -B clean install -Dno-format             # full reactor, including dev-services tests
./mvnw -B install -Dnative -Dquarkus.native.container-build -Dnative.surefire.skip  # native validation
./mvnw -f spike/pom.xml test                    # the NATS spike
```
