package io.quarkiverse.lock.metrics.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.lock.AcquisitionOutcome;
import io.quarkiverse.lock.DistributedLock;
import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.LockToken;
import io.quarkiverse.lock.RenewalOutcome;
import io.smallrye.mutiny.Uni;

/**
 * Maps every Lock Listener event onto the spec'd meters, using a {@link SimpleMeterRegistry} so no Quarkus container is
 * involved. The gauge is bound to the registry's own active-keys view and must track it.
 */
class MicrometerLockListenerTest {

    private static final String REGISTRY = "test";
    private static final String BACKEND = "fake";

    private SimpleMeterRegistry meters;
    private StubRegistry registry;
    private MicrometerLockListener listener;

    @BeforeEach
    void setUp() {
        meters = new SimpleMeterRegistry();
        registry = new StubRegistry(REGISTRY);
        listener = new MicrometerLockListener(meters, () -> true, name -> registry);
    }

    private LockToken token(long fencing) {
        return new LockToken("k", "owner-1", fencing, Instant.now());
    }

    @Test
    void acquiredAcquisitionCountsAndRecordsTheWait() {
        listener.acquisition(REGISTRY, BACKEND, "k", Duration.ofMillis(250), AcquisitionOutcome.ACQUIRED, token(1));

        assertThat(counter("lock.acquisitions", "outcome", "acquired").count()).isEqualTo(1);
        Timer wait = timer("lock.acquire.wait");
        assertThat(wait.count()).isEqualTo(1);
        assertThat(wait.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(250);
    }

    @Test
    void timedOutAcquisitionCountsButDoesNotRecordAWait() {
        listener.acquisition(REGISTRY, BACKEND, "k", Duration.ofSeconds(1), AcquisitionOutcome.WAIT_TIMEOUT, null);

        assertThat(counter("lock.acquisitions", "outcome", "wait_timeout").count()).isEqualTo(1);
        // the wait timer only measures successful acquisitions: nothing was held, so no hold either
        assertThat(meter("lock.acquire.wait")).as("lock.acquire.wait").isNull();
    }

    @Test
    void failedAcquisitionCountsButDoesNotRecordAWait() {
        listener.acquisition(REGISTRY, BACKEND, "k", Duration.ofMillis(10), AcquisitionOutcome.ERROR, null);

        assertThat(counter("lock.acquisitions", "outcome", "error").count()).isEqualTo(1);
        assertThat(meter("lock.acquire.wait")).as("lock.acquire.wait").isNull();
    }

    @Test
    void skipFeedsTheAcquisitionCounterWithASkippedOutcome() {
        listener.skip(REGISTRY, BACKEND, "k");

        assertThat(counter("lock.acquisitions", "outcome", "skipped").count()).isEqualTo(1);
    }

    @Test
    void releaseRecordsTheHoldDuration() {
        listener.release(REGISTRY, BACKEND, "k", Duration.ofMillis(500));

        Timer hold = timer("lock.hold");
        assertThat(hold.count()).isEqualTo(1);
        assertThat(hold.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(500);
    }

    @Test
    void renewalsCountByOutcome() {
        listener.renewal(REGISTRY, BACKEND, "k", RenewalOutcome.SUCCESS);
        listener.renewal(REGISTRY, BACKEND, "k", RenewalOutcome.FAILURE);
        listener.renewal(REGISTRY, BACKEND, "k", RenewalOutcome.SUCCESS);

        assertThat(counter("lock.renewals", "outcome", "success").count()).isEqualTo(2);
        assertThat(counter("lock.renewals", "outcome", "failure").count()).isEqualTo(1);
    }

    @Test
    void leaseLossCounts() {
        listener.leaseLoss(REGISTRY, BACKEND, token(7));

        assertThat(counter("lock.lease.loss").count()).isEqualTo(1);
    }

    @Test
    void activeKeysGaugeIsBoundToTheRegistryView() {
        // the gauge is bound on the first event for the registry
        listener.release(REGISTRY, BACKEND, "k", Duration.ofMillis(1));
        Gauge gauge = gauge("lock.active.keys");

        assertThat(gauge.value()).isEqualTo(0);
        registry.activeKeys.set(3);
        assertThat(gauge.value()).isEqualTo(3);
        registry.activeKeys.set(0);
        assertThat(gauge.value()).isEqualTo(0);
    }

    @Test
    void metersAreTaggedPerRegistryAndBackendButNeverPerKey() {
        listener.acquisition(REGISTRY, BACKEND, "k1", Duration.ofMillis(5), AcquisitionOutcome.ACQUIRED, token(1));
        listener.release(REGISTRY, BACKEND, "k1", Duration.ofMillis(5));
        listener.renewal(REGISTRY, BACKEND, "k1", RenewalOutcome.SUCCESS);
        listener.leaseLoss(REGISTRY, BACKEND, token(2));
        listener.skip(REGISTRY, BACKEND, "k1");

        assertThat(meters.getMeters()).isNotEmpty();
        for (Meter meter : meters.getMeters()) {
            Set<String> keys = meter.getId().getTags().stream().map(Tag::getKey).collect(Collectors.toSet());
            // the lock key is never a tag: cardinality stays bounded by registries and backends
            assertThat(keys).doesNotContain("key");
            // exactly the spec'd tags per meter name, nothing else
            if (meter.getId().getName().equals("lock.acquisitions") || meter.getId().getName().equals("lock.renewals")) {
                assertThat(keys).containsExactlyInAnyOrder("registry", "backend", "outcome");
            } else {
                assertThat(keys).containsExactlyInAnyOrder("registry", "backend");
            }
            assertThat(meter.getId().getTag("registry")).isEqualTo(REGISTRY);
            assertThat(meter.getId().getTag("backend")).isEqualTo(BACKEND);
        }
    }

    @Test
    void eventsForDifferentRegistriesDoNotMix() {
        StubRegistry other = new StubRegistry("other");
        MicrometerLockListener both = new MicrometerLockListener(meters, () -> true,
                name -> name.equals("other") ? other : registry);
        both.acquisition(REGISTRY, BACKEND, "k", Duration.ZERO, AcquisitionOutcome.ACQUIRED, token(1));
        both.acquisition("other", "nats", "k", Duration.ZERO, AcquisitionOutcome.ACQUIRED, token(1));

        assertThat(counter("lock.acquisitions", "registry", REGISTRY, "backend", BACKEND, "outcome", "acquired").count())
                .isEqualTo(1);
        assertThat(counter("lock.acquisitions", "registry", "other", "backend", "nats", "outcome", "acquired").count())
                .isEqualTo(1);
    }

    @Test
    void disabledListenerRegistersNoMeters() {
        MicrometerLockListener off = new MicrometerLockListener(meters, () -> false, name -> registry);
        off.acquisition(REGISTRY, BACKEND, "k", Duration.ZERO, AcquisitionOutcome.ACQUIRED, token(1));
        off.release(REGISTRY, BACKEND, "k", Duration.ofMillis(1));
        off.renewal(REGISTRY, BACKEND, "k", RenewalOutcome.SUCCESS);
        off.leaseLoss(REGISTRY, BACKEND, token(1));
        off.skip(REGISTRY, BACKEND, "k");

        assertThat(meters.getMeters()).isEmpty();
    }

    private Counter counter(String name, String... tags) {
        Meter m = meter(name, tags);
        assertThat(m).as("counter " + name).isInstanceOf(Counter.class);
        return (Counter) m;
    }

    private Timer timer(String name) {
        Meter m = meter(name);
        assertThat(m).as(name).isInstanceOf(Timer.class);
        return (Timer) m;
    }

    private Gauge gauge(String name) {
        Meter m = meter(name);
        assertThat(m).as(name).isInstanceOf(Gauge.class);
        return (Gauge) m;
    }

    /** The meter with the given name and all of the given tags; {@code null} when there is none. */
    private Meter meter(String name, String... tags) {
        List<Tag> wanted = new ArrayList<>();
        for (int i = 0; i < tags.length; i += 2) {
            wanted.add(Tag.of(tags[i], tags[i + 1]));
        }
        return meters.getMeters().stream()
                .filter(m -> m.getId().getName().equals(name))
                .filter(m -> m.getId().getTags().containsAll(wanted))
                .findFirst()
                .orElse(null);
    }

    /** A registry whose active-keys view the test can move. */
    private static final class StubRegistry implements LockRegistry {

        private final String name;
        final AtomicInteger activeKeys = new AtomicInteger();

        private StubRegistry(String name) {
            this.name = name;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public String backendType() {
            return BACKEND;
        }

        @Override
        public Duration defaultWait() {
            return Duration.ofSeconds(1);
        }

        @Override
        public int activeKeys() {
            return activeKeys.get();
        }

        @Override
        public <T> T executeLocked(String key, java.util.concurrent.Callable<T> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T executeLocked(String key, Duration wait, java.util.concurrent.Callable<T> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void runLocked(String key, Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void runLocked(String key, Duration wait, Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> java.util.Optional<T> tryExecuteLocked(String key, Duration wait, java.util.concurrent.Callable<T> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> Uni<T> executeLockedAsync(String key, java.util.function.Supplier<Uni<T>> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> Uni<T> executeLockedAsync(String key, Duration wait, java.util.function.Supplier<Uni<T>> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public DistributedLock obtain(String key) {
            throw new UnsupportedOperationException();
        }
    }
}
