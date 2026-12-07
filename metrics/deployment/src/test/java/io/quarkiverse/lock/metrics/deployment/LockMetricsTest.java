package io.quarkiverse.lock.metrics.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.LockRegistryName;
import io.quarkiverse.lock.Locked;
import io.quarkiverse.lock.OnTimeout;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * Runs real locked executions against the in-memory backend with Micrometer (and its Prometheus registry) active, and
 * asserts the spec'd meters, their tags and their values. Meters accumulate across test methods, so every assertion
 * takes a delta around the action it verifies.
 */
class LockMetricsTest {

    private static final String REGISTRY = LockRegistryName.DEFAULT;
    private static final String BACKEND = "in-memory";

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Service.class));

    @Inject
    MeterRegistry meterRegistry;

    @Inject
    LockRegistry locks;

    @Inject
    Service service;

    @ApplicationScoped
    public static class Service {

        // build-time known and never touched: its gauge must exist from startup with a value of zero
        @Inject
        @LockRegistryName("idle")
        LockRegistry idle;

        @Locked(value = "metrics-skip", waitTimeout = "100ms", onTimeout = OnTimeout.SKIP)
        public void job() {
        }
    }

    @Test
    void lockedExecutionCountsAcquisitionWaitAndHold() throws InterruptedException {
        double acquiredBefore = counterValue("lock.acquisitions", "outcome", "acquired");
        long waitBefore = timerCount("lock.acquire.wait");
        long holdBefore = timerCount("lock.hold");
        double holdTotalBefore = timerTotal("lock.hold");

        locks.runLocked("metrics-key", () -> sleep(20));

        assertThat(counterValue("lock.acquisitions", "outcome", "acquired")).isEqualTo(acquiredBefore + 1);
        assertThat(timerCount("lock.acquire.wait")).isEqualTo(waitBefore + 1);
        assertThat(timerCount("lock.hold")).isEqualTo(holdBefore + 1);
        // the hold spans the whole task, so it must be non-trivially long
        assertThat(timerTotal("lock.hold") - holdTotalBefore).isGreaterThan(0.015);
    }

    @Test
    void timedOutAcquisitionCountsButRecordsNoWaitOrHold() throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        Thread t = hold("metrics-timeout", held, done);
        try {
            double timeoutBefore = counterValue("lock.acquisitions", "outcome", "wait_timeout");
            long waitBefore = timerCount("lock.acquire.wait");
            long holdBefore = timerCount("lock.hold");

            assertThat(locks.tryExecuteLocked("metrics-timeout", Duration.ofMillis(50), () -> "ran")).isEmpty();

            assertThat(counterValue("lock.acquisitions", "outcome", "wait_timeout")).isEqualTo(timeoutBefore + 1);
            // a timed-out acquisition never held the lock: no wait sample, no hold sample for it
            assertThat(timerCount("lock.acquire.wait")).isEqualTo(waitBefore);
            assertThat(timerCount("lock.hold")).isEqualTo(holdBefore);
        } finally {
            done.countDown();
            t.join(5000);
        }
    }

    @Test
    void skippedLockedMethodCountsAsASkippedAcquisition() throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        Thread t = hold("metrics-skip", held, done);
        try {
            double skippedBefore = counterValue("lock.acquisitions", "outcome", "skipped");

            service.job(); // the lock is held elsewhere: the method body is Skipped, nothing is thrown

            assertThat(counterValue("lock.acquisitions", "outcome", "skipped")).isEqualTo(skippedBefore + 1);
        } finally {
            done.countDown();
            t.join(5000);
        }
    }

    @Test
    void activeKeysGaugeOfAnIdleRegistryExistsFromStartup() {
        // no test ever touches the "idle" registry, so its gauge is the startup binding and must read zero
        Meter gauge = meter("lock.active.keys", "registry", "idle", "backend", BACKEND);
        assertThat(gauge).as("lock.active.keys{registry=idle}").isInstanceOf(Gauge.class);
        assertThat(((Gauge) gauge).value()).isEqualTo(0);
    }

    @Test
    void lockMetersNeverCarryALockKeyTag() {
        // several distinct keys: if a key leaked into the tags, cardinality would grow with it
        locks.runLocked("card-1", () -> { });
        locks.runLocked("card-2", () -> { });
        locks.runLocked("card-3", () -> { });

        List<Meter> lockMeters = meterRegistry.getMeters().stream()
                .filter(m -> m.getId().getName().startsWith("lock."))
                .collect(Collectors.toList());
        assertThat(lockMeters).isNotEmpty();
        for (Meter m : lockMeters) {
            Set<String> keys = m.getId().getTags().stream().map(Tag::getKey).collect(Collectors.toSet());
            // the lock key is never a tag: cardinality stays bounded by registries and backends
            assertThat(keys).doesNotContain("key");
            // exactly the spec'd tags per meter name, nothing else
            if (m.getId().getName().equals("lock.acquisitions") || m.getId().getName().equals("lock.renewals")) {
                assertThat(keys).containsExactlyInAnyOrder("registry", "backend", "outcome");
            } else {
                assertThat(keys).containsExactlyInAnyOrder("registry", "backend");
            }
        }
    }

    @Test
    void theGlobalRegistryIsCompositeAndIncludesThePrometheusRegistry() throws Exception {
        assertThat(meterRegistry).isInstanceOf(CompositeMeterRegistry.class);
        assertThat(children((CompositeMeterRegistry) meterRegistry))
                .anySatisfy(child -> assertThat(child).isInstanceOf(PrometheusMeterRegistry.class));
    }

    private Thread hold(String key, CountDownLatch held, CountDownLatch done) {
        Thread t = new Thread(() -> locks.runLocked(key, () -> {
            held.countDown();
            try {
                done.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        t.start();
        try {
            if (!held.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("The background thread never acquired " + key);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        return t;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** The current value of the counter with the given name and tags; zero when it does not exist yet. */
    private double counterValue(String name, String... tags) {
        Meter m = meter(name, tags);
        return m == null ? 0 : ((Counter) m).count();
    }

    /** The current sample count of the timer with the given name and tags; zero when it does not exist yet. */
    private long timerCount(String name, String... tags) {
        Meter m = meter(name, tags);
        return m == null ? 0 : ((Timer) m).count();
    }

    /** The current total of the timer with the given name and tags, in seconds; zero when it does not exist yet. */
    private double timerTotal(String name, String... tags) {
        Meter m = meter(name, tags);
        return m == null ? 0 : ((Timer) m).totalTime(TimeUnit.SECONDS);
    }

    /** The meter with the given name and all of the given tags; {@code null} when there is none. */
    private Meter meter(String name, String... tags) {
        List<Tag> wanted = new ArrayList<>();
        for (int i = 0; i < tags.length; i += 2) {
            wanted.add(Tag.of(tags[i], tags[i + 1]));
        }
        return meterRegistry.getMeters().stream()
                .filter(m -> m.getId().getName().equals(name))
                .filter(m -> m.getId().getTags().containsAll(wanted))
                .findFirst()
                .orElse(null);
    }

    /** The direct children of a composite registry; nested composites are flattened. */
    private List<MeterRegistry> children(CompositeMeterRegistry composite) throws Exception {
        Field f = CompositeMeterRegistry.class.getDeclaredField("registries");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        Set<MeterRegistry> direct = (Set<MeterRegistry>) f.get(composite);
        List<MeterRegistry> all = new ArrayList<>();
        for (MeterRegistry child : direct) {
            if (child instanceof CompositeMeterRegistry nested) {
                all.addAll(children(nested));
            } else {
                all.add(child);
            }
        }
        return all;
    }
}
