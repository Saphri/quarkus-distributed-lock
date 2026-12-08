package io.quarkiverse.lock.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.lock.AcquisitionOutcome;
import io.quarkiverse.lock.LockListener;
import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.LockRegistryName;
import io.quarkiverse.lock.LockToken;
import io.quarkiverse.lock.Locked;
import io.quarkiverse.lock.OnTimeout;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.mutiny.Uni;

/**
 * Skip is emitted by the Locked Method interceptor, which a registry cannot observe: it needs CDI, so this test lives
 * in the deployment module. It also proves that a {@link LockListener} registered as a CDI bean is discovered and
 * receives ordinary lifecycle events from the default registry, and that every event carries the identity of its
 * registry (name plus backend type).
 */
class LockListenerSkipTest {

    // every event carries the identity of its registry: "<default>" is the default registry, in-memory its backend
    private static final String IDENTITY = LockRegistryName.DEFAULT + "/in-memory";
    private static final String SYNC_ACQUIRED = IDENTITY + ":skip-sync:" + AcquisitionOutcome.ACQUIRED;
    private static final String ASYNC_ACQUIRED = IDENTITY + ":skip-async:" + AcquisitionOutcome.ACQUIRED;

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Service.class, RecordingListener.class));

    @Inject
    Service service;

    @Inject
    LockRegistry locks;

    @Inject
    RecordingListener listener;

    @ApplicationScoped
    public static class Service {

        final List<String> calls = new CopyOnWriteArrayList<>();

        @Locked(value = "skip-sync", waitTimeout = "100ms", onTimeout = OnTimeout.SKIP)
        public void sync() {
            calls.add("sync");
        }

        @Locked(value = "skip-async", waitTimeout = "100ms", onTimeout = OnTimeout.SKIP)
        public Uni<Void> async() {
            calls.add("async");
            return Uni.createFrom().voidItem();
        }

        public List<String> calls() {
            return calls;
        }
    }

    @ApplicationScoped
    public static class RecordingListener implements LockListener {

        private final List<String> acquisitions = new CopyOnWriteArrayList<>();
        private final List<String> releases = new CopyOnWriteArrayList<>();
        private final List<String> skips = new CopyOnWriteArrayList<>();

        @Override
        public void acquisition(String registry, String backend, String key, Duration waitDuration,
                AcquisitionOutcome outcome, LockToken token) {
            acquisitions.add(identity(registry, backend) + ":" + key + ":" + outcome);
        }

        @Override
        public void release(String registry, String backend, String key, Duration holdDuration) {
            releases.add(identity(registry, backend) + ":" + key);
        }

        @Override
        public void skip(String registry, String backend, String key) {
            skips.add(identity(registry, backend) + ":" + key);
        }

        private static String identity(String registry, String backend) {
            return registry + "/" + backend;
        }

        // accessor methods: the injected reference is a client proxy, which only delegates method calls
        public List<String> acquisitions() {
            return acquisitions;
        }

        public List<String> releases() {
            return releases;
        }

        public List<String> skips() {
            return skips;
        }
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

    private static int count(List<String> values, String value) {
        int n = 0;
        for (String v : values) {
            if (v.equals(value)) {
                n++;
            }
        }
        return n;
    }

    @Test
    void skippedSyncMethodFiresSkipAndNothingElse() throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        Thread t = hold("skip-sync", held, done);
        try {
            // the background thread's own acquisition is already recorded; assert deltas around the skipped attempt
            int skips = count(listener.skips(), IDENTITY + ":skip-sync");
            int acquired = count(listener.acquisitions(), SYNC_ACQUIRED);
            int released = count(listener.releases(), IDENTITY + ":skip-sync");
            service.sync();
            assertThat(service.calls()).doesNotContain("sync");
            // the skipped attempt is reported as a Skip and nothing else
            assertThat(count(listener.skips(), IDENTITY + ":skip-sync")).isEqualTo(skips + 1);
            assertThat(count(listener.acquisitions(), SYNC_ACQUIRED)).isEqualTo(acquired);
            assertThat(count(listener.releases(), IDENTITY + ":skip-sync")).isEqualTo(released);
        } finally {
            done.countDown();
            t.join(5000);
        }

        // when the key is free the method runs and no further Skip fires
        int skips = count(listener.skips(), IDENTITY + ":skip-sync");
        int acquired = count(listener.acquisitions(), SYNC_ACQUIRED);
        int released = count(listener.releases(), IDENTITY + ":skip-sync");
        service.sync();
        assertThat(service.calls()).contains("sync");
        assertThat(count(listener.skips(), IDENTITY + ":skip-sync")).isEqualTo(skips);
        // the CDI-registered listener also sees ordinary lifecycle events from this run
        assertThat(count(listener.acquisitions(), SYNC_ACQUIRED)).isEqualTo(acquired + 1);
        assertThat(count(listener.releases(), IDENTITY + ":skip-sync")).isEqualTo(released + 1);
    }

    @Test
    void skippedAsyncMethodFiresSkip() throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        Thread t = hold("skip-async", held, done);
        try {
            int skips = count(listener.skips(), IDENTITY + ":skip-async");
            int acquired = count(listener.acquisitions(), ASYNC_ACQUIRED);
            assertThat(service.async().await().atMost(Duration.ofSeconds(5))).isNull();
            assertThat(service.calls()).doesNotContain("async");
            assertThat(count(listener.skips(), IDENTITY + ":skip-async")).isEqualTo(skips + 1);
            assertThat(count(listener.acquisitions(), ASYNC_ACQUIRED)).isEqualTo(acquired);
        } finally {
            done.countDown();
            t.join(5000);
        }

        int skips = count(listener.skips(), IDENTITY + ":skip-async");
        int acquired = count(listener.acquisitions(), ASYNC_ACQUIRED);
        service.async().await().atMost(Duration.ofSeconds(5));
        assertThat(service.calls()).contains("async");
        assertThat(count(listener.skips(), IDENTITY + ":skip-async")).isEqualTo(skips);
        assertThat(count(listener.acquisitions(), ASYNC_ACQUIRED)).isEqualTo(acquired + 1);
    }
}
