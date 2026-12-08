package io.quarkiverse.lock.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.SimpleFormatter;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.quarkiverse.lock.AcquisitionOutcome;
import io.quarkiverse.lock.DistributedLock;
import io.quarkiverse.lock.LockListener;
import io.quarkiverse.lock.LockLostEvent;
import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.LockTimeoutException;
import io.quarkiverse.lock.LockToken;
import io.quarkiverse.lock.RenewalOutcome;
import io.quarkiverse.lock.spi.Capability;
import io.quarkiverse.lock.spi.Lease;
import io.quarkiverse.lock.spi.LockBackend;
import io.quarkus.runtime.BlockingOperationControl;
import io.quarkus.runtime.IOThreadDetector;
import io.smallrye.mutiny.Uni;

/**
 * The lifecycle events observed through the {@link LockListener} seam, against a scripted backend and fake clocks: no
 * Quarkus boot, and no real waiting beyond the renewals of a short lease, which run on a real scheduler.
 */
class LockListenerTest {

    private static final Duration LONG_WAIT = Duration.ofMinutes(1);

    private final AtomicLong clock = new AtomicLong();
    private final FakeBackend backend = new FakeBackend();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    /** Wall clock for lease lifetimes; independent of {@link #clock}, as in production. */
    private final AtomicReference<Instant> wallClock = new AtomicReference<>(Instant.EPOCH);
    private final RecordingListener listener = new RecordingListener();
    private final CompletableFuture<LockLostEvent> lostEvent = new CompletableFuture<>();

    @BeforeAll
    static void noQuarkus() {
        // Quarkus installs its event-loop detectors on boot; without one, every thread may block
        BlockingOperationControl.setIoThreadDetector(new IOThreadDetector[0]);
    }

    @AfterEach
    void shutdown() {
        scheduler.shutdownNow();
    }

    // ------------------------------------------------------------------ acquisition and release

    @Test
    void blockingAcquireAndReleaseFiresAcquiredThenReleased() {
        LockRegistry registry = registry();
        DistributedLock lock = registry.obtain("k");
        lock.lock();
        wallClock.set(wallClock.get().plusMillis(500));
        lock.unlock();

        assertThat(listener.acquisitions).hasSize(1);
        RecordingListener.Acquisition acquired = listener.acquisitions.get(0);
        // every event carries the identity of the registry it belongs to
        assertThat(acquired.registry()).isEqualTo("test");
        assertThat(acquired.backend()).isEqualTo("fake");
        assertThat(acquired.key()).isEqualTo("k");
        assertThat(acquired.outcome()).isEqualTo(AcquisitionOutcome.ACQUIRED);
        // granted on the first attempt and the fake clock did not move: nothing was waited for
        assertThat(acquired.waitDuration()).isZero();
        assertThat(acquired.token().key()).isEqualTo("k");
        assertThat(acquired.token().fencing()).isEqualTo(1);

        assertThat(listener.releases)
                .containsExactly(new RecordingListener.Release("test", "fake", "k", Duration.ofMillis(500)));
        assertThat(listener.renewals).isEmpty();
        assertThat(listener.losses).isEmpty();
        assertThat(listener.skips).isEmpty();
    }

    // ------------------------------------------------------------------ wait timeout

    @Test
    void blockingWaitTimeoutFiresWaitTimeoutWithTheConfiguredWait() {
        backend.taken(Integer.MAX_VALUE);
        LockRegistry registry = registry();
        assertThatThrownBy(() -> registry.executeLocked("k", Duration.ofMillis(250), () -> "never"))
                .isInstanceOf(LockTimeoutException.class)
                .hasNoCause();

        assertThat(listener.acquisitions).hasSize(1);
        RecordingListener.Acquisition timedOut = listener.acquisitions.get(0);
        assertThat(timedOut.registry()).isEqualTo("test");
        assertThat(timedOut.backend()).isEqualTo("fake");
        assertThat(timedOut.key()).isEqualTo("k");
        assertThat(timedOut.outcome()).isEqualTo(AcquisitionOutcome.WAIT_TIMEOUT);
        // the wait ran until the deadline, which the fake clock measures exactly
        assertThat(timedOut.waitDuration()).isEqualTo(Duration.ofMillis(250));
        assertThat(timedOut.token()).isNull();
        assertThat(listener.releases).isEmpty();
    }

    @Test
    void waitTimeoutWithLastBackendErrorStillFiresWaitTimeout() {
        backend.failing(Integer.MAX_VALUE);
        LockRegistry registry = registry();
        assertThatThrownBy(() -> registry.executeLocked("k", Duration.ofMillis(500), () -> "never"))
                .isInstanceOf(LockTimeoutException.class)
                .hasRootCauseMessage("backend unreachable");

        // the backend error stays in the logs, never a different outcome
        assertThat(listener.acquisitions).hasSize(1);
        RecordingListener.Acquisition timedOut = listener.acquisitions.get(0);
        assertThat(timedOut.outcome()).isEqualTo(AcquisitionOutcome.WAIT_TIMEOUT);
        assertThat(timedOut.token()).isNull();
    }

    // ------------------------------------------------------------------ error and reentrancy

    @Test
    void interruptedAcquisitionFiresError() throws Exception {
        LockRegistry registry = registry();
        DistributedLock held = registry.obtain("k");
        held.lock();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                registry.executeLocked("k", LONG_WAIT, () -> "never");
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        waiter.start();
        Thread.sleep(50); // let it park on the local lock
        waiter.interrupt();
        waiter.join(5000);

        assertThat(failure.get())
                .isInstanceOfSatisfying(LockTimeoutException.class,
                        e -> assertThat(e.getCause()).isInstanceOf(InterruptedException.class));
        assertThat(listener.acquisitions).hasSize(2);
        RecordingListener.Acquisition interrupted = listener.acquisitions.get(1);
        assertThat(interrupted.registry()).isEqualTo("test");
        assertThat(interrupted.backend()).isEqualTo("fake");
        assertThat(interrupted.key()).isEqualTo("k");
        assertThat(interrupted.outcome()).isEqualTo(AcquisitionOutcome.ERROR);
        assertThat(interrupted.token()).isNull();
        held.unlock();
    }

    @Test
    void reentrantReacquisitionFiresAcquiredWithZeroWait() {
        LockRegistry registry = registry();
        DistributedLock lock = registry.obtain("k");
        lock.lock();
        wallClock.set(wallClock.get().plusMillis(250));
        registry.executeLocked("k", () -> "nested"); // reentrant on the same thread
        wallClock.set(wallClock.get().plusMillis(250));
        lock.unlock();

        assertThat(listener.acquisitions).hasSize(2);
        RecordingListener.Acquisition first = listener.acquisitions.get(0);
        RecordingListener.Acquisition second = listener.acquisitions.get(1);
        assertThat(first.outcome()).isEqualTo(AcquisitionOutcome.ACQUIRED);
        // the re-acquisition folds in as an ordinary acquisition: it waited for nothing and holds the same lease
        assertThat(second.outcome()).isEqualTo(AcquisitionOutcome.ACQUIRED);
        assertThat(second.waitDuration()).isZero();
        assertThat(second.token()).isEqualTo(first.token());
        // no second backend attempt was made
        assertThat(backend.attempts).isEqualTo(1);

        // only the final exit releases, once, with the full hold duration
        assertThat(listener.releases).hasSize(1);
        assertThat(listener.releases.get(0).hold()).isEqualTo(Duration.ofMillis(500));
    }

    // ------------------------------------------------------------------ async parity

    @Test
    void asyncEmitsTheSameSequenceAsBlocking() {
        LockRegistry registry = registry();
        registry.executeLocked("k", () -> "blocking");
        registry.executeLockedAsync("k", () -> Uni.createFrom().item("async"))
                .await().atMost(Duration.ofSeconds(5));

        assertThat(listener.acquisitions).hasSize(2);
        assertThat(listener.acquisitions)
                .extracting(a -> a.key(), a -> a.outcome())
                .containsExactly(tuple("k", AcquisitionOutcome.ACQUIRED), tuple("k", AcquisitionOutcome.ACQUIRED));
        // the async acquisition got the next fencing token, exactly like the blocking one
        assertThat(listener.acquisitions.get(0).token().fencing()).isEqualTo(1);
        assertThat(listener.acquisitions.get(1).token().fencing()).isEqualTo(2);
        assertThat(listener.releases).extracting(r -> r.key(), r -> r.hold())
                .containsExactly(tuple("k", Duration.ZERO), tuple("k", Duration.ZERO));
    }

    @Test
    void asyncWaitTimeoutFiresWaitTimeout() {
        backend.taken(Integer.MAX_VALUE);
        LockRegistry registry = registry();
        assertThatThrownBy(() -> registry.executeLockedAsync("k", Duration.ofMillis(250), () -> Uni.createFrom().item("never"))
                .await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(LockTimeoutException.class);

        assertThat(listener.acquisitions).hasSize(1);
        RecordingListener.Acquisition timedOut = listener.acquisitions.get(0);
        assertThat(timedOut.outcome()).isEqualTo(AcquisitionOutcome.WAIT_TIMEOUT);
        assertThat(timedOut.waitDuration()).isEqualTo(Duration.ofMillis(250));
        assertThat(timedOut.token()).isNull();
        assertThat(listener.releases).isEmpty();
    }

    @Test
    void asyncWorkerFailureFiresError() {
        backend.nonBlocking = false;
        Executor failingWorker = r -> {
            throw new IllegalStateException("worker down");
        };
        LockRegistryImpl registry = new LockRegistryImpl("test", "fake", backend, "jvm-1", LONG_WAIT, false, scheduler,
                failingWorker, lostEvent::complete, List.of(listener), clock::get, ms -> ms, wallClock::get);
        assertThatThrownBy(() -> registry.executeLockedAsync("k", LONG_WAIT, () -> Uni.createFrom().item("never"))
                .await().atMost(Duration.ofSeconds(5)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("worker down");

        assertThat(listener.acquisitions).hasSize(1);
        RecordingListener.Acquisition failed = listener.acquisitions.get(0);
        assertThat(failed.outcome()).isEqualTo(AcquisitionOutcome.ERROR);
        assertThat(failed.token()).isNull();
        assertThat(listener.releases).isEmpty();
    }

    // ------------------------------------------------------------------ renewal

    @Test
    void renewalSuccessFiresRenewalSuccess() throws InterruptedException {
        backend.leaseMillis = 300;
        LockRegistry registry = registry();
        DistributedLock lock = registry.obtain("k");
        lock.lock();
        awaitUntil(() -> !listener.renewals.isEmpty(), "a renewal event");

        // renewals keep firing on the scheduler thread until release; every one of them is a success
        assertThat(listener.renewals.get(0))
                .isEqualTo(new RecordingListener.Renewal("test", "fake", "k", RenewalOutcome.SUCCESS));
        lock.unlock();
        awaitUntil(() -> listener.releases.size() == 1, "the release event");
        int renewalsAtRelease = listener.renewals.size();
        assertThat(listener.renewals).allMatch(r -> r.outcome() == RenewalOutcome.SUCCESS);
        Thread.sleep(150); // a renewal due after the release must not fire
        assertThat(listener.renewals).hasSize(renewalsAtRelease);
    }

    @Test
    void transientRenewalErrorFiresFailureThenSuccess() throws InterruptedException {
        backend.leaseMillis = 300;
        backend.renewals.add(FakeBackend.unreachable()); // one transient error, then the default renewed()
        LockRegistry registry = registry();
        DistributedLock lock = registry.obtain("k");
        lock.lock();
        awaitUntil(() -> listener.renewals.size() >= 2, "a failed and a successful renewal event");

        assertThat(listener.renewals.get(0))
                .isEqualTo(new RecordingListener.Renewal("test", "fake", "k", RenewalOutcome.FAILURE));
        assertThat(listener.renewals.get(1))
                .isEqualTo(new RecordingListener.Renewal("test", "fake", "k", RenewalOutcome.SUCCESS));
        lock.unlock();
    }

    // ------------------------------------------------------------------ lease loss

    @Test
    void lostLeaseFiresLeaseLossAndStillFiresLockLostEvent() throws InterruptedException {
        backend.leaseMillis = 300;
        backend.renewals.add(FakeBackend.stolen()); // the backend takes the lease away on the first renewal
        LockRegistry registry = registry();
        DistributedLock lock = registry.obtain("k");
        lock.lock();
        awaitUntil(lostEvent::isDone, "the LockLostEvent");

        // the loss is reported as a Lease Loss carrying the token of the lost lease
        assertThat(listener.losses).hasSize(1);
        RecordingListener.LeaseLoss loss = listener.losses.get(0);
        assertThat(loss.registry()).isEqualTo("test");
        assertThat(loss.backend()).isEqualTo("fake");
        assertThat(loss.token().key()).isEqualTo("k");
        assertThat(loss.token().fencing()).isEqualTo(1);
        // and the existing LockLostEvent still fires, unchanged: stolen means no renewal error as cause
        LockLostEvent lost = lostEvent.join();
        assertThat(lost.token().fencing()).isEqualTo(1);
        assertThat(lost.cause()).isNull();

        lock.unlock();
        // a lost lease is never "released": no release event and no backend release call
        assertThat(listener.releases).isEmpty();
        assertThat(backend.released).isEmpty();
    }

    // ------------------------------------------------------------------ containment

    @Test
    void aFailingListenerIsContainedAndLogged() throws InterruptedException {
        LockListener failing = new LockListener() {
            @Override
            public void acquisition(String registry, String backend, String key, Duration waitDuration,
                    AcquisitionOutcome outcome, LockToken token) {
                throw new IllegalStateException("listener boom");
            }
        };
        CapturedLog log = new CapturedLog(LockListeners.class);
        try {
            LockRegistryImpl registry = new LockRegistryImpl("test", "fake", backend, "jvm-1", LONG_WAIT, false, scheduler,
                    Runnable::run, lostEvent::complete, List.of(failing, listener), clock::get, ms -> ms, wallClock::get);

            // the lock lifecycle completes normally and the surviving listener still gets every event
            assertThat(registry.executeLocked("k", () -> "ok")).isEqualTo("ok");
            assertThat(listener.acquisitions).hasSize(1);
            assertThat(listener.releases).hasSize(1);

            Throwable logged = log.await(Level.SEVERE, "Lock listener ");
            assertThat(logged).isInstanceOf(IllegalStateException.class).hasMessage("listener boom");
        } finally {
            log.close();
        }
    }

    // ------------------------------------------------------------------ fixtures

    private LockRegistryImpl registry() {
        return new LockRegistryImpl("test", "fake", backend, "jvm-1", LONG_WAIT, false, scheduler, Runnable::run,
                lostEvent::complete, List.of(listener), clock::get, ms -> ms, wallClock::get);
    }

    /** Captures java.util.logging records of one class's logger; JBoss Logging delegates to JUL outside a container. */
    private static final class CapturedLog extends Handler {

        private final java.util.logging.Logger logger;
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();

        CapturedLog(Class<?> clazz) {
            logger = java.util.logging.Logger.getLogger(clazz.getName());
            logger.addHandler(this);
        }

        /** The first record at {@code level} whose message starts with {@code prefix}; its throwable, for asserting. */
        Throwable await(Level level, String prefix) throws InterruptedException {
            for (int i = 0; i < 500; i++) {
                for (LogRecord r : records) {
                    if (r.getLevel().equals(level) && message(r).startsWith(prefix)) {
                        return r.getThrown();
                    }
                }
                Thread.sleep(10);
            }
            throw new AssertionError("Nothing logged at " + level + " starting with: " + prefix);
        }

        private String message(LogRecord r) {
            return new SimpleFormatter().formatMessage(r);
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    private static void awaitUntil(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for: " + message);
            }
            Thread.sleep(10);
        }
    }

    /** Records every event in order, thread-safely: renewals and lease loss fire on the scheduler thread. */
    private final class RecordingListener implements LockListener {

        record Acquisition(String registry, String backend, String key, Duration waitDuration,
                AcquisitionOutcome outcome, LockToken token) {
        }

        record Release(String registry, String backend, String key, Duration hold) {
        }

        record Renewal(String registry, String backend, String key, RenewalOutcome outcome) {
        }

        record LeaseLoss(String registry, String backend, LockToken token) {
        }

        record Skip(String registry, String backend, String key) {
        }

        final List<Acquisition> acquisitions = new CopyOnWriteArrayList<>();
        final List<Release> releases = new CopyOnWriteArrayList<>();
        final List<Renewal> renewals = new CopyOnWriteArrayList<>();
        final List<LeaseLoss> losses = new CopyOnWriteArrayList<>();
        final List<Skip> skips = new CopyOnWriteArrayList<>();

        @Override
        public void acquisition(String registry, String backend, String key, Duration wait,
                AcquisitionOutcome outcome, LockToken token) {
            acquisitions.add(new Acquisition(registry, backend, key, wait, outcome, token));
        }

        @Override
        public void release(String registry, String backend, String key, Duration hold) {
            releases.add(new Release(registry, backend, key, hold));
        }

        @Override
        public void renewal(String registry, String backend, String key, RenewalOutcome outcome) {
            renewals.add(new Renewal(registry, backend, key, outcome));
        }

        @Override
        public void leaseLoss(String registry, String backend, LockToken token) {
            losses.add(new LeaseLoss(registry, backend, token));
        }

        @Override
        public void skip(String registry, String backend, String key) {
            skips.add(new Skip(registry, backend, key));
        }
    }

    /**
     * Answers {@code tryAcquire} from a script ("taken" or a transient error), granting once it runs out. Leases never
     * expire unless the test sets {@code leaseMillis}; renewals then follow their own script of {@link Renewal}s,
     * renewing once it runs out. Release hints advance the fake clock by their full pause and complete at once.
     */
    private final class FakeBackend implements LockBackend {

        final Deque<Object> script = new ArrayDeque<>();
        final List<String> released = new ArrayList<>();
        final Deque<Renewal> renewals = new ConcurrentLinkedDeque<>();
        volatile long leaseMillis;
        int attempts;
        final AtomicLong fencing = new AtomicLong();
        boolean nonBlocking = true;

        /** One scripted answer to {@code renew}. */
        interface Renewal {
            Optional<Lease> renew(FakeBackend backend, Lease lease);
        }

        static Renewal stolen() {
            return (b, lease) -> Optional.empty();
        }

        static Renewal unreachable() {
            return (b, lease) -> {
                throw new IllegalStateException("backend unreachable");
            };
        }

        static Renewal renewed() {
            return (b, lease) -> Optional.of(b.lease(lease.key(), lease.ownerId()));
        }

        void taken(int times) {
            for (int i = 0; i < times && i < 10_000; i++) {
                script.add("taken");
            }
        }

        void failing(int times) {
            for (int i = 0; i < times && i < 10_000; i++) {
                script.add(new IllegalStateException("backend unreachable"));
            }
        }

        @Override
        public Optional<Lease> tryAcquire(String key, String ownerId) {
            attempts++;
            Object next = script.poll();
            if (next instanceof RuntimeException e) {
                throw e;
            }
            if (next != null) {
                return Optional.empty();
            }
            return Optional.of(lease(key, ownerId));
        }

        @Override
        public Optional<Lease> renew(Lease lease) {
            Renewal next = renewals.poll();
            return (next == null ? renewed() : next).renew(this, lease);
        }

        private Lease lease(String key, String ownerId) {
            Instant expiresAt = leaseMillis > 0 ? wallClock.get().plusMillis(leaseMillis) : Instant.MAX;
            return new Lease(key, ownerId, fencing.incrementAndGet(), expiresAt, null);
        }

        @Override
        public void release(Lease lease) {
            released.add(lease.key());
        }

        @Override
        public Uni<Void> awaitReleaseHint(String key, Duration max) {
            clock.addAndGet(max.toNanos());
            return Uni.createFrom().voidItem();
        }

        @Override
        public Set<Capability> capabilities() {
            return nonBlocking ? EnumSet.of(Capability.NON_BLOCKING) : EnumSet.noneOf(Capability.class);
        }
    }
}
