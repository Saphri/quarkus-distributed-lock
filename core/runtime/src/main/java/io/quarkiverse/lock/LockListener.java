package io.quarkiverse.lock;

import java.time.Duration;

/**
 * Observes the lifecycle of a Lock Registry — acquisition, release, Renewal, Lease Loss and Skip — without coupling the
 * registry or its Lock Backend to any monitoring system. Metrics is one implementation.
 * <p>
 * Every event carries the identity of the Lock Registry it belongs to — its name and the type of its Lock Backend — so
 * a single shared listener can attribute events per registry and backend, for example as tags on meters.
 * <p>
 * Every method is a no-op by default, so an implementation overrides only what it needs. Implementations must be
 * thread-safe: acquisition, release and Skip events fire on the calling thread, Renewal and Lease Loss events fire on
 * the registry's renewal scheduler threads, and events for different keys interleave freely. A listener that throws is
 * contained and logged — it never changes lock behaviour.
 * <p>
 * In a Quarkus application an implementation is registered as a CDI bean (for example
 * {@code @ApplicationScoped}); every Lock Registry of the application observes it. The registry engine also accepts
 * instances directly through its constructor, which keeps the interface usable without a container.
 */
public interface LockListener {

    /**
     * An acquisition attempt ended. Reentrant re-acquisitions count as ordinary acquisitions: they carry a zero wait
     * duration and the token of the lease already held by the thread.
     *
     * @param registry the name of the Lock Registry this event belongs to
     * @param backend the type of the registry's Lock Backend
     * @param key the Lock Key
     * @param waitDuration how long the caller waited for this outcome; zero when nothing was waited for
     * @param outcome the bounded acquisition outcome
     * @param token the Lock Token, including the Fencing Token, when {@code outcome} is {@link AcquisitionOutcome#ACQUIRED};
     *        otherwise {@code null}
     */
    default void acquisition(String registry, String backend, String key, Duration waitDuration,
            AcquisitionOutcome outcome, LockToken token) {
    }

    /**
     * A held lock was released by its Owner. Not fired when the Lease had been lost while held; that is reported as
     * Lease Loss instead.
     *
     * @param registry the name of the Lock Registry this event belongs to
     * @param backend the type of the registry's Lock Backend
     * @param key the Lock Key
     * @param holdDuration acquire-to-release duration, for right-sizing the Lease
     */
    default void release(String registry, String backend, String key, Duration holdDuration) {
    }

    /**
     * A Renewal attempt completed. {@link RenewalOutcome#FAILURE} means a transient backend error that the registry
     * retries; a lease that cannot be renewed in time is reported as Lease Loss instead.
     *
     * @param registry the name of the Lock Registry this event belongs to
     * @param backend the type of the registry's Lock Backend
     * @param key the Lock Key
     * @param outcome whether the Renewal succeeded
     */
    default void renewal(String registry, String backend, String key, RenewalOutcome outcome) {
    }

    /**
     * The current Lease was lost while held: it expired or was taken by another Owner before its Owner released it.
     *
     * @param registry the name of the Lock Registry this event belongs to
     * @param backend the type of the registry's Lock Backend
     * @param token the Lock Token of the lost lease
     */
    default void leaseLoss(String registry, String backend, LockToken token) {
    }

    /**
     * A Locked Method was Skipped: its body did not run because the lock was not acquired in time. Emitted by the
     * {@code @Locked} interceptor — a registry cannot observe a Skip, since {@code tryExecuteLocked} only surfaces an
     * empty result.
     *
     * @param registry the name of the Lock Registry this event belongs to
     * @param backend the type of the registry's Lock Backend
     * @param key the Lock Key of the Skipped method
     */
    default void skip(String registry, String backend, String key) {
    }
}
