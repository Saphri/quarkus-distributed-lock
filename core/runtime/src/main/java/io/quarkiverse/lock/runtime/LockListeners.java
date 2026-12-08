package io.quarkiverse.lock.runtime;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;

import org.jboss.logging.Logger;

import io.quarkiverse.lock.AcquisitionOutcome;
import io.quarkiverse.lock.LockListener;
import io.quarkiverse.lock.LockToken;
import io.quarkiverse.lock.RenewalOutcome;

/**
 * Fans a registry's lifecycle events out to its {@link LockListener}s. A listener that throws is contained and logged:
 * instrumentation must never change lock behaviour, on any thread.
 */
final class LockListeners {

    private static final Logger LOG = Logger.getLogger(LockListeners.class);

    private final List<LockListener> listeners;

    LockListeners(List<LockListener> listeners) {
        this.listeners = List.copyOf(listeners);
    }

    void acquisition(String registry, String backend, String key, Duration waitDuration, AcquisitionOutcome outcome,
            LockToken token) {
        fanOut(listener -> listener.acquisition(registry, backend, key, waitDuration, outcome, token), "acquisition",
                key, registry, outcome);
    }

    void release(String registry, String backend, String key, Duration holdDuration) {
        fanOut(listener -> listener.release(registry, backend, key, holdDuration), "release", key, registry, null);
    }

    void renewal(String registry, String backend, String key, RenewalOutcome outcome) {
        fanOut(listener -> listener.renewal(registry, backend, key, outcome), "renewal", key, registry, outcome);
    }

    void leaseLoss(String registry, String backend, LockToken token) {
        fanOut(listener -> listener.leaseLoss(registry, backend, token), "lease loss", token.key(), registry, null);
    }

    void skip(String registry, String backend, String key) {
        fanOut(listener -> listener.skip(registry, backend, key), "skip", key, registry, null);
    }

    /**
     * Invokes {@code invoke} on every listener; a throwing one is contained and logged with the given action, key and
     * registry (plus an optional detail, e.g. the outcome).
     */
    private void fanOut(Consumer<LockListener> invoke, String action, String key, String registry, Object detail) {
        for (LockListener listener : listeners) {
            try {
                invoke.accept(listener);
            } catch (Throwable t) {
                if (detail == null) {
                    LOG.errorf(t, "Lock listener %s failed on %s of key '%s' in registry '%s'", listener, action, key,
                            registry);
                } else {
                    LOG.errorf(t, "Lock listener %s failed on %s of key '%s' in registry '%s' (%s)", listener, action,
                            key, registry, detail);
                }
            }
        }
    }
}
