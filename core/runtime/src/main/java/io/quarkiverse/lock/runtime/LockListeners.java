package io.quarkiverse.lock.runtime;

import java.time.Duration;
import java.util.List;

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
        for (LockListener listener : listeners) {
            try {
                listener.acquisition(registry, backend, key, waitDuration, outcome, token);
            } catch (Throwable t) {
                LOG.errorf(t, "Lock listener %s failed on acquisition of key '%s' in registry '%s' (%s)", listener, key,
                        registry, outcome);
            }
        }
    }

    void release(String registry, String backend, String key, Duration holdDuration) {
        for (LockListener listener : listeners) {
            try {
                listener.release(registry, backend, key, holdDuration);
            } catch (Throwable t) {
                LOG.errorf(t, "Lock listener %s failed on release of key '%s' in registry '%s'", listener, key, registry);
            }
        }
    }

    void renewal(String registry, String backend, String key, RenewalOutcome outcome) {
        for (LockListener listener : listeners) {
            try {
                listener.renewal(registry, backend, key, outcome);
            } catch (Throwable t) {
                LOG.errorf(t, "Lock listener %s failed on renewal of key '%s' in registry '%s' (%s)", listener, key,
                        registry, outcome);
            }
        }
    }

    void leaseLoss(String registry, String backend, LockToken token) {
        for (LockListener listener : listeners) {
            try {
                listener.leaseLoss(registry, backend, token);
            } catch (Throwable t) {
                LOG.errorf(t, "Lock listener %s failed on lease loss of key '%s' in registry '%s'", listener,
                        token.key(), registry);
            }
        }
    }

    void skip(String registry, String backend, String key) {
        for (LockListener listener : listeners) {
            try {
                listener.skip(registry, backend, key);
            } catch (Throwable t) {
                LOG.errorf(t, "Lock listener %s failed on skip of key '%s' in registry '%s'", listener, key, registry);
            }
        }
    }
}
