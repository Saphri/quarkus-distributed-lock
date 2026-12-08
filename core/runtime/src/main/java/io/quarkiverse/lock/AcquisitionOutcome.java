package io.quarkiverse.lock;

/**
 * The bounded outcome of one acquisition attempt, as reported to a {@link LockListener}. Reentrant re-acquisitions
 * fold into {@link #ACQUIRED}. A Wait Timeout that carries a last backend error still counts as
 * {@link #WAIT_TIMEOUT}: the error stays in the logs.
 */
public enum AcquisitionOutcome {

    /** The lock was acquired, including reentrant re-acquisitions by the holding thread. */
    ACQUIRED,

    /** The Wait Timeout expired before the lock became free. */
    WAIT_TIMEOUT,

    /** The acquisition was aborted for another reason: an interrupt or an unexpected error. */
    ERROR
}
