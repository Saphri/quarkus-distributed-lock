package io.quarkiverse.lock;

/**
 * The bounded outcome of one Renewal attempt, as reported to a {@link LockListener}. A lease that cannot be renewed
 * before it expires is not a plain failure: it is a Lease Loss.
 */
public enum RenewalOutcome {

    /** The backend renewed the Lease and issued a new Fencing Token. */
    SUCCESS,

    /** A transient backend error; the registry retries until shortly before the lease would expire server-side. */
    FAILURE
}
