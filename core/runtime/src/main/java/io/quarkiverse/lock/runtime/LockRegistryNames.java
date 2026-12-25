package io.quarkiverse.lock.runtime;

import java.util.Set;

public final class LockRegistryNames {

    private LockRegistryNames() {
    }

    /** Registry names referenced by the application, created at startup so misconfiguration fails fast. */
    static volatile Set<String> knownRegistries = Set.of();

    public static void setKnownRegistries(Set<String> names) {
        knownRegistries = Set.copyOf(names);
    }
}
