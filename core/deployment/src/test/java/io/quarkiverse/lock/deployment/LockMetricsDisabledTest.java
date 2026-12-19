package io.quarkiverse.lock.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.micrometer.core.instrument.MeterRegistry;
import io.quarkiverse.lock.LockRegistry;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * With {@code quarkus.lock.metrics.enabled=false} the listener stays registered but records nothing, so a real locked
 * execution leaves no lock meter behind at all.
 */
class LockMetricsDisabledTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Service.class))
            .overrideConfigKey("quarkus.lock.metrics.enabled", "false");

    @Inject
    MeterRegistry meterRegistry;

    @Inject
    LockRegistry locks;

    @ApplicationScoped
    public static class Service {
    }

    @Test
    void disabledMetricsRecordNoLockMeters() {
        locks.runLocked("off", () -> {
        });

        assertThat(meterRegistry.getMeters())
                .extracting(m -> m.getId().getName())
                .doesNotContain("lock.acquisitions", "lock.acquire.wait", "lock.hold", "lock.lease.loss",
                        "lock.renewals", "lock.active.keys");
    }
}
