package io.quarkiverse.lock.metrics.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.metrics.runtime.MicrometerLockListener;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * With {@code quarkus.micrometer.enabled=false} no Micrometer {@code MeterRegistry} bean exists at all, so the build step
 * takes its no-registry branch: the listener is not registered and a real locked execution leaves no lock meter anywhere
 * observable.
 */
class LockMetricsInertWithoutMeterRegistryTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Service.class))
            .overrideConfigKey("quarkus.micrometer.enabled", "false");

    @Inject
    Instance<MeterRegistry> meterRegistries;

    @Inject
    Instance<MicrometerLockListener> lockListeners;

    @Inject
    LockRegistry locks;

    @ApplicationScoped
    public static class Service {
    }

    @Test
    void withoutMeterRegistryTheListenerIsNotRegisteredAndNoLockMetersExist() {
        // the app started cleanly with Micrometer disabled: there is no registry bean at all, so nothing can carry a meter
        assertThat(meterRegistries).as("MeterRegistry beans").isEmpty();
        // and the build step's no-registry branch kept the listener out of the container
        assertThat(lockListeners).as("MicrometerLockListener beans").isEmpty();

        // locking itself is unaffected: a real locked execution still works
        locks.runLocked("inert", () -> { });
    }
}
