package io.quarkiverse.lock.metrics.deployment;

import java.util.Optional;

import io.quarkiverse.lock.metrics.runtime.MicrometerLockListener;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.metrics.MetricsCapabilityBuildItem;
import io.quarkus.runtime.metrics.MetricsFactory;

/**
 * Registers the shared Micrometer lock listener of this extension. The listener bean goes in only when a Micrometer
 * {@code MeterRegistry} is available in the application; whether it records anything at all is decided at runtime by
 * {@code quarkus.lock.metrics.enabled}.
 */
class LockMetricsProcessor {

    static final String FEATURE = "distributed-lock-metrics";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    /**
     * Registers the shared Micrometer lock listener only when a Micrometer {@code MeterRegistry} is available in the
     * application, so the extension stays inert without it. The runtime flag {@code quarkus.lock.metrics.enabled} is
     * checked per event inside the listener: it is RUN_TIME configuration and cannot be read at build time.
     */
    @BuildStep
    AdditionalBeanBuildItem listener(Optional<MetricsCapabilityBuildItem> metrics) {
        if (metrics.isEmpty() || !metrics.get().metricsSupported(MetricsFactory.MICROMETER)) {
            return null;
        }
        return AdditionalBeanBuildItem.unremovableOf(MicrometerLockListener.class);
    }
}
