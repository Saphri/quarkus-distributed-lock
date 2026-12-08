package io.quarkiverse.lock.metrics.runtime;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/**
 * Runtime configuration of lock metrics. A {@link ConfigPhase#RUN_TIME} root, so it can be toggled per deployment
 * without rebuilding: when disabled the listener stays registered but records nothing.
 */
@ConfigMapping(prefix = "quarkus.lock.metrics")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface LockMetricsConfig {

    /**
     * Whether lock metrics are recorded at all. When {@code false}, no meter is ever created, for any registry or
     * backend. The built-in default is {@code true}.
     */
    @WithDefault("true")
    boolean enabled();
}
