package io.quarkiverse.lock.metrics.runtime;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.quarkiverse.lock.AcquisitionOutcome;
import io.quarkiverse.lock.LockListener;
import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.LockToken;
import io.quarkiverse.lock.RenewalOutcome;
import io.quarkiverse.lock.runtime.LockRegistries;
import io.quarkiverse.lock.runtime.LockRegistryImpl;
import io.quarkus.runtime.StartupEvent;

/**
 * Records the lifecycle of every Lock Registry as Micrometer meters, one shared listener for the whole application:
 *
 * <ul>
 * <li>{@code lock.acquisitions} counter, tagged {@code registry}, {@code backend}, {@code outcome}
 * ({@code acquired}, {@code wait_timeout}, {@code error}, {@code skipped})</li>
 * <li>{@code lock.acquire.wait} timer, tagged {@code registry}, {@code backend}; only successful acquisitions are
 * recorded</li>
 * <li>{@code lock.hold} timer, tagged {@code registry}, {@code backend}</li>
 * <li>{@code lock.lease.loss} counter, tagged {@code registry}, {@code backend}</li>
 * <li>{@code lock.renewals} counter, tagged {@code registry}, {@code backend}, {@code outcome} ({@code success},
 * {@code failure})</li>
 * <li>{@code lock.active.keys} gauge, tagged {@code registry}, {@code backend}; bound to the registry's own
 * active-keys view</li>
 * </ul>
 *
 * The Lock Key never becomes a tag: meters stay low-cardinality. Events arrive on arbitrary threads — acquisition,
 * release and Skip on the calling thread, Renewal and Lease Loss on renewal scheduler threads — so every method is
 * stateless apart from a set of registries that already got their gauge bound. A listener that throws is contained by
 * the registry's fan-out; this class does not add its own containment.
 * <p>
 * Registered as a CDI bean only when Micrometer is present (see the deployment module) and inert while
 * {@code quarkus.lock.metrics.enabled} is {@code false}.
 */
@ApplicationScoped
public class MicrometerLockListener implements LockListener {

    private static final String ACQUISITIONS = "lock.acquisitions";
    private static final String ACQUIRE_WAIT = "lock.acquire.wait";
    private static final String HOLD = "lock.hold";
    private static final String LEASE_LOSS = "lock.lease.loss";
    private static final String RENEWALS = "lock.renewals";
    private static final String ACTIVE_KEYS = "lock.active.keys";

    private final MeterRegistry meterRegistry;
    private final LockMetricsConfig config;
    private final Function<String, LockRegistry> registryLookup;
    private final Supplier<Collection<? extends LockRegistry>> createdRegistries;
    private final Set<String> gaugesBound = ConcurrentHashMap.newKeySet();

    @Inject
    MicrometerLockListener(MeterRegistry meterRegistry, LockMetricsConfig config, Instance<LockRegistries> lockRegistries) {
        this(meterRegistry, config, name -> lockRegistries.get().get(name),
                () -> lockRegistries.get().created().values());
    }

    /** For tests: look registries up by name without CDI. */
    MicrometerLockListener(MeterRegistry meterRegistry, LockMetricsConfig config,
            Function<String, LockRegistry> registryLookup) {
        this(meterRegistry, config, registryLookup, Collections::emptyList);
    }

    private MicrometerLockListener(MeterRegistry meterRegistry, LockMetricsConfig config,
            Function<String, LockRegistry> registryLookup, Supplier<Collection<? extends LockRegistry>> createdRegistries) {
        this.meterRegistry = meterRegistry;
        this.config = config;
        this.registryLookup = registryLookup;
        this.createdRegistries = createdRegistries;
    }

    /**
     * Binds the active-keys gauge of every registry that exists at startup, so idle registries show zero instead of no
     * meter. Runs after {@code LockRegistries} has pre-created the build-time known registries.
     */
    void onStart(@Observes @Priority(Interceptor.Priority.LIBRARY_AFTER + 1) StartupEvent event) {
        if (!config.enabled()) {
            return;
        }
        for (LockRegistry registry : createdRegistries.get()) {
            bindGauge(registry);
        }
    }

    @Override
    public void acquisition(String registry, String backend, String key, Duration waitDuration,
            AcquisitionOutcome outcome, LockToken token) {
        if (!config.enabled()) {
            return;
        }
        bindGaugeIfNew(registry, backend);
        counter(ACQUISITIONS, registry, backend, "outcome", outcome.name().toLowerCase(Locale.ROOT)).increment();
        if (outcome == AcquisitionOutcome.ACQUIRED) {
            timer(ACQUIRE_WAIT, registry, backend).record(waitDuration);
        }
    }

    @Override
    public void release(String registry, String backend, String key, Duration holdDuration) {
        if (!config.enabled()) {
            return;
        }
        bindGaugeIfNew(registry, backend);
        timer(HOLD, registry, backend).record(holdDuration);
    }

    @Override
    public void renewal(String registry, String backend, String key, RenewalOutcome outcome) {
        if (!config.enabled()) {
            return;
        }
        bindGaugeIfNew(registry, backend);
        counter(RENEWALS, registry, backend, "outcome", outcome.name().toLowerCase(Locale.ROOT)).increment();
    }

    @Override
    public void leaseLoss(String registry, String backend, LockToken token) {
        if (!config.enabled()) {
            return;
        }
        bindGaugeIfNew(registry, backend);
        counter(LEASE_LOSS, registry, backend).increment();
    }

    @Override
    public void skip(String registry, String backend, String key) {
        if (!config.enabled()) {
            return;
        }
        bindGaugeIfNew(registry, backend);
        counter(ACQUISITIONS, registry, backend, "outcome", "skipped").increment();
    }

    private Counter counter(String name, String registry, String backend, String... extraTags) {
        Tags tags = identity(registry, backend);
        for (int i = 0; i < extraTags.length; i += 2) {
            tags = tags.and(extraTags[i], extraTags[i + 1]);
        }
        return Counter.builder(name).tags(tags).register(meterRegistry);
    }

    private Timer timer(String name, String registry, String backend) {
        return Timer.builder(name).tags(identity(registry, backend)).register(meterRegistry);
    }

    private void bindGaugeIfNew(String registry, String backend) {
        if (!gaugesBound.add(registry)) {
            return;
        }
        LockRegistry lockRegistry = registryLookup.apply(registry);
        if (lockRegistry != null) {
            Gauge.builder(ACTIVE_KEYS, lockRegistry, LockRegistry::activeKeys)
                    .tags(identity(registry, backend))
                    .description("Number of keys with live local state in the registry")
                    .register(meterRegistry);
        }
    }

    private void bindGauge(LockRegistry registry) {
        String name = registry.name();
        if (!gaugesBound.add(name)) {
            return;
        }
        String backend = registry instanceof LockRegistryImpl impl ? impl.backendType() : "unknown";
        Gauge.builder(ACTIVE_KEYS, registry, LockRegistry::activeKeys)
                .tags(identity(name, backend))
                .description("Number of keys with live local state in the registry")
                .register(meterRegistry);
    }

    private static Tags identity(String registry, String backend) {
        return Tags.of("registry", registry, "backend", backend);
    }
}
