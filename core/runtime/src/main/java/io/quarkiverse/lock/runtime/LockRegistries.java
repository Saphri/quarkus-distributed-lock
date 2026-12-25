package io.quarkiverse.lock.runtime;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.annotation.PreDestroy;
import jakarta.annotation.Priority;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;

import org.jboss.logging.Logger;

import io.quarkiverse.lock.LockListener;
import io.quarkiverse.lock.LockLostEvent;
import io.quarkiverse.lock.LockRegistry;
import io.quarkiverse.lock.LockRegistryName;
import io.quarkiverse.lock.spi.LockBackendFactory;
import io.quarkus.runtime.StartupEvent;
import io.smallrye.mutiny.infrastructure.Infrastructure;

/**
 * Creates and owns all registries of the application, lazily by name.
 */
@Singleton
public class LockRegistries {

    private static final Logger LOG = Logger.getLogger(LockRegistries.class);

    private final Map<String, LockRegistryImpl> registries = new ConcurrentHashMap<>();
    private final LockBuildTimeConfig buildConfig;
    private final LockRuntimeConfig config;
    private final Instance<LockBackendFactory> factories;
    private final Event<LockLostEvent> lostEvent;
    private final List<LockListener> listeners;
    private final LockListeners lockListeners;
    private final String instanceId;
    private final ScheduledExecutorService scheduler;

    @Inject
    public LockRegistries(LockBuildTimeConfig buildConfig, LockRuntimeConfig config,
            @Any Instance<LockBackendFactory> factories, Event<LockLostEvent> lostEvent,
            @Any Instance<LockListener> listeners) {
        this.buildConfig = buildConfig;
        this.config = config;
        this.factories = factories;
        this.lostEvent = lostEvent;
        List<LockListener> registered = new ArrayList<>();
        for (LockListener listener : listeners) {
            registered.add(listener);
        }
        this.listeners = List.copyOf(registered);
        this.lockListeners = new LockListeners(this.listeners);
        this.instanceId = config.instanceId().orElseGet(LockRegistries::defaultInstanceId);
        AtomicInteger n = new AtomicInteger();
        ScheduledThreadPoolExecutor ex = new ScheduledThreadPoolExecutor(2, r -> {
            Thread t = new Thread(r, "lock-renewal-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        ex.setRemoveOnCancelPolicy(true);
        this.scheduler = Executors.unconfigurableScheduledExecutorService(ex);
    }

    static String defaultInstanceId() {
        String host = Optional.ofNullable(System.getenv("HOSTNAME")).filter(h -> !h.isBlank()).orElse("jvm");
        return host + "-" + ProcessHandle.current().pid() + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public String instanceId() {
        return instanceId;
    }

    public LockRegistry get(String name) {
        String n = name == null || name.isEmpty() ? LockRegistryName.DEFAULT : name;
        return registries.computeIfAbsent(n, this::create);
    }

    public LockRegistry getDefault() {
        return get(LockRegistryName.DEFAULT);
    }

    /** Registries created so far. */
    public Map<String, LockRegistryImpl> created() {
        return Map.copyOf(registries);
    }

    /**
     * The fan-out of lifecycle events to the registered {@link LockListener}s; the Locked Method interceptor uses it
     * for Skip, which a registry cannot observe.
     */
    LockListeners lockListeners() {
        return lockListeners;
    }

    /** The type of the backend a registry with this name uses. */
    String backendType(String name) {
        String n = name == null || name.isEmpty() ? LockRegistryName.DEFAULT : name;
        return buildConfig.type(n);
    }

    private LockRegistryImpl create(String name) {
        String type = buildConfig.type(name);
        LockBackendFactory factory = null;
        for (LockBackendFactory f : factories) {
            if (f.type().equals(type)) {
                factory = f;
                break;
            }
        }
        if (factory == null) {
            throw new IllegalStateException("No lock backend of type '" + type + "' for registry '" + name
                    + "'; add the extension providing it");
        }
        LockRegistryImpl registry = new LockRegistryImpl(name, type, factory.create(name), instanceId,
                config.waitTimeout(name), config.failOnLostLease(name), scheduler,
                Infrastructure.getDefaultWorkerPool(), lostEvent::fire, listeners);
        LOG.debugf("Created lock registry '%s' of type '%s' (instance id %s)", name, type, instanceId);
        return registry;
    }

    void onStart(@Observes @Priority(Interceptor.Priority.LIBRARY_AFTER) StartupEvent event) {
        Set<String> names = new TreeSet<>(LockRegistryNames.knownRegistries);
        for (LockBackendFactory f : factories) {
            for (String name : f.configuredRegistries()) {
                if (f.type().equals(buildConfig.type(name))) {
                    names.add(name);
                }
            }
        }
        for (String name : names) {
            get(name);
        }
    }

    @PreDestroy
    void shutdown() {
        scheduler.shutdownNow();
        registries.values().forEach(r -> {
            try {
                r.backend().close();
            } catch (RuntimeException e) {
                LOG.debugf(e, "Error closing lock backend of registry '%s'", r.name());
            }
        });
        registries.clear();
    }
}
