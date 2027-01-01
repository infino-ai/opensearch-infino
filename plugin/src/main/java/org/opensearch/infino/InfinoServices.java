/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.AutoCreateIndex;
import org.opensearch.cluster.action.index.MappingUpdatedAction;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.inject.Injector;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.indices.IndicesService;
import org.opensearch.ingest.IngestService;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.PluginsService;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.script.ScriptService;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The node services the plugin's filters need, taken by injection rather
 * than through {@code Plugin.createComponents}, whose client parameter
 * changed package between OpenSearch 2.x and 3.x; this way one source tree
 * builds against both.
 */
public final class InfinoServices extends AbstractLifecycleComponent {

    private static volatile ClusterService clusterService;
    private static volatile ThreadPool threadPool;
    private static volatile ScriptService scriptService;
    private static volatile NamedWriteableRegistry namedWriteableRegistry;
    private static volatile NamedXContentRegistry namedXContentRegistry;
    private static volatile IndexNameExpressionResolver indexNameExpressionResolver;
    private static volatile InfinoWriter writer;
    private static volatile AutoCreateIndex autoCreateIndex;
    private static volatile IngestService ingestService;
    private static volatile IndexScopedSettings indexScopedSettings;
    private static volatile TransportService transportService;
    private static volatile IndicesService indicesService;
    private static volatile CircuitBreakerService breakers = new NoneCircuitBreakerService();
    private static volatile MappingUpdatedAction mappingUpdatedAction;
    private static volatile RepositoriesService repositoriesService;

    /** For tests that start the services without a node: binds nothing. */
    InfinoServices() {}

    @Inject
    public InfinoServices(
        ClusterService clusterService,
        ThreadPool threadPool,
        ScriptService scriptService,
        NamedWriteableRegistry namedWriteableRegistry,
        NamedXContentRegistry namedXContentRegistry,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Injector injector
    ) {
        InfinoServices.clusterService = clusterService;
        InfinoServices.threadPool = threadPool;
        InfinoServices.scriptService = scriptService;
        InfinoServices.namedWriteableRegistry = namedWriteableRegistry;
        InfinoServices.namedXContentRegistry = namedXContentRegistry;
        InfinoServices.indexNameExpressionResolver = indexNameExpressionResolver;
        InfinoServices.writer = new InfinoWriter(threadPool);
        // The node's own rule for creating an index a write names before it exists.
        InfinoServices.autoCreateIndex = injector.getInstance(AutoCreateIndex.class);
        // The node's ingest pipelines, which a write to the table runs as a stock bulk runs them.
        InfinoServices.ingestService = injector.getInstance(IngestService.class);
        // The index settings this node knows, which a registered index is created with.
        InfinoServices.indexScopedSettings = injector.getInstance(IndexScopedSettings.class);
        // A write to a table another node writes is sent there (see InfinoBulkActionFilter).
        InfinoServices.transportService = injector.getInstance(TransportService.class);
        // The shards on this node, whose shard request cache an account switch clears (see InfinoRequestCache).
        InfinoServices.indicesService = injector.getInstance(IndicesService.class);
        InfinoServices.breakers = indicesService.getCircuitBreakerService();
        // How a shard sends the mapping its dynamic fields add, which a proxy-mode write sends too (see InfinoDynamicMapping).
        InfinoServices.mappingUpdatedAction = injector.getInstance(MappingUpdatedAction.class);
        // The snapshot repositories, whose snapshots a restore of an Infino-backed index is checked against (see InfinoSnapshotActionFilter).
        InfinoServices.repositoriesService = injector.getInstance(RepositoriesService.class);
        InfinoClient.bind(injector);
        // The security plugin's components, when it runs, come from the same injector.
        InfinoSecurity.bind(injector);
        // Whether it runs here, which decides whether a read sees its own index (see InfinoAccess#reading).
        List<String> plugins = injector.getInstance(PluginsService.class).filterPlugins(Plugin.class).stream().map(p -> p.getClass().getName()).toList();
        boolean securityRuns = InfinoSecurityCalls.runs(injector.getInstance(Settings.class), plugins);
        InfinoAccess.securityRuns(securityRuns);
        // And whether the items of a bulk or multi-get answered from the tables are checked by it, as a stock shard's are.
        InfinoItemPermissions.bind(
            injector.getInstance(ActionFilters.class),
            InfinoServices.transportService.getTaskManager(),
            threadPool.getThreadContext(),
            securityRuns
        );
        // Registered cluster state is sent as REST requests, whose bodies the
        // node parses with this, each in the empty context the node starts
        // with (no request has run on this thread yet).
        InfinoClusterState.bind(namedXContentRegistry, threadPool.getThreadContext().newStoredContext(false));
        // The indices come back from the tables on a fresh cluster, and every
        // index's shape is recorded as it moves (see InfinoRegistry).
        clusterService.addListener(InfinoRegistry::onClusterChanged);
        // Which index each table backs, for the tables declared on the applier
        // thread too, where the state may not be read (see InfinoTables).
        clusterService.addListener(event -> InfinoPlugin.tables().observe(event.state().metadata()));
        // Whether this node sees the cluster's storage: read, reported to the
        // cluster manager, and checked before shards are allocated here (see
        // InfinoStorageIdentity).
        InfinoStorageIdentity.register(InfinoServices.transportService);
        // How a refresh has the other nodes read a table's latest commit (see InfinoViewRefresh).
        InfinoViewRefresh.register(InfinoServices.transportService);
        clusterService.addListener(InfinoStorageIdentity::onClusterChanged);
        // A node that becomes a proxy-mode table's writer takes its writes over at once (see InfinoWriter#onClusterChanged).
        InfinoWriter proxyWriter = InfinoServices.writer;
        clusterService.addListener(proxyWriter::onClusterChanged);
        // And a shard-mode primary that held its takeover off takes its table over once every node can read it.
        clusterService.addListener(InfinoEngine::onClusterChanged);
        clusterService.addListener(InfinoFence::onClusterChanged);
    }

    /** The node's snapshot repositories, or null before the services are injected. */
    static RepositoriesService repositoriesService() {
        return repositoriesService;
    }

    /** Whether the cluster would create an index a write names before it exists, as it decides for a stock bulk. */
    static AutoCreateIndex autoCreateIndex() {
        return autoCreateIndex;
    }

    /** The node's ingest service, or null before the services are injected. */
    static IngestService ingestService() {
        return ingestService;
    }

    /** The index settings this node knows, or null before the services are injected. */
    static IndexScopedSettings indexScopedSettings() {
        return indexScopedSettings;
    }

    static ClusterService clusterService() {
        return clusterService;
    }

    /** The node's indices, or null before the services are injected. */
    static IndicesService indicesService() {
        return indicesService;
    }

    /** The node's circuit breakers; before the services are injected, ones that never trip. */
    static CircuitBreakerService breakers() {
        return breakers;
    }

    /** For tests: {@code service} in place of the node's. */
    static void breakers(CircuitBreakerService service) {
        breakers = service;
    }

    /** The node's sender of dynamic mapping updates, or null before the services are injected. */
    static MappingUpdatedAction mappingUpdatedAction() {
        return mappingUpdatedAction;
    }

    /** For tests that drive the registry without a node: the cluster it reads and the pool it retries on (null for none). */
    static void bind(ClusterService clusterService, ThreadPool threadPool) {
        InfinoServices.clusterService = clusterService;
        InfinoServices.threadPool = threadPool;
    }

    /** {@link #bind(ClusterService, ThreadPool)}, and the resolver a bulk's index names go through (null for none). */
    static void bind(ClusterService clusterService, ThreadPool threadPool, IndexNameExpressionResolver resolver) {
        bind(clusterService, threadPool);
        InfinoServices.indexNameExpressionResolver = resolver;
    }

    /** The node's transport, or null before the services are injected. */
    static TransportService transportService() {
        return transportService;
    }

    /** For tests: {@code writer} as the node's, or none. */
    static void bindWriter(InfinoWriter writer) {
        InfinoServices.writer = writer;
    }

    /** For tests that send a filter's forwarded request: the transport it uses (null for none). */
    static void bindTransport(TransportService transport) {
        InfinoServices.transportService = transport;
    }

    static ThreadPool threadPool() {
        return threadPool;
    }

    /**
     * Run {@code work} on the node's {@code pool} ({@code search}, {@code get},
     * {@code write}) rather than on the thread that delivered the request.
     * An action filter runs on that thread, an HTTP or transport worker, and
     * an engine call can take seconds; a worker held that long stops reading
     * its other channels, the cluster's health checks among them. The pool
     * runs it under the request's own thread context, and a pool that turns
     * it away (its queue full) hands {@code onFailure} the rejection, which
     * answers 429. Inline when no thread pool is bound, as in a unit test.
     */
    static void fork(String pool, Consumer<Exception> onFailure, Runnable work) {
        ThreadPool pools = threadPool;
        if (pools == null) {
            work.run();
            return;
        }
        pools.executor(pool).execute(new AbstractRunnable() {
            @Override
            protected void doRun() {
                work.run();
            }

            @Override
            public void onFailure(Exception e) {
                onFailure.accept(e);
            }
        });
    }

    /**
     * {@code work} on {@code pool} once {@code delayNanos} have passed, in the
     * caller's thread context, holding no thread while it waits; a failure
     * to run it, or of it, goes to {@code onFailure}. Without a thread pool
     * (a unit test), the caller's thread sleeps and runs it.
     */
    static void forkAfter(String pool, long delayNanos, Consumer<Exception> onFailure, Runnable work) {
        ThreadPool pools = threadPool;
        if (pools == null) {
            try {
                TimeUnit.NANOSECONDS.sleep(delayNanos);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                onFailure.accept(e);
                return;
            }
            work.run();
            return;
        }
        AbstractRunnable task = new AbstractRunnable() {
            @Override
            protected void doRun() {
                work.run();
            }

            @Override
            public void onFailure(Exception e) {
                onFailure.accept(e);
            }
        };
        try {
            // The scheduler counts whole milliseconds and drops the rest, so the
            // delay is rounded up: run early, a wait would find time still left.
            pools.schedule(task, TimeValue.timeValueMillis(TimeUnit.NANOSECONDS.toMillis(delayNanos) + 1), pool);
        } catch (Exception e) {
            task.onRejection(e); // the node is closing
        }
    }

    /**
     * {@code work} started on the node's {@code generic} pool, to run beside
     * the caller's own work; already done, on the caller's thread, when no
     * thread pool is bound. The generic pool grows with demand, so a caller
     * that waits on the result never waits on a queue it holds a thread of.
     */
    static <T> CompletableFuture<T> beside(Supplier<T> work) {
        ThreadPool pools = threadPool;
        if (pools == null) {
            return CompletableFuture.completedFuture(work.get());
        }
        return CompletableFuture.supplyAsync(work, pools.generic());
    }

    /** The result of {@code started}, waited for; its failure is thrown as it was raised. */
    static <T> T await(CompletableFuture<T> started) {
        try {
            return started.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException r) {
                throw r;
            }
            if (e.getCause() instanceof Error err) {
                throw err;
            }
            throw e;
        }
    }

    /**
     * Waits for {@code started}, if any, to finish, for a caller that failed
     * with {@code failure} while it ran: the work is not left running past
     * the request that started it. Its own failure is suppressed into
     * {@code failure}, which stays the one reported.
     */
    static void drain(CompletableFuture<?> started, Throwable failure) {
        if (started == null) {
            return;
        }
        try {
            started.join();
        } catch (CompletionException | CancellationException e) {
            failure.addSuppressed(e.getCause() != null ? e.getCause() : e);
        }
    }

    /** The current request's thread context, or null before the services are injected. */
    static ThreadContext threadContext() {
        return threadPool == null ? null : threadPool.getThreadContext();
    }

    /** The thread context's name for the task of the search it runs. */
    private static final String SEARCH_TASK = "_infino_search_task";

    /** Until closed, a search's reads on this thread, and on the pools it hands work to, stop once {@code task} is cancelled. */
    static ThreadContext.StoredContext readingFor(Task task) {
        ThreadContext context = threadContext();
        if (context == null) {
            return () -> {};
        }
        ThreadContext.StoredContext before = context.newStoredContext(true, List.of(SEARCH_TASK));
        context.putTransient(SEARCH_TASK, task);
        return before;
    }

    /** Throws when the search this thread reads for has been cancelled, as it is when its client disconnects. */
    static void refuseCancelled() {
        ThreadContext context = threadContext();
        if (context != null && context.getTransient(SEARCH_TASK) instanceof CancellableTask task && task.isCancelled()) {
            throw new TaskCancelledException("cancelled task with reason: " + task.getReasonCancelled());
        }
    }

    static ScriptService scriptService() {
        return scriptService;
    }

    static NamedWriteableRegistry namedWriteableRegistry() {
        return namedWriteableRegistry;
    }

    /** For tests that build aggregation objects without a node. */
    static void namedWriteableRegistry(NamedWriteableRegistry registry) {
        namedWriteableRegistry = registry;
    }

    /** The node's content registry: what a query written as JSON is parsed with. */
    static NamedXContentRegistry namedXContentRegistry() {
        return namedXContentRegistry;
    }

    static IndexNameExpressionResolver indexNameExpressionResolver() {
        return indexNameExpressionResolver;
    }

    static InfinoWriter writer() {
        return writer;
    }

    @Override
    protected void doStart() {
        // A node that cannot use its storage says why here, rather than
        // waiting forever on the first index it would serve from it, and
        // stops when the failure will not pass on its own.
        InfinoNative.checkStorage();
        InfinoScrolls.start(threadPool);
    }

    @Override
    protected void doStop() {
        // The registry's scheduled drain is dropped with the node's delayed tasks:
        // what moved since is written now, or a fresh node would come up without it.
        InfinoRegistry.drainOnStop();
        InfinoScrolls.stop();
    }

    @Override
    protected void doClose() throws IOException {}
}
