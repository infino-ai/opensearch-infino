/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Keeps a client from creating an index over a table the registry is about
 * to bring back ({@link InfinoRegistry}).
 *
 * <p>A node that starts with an empty data directory answers requests before
 * the elected cluster manager has recreated the indices the registry names.
 * Meanwhile such an index answers 404, and a write to it would auto-create
 * it with a mapping of its own over the table that already holds its rows:
 * the registry's create then finds the index present, and every read of the
 * index fails, as its mapping does not fit its table. Stock OpenSearch has
 * no such table, so it has no such window.
 *
 * <p>Every index create (an explicit one, and the auto-create of a write or
 * an update) runs on the elected manager, and is judged there:
 * <ul>
 *   <li>before the manager has read the registry, a create of an
 *       Infino-backed index waits for that read, at most
 *       {@link #WAIT_FOR_READ}, then is answered 503; but a manager that
 *       does not see the cluster's storage cannot read the registry until an
 *       administrator fixes it, so there the create goes on, and the storage
 *       checks answer it. A create of an index that is not Infino-backed (by
 *       its request, its templates matched by the name it makes, or the
 *       node's default) goes on: the registry holds only Infino-backed
 *       indices. A system index (the security plugin's, say) is no exception
 *       when it is Infino-backed, as it is under the default
 *       {@code infino.index.default_enabled: true}: the registry brings it
 *       back with its rows, and a create before the read would put a fresh
 *       one over its table;</li>
 *   <li>for a name the restore under way is about to create (an index or one
 *       of its aliases), it is answered 503 with a {@code Retry-After}
 *       header, as OpenSearch answers a request the cluster's state is not
 *       ready for: the client tries again once the index is back, and finds
 *       it with its own mapping;</li>
 *   <li>for an index the restore could not create, it is answered 400 naming
 *       the reason, as its table holds the old index's rows;</li>
 *   <li>otherwise it goes on as it came.</li>
 * </ul>
 * A node with its indices in its data directory finds every registered
 * index present, so only the short wait for the first read applies.
 *
 * <p>Only a {@link CreateIndexRequest} is judged, by the name it creates: a
 * date-math name ({@code <logs-{now/d}>}) is resolved first, as the manager
 * resolves it when it creates the index. A data stream's backing index, and
 * the target of a shrink, split or clone, are not judged; the issue this
 * guards against is a write to an index name.
 */
public class InfinoRestoreGateActionFilter implements ActionFilter {

    /** The seconds a create refused while its index is restored is told to wait. */
    static final int RETRY_AFTER_SECONDS = 5;
    /**
     * How long a create waits for the manager's first read of the registry
     * before it is answered 503: as long as a create waits for a cluster
     * manager by default.
     */
    static final TimeValue WAIT_FOR_READ = TimeValue.timeValueSeconds(30);
    /** How often a waiting create asks again whether the registry has been read. */
    static final TimeValue READ_POLL = TimeValue.timeValueMillis(100);
    /** The wait {@link #judge} uses: {@link #WAIT_FOR_READ}, shorter in tests. */
    private static volatile TimeValue waitForRead = WAIT_FOR_READ;

    private final Supplier<ClusterService> clusterService;
    /** Resolves a date-math index name ({@code <logs-{now/d}>}) to the name the create makes. */
    private final Supplier<IndexNameExpressionResolver> resolver;
    /** Whether an index created without {@link InfinoPlugin#INFINO_ENABLED} is Infino-backed on this node. */
    private final BooleanSupplier defaultEnabled;

    public InfinoRestoreGateActionFilter(
        Supplier<ClusterService> clusterService,
        Supplier<IndexNameExpressionResolver> resolver,
        BooleanSupplier defaultEnabled
    ) {
        this.clusterService = clusterService;
        this.resolver = resolver;
        this.defaultEnabled = defaultEnabled;
    }

    @Override
    public int order() {
        // After the security plugin's checks, so a caller who may not create the index is told that first.
        return Integer.MAX_VALUE;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        if (!(request instanceof CreateIndexRequest create)) {
            chain.proceed(task, action, request, listener);
            return;
        }
        // A refusal from the manager reaches another node wrapped, and the client would get the 503
        // without its Retry-After header: it is lifted back to the top.
        ActionListener<Response> relayed = ActionListener.wrap(listener::onResponse, e -> listener.onFailure(withRetryAfter(e)));
        judge(create, System.nanoTime() + waitForRead.nanos(), relayed, () -> chain.proceed(task, action, request, relayed));
    }

    /**
     * {@code e}, or, when it wraps a 503 that carries a {@link InfinoSearchActionFilter#RETRY_AFTER}
     * header (the manager's refusal, as it reaches the node a write came to),
     * that 503 with its header on top, where the REST layer reads response
     * headers from.
     */
    static Exception withRetryAfter(Exception e) {
        if (e instanceof OpenSearchException top && top.getHeader(InfinoSearchActionFilter.RETRY_AFTER) != null) {
            return e;
        }
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        if (cause == e || !(cause instanceof OpenSearchException inner) || ExceptionsHelper.status(inner) != RestStatus.SERVICE_UNAVAILABLE) {
            return e;
        }
        List<String> after = inner.getHeader(InfinoSearchActionFilter.RETRY_AFTER);
        if (after == null || after.isEmpty()) {
            return e;
        }
        InfinoNative.InfinoException relayed = new InfinoNative.InfinoException(inner.getMessage(), RestStatus.SERVICE_UNAVAILABLE);
        relayed.addHeader(InfinoSearchActionFilter.RETRY_AFTER, after);
        return relayed;
    }

    /**
     * Let {@code create} go on ({@code proceed}), refuse it, or wait and ask
     * again until {@code deadline} ({@link System#nanoTime}).
     */
    private void judge(CreateIndexRequest create, long deadline, ActionListener<?> listener, Runnable proceed) {
        ClusterService clusters = clusterService.get();
        if (clusters == null) {
            proceed.run();
            return;
        }
        ClusterState state = clusters.state();
        // Only the elected manager restores and judges; another node sends the create on to it.
        // A name the cluster holds is answered by the create itself, as stock answers it.
        String name = resolved(create.index());
        if (!state.nodes().isLocalNodeElectedClusterManager() || name == null || state.metadata().getIndicesLookup().containsKey(name)) {
            proceed.run();
            return;
        }
        switch (InfinoRegistry.admission(name, create.cause())) {
            case PASS -> proceed.run();
            case RESTORING -> listener.onFailure(retryLater("[infino] index [" + name + "] is being restored from the registry; try again shortly"));
            case UNRESTORED -> listener.onFailure(
                new IllegalArgumentException(
                    "[infino] index ["
                        + name
                        + "] is not created: the registry holds an index of that name whose table keeps its rows, and it could not be restored ("
                        + InfinoRegistry.unrestoredReason(name)
                        + "); restore it with POST "
                        + InfinoAccount.INDICES_ROUTE
                        + "?name="
                        + name
                )
            );
            case WAIT -> {
                // Templates match the name the create makes, as they do on the manager: a date-math
                // name matches none of them as given.
                InfinoExplicitTableActionFilter.Made made = InfinoExplicitTableActionFilter.withTemplates(
                    name,
                    create.settings(),
                    InfinoExplicitTableActionFilter.mappingOf(create),
                    clusters
                );
                if (!made.infinoBacked(defaultEnabled.getAsBoolean())) {
                    // The registry holds only Infino-backed indices: this one is none of its business.
                    proceed.run();
                    return;
                }
                if (System.nanoTime() - deadline >= 0) {
                    listener.onFailure(retryLater("[infino] the indices are not yet restored from the registry; try again shortly"));
                    return;
                }
                InfinoServices.forkAfter(
                    ThreadPool.Names.GENERIC,
                    READ_POLL.nanos(),
                    listener::onFailure,
                    () -> judge(create, deadline, listener, proceed)
                );
            }
        }
    }

    /**
     * The index name {@code given} creates: its date math resolved, as the
     * manager resolves it when it creates the index. Null for no name, or for
     * date math that does not parse, which the create itself refuses.
     */
    private String resolved(String given) {
        IndexNameExpressionResolver names = resolver.get();
        if (given == null || names == null) {
            return given;
        }
        try {
            return names.resolveDateMathExpression(given);
        } catch (RuntimeException notParsed) {
            return null;
        }
    }

    /** A 503 that tells the client to try again in {@link #RETRY_AFTER_SECONDS}. */
    static InfinoNative.InfinoException retryLater(String message) {
        InfinoNative.InfinoException refused = new InfinoNative.InfinoException(message, RestStatus.SERVICE_UNAVAILABLE);
        refused.addHeader(InfinoSearchActionFilter.RETRY_AFTER, String.valueOf(RETRY_AFTER_SECONDS));
        return refused;
    }

    /** For tests: how long a create waits for the first read of the registry; {@link #WAIT_FOR_READ} restores it. */
    static void waitForRead(TimeValue wait) {
        waitForRead = wait;
    }
}
