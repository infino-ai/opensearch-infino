/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.tasks.Task;

import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Refuses, with a 400 that names the field and the setting, an index
 * creation or a mapping update on an Infino-backed index whose mapping uses
 * a pattern analyzer the table cannot serve the way stock does (see
 * {@link InfinoPatternAnalyzer#refusal}). Without it such a field would be
 * indexed with another analyzer and answer with other hits than stock's,
 * with no error.
 *
 * <p>A create is judged with its templates' settings and mappings under the
 * request's own, as the cluster merges them; a mapping update with the
 * settings of each Infino-backed index it changes.
 */
public class InfinoAnalyzerActionFilter implements ActionFilter {

    private final Supplier<ClusterService> clusterService;
    private final Supplier<IndexNameExpressionResolver> resolver;
    /** Whether an index created without {@code index.infino.enabled} is Infino-backed ({@link InfinoPlugin#INFINO_DEFAULT_ENABLED}). */
    private final BooleanSupplier defaultEnabled;

    public InfinoAnalyzerActionFilter(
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
        // After the security plugin's checks, which run first.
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
        String refused = null;
        try {
            if (request instanceof CreateIndexRequest create) {
                refused = createRefusal(create);
            } else if (request instanceof PutMappingRequest put) {
                refused = putMappingRefusal(put);
            }
        } catch (RuntimeException e) {
            // A request this cannot read is left to the cluster, which reports what is wrong with it.
            refused = null;
        }
        if (refused != null) {
            listener.onFailure(new IllegalArgumentException(refused));
            return;
        }
        chain.proceed(task, action, request, listener);
    }

    private String createRefusal(CreateIndexRequest create) {
        InfinoExplicitTableActionFilter.Made made = InfinoExplicitTableActionFilter.withTemplates(
            create,
            create.settings(),
            clusterService.get()
        );
        Settings settings = made.settings();
        boolean enabled = settings.hasValue(InfinoPlugin.INFINO_ENABLED.getKey())
            ? settings.getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)
            : defaultEnabled.getAsBoolean();
        if (!enabled) {
            return null;
        }
        return refusal(InfinoNative.object(made.mapping()), settings);
    }

    /** Why {@code mapping} cannot be served under {@code settings}: {@link InfinoPatternAnalyzer#refusal}, and on the hosted service {@link InfinoPatternAnalyzer#hostedRefusal}. */
    private static String refusal(Map<String, Object> mapping, Settings settings) {
        String why = InfinoPatternAnalyzer.refusal(mapping, settings);
        if (why == null && InfinoNative.hosted()) {
            why = InfinoPatternAnalyzer.hostedRefusal(mapping, settings);
        }
        return why;
    }

    private String putMappingRefusal(PutMappingRequest put) {
        ClusterService clusters = clusterService.get();
        if (clusters == null || put.source() == null) {
            return null;
        }
        ClusterState state = clusters.state();
        String[] names;
        if (put.getConcreteIndex() != null) {
            names = new String[] { put.getConcreteIndex().getName() };
        } else {
            IndexNameExpressionResolver r = resolver.get();
            names = r == null ? put.indices() : r.concreteIndexNames(state, put);
        }
        if (names == null) {
            return null;
        }
        for (String name : names) {
            IndexMetadata md = state.metadata().index(name);
            if (md == null || !InfinoPlugin.INFINO_ENABLED.get(md.getSettings())) {
                continue;
            }
            String why = refusal(InfinoNative.object(put.source()), md.getSettings());
            if (why != null) {
                return why;
            }
        }
        return null;
    }
}
