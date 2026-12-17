/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.datastream.CreateDataStreamAction;
import org.opensearch.action.admin.indices.mapping.put.AutoPutMappingAction;
import org.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.opensearch.action.admin.indices.rollover.RolloverRequest;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.opensearch.action.admin.indices.template.put.PutIndexTemplateRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.ComponentTemplate;
import org.opensearch.cluster.metadata.ComposableIndexTemplate;
import org.opensearch.cluster.metadata.IndexAbstraction;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.Template;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.tasks.Task;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Refuses, with a 400 that names the field and the setting, a request that
 * would give an Infino-backed index a mapping that uses an analyzer the
 * table cannot serve the way stock does (see
 * {@link InfinoPatternAnalyzer#refusals}). Without it such a field would be
 * indexed with another analyzer and answer with other hits than stock's,
 * with no error. A {@code knn_vector} field of a dimension the engine does
 * not index is refused the same way ({@link InfinoVectorMapping#refusal}):
 * without it the index would be made, and every write and search on it
 * would fail. A {@code copy_to} from or into a field the table does not
 * hold value by value is refused the same way too
 * ({@link InfinoNative.Mapping#copyRefusal}).
 *
 * <p>Judged here: an index creation (one a write auto-creates too) and a
 * data stream's, each with its templates' settings and mappings under the
 * request's own, as the cluster merges them; a rollover's new index, with
 * the templates it takes; a mapping update and a settings update, with
 * each Infino-backed index they change; and a template put whose settings
 * (with its component templates') turn Infino on. A mapping or settings
 * update is refused for what it adds: an index may hold a field, or a
 * dynamic template, from a release before these checks, and is served as it
 * was. For the same reason a field a document brings is not judged for a
 * custom analyzer: the dynamic template, or the index's default analyzer,
 * it takes was judged when the index was made, or came before the checks.
 * Nor is an index the registry creates again, whose table holds its rows.
 * An index that got its mapping some other way is refused when its table is
 * made ({@link InfinoTables#REFUSED_ANALYSIS}). A vector's dimension is
 * judged only where a mapping is added (a settings update and a declare
 * leave it alone): the engine refuses it itself when a table is made with
 * it, and a vector added to a table later is a plain column it holds.
 */
public class InfinoAnalyzerActionFilter implements ActionFilter {

    /** The prefix the cluster gives an index setting written without it. */
    private static final String INDEX_SETTING_PREFIX = "index.";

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
        String refused;
        try {
            refused = refusal(action, request);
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

    /** Why {@code request}, of {@code action}, is refused; null when it is not, or is no request judged here. */
    String refusal(String action, ActionRequest request) {
        if (request instanceof CreateIndexRequest create) {
            return madeRefusal(
                InfinoExplicitTableActionFilter.withTemplates(create, create.settings(), clusterService.get()),
                InfinoRegistry.RESTORE_CAUSE.equals(create.cause())
            );
        }
        if (request instanceof CreateDataStreamAction.Request stream) {
            // The backing index takes the template the stream's name matches.
            return stream.indices().length == 1 ? madeRefusal(withTemplates(stream.indices()[0], Settings.EMPTY, "{}"), false) : null;
        }
        if (request instanceof RolloverRequest rollover) {
            return rolloverRefusal(rollover);
        }
        if (request instanceof PutMappingRequest put) {
            return putMappingRefusal(put, AutoPutMappingAction.NAME.equals(action));
        }
        if (request instanceof UpdateSettingsRequest update) {
            return updateSettingsRefusal(update);
        }
        return templateRefusal(request);
    }

    private InfinoExplicitTableActionFilter.Made withTemplates(String index, Settings requested, String mapping) {
        return InfinoExplicitTableActionFilter.withTemplates(index, requested, mapping, clusterService.get());
    }

    /**
     * Why an index made with {@code made}'s settings and mapping is refused:
     * null unless it is Infino-backed. One the registry creates again
     * ({@code restored}) is not judged for its analyzers: its table, made
     * before, says how each field is indexed.
     */
    private String madeRefusal(InfinoExplicitTableActionFilter.Made made, boolean restored) {
        if (!made.infinoBacked(defaultEnabled.getAsBoolean())) {
            return null;
        }
        Map<String, Object> mapping = InfinoNative.object(made.mapping());
        String why = restored ? InfinoVectorMapping.refusal(mapping) : refusal(mapping, made.settings());
        return why != null ? why : InfinoNative.Mapping.of(mapping, true).copyRefusal();
    }

    /**
     * Why {@code mapping} cannot be served under {@code settings}, the
     * index's: {@link InfinoPatternAnalyzer#refusal}, on the hosted service
     * {@link InfinoPatternAnalyzer#hostedRefusal}, and a vector field of a
     * dimension the engine does not index ({@link InfinoVectorMapping#refusal}).
     * Null when it can.
     */
    static String refusal(Map<String, Object> mapping, Settings settings) {
        String why = analysisRefusal(mapping, settings);
        return why != null ? why : InfinoVectorMapping.refusal(mapping);
    }

    /**
     * Why {@code mapping} cannot be analyzed under {@code settings}, the
     * index's: {@link InfinoPatternAnalyzer#refusal}, and on the hosted
     * service {@link InfinoPatternAnalyzer#hostedRefusal}. Null when it can.
     * Unlike {@link #refusal}, it leaves out the vector check, which judges
     * only a mapping being added: an index that holds an out-of-range vector
     * from before that check is still declared and takes settings updates.
     */
    static String analysisRefusal(Map<String, Object> mapping, Settings settings) {
        return InfinoNative.hosted() ? InfinoPatternAnalyzer.hostedRefusal(mapping, settings) : InfinoPatternAnalyzer.refusal(mapping, settings);
    }

    /** {@link InfinoPatternAnalyzer#refusals} of {@code mapping}, all of an index's when {@code whole}, on the service this node is connected to. */
    private static Map<String, InfinoPatternAnalyzer.Refusal> analysisRefusals(Map<String, Object> mapping, Settings settings, boolean whole) {
        return InfinoPatternAnalyzer.refusals(mapping, settings, InfinoNative.hosted(), whole);
    }

    /**
     * Why the index a rollover makes is refused. A data stream's new
     * backing index takes the template the stream's name matches; an
     * alias's new index the templates its own name matches (the name the
     * request gives, else the write index's, whose number the new name
     * only counts on from), with the request's settings and mapping.
     */
    private String rolloverRefusal(RolloverRequest rollover) {
        ClusterService clusters = clusterService.get();
        if (clusters == null || rollover.getRolloverTarget() == null) {
            return null;
        }
        IndexAbstraction target = clusters.state().metadata().getIndicesLookup().get(rollover.getRolloverTarget());
        if (target == null) {
            return null;
        }
        String name;
        if (target.getType() == IndexAbstraction.Type.DATA_STREAM) {
            name = target.getName();
        } else if (rollover.getNewIndexName() != null) {
            name = rollover.getNewIndexName();
        } else {
            name = target.getWriteIndex() == null ? null : target.getWriteIndex().getIndex().getName();
        }
        if (name == null) {
            return null;
        }
        CreateIndexRequest create = rollover.getCreateIndexRequest();
        Settings requested = create == null ? Settings.EMPTY : create.settings();
        String mapping = create == null ? "{}" : InfinoExplicitTableActionFilter.mappingOf(create);
        return madeRefusal(withTemplates(name, requested, mapping), false);
    }

    /** The Infino-backed indices of {@code state} that {@code names} names; the cluster reports a name it does not hold. */
    private static List<IndexMetadata> infinoIndices(ClusterState state, String[] names) {
        List<IndexMetadata> out = new ArrayList<>();
        if (names == null) {
            return out;
        }
        for (String name : names) {
            IndexMetadata md = state.metadata().index(name);
            if (md != null && InfinoPlugin.INFINO_ENABLED.get(md.getSettings())) {
                out.add(md);
            }
        }
        return out;
    }

    /**
     * Why a mapping update is refused: for what it adds to the index's
     * mapping. One a document's new field makes ({@code dynamic}) is not
     * judged for a custom analyzer or its vectors: dynamic mapping takes
     * them from a dynamic template the index maps already, or its default
     * analyzer, which was judged when it was added, or came before the check
     * and is served as it was ({@link InfinoPatternAnalyzer#broughtRefusal},
     * {@link InfinoVectorMapping#refusal(Map, Map)}).
     */
    private String putMappingRefusal(PutMappingRequest put, boolean dynamic) {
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
        for (IndexMetadata md : infinoIndices(state, names)) {
            Map<String, Object> update = InfinoNative.object(put.source());
            Settings settings = md.getSettings();
            Map<String, InfinoPatternAnalyzer.Refusal> refusals = analysisRefusals(update, settings, false);
            String why;
            if (dynamic) {
                why = InfinoPatternAnalyzer.broughtRefusal(refusals);
            } else {
                Map<String, Object> current = md.mapping() == null ? null : md.mapping().sourceAsMap();
                why = InfinoPatternAnalyzer.added(analysisRefusals(current, settings, true), refusals);
                if (why == null) {
                    why = InfinoVectorMapping.refusal(update, current);
                }
            }
            if (why == null) {
                why = copyRefusal(md, update);
            }
            if (why != null) {
                return why;
            }
        }
        return null;
    }

    /**
     * {@link InfinoNative.Mapping#copyRefusal} of the mapping {@code md}'s
     * index has with {@code update} applied: a copy the update adds may name
     * a field the index maps already, and the other way around. An update
     * that drops a copy is refused too ({@link InfinoNative.Mapping#droppedCopyRefusal}).
     */
    private static String copyRefusal(IndexMetadata md, Map<String, Object> update) {
        InfinoNative.Mapping added = InfinoNative.Mapping.of(update, true);
        MappingMetadata current = md.mapping();
        if (current == null) {
            return added.copyRefusal();
        }
        InfinoNative.Mapping existing = InfinoNative.Mapping.of(current.sourceAsMap(), true);
        String dropped = existing.droppedCopyRefusal(added);
        if (dropped != null) {
            return dropped;
        }
        Map<String, List<String>> copies = new LinkedHashMap<>(existing.copies());
        copies.putAll(added.copies());
        Map<String, String> types = new LinkedHashMap<>(existing.types());
        types.putAll(added.types());
        return InfinoNative.Mapping.copyRefusal(copies, types);
    }

    /**
     * Why a settings update is refused: under the index's settings with the
     * update's over them, a field of its mapping uses an analyzer the table
     * cannot serve, and did not before. An index's analysis can be changed
     * while it is closed, and its fields keep their mapping. The mapping is
     * not judged for its vectors: a settings update adds none.
     */
    private String updateSettingsRefusal(UpdateSettingsRequest update) {
        ClusterService clusters = clusterService.get();
        if (clusters == null || update.settings() == null || update.settings().isEmpty()) {
            return null;
        }
        Settings changes = Settings.builder().put(update.settings()).normalizePrefix(INDEX_SETTING_PREFIX).build();
        ClusterState state = clusters.state();
        IndexNameExpressionResolver r = resolver.get();
        String[] names = r == null ? update.indices() : r.concreteIndexNames(state, update);
        for (IndexMetadata md : infinoIndices(state, names)) {
            MappingMetadata mapping = md.mapping();
            if (mapping == null) {
                continue;
            }
            Settings.Builder merged = Settings.builder().put(md.getSettings());
            for (String key : changes.keySet()) {
                if (changes.hasValue(key)) {
                    merged.copy(key, changes);
                } else {
                    // A null value resets the setting.
                    merged.remove(key);
                }
            }
            Map<String, Object> source = mapping.sourceAsMap();
            String why = InfinoPatternAnalyzer.added(
                analysisRefusals(source, md.getSettings(), true),
                analysisRefusals(source, merged.build(), true)
            );
            if (why != null) {
                return why;
            }
        }
        return null;
    }

    /**
     * Why a template put is refused: the template, with the component
     * templates a composable one is made of under its own, turns Infino on
     * ({@code index.infino.enabled: true}) and maps a field with an
     * analyzer the table cannot serve under the settings it gives. A
     * template that leaves Infino to the request or the cluster's default
     * is judged when an index is made from it, and so is what an index made
     * from any template would take from all of them: whether documents add
     * fields to it. Null for any other request.
     */
    private String templateRefusal(ActionRequest request) {
        Settings.Builder settings = Settings.builder();
        List<String> mappings = new ArrayList<>();
        if (request instanceof PutIndexTemplateRequest legacy) {
            settings.put(legacy.settings());
            if (legacy.mappings() != null) {
                mappings.add(legacy.mappings());
            }
        } else if (request instanceof PutComposableIndexTemplateAction.Request composable && composable.indexTemplate() != null) {
            ComposableIndexTemplate template = composable.indexTemplate();
            ClusterService clusters = clusterService.get();
            Metadata metadata = clusters == null ? null : clusters.state().metadata();
            if (metadata != null && template.composedOf() != null) {
                for (String name : template.composedOf()) {
                    ComponentTemplate component = metadata.componentTemplates().get(name);
                    if (component != null) {
                        add(component.template(), settings, mappings);
                    }
                }
            }
            add(template.template(), settings, mappings);
        } else if (request instanceof PutComponentTemplateAction.Request component && component.componentTemplate() != null) {
            add(component.componentTemplate().template(), settings, mappings);
        } else {
            return null;
        }
        Settings all = settings.normalizePrefix(INDEX_SETTING_PREFIX).build();
        if (!all.getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)) {
            return null;
        }
        Map<String, Object> mapping = InfinoNative.object(InfinoExplicitTableActionFilter.mergedMapping(mappings));
        String why = InfinoPatternAnalyzer.added(Map.of(), analysisRefusals(mapping, all, false));
        return why != null ? why : InfinoVectorMapping.refusal(mapping);
    }

    private static void add(Template template, Settings.Builder settings, List<String> mappings) {
        if (template == null) {
            return;
        }
        if (template.settings() != null) {
            settings.put(template.settings());
        }
        if (template.mappings() != null) {
            mappings.add(template.mappings().string());
        }
    }
}
