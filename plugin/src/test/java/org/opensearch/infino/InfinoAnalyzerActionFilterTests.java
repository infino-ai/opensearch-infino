/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.action.admin.indices.create.CreateIndexAction;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.mapping.put.AutoPutMappingAction;
import org.opensearch.action.admin.indices.mapping.put.PutMappingAction;
import org.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsAction;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

/**
 * What a request may still do to an index made before custom analyzers were
 * judged, whose fields, dynamic template and default analyzer a new index is
 * refused for.
 */
public class InfinoAnalyzerActionFilterTests extends OpenSearchTestCase {

    private static final String OLD_INDEX = "old";
    private static final Settings OLD_SETTINGS = Settings.builder()
        .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
        .put("index.analysis.analyzer.ws.tokenizer", "whitespace")
        .putList("index.analysis.analyzer.ws.filter", "lowercase")
        .put("index.analysis.analyzer.default.tokenizer", "standard")
        .putList("index.analysis.analyzer.default.filter", "lowercase", "asciifolding")
        .put("index.analysis.analyzer.upper.type", "pattern")
        .put("index.analysis.analyzer.upper.lowercase", false)
        .build();
    private static final String WORDS = "{\"type\":\"text\",\"analyzer\":\"ws\"}";
    private static final String OLD_MAPPING = "{\"dynamic_templates\":[{\"words\":{\"match\":\"w_*\",\"mapping\":"
        + WORDS
        + "}}],\"properties\":{\"msg\":"
        + WORDS
        + ",\"title\":{\"type\":\"text\",\"search_analyzer\":\"ws\"}}}";

    private ThreadPool threadPool;
    private ClusterService clusters;
    private InfinoAnalyzerActionFilter filter;
    private IndexMetadata old;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        old = IndexMetadata.builder(OLD_INDEX)
            .settings(Settings.builder().put(OLD_SETTINGS).put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(OLD_MAPPING)
            .build();
        threadPool = new TestThreadPool(getTestName());
        clusters = ClusterServiceUtils.createClusterService(threadPool);
        ClusterState state = clusters.state();
        ClusterServiceUtils.setState(clusters, ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(old, true)));
        filter = new InfinoAnalyzerActionFilter(() -> clusters, () -> null, () -> false);
    }

    @Override
    public void tearDown() throws Exception {
        clusters.close();
        terminate(threadPool);
        super.tearDown();
    }

    private String put(String mapping) {
        return filter.refusal(PutMappingAction.NAME, new PutMappingRequest(OLD_INDEX).source(mapping, XContentType.JSON));
    }

    private static CreateIndexRequest create() {
        return new CreateIndexRequest("new").settings(OLD_SETTINGS).mapping(OLD_MAPPING, XContentType.JSON);
    }

    /** A settings update that leaves the analysis as it is goes through. Before, every one was refused for the index's mapping. */
    public void testAnIndexFromBeforeTakesASettingsUpdate() {
        for (Settings update : new Settings[] {
            Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1).build(),
            Settings.builder().put("refresh_interval", "5s").build() }) {
            assertNull(update.toString(), filter.refusal(UpdateSettingsAction.NAME, new UpdateSettingsRequest(update, OLD_INDEX)));
        }
    }

    /**
     * A mapping update that repeats what the index maps, or adds a field it
     * can serve, goes through, and so does a field a document brings, which
     * takes the index's dynamic template or default analyzer. Before, each
     * was refused. One that brings a pattern analyzer the table cannot serve
     * is refused, as the release that made the index refused it.
     */
    public void testAnIndexFromBeforeTakesTheFieldsItMapsAndThoseDocumentsBring() {
        assertNull(put(OLD_MAPPING));
        assertNull(put("{\"properties\":{\"msg\":" + WORDS + ",\"n\":{\"type\":\"long\"}}}"));
        for (String field : new String[] { "\"w_a\":" + WORDS, "\"note\":{\"type\":\"text\"}" }) {
            assertNull(field, brought(field));
        }
        String why = brought("\"u\":{\"type\":\"text\",\"analyzer\":\"upper\",\"search_analyzer\":\"upper\"}");
        assertNotNull(why);
        assertTrue(why, why.startsWith("[infino] field [u] uses analyzer [upper], a pattern analyzer with [lowercase: false]"));
    }

    /** Why the mapping of {@code field}, as a document brings it, is refused. */
    private String brought(String field) {
        PutMappingRequest dynamic = new PutMappingRequest().setConcreteIndex(old.getIndex())
            .source("{\"properties\":{" + field + "}}", XContentType.JSON);
        return filter.refusal(AutoPutMappingAction.NAME, dynamic);
    }

    /** An update that adds a field or a dynamic template the table cannot serve is refused, on an index from before too. */
    public void testAnUpdateThatAddsAnAnalyzerTheTableCannotServeIsRefused() {
        String why = put("{\"properties\":{\"msg\":" + WORDS + ",\"more\":" + WORDS + "}}");
        assertNotNull(why);
        assertTrue(why, why.startsWith("[infino] field [more] uses analyzer [ws]"));
        why = put("{\"dynamic_templates\":[{\"others\":{\"match\":\"o_*\",\"mapping\":" + WORDS + "}}]}");
        assertNotNull(why);
        assertTrue(why, why.startsWith("[infino] dynamic template [others] uses analyzer [ws]"));
    }

    /**
     * A new index with that mapping is refused, and the same index the
     * registry creates again on a fresh cluster is not: its table, made
     * before, holds its rows.
     */
    public void testOnlyANewIndexIsRefusedAndNotOneTheRegistryCreatesAgain() {
        String why = filter.refusal(CreateIndexAction.NAME, create());
        assertNotNull(why);
        assertTrue(why, why.startsWith("[infino] field [msg] uses analyzer [ws]"));
        assertNull(filter.refusal(CreateIndexAction.NAME, create().cause(InfinoRegistry.RESTORE_CAUSE)));
    }
}
