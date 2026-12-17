/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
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

import java.util.Map;

/** Which {@code knn_vector} dimensions an Infino-backed index's mapping is refused for. */
public class InfinoVectorMappingTests extends OpenSearchTestCase {

    /** The dimension the k-NN plugin's getting-started examples use, below the engine's smallest. */
    private static final int SMALL_DIMENSION = 3;

    /** An index that got an out-of-range vector, and a dynamic template mapping one, before this check. */
    private static final String OLD_INDEX = "old";
    private static final String OLD_MAPPING = "{\"dynamic_templates\":[{\"vectors\":{\"match\":\"v_*\",\"mapping\":{\"type\":\"knn_vector\",\"dimension\":"
        + SMALL_DIMENSION
        + "}}}],\"properties\":{\"tag\":{\"type\":\"keyword\"},\"emb\":{\"type\":\"knn_vector\",\"dimension\":"
        + SMALL_DIMENSION
        + "}}}";

    private static Map<String, Object> vector(Object dimension) {
        return InfinoNative.object("{\"properties\":{\"emb\":{\"type\":\"knn_vector\",\"dimension\":" + dimension + "}}}");
    }

    /**
     * A dimension the engine indexes is served; one below or above its range
     * is refused with the field and the range named, as an index creation and
     * a mapping update are judged ({@link InfinoAnalyzerActionFilter#refusal}).
     * Before, such an index was created and every write to it failed.
     */
    public void testADimensionOutsideTheEnginesRangeIsRefused() {
        assertNull(InfinoVectorMapping.refusal(vector(InfinoVectorMapping.MIN_DIMENSION)));
        assertNull(InfinoVectorMapping.refusal(vector(InfinoVectorMapping.MAX_DIMENSION)));
        for (int dimension : new int[] { SMALL_DIMENSION, InfinoVectorMapping.MIN_DIMENSION - 1, InfinoVectorMapping.MAX_DIMENSION + 1 }) {
            String why = InfinoVectorMapping.refusal(vector(dimension));
            assertNotNull(String.valueOf(dimension), why);
            assertTrue(why, why.contains("[emb]"));
            assertTrue(why, why.contains("[" + dimension + "]"));
            assertTrue(why, why.contains(InfinoVectorMapping.MIN_DIMENSION + " to " + InfinoVectorMapping.MAX_DIMENSION));
            assertEquals(why, InfinoAnalyzerActionFilter.refusal(vector(dimension), Settings.EMPTY));
        }
        // The k-NN plugin reads a dimension written as a string too.
        assertNotNull(InfinoVectorMapping.refusal(vector("\"" + SMALL_DIMENSION + "\"")));
    }

    /** A vector under an object, in a mapping wrapped in its type, and one a dynamic template maps are judged too. */
    public void testAVectorAnywhereInTheMappingIsJudged() {
        String nested = "{\"properties\":{\"doc\":{\"properties\":{\"emb\":{\"type\":\"knn_vector\",\"dimension\":" + SMALL_DIMENSION + "}}}}}";
        String why = InfinoVectorMapping.refusal(InfinoNative.object(nested));
        assertNotNull(why);
        assertTrue(why, why.contains("[doc.emb]"));
        assertNotNull(InfinoVectorMapping.refusal(InfinoNative.object("{\"_doc\":" + nested + "}")));
        why = InfinoVectorMapping.refusal(
            InfinoNative.object(
                "{\"dynamic_templates\":[{\"vectors\":{\"match\":\"v_*\",\"mapping\":{\"type\":\"knn_vector\",\"dimension\":"
                    + SMALL_DIMENSION
                    + "}}}]}"
            )
        );
        assertNotNull(why);
        assertTrue(why, why.contains("dynamic template [vectors]"));
    }

    /** A mapping with no vector, and a vector with no dimension (one built from a model), are left alone. */
    public void testAMappingWithoutADimensionIsNotRefused() {
        assertNull(InfinoVectorMapping.refusal(InfinoNative.object("{\"properties\":{\"title\":{\"type\":\"text\"}}}")));
        assertNull(InfinoVectorMapping.refusal(InfinoNative.object("{\"properties\":{\"emb\":{\"type\":\"knn_vector\",\"model_id\":\"m\"}}}")));
        assertNull(InfinoVectorMapping.refusal(null));
    }

    /**
     * A dimension written as a decimal is read by its whole part, as the
     * k-NN plugin reads it: {@code 3.0} is refused as 3 is. Before, it passed
     * this check, the k-NN plugin stored 3, and every write failed.
     */
    public void testADecimalDimensionIsReadByItsWholePart() {
        String why = InfinoVectorMapping.refusal(vector(SMALL_DIMENSION + ".0"));
        assertNotNull(why);
        assertTrue(why, why.contains("[" + SMALL_DIMENSION + "]"));
        assertNull(InfinoVectorMapping.refusal(vector(InfinoVectorMapping.MIN_DIMENSION + ".0")));
    }

    /**
     * An index that got an out-of-range vector before this check (added after
     * its table was made, so the engine holds it as a plain column) is still
     * declared, as its engine is made when a shard opens, and still takes a
     * settings update: a replica count or a write block. A mapping update
     * that repeats the field as it is, or a field a document maps from its
     * dynamic template, is served too; one adding another such vector is
     * refused. Before, the declare and the settings update were refused, so
     * the index's shards did not start.
     */
    public void testAnIndexHoldingAnOutOfRangeVectorFromBeforeStillOpens() throws Exception {
        IndexMetadata md = IndexMetadata.builder(OLD_INDEX)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(OLD_MAPPING)
            .build();
        assertFalse(InfinoNative.object(InfinoTables.tableMapping(md)).containsKey(InfinoTables.REFUSED_ANALYSIS));
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusters = ClusterServiceUtils.createClusterService(threadPool);
        try {
            ClusterState state = clusters.state();
            ClusterServiceUtils.setState(clusters, ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(md, true)));
            InfinoAnalyzerActionFilter filter = new InfinoAnalyzerActionFilter(() -> clusters, () -> null, () -> false);
            for (Settings update : new Settings[] {
                Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1).build(),
                Settings.builder().put(IndexMetadata.SETTING_BLOCKS_WRITE, true).build() }) {
                assertNull(update.toString(), filter.refusal(UpdateSettingsAction.NAME, new UpdateSettingsRequest(update, OLD_INDEX)));
            }
            PutMappingRequest same = new PutMappingRequest(OLD_INDEX).source(
                "{\"properties\":{\"title\":{\"type\":\"text\"},\"emb\":{\"type\":\"knn_vector\",\"dimension\":" + SMALL_DIMENSION + "}}}",
                XContentType.JSON
            );
            assertNull(filter.refusal(PutMappingAction.NAME, same));
            String another = "{\"properties\":{\"v_b\":{\"type\":\"knn_vector\",\"dimension\":" + SMALL_DIMENSION + "}}}";
            String why = filter.refusal(PutMappingAction.NAME, new PutMappingRequest(OLD_INDEX).source(another, XContentType.JSON));
            assertNotNull(why);
            assertTrue(why, why.contains("[v_b]"));
            PutMappingRequest dynamic = new PutMappingRequest().setConcreteIndex(md.getIndex()).source(another, XContentType.JSON);
            assertNull(filter.refusal(AutoPutMappingAction.NAME, dynamic));
        } finally {
            clusters.close();
            terminate(threadPool);
        }
    }
}
