/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;

/** Which {@code knn_vector} dimensions an Infino-backed index's mapping is refused for. */
public class InfinoVectorMappingTests extends OpenSearchTestCase {

    /** The dimension the k-NN plugin's getting-started examples use, below the engine's smallest. */
    private static final int SMALL_DIMENSION = 3;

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
}
