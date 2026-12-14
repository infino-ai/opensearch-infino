/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.test.OpenSearchTestCase;

public class InfinoStatsActionFilterTests extends OpenSearchTestCase {

    public void testTheClusterManagersDiskPollIsNotSizedByTables() {
        IndicesStatsRequest poll = new IndicesStatsRequest().clear().store(true);
        poll.indicesOptions(IndicesOptions.STRICT_EXPAND_OPEN_CLOSED_HIDDEN);
        assertFalse(InfinoStatsActionFilter.sizesTables(poll));
    }

    public void testAStoreRequestFromAUserIsSizedByTables() {
        assertTrue(InfinoStatsActionFilter.sizesTables(new IndicesStatsRequest().clear().store(true)));
        IndicesStatsRequest everything = new IndicesStatsRequest().all();
        everything.indicesOptions(IndicesOptions.STRICT_EXPAND_OPEN_CLOSED_HIDDEN);
        assertTrue(InfinoStatsActionFilter.sizesTables(everything));
    }

    public void testARequestWithoutStoreIsNotSized() {
        assertFalse(InfinoStatsActionFilter.sizesTables(new IndicesStatsRequest().clear().docs(true)));
    }
}
