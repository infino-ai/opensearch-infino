/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.unit.TimeValue;
import org.opensearch.test.OpenSearchTestCase;

/**
 * Dropping a table leaves nothing of it kept on the node: a node that
 * creates and drops indices all day (an index per day or per hour, the old
 * ones deleted) would otherwise keep a little of every table it ever held,
 * until it restarts.
 */
public class InfinoDropTableTests extends OpenSearchTestCase {
    private static final String TABLE = "dropped_leaves_nothing";
    private static final String MAPPING = "{\"properties\":{\"tag\":{\"type\":\"keyword\"}}}";

    public void testADroppedTableLeavesNothingKept() {
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, MAPPING);
        assertEquals(1, InfinoNative.indexBatch(TABLE, new String[] { "a" }, new String[] { "{\"tag\":\"x\"}" }, 1).ok());
        InfinoRequestCache.writtenElsewhere(TABLE, TimeValue.timeValueHours(1));
        assertTrue(InfinoNative.keepsMapping(TABLE));
        assertTrue(InfinoRequestCache.keepsAnythingFor(TABLE));

        assertEquals(0, InfinoNative.dropTable(TABLE));
        assertFalse("the mapping", InfinoNative.keepsMapping(TABLE));
        assertFalse("the request cache's generation", InfinoRequestCache.keepsAnythingFor(TABLE));
    }

    /** A table made again under a dropped one's name never reads a generation a response of the dropped one was kept under. */
    public void testATableMadeAgainNeverReadsTheDroppedOnesGeneration() {
        InfinoRequestCache.changed(TABLE);
        long before = InfinoRequestCache.generation(TABLE);
        InfinoRequestCache.dropped(TABLE);
        long unwritten = InfinoRequestCache.generation(TABLE);
        assertNotEquals(before, unwritten);
        InfinoRequestCache.changed(TABLE);
        long after = InfinoRequestCache.generation(TABLE);
        assertTrue(before + " then " + after, after > before);
        assertNotEquals(unwritten, after);
        InfinoRequestCache.dropped(TABLE);
    }

    /**
     * The same holds for a table this node never wrote, as on a node that
     * holds only a replica: its generation before the drop does not come
     * back after it, though the table is still unwritten here.
     */
    public void testAnUnwrittenTableReadsANewGenerationAfterItsDrop() {
        InfinoRequestCache.dropped(TABLE);
        long before = InfinoRequestCache.generation(TABLE);
        InfinoRequestCache.dropped(TABLE);
        assertNotEquals(before, InfinoRequestCache.generation(TABLE));
    }
}
