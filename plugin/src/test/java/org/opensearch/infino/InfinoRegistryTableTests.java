/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The registry table over the real library: a row is kept as its id and
 * source, and no field of it gets a column, so writing one index's row costs
 * the same however many fields the indices map.
 */
public class InfinoRegistryTableTests extends OpenSearchTestCase {
    private static final String TABLE = "registry_table_columns";

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    public void testARowAddsNoColumn() {
        InfinoNative.ensureTable(TABLE, InfinoRegistry.TABLE_MAPPING);
        Set<String> made = InfinoNative.columns(TABLE).keySet();
        write("logs", row("logs", "level"));
        write("metrics", row("metrics", "host"));
        assertEquals(made, InfinoNative.columns(TABLE).keySet());
        assertEquals(row("logs", "level"), source("logs"));
        assertEquals(row("metrics", "host"), source("metrics"));
    }

    /** A registry an earlier build declared, and gave columns, takes no more of them, and its rows are read and replaced as before. */
    public void testATableWithColumnsTakesNoMore() {
        InfinoNative.ensureTable(TABLE, "{}");
        write("logs", row("logs", "level"));
        Set<String> had = InfinoNative.columns(TABLE).keySet();
        assertTrue(had.toString(), had.contains("name"));

        InfinoNative.ensureTable(TABLE, InfinoRegistry.TABLE_MAPPING);
        assertEquals(row("logs", "level"), source("logs"));
        write("metrics", row("metrics", "host"));
        InfinoNative.deleteOsids(TABLE, new String[] { "logs" }, 1);
        write("logs", row("logs", "severity"));
        assertEquals(had, InfinoNative.columns(TABLE).keySet());
        assertEquals(row("logs", "severity"), source("logs"));
        assertEquals(row("metrics", "host"), source("metrics"));
    }

    private static String row(String index, String field) {
        return "{\"name\":\"" + index + "\",\"mappings\":{\"properties\":{\"" + field + "\":{\"type\":\"keyword\"}}}}";
    }

    private static void write(String id, String source) {
        assertEquals(1, InfinoNative.indexBatch(TABLE, new String[] { id }, new String[] { source }, 1).ok());
    }

    private static Object source(String id) {
        List<Map<String, Object>> rows = InfinoNative.sqlRows(
            "SELECT "
                + InfinoQueryTranslator.SOURCE
                + " FROM "
                + InfinoQueryTranslator.quoteIdent(TABLE)
                + " WHERE "
                + InfinoQueryTranslator.OSID
                + " = "
                + InfinoQueryTranslator.literal(id)
        );
        assertEquals(1, rows.size());
        return rows.get(0).get(InfinoQueryTranslator.SOURCE);
    }
}
