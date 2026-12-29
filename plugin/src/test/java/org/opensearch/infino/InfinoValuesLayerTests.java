/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.infino.InfinoAggregationProcessor.Grouped;
import org.opensearch.infino.InfinoAggregationProcessor.Leaves;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.script.Script;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The values layer of a grouped statement over a multi-valued field reads only the columns the statement names. */
public class InfinoValuesLayerTests extends OpenSearchTestCase {

    private static final String TABLE = "values_layer_0";
    private static final String FROM = "\"" + TABLE + "\"";
    private static final long NOW = 1_700_000_000_000L;

    private static Map<String, Column> cols() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("osseq", new Column("osseq", "i64", false, false));
        cols.put("source", new Column("source", "str", false, false));
        cols.put("node", new Column("node", "str", false, false));
        cols.put("tags", new Column("tags", "str", false, false));
        cols.put("tags[]", Column.list("tags[]", "str"));
        for (int i = 0; i < 300; i++) {
            cols.put("f" + i, new Column("f" + i, "str", false, false));
        }
        return cols;
    }

    private static Set<String> names() {
        return Set.copyOf(cols().keySet());
    }

    private static Grouped tags() {
        return Grouped.terms(new TermsAggregationBuilder("t").field("tags"), cols(), TABLE, Leaves.NONE, null, false, NOW);
    }

    public void testTheValuesLayerReadsOnlyTheColumnsNamed() {
        Grouped g = tags();
        assertTrue(g.source.multi());
        List<String> read = InfinoAggregationProcessor.readColumns(FROM, List.of(g.keyExpr + " AS k0"), "\"node\" = 'test'", List.of(g.source), names());
        assertEquals(Set.of("osid", "node", "tags", "tags[]"), Set.copyOf(read));
        String sql = InfinoAggregationProcessor.groupStatement(List.of(g.keyExpr + " AS k0"), "", FROM, "\"node\" = 'test'", List.of(g.source), "", names());
        assertTrue(sql, sql.contains("FROM " + FROM + ")"));
        assertFalse(sql, sql.contains("\"f1\""));
        assertFalse(sql, sql.contains(FROM + " value_layer_0"));
    }

    /**
     * A bare metadata column the condition names is read too: the translator
     * writes them unquoted. {@code osseq} is read only because the condition
     * names it ({@code osid} is always read).
     */
    public void testABareMetadataColumnIsRead() {
        Grouped g = tags();
        List<String> read = InfinoAggregationProcessor.readColumns(FROM, List.of(g.keyExpr + " AS k0"), "osseq > 3", List.of(g.source), names());
        assertEquals(Set.of("osid", "osseq", "tags", "tags[]"), Set.copyOf(read));
    }

    /** The columns of a table the statement reads come from the node's cache, by the table's unquoted name. */
    public void testTheTableColumnsAreReadFromTheCacheByName() {
        Map<String, Map<String, Column>> cache = Map.of(TABLE, cols(), "a\"b", cols());
        assertEquals(names(), InfinoAggregationProcessor.tableColumns(FROM, cache::get));
        // A doubled quote in the quoted name stands for one.
        assertEquals(names(), InfinoAggregationProcessor.tableColumns("\"a\"\"b\"", cache::get));
        // A table not read yet, or a relation that is no single table.
        assertNull(InfinoAggregationProcessor.tableColumns("\"other\"", cache::get));
        assertNull(InfinoAggregationProcessor.tableColumns("(SELECT 1)", cache::get));
    }

    /**
     * A condition matching a field's list reads the table again in a
     * subquery under its own alias: the layer still reads only the columns
     * named, those of the subquery among them.
     */
    public void testASubqueryOverTheSameTableKeepsTheLayerNarrow() {
        Grouped g = tags();
        String where = "\"node\" = 'test' AND ((\"tags[]\" IS NULL AND \"tags\" LIKE 'a%') OR osid IN (SELECT list_rows.list_id FROM "
            + "(SELECT list_source.osid AS list_id, unnest(list_source.\"tags[]\") AS list_value FROM "
            + FROM
            + " list_source WHERE list_source.\"tags[]\" IS NOT NULL) list_rows WHERE list_rows.list_value LIKE 'a%'))";
        List<String> read = InfinoAggregationProcessor.readColumns(FROM, List.of(g.keyExpr + " AS k0"), where, List.of(g.source), names());
        assertEquals(Set.of("osid", "node", "tags", "tags[]"), Set.copyOf(read));
    }

    /**
     * A column named like the table is still read: the name stands for the
     * table only where the table has no such column.
     */
    public void testAColumnNamedLikeTheTableIsRead() {
        Grouped g = tags();
        Set<String> names = new HashSet<>(names());
        names.add(TABLE);
        List<String> read = InfinoAggregationProcessor.readColumns(FROM, List.of(g.keyExpr + " AS k0"), FROM + " = 'x'", List.of(g.source), names);
        assertEquals(Set.of("osid", TABLE, "tags", "tags[]"), Set.copyOf(read));
    }

    /**
     * A terms script returning a list reads, beside the document's id, only
     * the columns the script names (and those the condition names): its
     * values are written under a name of their own, which is no column.
     */
    public void testAScriptReturningAListReadsOnlyItsColumns() {
        String[] scripts = {
            "if (doc['f1'].size() == 0) return []; return [doc['f1'].value, doc['f2'].value]",
            "if (doc['f1'].size() == 0) return []; return [doc['f1'].value + '_' + doc['f2'].value]" };
        for (String script : scripts) {
            TermsAggregationBuilder t = new TermsAggregationBuilder("t").script(new Script(script));
            Grouped g = Grouped.terms(t, cols(), TABLE, Leaves.NONE, null, false, NOW);
            assertTrue(g.source.multi());
            assertTrue(g.source.values().derived());
            List<String> keys = List.of(g.keyExpr + " AS k0");
            List<String> read = InfinoAggregationProcessor.readColumns(FROM, keys, "\"node\" = 'test'", List.of(g.source), names());
            assertEquals(script, Set.of("osid", "node", "f1", "f2"), Set.copyOf(read));
            String sql = InfinoAggregationProcessor.groupStatement(keys, "", FROM, "\"node\" = 'test'", List.of(g.source), "", names());
            // The table is read through the narrowed relation, never whole under the layer's alias.
            assertFalse(sql, sql.contains(FROM + " value_layer_0"));
            assertFalse(sql, sql.contains("\"f3\""));
            assertTrue(sql, sql.contains("FROM " + FROM + ")"));
        }
    }

    /** A script whose list names what is no column of the table reads every column, as before. */
    public void testAScriptNamingNoColumnReadsEveryColumn() {
        TermsAggregationBuilder t = new TermsAggregationBuilder("t").script(new Script("return [doc['f1'].value, doc['f2'].value]"));
        Grouped g = Grouped.terms(t, cols(), TABLE, Leaves.NONE, null, false, NOW);
        Set<String> without = new HashSet<>(names());
        without.remove("f2");
        assertNull(InfinoAggregationProcessor.readColumns(FROM, List.of(g.keyExpr + " AS k0"), "TRUE", List.of(g.source), without));
    }

    /** Anything the layer cannot be sure of reads every column, as before. */
    public void testAnUncertainStatementReadsEveryColumn() {
        Grouped g = tags();
        List<String> keys = List.of(g.keyExpr + " AS k0");
        // A name that is no column of the table.
        assertNull(InfinoAggregationProcessor.readColumns(FROM, keys, "\"_id\" > 3", List.of(g.source), names()));
        // A subquery over another table.
        assertNull(InfinoAggregationProcessor.readColumns(FROM, keys, "osid IN (SELECT osid FROM \"other\")", List.of(g.source), names()));
        // A correlated subquery, though every name it quotes is a column: it reads the outer row.
        String exists = "EXISTS (SELECT 1 FROM (VALUES (1, 2)) AS terms(lo, hi) WHERE \"node\" <= terms.hi)";
        assertNull(InfinoAggregationProcessor.readColumns(FROM, keys, exists, List.of(g.source), names()));
        // The keyword inside a literal or a quoted name is no subquery.
        assertNotNull(InfinoAggregationProcessor.readColumns(FROM, keys, "\"node\" = 'exists'", List.of(g.source), names()));
        // Columns not known.
        assertNull(InfinoAggregationProcessor.readColumns(FROM, keys, "TRUE", List.of(g.source), null));
        String sql = InfinoAggregationProcessor.groupStatement(keys, "", FROM, "TRUE", List.of(g.source), "", null);
        assertTrue(sql, sql.contains("SELECT * EXCLUDE"));
        assertTrue(sql, sql.contains(FROM + " value_layer_0"));
    }
}
