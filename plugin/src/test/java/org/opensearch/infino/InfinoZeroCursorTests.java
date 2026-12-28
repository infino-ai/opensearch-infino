/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.script.Script;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.ScriptSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntFunction;

/** Pages go on past a zero of either sign: the order puts -0.0 before 0.0. */
public class InfinoZeroCursorTests extends OpenSearchTestCase {
    private static final String TABLE = "zero_cursors";
    private static final String MAPPING = "{\"properties\":{\"d\":{\"type\":\"double\"},\"f\":{\"type\":\"float\"},\"h\":{\"type\":\"half_float\"},"
        + "\"s\":{\"type\":\"scaled_float\",\"scaling_factor\":100},\"l\":{\"type\":\"long\"},\"m\":{\"type\":\"double\"}}}";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, MAPPING);
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static void index(int from, int n, IntFunction<String> doc) {
        String[] ids = new String[n];
        String[] docs = new String[n];
        for (int i = 0; i < n; i++) {
            ids[i] = "a" + (from + i);
            docs[i] = doc.apply(from + i);
        }
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, ids, docs, n).failed());
    }

    private static SearchHit[] hits(SearchSourceBuilder source) {
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime()).getHits().getHits();
    }

    private static List<String> walk(SearchSourceBuilder source, int size, int max) {
        List<String> walked = new ArrayList<>();
        SearchHit[] page = hits(source.shallowCopy().size(size));
        while (page.length > 0 && walked.size() <= max) {
            Arrays.stream(page).forEach(h -> walked.add(h.getId()));
            page = hits(source.shallowCopy().size(size).searchAfter(page[page.length - 1].getSortValues()));
        }
        return walked;
    }

    /** Every kind of floating sort pages over both zeros without losing or repeating a row. */
    public void testEverySortPagesPastZeros() {
        String[] z = { "-0.0", "0.0", "-1", "1.5" };
        index(0, 40, i -> i % 11 == 0 ? "{}" : "{\"d\":" + z[i % 4] + ",\"f\":" + z[(i / 2) % 4] + ",\"h\":" + z[(i / 3) % 4] + ",\"s\":" + z[i % 4]
            + ",\"l\":" + (i % 3 - 1) + ",\"m\":" + (i % 5 == 0 ? "[" + z[i % 4] + "," + z[(i + 1) % 4] + "]" : z[i % 4]) + "}");
        List<String> bad = new ArrayList<>();
        for (SortOrder o : SortOrder.values()) {
            for (Object missing : new Object[] { "_first", "_last", -0.0, 0.0, 0 }) {
                for (List<String> fields : List.of(List.of("d"), List.of("f"), List.of("h"), List.of("s"), List.of("m"), List.of("d", "f"), List.of("f", "h", "d"), List.of("l", "d"), List.of("m", "s", "f"))) {
                    SearchSourceBuilder source = new SearchSourceBuilder();
                    int n = 0;
                    for (String f : fields) {
                        source.sort(SortBuilders.fieldSort(f).order(n++ % 2 == 0 ? o : o == SortOrder.ASC ? SortOrder.DESC : SortOrder.ASC).missing(missing));
                    }
                    check(bad, source, fields + " " + o + " " + missing + (missing instanceof String ? "s" : ""));
                }
            }
            for (String script : List.of("doc['d'].size() == 0 ? 0.0 : doc['d'].value * -1.0", "doc['l'].size() == 0 ? 0 : doc['l'].value * 1.0")) {
                check(bad, new SearchSourceBuilder().sort(new ScriptSortBuilder(new Script(script), ScriptSortBuilder.ScriptSortType.NUMBER).order(o)), script + " " + o);
            }
        }
        assertEquals(List.of(), bad);
    }

    private static void check(List<String> bad, SearchSourceBuilder source, String what) {
        try {
            List<String> whole = Arrays.stream(hits(source.shallowCopy().size(100))).map(SearchHit::getId).toList();
            List<String> walked = walk(source, 3, 60);
            if (!whole.equals(walked)) {
                bad.add(what + "\n   " + whole + "\n   " + walked);
            }
        } catch (Exception e) {
            bad.add(what + " threw " + e.getMessage());
        }
    }

    /** A page smaller than its matches puts a -0.0 of a later file before the 0.0 rows of an earlier one. */
    public void testAShortPageHoldsTheLowerZeroOfALaterFile() {
        index(0, 20, i -> "{\"d\":0.0,\"l\":1}");
        index(20, 1, i -> "{\"d\":-0.0,\"l\":1}");
        SearchSourceBuilder source = new SearchSourceBuilder().query(QueryBuilders.termQuery("l", 1)).sort("d", SortOrder.ASC);
        assertEquals("a20", hits(source.shallowCopy().size(5))[0].getId());
        assertEquals("a20", hits(source.shallowCopy().sort("l", SortOrder.ASC).size(5))[0].getId());
    }

    /** A cursor of the sort's value alone skips every row holding that zero and none holding the other. */
    public void testACursorOfTheValueAloneTellsTheZerosApart() {
        String[] z = { "-0.0", "0.0", "-1", "1.5" };
        index(0, 40, i -> "{\"d\":" + z[i % 4] + "}");
        for (SortOrder o : SortOrder.values()) {
            SearchSourceBuilder source = new SearchSourceBuilder().sort("d", o).size(100);
            SearchHit[] whole = hits(source);
            for (Object after : new Object[] { 0.0, -0.0, 0, "0", "-0", "-0.0", -0.0f }) {
                double at = Double.parseDouble(after.toString());
                List<String> past = Arrays.stream(whole).filter(h -> {
                    int c = Double.compare(((Number) h.getSortValues()[0]).doubleValue(), at);
                    return o == SortOrder.ASC ? c > 0 : c < 0;
                }).map(SearchHit::getId).toList();
                assertEquals(o + " after " + after, past, Arrays.stream(hits(source.shallowCopy().searchAfter(new Object[] { after }))).map(SearchHit::getId).toList());
            }
        }
    }

    /** A page whose condition is more than one range reads its sources by id. */
    public void testAPageAfterAZeroThatIsNoRangeReadsItsSourcesById() {
        index(0, 40, i -> "{\"d\":0.0}");
        for (double after : new double[] { 0.0, -0.0, 1.0 }) {
            for (SortOrder o : SortOrder.values()) {
                SearchSourceBuilder source = new SearchSourceBuilder().sort("d", o).size(10).searchAfter(new Object[] { after });
                InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis(), InfinoAccess.NONE);
                String sql = InfinoSearch.hitStatement(plan, 10, false, InfinoSearch.Keyset.PRESENT);
                assertEquals(sql, !sql.contains(" OR "), InfinoSearch.sourceInSortedStatement(plan, 10, InfinoSearch.Keyset.PRESENT));
            }
        }
    }

    /** Rows after a zero alone are one range when the table holds no other zero. */
    public void testAPageAfterTheOnlyZeroIsOneRange() {
        index(0, 60, i -> "{\"d\":" + (i % 3 == 0 ? "0.0" : i % 3 == 1 ? -i : i) + "}");
        SearchSourceBuilder after = new SearchSourceBuilder().sort("d", SortOrder.DESC).size(5).searchAfter(new Object[] { 0.0 });
        assertFalse(statements(after).stream().anyMatch(s -> s.contains("1 / CAST")));
        assertEquals(List.of(-1.0, -4.0, -7.0, -10.0, -13.0), Arrays.stream(hits(after)).map(h -> ((Number) h.getSortValues()[0]).doubleValue()).toList());
        index(60, 1, i -> "{\"d\":-0.0}");
        assertTrue(statements(after).stream().anyMatch(s -> s.contains("1 / CAST")));
        assertEquals(List.of(-0.0, -1.0, -4.0, -7.0, -10.0), Arrays.stream(hits(after)).map(h -> ((Number) h.getSortValues()[0]).doubleValue()).toList());
    }

    private static List<String> statements(SearchSourceBuilder source) {
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level level = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            hits(source);
        } finally {
            Loggers.setLevel(logger, level);
            Loggers.removeAppender(logger, statements);
        }
        return statements.sql;
    }

    /** A cursor that is no number is refused by a message naming search_after. */
    public void testACursorThatIsNoNumberIsRefusedByName() {
        for (Object after : new Object[] { "abc", true }) {
            SearchSourceBuilder source = new SearchSourceBuilder().sort("d").size(2).searchAfter(new Object[] { after });
            Exception e = expectThrows(IllegalArgumentException.class, () -> hits(source));
            assertTrue(e.toString(), e.getMessage().contains("search_after"));
        }
    }
}
