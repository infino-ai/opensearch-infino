/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.searchafter.SearchAfterBuilder;
import org.opensearch.search.sort.SortAndFormats;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.LongStream;

/** Pages walked by {@code search_after} over longs a double cannot tell apart hold every row once. */
public class InfinoSearchAfterLongTests extends OpenSearchTestCase {
    private static final String TABLE = "search_after_long";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"l\":{\"type\":\"long\"}}}");
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static SearchHit[] hits(SearchSourceBuilder source) {
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime())
            .getHits()
            .getHits();
    }

    public void testPagesOverLongsPastADoublesDigitsHoldEveryRowOnce() {
        List<String> docs = new ArrayList<>();
        // Runs of neighbours past 2^53, at both signs and beside the ends of a long, with ties and rows without a value.
        for (long start : new long[] { 1L << 53, -(1L << 53) - 9, 1_700_000_000_123_456_780L, Long.MAX_VALUE - 9, Long.MIN_VALUE + 1, 0 }) {
            LongStream.range(start, start + 8).forEach(l -> docs.addAll(List.of("{\"l\":" + l + "}", "{\"l\":" + l + "}")));
        }
        docs.addAll(List.of("{}", "{}", "{}"));
        String[] ids = docs.stream().map(d -> "").toArray(String[]::new);
        Arrays.setAll(ids, i -> "d" + i);
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, ids, docs.toArray(new String[0]), ids.length).failed());
        for (SortOrder order : SortOrder.values()) {
            for (String missing : List.of("_first", "_last")) {
                SearchSourceBuilder source = new SearchSourceBuilder().sort(SortBuilders.fieldSort("l").order(order).missing(missing)).sort("_id");
                List<String> whole = Arrays.stream(hits(source.shallowCopy().size(ids.length))).map(SearchHit::getId).toList();
                assertEquals(ids.length, whole.size());
                List<String> walked = new ArrayList<>();
                SearchHit[] page = hits(source.shallowCopy().size(5));
                while (page.length > 0 && walked.size() <= ids.length) {
                    Arrays.stream(page).forEach(h -> walked.add(h.getId()));
                    page = hits(source.shallowCopy().size(5).searchAfter(page[page.length - 1].getSortValues()));
                }
                assertEquals(order + " missing " + missing, whole, walked);
            }
        }
    }

    /** A cursor no hit hands back is still read as stock reads it: a number cast to a long, text rounded down. */
    public void testAFractionOrALargeDoubleIsReadAsStockReadsIt() {
        long[] values = { -4, -3, 3, 4, (1L << 53) + 1, 1_700_000_123_456_788_991L, 1_700_000_123_456_789_057L };
        String[] ids = LongStream.of(values).mapToObj(l -> "d" + l).toArray(String[]::new);
        String[] docs = LongStream.of(values).mapToObj(l -> "{\"l\":" + l + "}").toArray(String[]::new);
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, ids, docs, ids.length).failed());
        SortAndFormats byLong = new SortAndFormats(new Sort(new SortField("l", SortField.Type.LONG)), new DocValueFormat[] { DocValueFormat.RAW });
        for (Object cursor : List.of(3.5, -3.5, "3.5", "-3.5", 1.7000001234567890e18, (double) (1L << 53), 3, "3")) {
            long from = (Long) SearchAfterBuilder.buildFieldDoc(byLong, new Object[] { cursor }).fields[0];
            for (SortOrder order : SortOrder.values()) {
                List<String> expected = LongStream.of(values).filter(l -> order == SortOrder.ASC ? l > from : l < from).mapToObj(l -> "d" + l).toList();
                SearchSourceBuilder source = new SearchSourceBuilder().sort(SortBuilders.fieldSort("l").order(order)).searchAfter(new Object[] { cursor });
                assertEquals(cursor + " " + order, new TreeSet<>(expected), new TreeSet<>(Arrays.stream(hits(source)).map(SearchHit::getId).toList()));
            }
        }
    }

    /** A cursor that is no number is refused by a message naming search_after. */
    public void testACursorThatIsNoNumberIsRefusedByName() {
        for (Object after : new Object[] { "abc", true }) {
            SearchSourceBuilder source = new SearchSourceBuilder().sort("l").size(2).searchAfter(new Object[] { after });
            Exception e = expectThrows(IllegalArgumentException.class, () -> hits(source));
            assertTrue(e.toString(), e.getMessage().contains("search_after"));
        }
    }
}
