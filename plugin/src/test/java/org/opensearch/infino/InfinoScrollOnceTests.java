/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.OriginalIndices;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.infino.InfinoScrolls.Scroll;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class InfinoScrollOnceTests extends OpenSearchTestCase {

    private static Scroll scroll(int sortValues) {
        return new Scroll("infino_s", "u", List.of(), new SearchSourceBuilder(), Map.of(), null, sortValues, Map.of(), Long.MAX_VALUE);
    }

    /** A hit of {@code index} with sort values {@code value} then {@code row}, the row id the plugin adds last. */
    private static SearchHit hit(String index, String id, long value, long row) {
        SearchHit h = new SearchHit(0, id, Map.of(), Map.of());
        h.shard(new SearchShardTarget("node", new ShardId(index, "_na_", 0), null, OriginalIndices.NONE));
        h.sortValues(new Object[] { value, row }, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });
        return h;
    }

    /** {@link #hit} as {@code stored_fields: _none_} shows it: without its id. */
    private static SearchHit bare(String index, long value, long row) {
        return hit(index, null, value, row);
    }

    private static List<String> ids(SearchHit[] hits) {
        return Arrays.stream(hits).map(SearchHit::getId).toList();
    }

    /** What {@code s} hands out of a page of {@code hits}. */
    private static SearchHit[] once(Scroll s, SearchHit... hits) {
        return InfinoScrolls.once(s, hits, ids(hits));
    }

    /** What {@code s} hands out of a page of {@code hits}, recording at most one id. */
    private static SearchHit[] onceCapped(Scroll s, SearchHit... hits) {
        return InfinoScrolls.once(s, hits, ids(hits), 1);
    }

    /**
     * A document handed out, then updated (a new row with a greater row id)
     * while it ties with the cursor, comes back on the next page and is
     * dropped there; one tied with it and not handed out yet is kept.
     */
    public void testADocumentUpdatedAtTheCursorIsHandedOutOnce() {
        Scroll s = scroll(1);
        SearchHit[] first = { hit("i", "a", 5, 1), hit("i", "b", 7, 2), hit("i", "c", 7, 3) };
        assertSame(first, once(s, first));
        // b and c written again: they tie with the cursor (7) and sort after it.
        SearchHit[] next = { hit("i", "d", 7, 4), hit("i", "b", 7, 8), hit("i", "c", 7, 9) };
        assertEquals(List.of("d"), ids(once(s, next)));
        // Past the tied value, b and c are still known as handed out.
        SearchHit[] later = { hit("i", "e", 9, 5), hit("i", "b", 9, 10), hit("i", "f", 9, 6) };
        assertEquals(List.of("e", "f"), ids(once(s, later)));
        // A page of nothing but those written again keeps none of them.
        assertEquals(List.of(), ids(once(s, hit("i", "e", 9, 10), hit("i", "f", 9, 11))));
    }

    /**
     * A document handed out, then updated so its sort value moves past the
     * cursor, is not handed out again when the scroll reaches its new value.
     */
    public void testADocumentUpdatedPastTheCursorIsHandedOutOnce() {
        Scroll s = scroll(1);
        assertEquals(List.of("a"), ids(once(s, hit("i", "a", 1, 1))));
        assertEquals(List.of("b"), ids(once(s, hit("i", "b", 2, 2))));
        assertEquals(List.of("c"), ids(once(s, hit("i", "c", 3, 3))));
        // a written again with the value 4, past the cursor.
        assertEquals(List.of(), ids(once(s, hit("i", "a", 4, 4))));
    }

    /** Past its cap a scroll records no more ids, and hands out what it did not record. */
    public void testAScrollPastItsCapRecordsNoMoreIds() {
        Scroll s = scroll(1);
        assertEquals(List.of("a", "b"), ids(onceCapped(s, hit("i", "a", 1, 1), hit("i", "b", 2, 2))));
        SearchHit[] again = { hit("i", "a", 3, 3), hit("i", "b", 3, 4) };
        assertEquals(List.of("b"), ids(onceCapped(s, again)));
    }

    /** Each index keeps its own ids: the same id in another index is another document. */
    public void testEachIndexKeepsItsOwnIds() {
        Scroll s = scroll(1);
        once(s, hit("i", "a", 7, 1), hit("j", "a", 7, 1));
        SearchHit[] next = { hit("i", "a", 7, 5), hit("j", "b", 7, 2) };
        assertEquals(List.of("b"), ids(once(s, next)));
    }

    /**
     * Under {@code stored_fields: _none_} a hit carries no id: the ids read
     * beside the page tell the documents apart, and one handed out is
     * dropped when it comes back.
     */
    public void testHitsWithoutIdsAreToldApartByTheIdsBesideThem() {
        Scroll s = scroll(1);
        SearchHit[] first = { bare("i", 1, 1), bare("i", 2, 2) };
        assertEquals(2, InfinoScrolls.once(s, first, List.of("a", "b")).length);
        SearchHit[] next = { bare("i", 3, 3), bare("i", 4, 4) };
        SearchHit[] kept = InfinoScrolls.once(s, next, List.of("c", "a"));
        assertEquals(1, kept.length);
        assertSame(next[0], kept[0]);
    }

    /** A scroll paged by the id alone hands out no sort values, and keeps every hit. */
    public void testAScrollByTheIdKeepsEveryHit() {
        Scroll s = scroll(0);
        SearchHit[] page = { hit("i", "a", 7, 1), hit("i", "a", 7, 1) };
        assertSame(page, once(s, page));
    }
}
