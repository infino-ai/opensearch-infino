/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;

/**
 * A bool whose should clauses are plain match queries, one of which must
 * match, ranks its hits by the sum of the clauses' BM25 where each matches,
 * as stock sums a bool's clauses. Stock's match of several words is that
 * same bool of one clause per word, so the bool ranks exactly as the match
 * of all its words does: the same hits, in the same order, with the same
 * scores. Read through the engine.
 */
public class InfinoShouldRankTests extends OpenSearchTestCase {

    private static final String TABLE = "should_rank";
    /** Documents indexed. */
    private static final int DOCS = 60;
    /** Documents whose size is at least this pass the filter below. */
    private static final int MIN_SIZE = 20;
    /** Hits a page reads: fewer than the matches, so the ranking decides which come back. */
    private static final int PAGE = 8;
    /** How close two scores of one hit must be. */
    private static final double SCORE_DELTA = 1e-4;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"text\":{\"type\":\"text\"},\"size\":{\"type\":\"integer\"}}}");
        String[] ids = new String[DOCS];
        String[] sources = new String[DOCS];
        // Words in varying counts and lengths, so the documents score apart; a few match no word.
        String[] words = { "vaccine", "pandemic", "virus" };
        for (int i = 0; i < DOCS; i++) {
            StringBuilder text = new StringBuilder();
            for (int w = 0; w < words.length; w++) {
                for (int n = 0; n < (i + w) % (w + 3); n++) {
                    text.append(words[w]).append(' ');
                }
            }
            for (int n = 0; n < i % 7; n++) {
                text.append("filler").append(n).append(' ');
            }
            ids[i] = Integer.toString(i);
            sources[i] = "{\"text\":\"" + text.toString().trim() + " end\",\"size\":" + i + "}";
        }
        assertEquals(DOCS, InfinoNative.indexBatch(TABLE, ids, sources, DOCS).ok());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static List<SearchHit> hits(QueryBuilder query) {
        SearchSourceBuilder source = new SearchSourceBuilder().query(query).size(PAGE).fetchSource(false);
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        return InfinoSearch.page(new Index(TABLE, "uuid-" + TABLE), plan, source, true).hits();
    }

    private static BoolQueryBuilder shoulds() {
        return QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("text", "vaccine"))
            .should(QueryBuilders.matchQuery("text", "pandemic"))
            .should(QueryBuilders.matchQuery("text", "virus"));
    }

    private static void assertSameRanking(List<SearchHit> want, List<SearchHit> got) {
        assertEquals(PAGE, want.size());
        List<String> wantIds = new ArrayList<>();
        List<String> gotIds = new ArrayList<>();
        for (SearchHit h : want) {
            wantIds.add(h.getId());
        }
        for (SearchHit h : got) {
            gotIds.add(h.getId());
        }
        assertEquals(wantIds, gotIds);
        for (int i = 0; i < want.size(); i++) {
            assertEquals(gotIds.toString(), want.get(i).getScore(), got.get(i).getScore(), SCORE_DELTA);
        }
        // Ranked, not all alike: the best hit outscores the last of the page.
        assertTrue(got.get(0).getScore() > got.get(got.size() - 1).getScore());
    }

    public void testShouldMatchesRankAsOneMatchOfTheirWords() {
        assertSameRanking(hits(QueryBuilders.matchQuery("text", "vaccine pandemic virus")), hits(shoulds()));
    }

    public void testShouldMatchesUnderAFilterRankAsOneMatchUnderIt() {
        QueryBuilder size = QueryBuilders.rangeQuery("size").gte(MIN_SIZE);
        QueryBuilder one = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("text", "vaccine pandemic virus")).filter(size);
        assertSameRanking(hits(one), hits(shoulds().minimumShouldMatch(1).filter(size)));
    }
}
