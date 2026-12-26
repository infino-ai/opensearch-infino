/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Sorts used once whose value is not their column: each still pages, shows its values and leaves the column readable. */
public class InfinoSortNamesTests extends OpenSearchTestCase {
    private static final String TABLE = "sort_names";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(
            TABLE,
            "{\"properties\":{\"n\":{\"type\":\"long\"},\"m\":{\"type\":\"long\"},\"to\":{\"type\":\"long\"},\"from\":{\"type\":\"long\",\"copy_to\":\"to\"},"
                + "\"d\":{\"type\":\"date\"},\"ip\":{\"type\":\"ip\"},\"t\":{\"type\":\"text\"},\"k\":{\"type\":\"keyword\"}}}"
        );
        String[] docs = {
            "{\"n\":7,\"from\":2,\"to\":8,\"m\":[5,1],\"d\":1577923200000,\"ip\":\"10.0.0.2\",\"t\":\"fox\",\"k\":\"x\"}",
            "{\"n\":1,\"from\":1,\"m\":[2],\"d\":1577836800000,\"ip\":\"10.0.0.10\",\"t\":\"fox\",\"k\":\"y\"}",
            "{\"m\":[9,3],\"t\":\"fox\"}",
            "{\"n\":4,\"from\":3,\"t\":\"fox\",\"k\":\"x\"}" };
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, new String[] { "a", "b", "c", "e" }, docs, docs.length).failed());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static org.opensearch.action.search.SearchResponse search(SearchSourceBuilder s) {
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, i -> InfinoAccess.NONE, s, true, null, System.nanoTime());
    }

    private static List<String> ids(SearchHit[] hits) {
        return Arrays.stream(hits).map(SearchHit::getId).toList();
    }

    public void testEverySortUsedOncePagesWithSequenceNumbersAndUnderAScore() {
        List<String> bad = new ArrayList<>();
        for (String field : List.of("n", "m", "to", "d", "ip", "k", "_seq_no", "_id")) {
            for (SortOrder o : SortOrder.values()) {
                Object[] stands = field.startsWith("_") ? new Object[] { null }
                    : field.equals("ip") ? new Object[] { "_last", "_first" }
                    : new Object[] { "_last", "_first", field.equals("k") ? "xx" : 4 };
                for (Object missing : stands) {
                    for (boolean score : new boolean[] { false, true }) {
                        SortBuilder<?> by = missing == null ? SortBuilders.fieldSort(field).order(o) : SortBuilders.fieldSort(field).order(o).missing(missing);
                        SearchSourceBuilder s = new SearchSourceBuilder().size(10).docValueField("n").docValueField("to").seqNoAndPrimaryTerm(true).version(true);
                        if (score) {
                            s.query(QueryBuilders.matchQuery("t", "fox")).sort(SortBuilders.scoreSort());
                        }
                        s.sort(by);
                        String what = field + " " + o + " " + missing + " score " + score;
                        try {
                            SearchHit[] whole = search(s).getHits().getHits();
                            SearchHit a = Arrays.stream(whole).filter(h -> h.getId().equals("a")).findFirst().get();
                            if (whole.length != 4 || !a.field("n").getValues().toString().equals("[7]") || !a.field("to").getValues().toString().equals("[2, 8]")) {
                                bad.add(what + " shows " + a.getFields());
                            }
                            if (!score) {
                                List<String> walked = new ArrayList<>();
                                SearchHit[] page = search(s.shallowCopy().size(1)).getHits().getHits();
                                while (page.length > 0 && walked.size() < 9) {
                                    walked.add(page[0].getId());
                                    page = search(s.shallowCopy().size(1).searchAfter(page[0].getSortValues())).getHits().getHits();
                                }
                                if (!walked.equals(ids(whole))) {
                                    bad.add(what + " whole " + ids(whole) + " walked " + walked);
                                }
                            }
                        } catch (Exception e) {
                            bad.add(what + " threw " + e.getMessage());
                        }
                    }
                }
            }
        }
        assertEquals(String.join("\n", bad), List.of(), bad);
    }

    /** The target's own values are shown whether or not the sort on it is the column itself. */
    public void testTopHitsUnderAStandInShowTheTarget() {
        for (Object missing : new Object[] { "_last", 100 }) {
            TopHits top = search(
                new SearchSourceBuilder().size(0)
                    .aggregation(
                        AggregationBuilders.topHits("top").sort(SortBuilders.fieldSort("to").order(SortOrder.DESC).missing(missing))
                            .docValueField("to")
                            .docValueField("n")
                    )
            ).getAggregations().get("top");
            List<String> shown = Arrays.stream(top.getHits().getHits()).map(h -> h.getId() + (h.field("to") == null ? "" : h.field("to").getValues())).toList();
            assertEquals(missing instanceof String ? List.of("a[2, 8]", "e[3]", "b[1]") : List.of("c", "a[2, 8]", "e[3]"), shown);
        }
    }
}
