/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** A hit shows no value longer than its field's {@code ignore_above}, on an index with no {@code copy_to} too. */
public class InfinoIgnoredValuesTests extends OpenSearchTestCase {
    private static final String TABLE = "ignored_values";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        String keyword = "{\"type\":\"keyword\",\"ignore_above\":5}";
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"k\":" + keyword + ",\"t\":{\"type\":\"text\",\"fields\":{\"raw\":" + keyword + "}}}}");
        String[] docs = { "{\"k\":\"short\",\"t\":\"short\"}", "{\"k\":\"far too long\",\"t\":\"far too long\"}" };
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, new String[] { "a", "b" }, docs, docs.length).failed());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static SearchResponse search(SearchSourceBuilder source) {
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime());
    }

    private static List<String> shown(SearchHit[] hits) {
        return Arrays.stream(hits).map(h -> {
            Map<String, Object> fields = new TreeMap<>();
            for (DocumentField f : h.getDocumentFields().values()) {
                fields.put(f.getName(), f.getValues());
            }
            return h.getId() + fields;
        }).toList();
    }

    public void testASearchLeavesOutAnIgnoredValue() {
        List<String> expected = List.of("a{k=[short], t.raw=[short]}", "b{}");
        SearchSourceBuilder docValues = new SearchSourceBuilder().sort("_id").docValueField("k").docValueField("t.raw");
        assertEquals(expected, shown(search(docValues).getHits().getHits()));
        SearchSourceBuilder fields = new SearchSourceBuilder().sort("_id").fetchField("k").fetchField("t.raw");
        assertEquals(expected, shown(search(fields).getHits().getHits()));
        TopHits top = search(
            new SearchSourceBuilder().size(0)
                .aggregation(AggregationBuilders.topHits("top").sort(SortBuilders.fieldSort("_id")).docValueField("k").docValueField("t.raw"))
        ).getAggregations().get("top");
        assertEquals(expected, shown(top.getHits().getHits()));
    }
}
