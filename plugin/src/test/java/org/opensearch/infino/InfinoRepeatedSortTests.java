/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.script.Script;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScriptSortBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortMode;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Arrays;
import java.util.List;

/** A search may name one field in several of its sorts, and each hands its own value back. */
public class InfinoRepeatedSortTests extends OpenSearchTestCase {
    private static final String TABLE = "repeated_sort";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(
            TABLE,
            "{\"properties\":{\"n\":{\"type\":\"long\"},\"m\":{\"type\":\"long\"},\"sort1\":{\"type\":\"long\"},"
                + "\"to\":{\"type\":\"long\"},\"from\":{\"type\":\"long\",\"copy_to\":\"to\"},\"d\":{\"type\":\"date\",\"format\":\"yyyy/MM/dd HH:mm||epoch_millis\"},\"ip\":{\"type\":\"ip\"}}}"
        );
        String[] docs = {
            "{\"n\":7,\"from\":2,\"m\":[5,1],\"sort1\":70,\"d\":1577923200000,\"ip\":\"10.0.0.2\"}",
            "{\"n\":1,\"from\":1,\"m\":[2],\"sort1\":10,\"d\":1577836800000,\"ip\":\"10.0.0.1\"}",
            "{\"from\":3,\"m\":[9,3],\"sort1\":90,\"d\":1578009600000,\"ip\":\"10.0.0.3\"}" };
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, new String[] { "a", "b", "c" }, docs, docs.length).failed());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static SearchSourceBuilder sorted(SortBuilder<?>... sorts) {
        SearchSourceBuilder source = new SearchSourceBuilder();
        Arrays.stream(sorts).forEach(source::sort);
        return source;
    }

    private static SearchResponse search(SearchSourceBuilder source) {
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime());
    }

    /** Each hit's id and its first {@code sorts} sort values: a page's hits carry the row id after them. */
    private static List<String> hits(SearchHit[] hits, int sorts) {
        return Arrays.stream(hits).map(h -> h.getId() + Arrays.toString(Arrays.copyOf(h.getSortValues(), sorts))).toList();
    }

    private static List<String> hits(SearchSourceBuilder source) {
        return hits(search(source).getHits().getHits(), source.sorts().size());
    }

    private static List<String> ids(SearchSourceBuilder source) {
        return Arrays.stream(search(source).getHits().getHits()).map(SearchHit::getId).toList();
    }

    private static FieldSortBuilder by(String field, SortOrder order) {
        return SortBuilders.fieldSort(field).order(order);
    }

    public void testEachSortOnAFieldHandsItsOwnValueBack() {
        List<String> twice = List.of("b[1, 1]", "a[7, 7]", "c[" + Long.MAX_VALUE + ", " + Long.MIN_VALUE + "]");
        SortBuilder<?>[] sorts = { by("n", SortOrder.ASC), by("n", SortOrder.DESC) };
        assertEquals(twice, hits(sorted(sorts)));
        assertEquals(twice, hits(sorted(sorts).collapse(new CollapseBuilder("sort1"))));
        TopHits top = search(
            new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.topHits("top").sorts(List.of(sorts)))
        ).getAggregations().get("top");
        assertEquals(twice, hits(top.getHits().getHits(), sorts.length));
        assertEquals(
            List.of("a[1, 5]", "b[2, 2]", "c[3, 9]"),
            hits(sorted(by("m", SortOrder.ASC).sortMode(SortMode.MIN), by("m", SortOrder.DESC).sortMode(SortMode.MAX)))
        );
        assertEquals(List.of("b[10.0.0.1, 10.0.0.1]", "a[10.0.0.2, 10.0.0.2]", "c[10.0.0.3, 10.0.0.3]"), hits(sorted(by("ip", SortOrder.ASC), by("ip", SortOrder.DESC))));
    }

    public void testAFieldNamedAsTheAliasKeepsItsValues() {
        assertEquals(
            List.of("b[1, 1, 10]", "a[7, 7, 70]", "c[" + Long.MAX_VALUE + ", " + Long.MIN_VALUE + ", 90]"),
            hits(sorted(by("n", SortOrder.ASC), by("n", SortOrder.DESC), by("sort1", SortOrder.ASC)))
        );
    }

    /** a holds 7 and c holds nothing: the first sort ties them, and only the column's own values tell them apart. */
    public void testAStandInForAMissingValueStaysInItsOwnSort() {
        FieldSortBuilder standIn = by("n", SortOrder.ASC).missing(7);
        assertEquals(List.of("b[1, 1]", "a[7, 7]", "c[7, " + Long.MIN_VALUE + "]"), hits(sorted(standIn, by("n", SortOrder.DESC))));
        assertEquals(List.of("b[1, 1]", "c[7, " + Long.MAX_VALUE + "]", "a[7, 7]"), hits(sorted(standIn, by("n", SortOrder.DESC).missing("_first"))));
    }

    /** a and c tie on 7, and the script reads the field's own values: 7 and none. */
    public void testAScriptBesideAStandInReadsTheFieldsOwnValue() {
        SortBuilder<?> script = new ScriptSortBuilder(new Script("doc['n'].size() == 0 ? 0 : doc['n'].value"), ScriptSortBuilder.ScriptSortType.NUMBER);
        assertEquals(List.of("b", "c", "a"), ids(sorted(by("n", SortOrder.ASC).missing(7), script)));
        assertEquals(List.of("b", "a", "c"), ids(sorted(by("n", SortOrder.ASC).missing(7), ((ScriptSortBuilder) script).order(SortOrder.DESC))));
    }

    /** The first sort ties every row, and the script's value is not selected under the name of the field it reads. */
    public void testAScriptOnAFieldNamedAsItsAliasOrdersByTheScript() {
        SortBuilder<?> tie = new ScriptSortBuilder(new Script("doc['sort1'].value * 0"), ScriptSortBuilder.ScriptSortType.NUMBER);
        SortBuilder<?> reversed = new ScriptSortBuilder(new Script("0 - doc['sort1'].value"), ScriptSortBuilder.ScriptSortType.NUMBER);
        assertEquals(List.of("c", "a", "b"), ids(sorted(tie, reversed)));
    }

    public void testTopHitsShowTheCopyTargetTheySortBy() {
        TopHits top = search(
            new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.topHits("top").sort(by("to", SortOrder.DESC)).docValueField("to"))
        ).getAggregations().get("top");
        assertEquals(
            List.of("c[3]", "a[2]", "b[1]"),
            Arrays.stream(top.getHits().getHits()).map(h -> h.getId() + h.field("to").getValues()).toList()
        );
    }

    /** Document d has no copied value: its sort uses the stand-in, and its doc values stay empty. */
    public void testTopHitsKeepAStandInOutOfTheCopyTarget() {
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, new String[] { "d" }, new String[] { "{\"n\":4}" }, 1).failed());
        FieldSortBuilder sort = by("to", SortOrder.DESC).missing(9);
        TopHits top = search(
            new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.topHits("top").sort(sort).size(4).docValueField("to"))
        ).getAggregations().get("top");
        assertEquals(
            List.of("d[9]none", "c[3][3]", "a[2][2]", "b[1][1]"),
            Arrays.stream(top.getHits().getHits())
                .map(h -> h.getId() + Arrays.toString(h.getSortValues()) + (h.field("to") == null ? "none" : h.field("to").getValues()))
                .toList()
        );
    }

    public void testAPageResumesPastADateWithAStandInInItsFieldsFormat() {
        SearchSourceBuilder source = sorted(by("d", SortOrder.ASC).missing(1893456000000L));
        assertEquals(List.of("a", "c"), ids(source.searchAfter(new Object[] { "2020/01/01 00:00" })));
    }

    public void testAPageResumesPastARepeatedDateInItsFieldsFormat() {
        SearchSourceBuilder source = sorted(by("d", SortOrder.ASC), by("d", SortOrder.DESC));
        assertEquals(3, search(source).getHits().getHits().length);
        SearchHit[] rest = search(source.searchAfter(new Object[] { "2020/01/01 00:00", "2020/01/01 00:00" })).getHits().getHits();
        assertEquals(List.of("a", "c"), Arrays.stream(rest).map(SearchHit::getId).toList());
    }
}
