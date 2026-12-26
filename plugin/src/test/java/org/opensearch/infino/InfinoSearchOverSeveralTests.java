/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.metrics.InternalCardinality;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** Fields of every type, and ones named like the table's own columns, searched over several indices. */
public class InfinoSearchOverSeveralTests extends OpenSearchTestCase {
    private static final String MAPPING = "{\"properties\":{\"source\":{\"type\":\"keyword\"},\"score\":{\"type\":\"integer\"},\"plain\":{\"type\":\"keyword\"},"
        + "\"f\":{\"type\":\"float\"},\"h\":{\"type\":\"half_float\"},\"d\":{\"type\":\"double\"},\"at\":{\"type\":\"date\"},\"ip\":{\"type\":\"ip\"},\"b\":{\"type\":\"boolean\"},"
        + "\"u\":{\"type\":\"unsigned_long\"},\"sc\":{\"type\":\"scaled_float\",\"scaling_factor\":100},\"title\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}}}}}";
    private static final List<Index> INDICES = List.of(new Index("over_several_types_a", "_na_"), new Index("over_several_types_b", "_na_"));

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        for (Index i : INDICES) {
            InfinoNative.dropTable(i.getName());
            InfinoNative.ensureTable(i.getName(), MAPPING);
            String[] ids = new String[60];
            String[] docs = new String[60];
            for (int n = 0; n < 60; n++) {
                ids[n] = i.getName() + n;
                docs[n] = n % 11 == 0 ? "{\"plain\":\"p0\"}" : "{\"source\":\"s" + n % 7 + "\",\"score\":" + n % 5 + ",\"plain\":\"p" + n % 7 + "\",\"f\":" + n * 1.1 + ",\"h\":" + n * 0.3
                    + ",\"d\":" + n * 1.7 + ",\"at\":" + (1_700_000_000_123L + n * 7_777L) + ",\"ip\":\"10.0.0." + n + "\",\"b\":" + (n % 2 == 0) + ",\"u\":" + n
                    + ",\"sc\":" + n * 0.37 + ",\"title\":\"word " + n + "\"}";
            }
            assertEquals(60, InfinoNative.indexBatch(i.getName(), ids, docs, 60).ok());
        }
    }

    @Override
    public void tearDown() throws Exception {
        INDICES.forEach(i -> InfinoNative.dropTable(i.getName()));
        super.tearDown();
    }

    private static SearchResponse search(List<Index> indices, SearchSourceBuilder source) {
        return InfinoSearch.search(indices, Index::getName, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime()).response();
    }

    /** A field named like one of the table's own columns counts over several indices as any other. */
    public void testAFieldNamedLikeAReservedColumnCountsOverSeveral() {
        List<String> wrong = new ArrayList<>();
        for (List<Index> indices : List.of(INDICES.subList(0, 1), INDICES)) {
            for (Map.Entry<String, Long> field : Map.of("source", 7L, "score", 5L, "plain", 7L).entrySet()) {
                long distinct = search(indices, new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.cardinality("a").field(field.getKey())))
                    .getAggregations().<InternalCardinality>get("a").getValue();
                if (distinct != field.getValue()) {
                    wrong.add(field.getKey() + " over " + indices.size() + ": " + distinct);
                }
            }
        }
        assertEquals(List.of(), wrong);
    }

    private static String shown(SearchHit h) {
        return h.getId() + Arrays.stream(h.getSortValues()).map(v -> v == null ? "null" : v.getClass().getSimpleName() + ":" + v).toList() + h.getSourceAsString();
    }

    /** A page that shares the aggregations' read has the hits and the sort values it has alone, whatever the sort's type. */
    public void testASharedReadGivesTheSortValuesThePageGivesAlone() {
        AggregationBuilder agg = AggregationBuilders.terms("t").field("plain");
        List<String> wrong = new ArrayList<>();
        for (String field : List.of("source", "score", "plain", "f", "h", "d", "at", "ip", "b", "u", "sc", "title.keyword", "_id")) {
            for (SortOrder order : SortOrder.values()) {
                for (int from : new int[] { 0, 5 }) {
                    SearchSourceBuilder alone = new SearchSourceBuilder().size(100).from(from).trackTotalHits(true).sort(field, order);
                    SearchSourceBuilder both = new SearchSourceBuilder().size(100).from(from).trackTotalHits(true).sort(field, order).aggregation(agg);
                    List<String> a = Arrays.stream(search(INDICES, alone).getHits().getHits()).map(InfinoSearchOverSeveralTests::shown).toList();
                    List<String> b = Arrays.stream(search(INDICES, both).getHits().getHits()).map(InfinoSearchOverSeveralTests::shown).toList();
                    for (int i = 0; i < Math.max(a.size(), b.size()); i++) {
                        if (a.size() != b.size() || !a.get(i).equals(b.get(i))) {
                            wrong.add(field + " " + order + " from " + from + " sizes " + a.size() + "/" + b.size() + "\n " + (i < a.size() ? a.get(i) : "") + "\n " + (i < b.size() ? b.get(i) : ""));
                            break;
                        }
                    }
                }
            }
        }
        assertEquals(List.of(), wrong);
    }

    /** Fields and the type each of the two indices maps them as; null where one does not. */
    private static final String[][] TYPES = {
        { "il", "integer", "long" }, { "fd", "float", "double" }, { "hf", "half_float", "float" }, { "id", "integer", "double" }, { "sb", "short", "byte" },
        { "ul", "unsigned_long", "long" }, { "dn", "date", "date_nanos" }, { "kk", "keyword", "keyword" }, { "kl", "keyword", "keyword" }, { "ll", "long", "long" },
        { "bb", "boolean", "boolean" }, { "ip", "ip", "ip" }, { "dl", "double", "double" }, { "tk", "text", "keyword" }, { "only", "integer", null } };

    private static String value(String f, int table, int n) {
        return switch (f) {
            case "il", "sb", "ul" -> "" + n % 9;
            case "id" -> table == 0 ? "" + n % 9 : n % 9 + (n % 2 == 0 ? ".0" : ".5");
            case "fd", "hf", "dl" -> n % 13 == 0 ? "-0.0" : n % 13 == 1 ? "0.0" : "" + n % 7 * 0.1;
            case "dn" -> "" + (1_700_000_000_123L + n % 5);
            case "kk", "tk" -> "\"k" + n % 8 + "\"";
            case "kl" -> table == 0 ? "\"k" + n % 8 + "\"" : n % 3 == 0 ? "[\"k" + n % 11 + "\",\"z\"]" : "\"k" + n % 4 + "\"";
            case "ll" -> table == 0 ? "" + n % 8 : n % 3 == 0 ? "[" + n % 11 + ",3000000000]" : "" + n % 4;
            case "bb" -> n % 2 == 0 ? "true" : "\"false\"";
            case "ip" -> n % 2 == 0 ? "\"10.0.0." + n % 6 + "\"" : "\"::ffff:10.0.0." + n % 6 + "\"";
            default -> "" + n % 4;
        };
    }

    /** Whole indices that store a field as different types answer as a query that keeps every row does. */
    public void testWholeIndicesAnswerAsAQueryKeepingEveryRow() {
        for (int rows : new int[] { 60, 5_000 }) {
            for (int t = 0; t < 2; t++) {
                String table = INDICES.get(t).getName();
                StringBuilder mapping = new StringBuilder("{\"properties\":{\"uid\":{\"type\":\"integer\"}");
                for (String[] f : TYPES) {
                    if (f[t + 1] != null) {
                        mapping.append(",\"").append(f[0]).append("\":{\"type\":\"").append(f[t + 1]).append("\"}");
                    }
                }
                InfinoNative.dropTable(table);
                InfinoNative.ensureTable(table, mapping + "}}");
                String[] ids = new String[rows];
                String[] docs = new String[rows];
                for (int n = 0; n < rows; n++) {
                    StringBuilder doc = new StringBuilder("{\"uid\":" + n);
                    for (String[] f : TYPES) {
                        if (f[t + 1] != null && n % 17 != 0) {
                            doc.append(",\"").append(f[0]).append("\":").append(value(f[0], t, n));
                        }
                    }
                    ids[n] = t + "-" + n;
                    docs[n] = doc + "}";
                }
                assertEquals(rows, InfinoNative.indexBatch(table, ids, docs, rows).ok());
            }
            List<String> wrong = new ArrayList<>();
            for (List<Index> over : List.of(INDICES, List.of(INDICES.get(1), INDICES.get(0)))) {
                for (String[] f : TYPES) {
                    for (AggregationBuilder agg : List.of(
                        AggregationBuilders.cardinality("a").field(f[0]),
                        AggregationBuilders.terms("a").field(f[0]).size(100),
                        AggregationBuilders.terms("a").field(f[0]).size(100).order(BucketOrder.key(true)).subAggregation(AggregationBuilders.max("m").field("uid")).subAggregation(AggregationBuilders.cardinality("c").field("il")),
                        AggregationBuilders.terms("a").field("kk").subAggregation(AggregationBuilders.terms("b").field(f[0]).size(100)),
                        AggregationBuilders.count("a").field(f[0])
                    )) {
                        String whole = aggregated(over, new SearchSourceBuilder().size(0).aggregation(agg));
                        String kept = aggregated(over, new SearchSourceBuilder().size(0).query(QueryBuilders.rangeQuery("uid").gte(0)).aggregation(agg));
                        if (!whole.equals(kept)) {
                            wrong.add("\n" + f[0] + " " + over.get(0).getName() + " " + agg + "\n  whole " + whole + "\n  kept  " + kept);
                        }
                    }
                }
            }
            assertEquals(rows + " rows", List.of(), wrong);
        }
    }

    /** The first aggregation of {@code source} over {@code indices}, or why it is refused. */
    private static String aggregated(List<Index> indices, SearchSourceBuilder source) {
        try {
            return search(indices, source).getAggregations().asList().get(0).toString();
        } catch (IllegalArgumentException e) {
            return e.toString();
        }
    }
}
