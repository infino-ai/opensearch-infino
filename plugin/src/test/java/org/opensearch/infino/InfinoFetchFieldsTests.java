/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.search.TotalHits;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.document.DocumentField;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.index.mapper.ParseContext;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.metrics.InternalTopHits;
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.StoredFieldsContext;
import org.opensearch.search.fetch.subphase.FieldAndFormat;
import org.opensearch.test.OpenSearchTestCase;

import java.math.BigInteger;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/** What a search over a table asks by fields, docvalue_fields and stored_fields, and what each hit shows of it. */
public class InfinoFetchFieldsTests extends OpenSearchTestCase {

    /** A token_count field at the root, one under an object, a multi-field, one without doc values, and one under a nested object. */
    private static final MappingMetadata MAPPING = new MappingMetadata("_doc", Map.of("properties", Map.of(
        "count",
        Map.of("type", "token_count", "analyzer", "standard"),
        "count_without_dv",
        Map.of("type", "token_count", "analyzer", "standard", "doc_values", false),
        "title",
        Map.of("type", "text", "fields", Map.of("length", Map.of("type", "token_count", "analyzer", "standard"))),
        "meta",
        Map.of("properties", Map.of("words", Map.of("type", "token_count", "analyzer", "standard"))),
        "parts",
        Map.of("type", "nested", "properties", Map.of("words", Map.of("type", "token_count", "analyzer", "standard"))),
        "name",
        Map.of("type", "keyword")
    )));

    private static FieldAndFormat field(String name) {
        return new FieldAndFormat(name, null);
    }

    public void testTokenCountFieldsAreFoundThroughObjectsAndMultiFieldsButNotNested() {
        Map<String, Boolean> expected = new LinkedHashMap<>();
        expected.put("count", true);
        expected.put("count_without_dv", false);
        expected.put("title.length", true);
        expected.put("meta.words", true);
        assertEquals(expected, new LinkedHashMap<>(InfinoTokenCounts.fields(MAPPING)));
    }

    public void testRequestedFieldsMatchByPatternAndTakeTheFieldsFormat() {
        List<String> fields = List.of("count", "title.length", "meta.words");
        Map<String, String> requested = InfinoTokenCounts.requested(
            fields,
            List.of(new FieldAndFormat("count", "0.00"), new FieldAndFormat("meta.*", "0.0")),
            List.of(new FieldAndFormat("count", "0.0"), field("name"))
        );
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("count", "0.0");
        expected.put("meta.words", "0.0");
        assertEquals(expected, requested);
        assertTrue(InfinoTokenCounts.requested(fields, List.of(field("name")), List.of(field("other*"))).isEmpty());
    }

    public void testValuesAreTheDocValuesAscendingAsLongsOrInTheFormat() {
        ParseContext.Document doc = new ParseContext.Document();
        doc.add(new SortedNumericDocValuesField("count", 4));
        doc.add(new SortedNumericDocValuesField("count", 1));
        doc.add(new StoredField("count", 9));
        doc.add(new SortedNumericDocValuesField("other", 7));
        assertEquals(List.of(1L, 4L), InfinoTokenCounts.values(doc, "count", null));
        assertEquals(List.of(1L, 4L), InfinoTokenCounts.values(doc, "count", InfinoSearch.USE_FIELD_MAPPING));
        assertEquals(List.of("1.00", "4.00"), InfinoTokenCounts.values(doc, "count", "0.00"));
        assertTrue(InfinoTokenCounts.values(doc, "missing", null).isEmpty());
    }

    public void testDocValueFieldsOnATokenCountWithoutDocValuesIsRefused() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearchChecks.checkTokenCountDocValues(new SearchSourceBuilder().docValueField("count_*"), MAPPING)
        );
        assertEquals(
            "Can't load fielddata on [count_without_dv] because fielddata is unsupported on fields of type [integer]. Use doc values instead.",
            e.getMessage()
        );
        InfinoSearchChecks.checkTokenCountDocValues(new SearchSourceBuilder().docValueField("count"), MAPPING);
        InfinoSearchChecks.checkTokenCountDocValues(new SearchSourceBuilder().fetchField("count_without_dv"), MAPPING);
    }

    /** A long_range, a date_range under an object, an ip_range, and a keyword. */
    private static final Map<String, Object> RANGES = Map.of(
        "r",
        Map.of("type", "long_range"),
        "o",
        Map.of("properties", Map.of("span", Map.of("type", "date_range"))),
        "ip",
        Map.of("type", "ip_range"),
        "k",
        Map.of("type", "keyword"),
        "la",
        Map.of("type", "alias", "path", "r")
    );

    /** {@link #RANGES} as the cluster keeps an index's mapping. */
    private static final MappingMetadata RANGE_MAPPING = new MappingMetadata("_doc", Map.of("properties", RANGES));

    public void testAFormatOnARangeFieldThatIsNotADateIsRefused() {
        for (String field : List.of("r", "*", "ip")) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> InfinoSearchChecks.checkRangeFetchFields(new SearchSourceBuilder().fetchField(field, "epoch_millis"), RANGE_MAPPING)
            );
            assertTrue(e.getMessage(), e.getMessage().startsWith("[infino] fields [" + field + "] with format [epoch_millis] reaches ["));
        }
        // Without a format, or on a date_range, a range field is served.
        for (String field : List.of("r", "*", "r.*", "o.span", "o.*", "ip")) {
            InfinoSearchChecks.checkRangeFetchFields(new SearchSourceBuilder().fetchField(field), RANGE_MAPPING);
        }
        InfinoSearchChecks.checkRangeFetchFields(new SearchSourceBuilder().fetchField("o.*", "epoch_millis"), RANGE_MAPPING);
        // A search that returns no hits fetches no fields.
        InfinoSearchChecks.checkRangeFetchFields(new SearchSourceBuilder().fetchField("r", "epoch_millis").size(0), RANGE_MAPPING);
    }

    public void testAFormatOnARangeFieldThatIsNotADateInTopHitsIsRefused() {
        TopHitsAggregationBuilder topHits = AggregationBuilders.topHits("top").fetchField("r", "epoch_millis");
        SearchSourceBuilder nested = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.terms("by").field("k").subAggregation(topHits));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoSearchChecks.checkRangeFetchFields(nested, RANGE_MAPPING));
        assertTrue(e.getMessage(), e.getMessage().startsWith("[infino] fields [r] with format [epoch_millis] reaches [r]"));
        // A date_range takes a format, and top_hits of size 0 fetches no fields.
        InfinoSearchChecks.checkRangeFetchFields(
            new SearchSourceBuilder().aggregation(AggregationBuilders.topHits("top").fetchField("o.span", "epoch_millis")),
            RANGE_MAPPING
        );
        InfinoSearchChecks.checkRangeFetchFields(
            new SearchSourceBuilder().aggregation(AggregationBuilders.topHits("top").size(0).fetchField("r", "epoch_millis")),
            RANGE_MAPPING
        );
    }

    public void testRangeFieldsAreReadFromTheSourceAsStockGivesThem() {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            "{\"k\":\"a\",\"r\":[{\"gte\":1,\"lt\":5},{\"gt\":7}],\"o\":{\"span\":{\"gte\":\"2016-01-01\"}},\"ip\":\"10.0.0.0/8\"}",
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.of(RANGE_MAPPING).requested(List.of(field("*"), new FieldAndFormat("o.span", "epoch_millis"))),
            List.of(),
            List.of(field("*"), new FieldAndFormat("o.span", "epoch_millis")),
            Map.of(),
            List.of()
        );
        assertEquals(List.of("a"), h.field("k").getValues());
        assertEquals(List.of(Map.of("gte", 1L, "lt", 5L), Map.of("gt", 7L)), h.field("r").getValues());
        assertEquals(List.of(Map.of("gte", "1451606400000")), h.field("o.span").getValues());
        assertEquals(List.of("10.0.0.0/8"), h.field("ip").getValues());
        // An alias shows its target's ranges under its own name.
        assertEquals(h.field("r").getValues(), h.field("la").getValues());
        assertNull(h.field("r.gte"));
        assertNull(h.field("o.span.gte"));
        assertEquals(5, h.getDocumentFields().size());
    }

    public void testAMaskedRangeShowsItsHashAsItIs() {
        // A masked field's values leave as their hash, which no range parses.
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        List<FieldAndFormat> star = List.of(field("*"));
        InfinoSearch.fillRequested(
            h,
            "{\"r\":{\"gte\":\"9f86d081884c7d65\",\"lte\":\"5\"},\"ip\":\"e3b0c44298fc1c14\"}",
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.of(RANGE_MAPPING).requested(star),
            List.of(),
            star,
            Map.of(),
            List.of()
        );
        assertEquals(List.of(Map.of("gte", "9f86d081884c7d65", "lte", "5")), h.field("r").getValues());
        assertEquals(List.of("e3b0c44298fc1c14"), h.field("ip").getValues());
    }

    public void testAnIgnoredRangeFieldAndOneTheSourceLacksGiveNothing() {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            "{\"r\":{\"gte\":1}}",
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.of(RANGE_MAPPING).requested(List.of(field("*"))),
            List.of(),
            List.of(field("*")),
            Map.of(),
            List.of("r")
        );
        // Stock skips a field by its own name in _ignored, so an alias to it still shows its value.
        assertEquals(Set.of("la"), h.getDocumentFields().keySet());
    }

    /** {@code a} and {@code target}, which {@code a} copies into, as keyword columns, with the list column of {@code target}. */
    private static final Map<String, InfinoNative.Column> KEYWORDS = Map.of(
        "a",
        new InfinoNative.Column("a", "str", false, false),
        "target",
        new InfinoNative.Column("target", "str", false, false),
        "target[]",
        InfinoNative.Column.list("target[]", "str")
    );

    /** {@code a} copying into {@code target}. */
    private static final Map<String, List<String>> A_TO_TARGET = Map.of("a", List.of("target"));

    /**
     * The doc values a hit of source {@code raw} shows of {@code a} and of
     * {@code target}, which {@code a} copies into and whose columns hold
     * {@code indexed}, under {@code access}.
     */
    private static SearchHit copied(String raw, Map<String, Object> indexed, InfinoAccess access) {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            access.read("d", raw),
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(field("a"), field("target")),
            List.of(),
            KEYWORDS,
            List.of(),
            InfinoSearch.CopyTargets.of(A_TO_TARGET, Map.of(), List.of(field("a"), field("target")), List.of(), KEYWORDS),
            indexed,
            access
        );
        return h;
    }

    public void testATargetShowsWhatTheTableIndexedByTheTargetsOwnFieldRules() {
        String raw = "{\"a\":\"x\",\"target\":\"y\"}";
        Map<String, Object> indexed = Map.of("target[]", List.of("y", "x"));
        // Without rules the target holds its own value and the copied one.
        assertEquals(List.of("x", "y"), copied(raw, indexed, InfinoAccess.NONE).field("target").getValues());
        // Only a allowed: the target is hidden, its copied values with it.
        SearchHit onlyA = copied(raw, indexed, new InfinoAccess(null, f -> f.equals("a"), null));
        assertEquals(List.of("x"), onlyA.field("a").getValues());
        assertNull(onlyA.field("target"));
        // Only the target masked: a copied value leaves as the target's hash.
        UnaryOperator<String> hash = s -> "h(" + s + ")";
        SearchHit maskedTarget = copied(raw, indexed, new InfinoAccess(null, null, f -> f.equals("target") ? hash : null));
        assertEquals(List.of("x"), maskedTarget.field("a").getValues());
        assertEquals(List.of("h(x)", "h(y)"), maskedTarget.field("target").getValues());
        // a hidden or masked, the target not: stock reads the target's doc values by its own name.
        SearchHit hiddenA = copied(raw, indexed, new InfinoAccess(null, f -> f.equals("target"), null));
        assertNull(hiddenA.field("a"));
        assertEquals(List.of("x", "y"), hiddenA.field("target").getValues());
        SearchHit maskedA = copied(raw, indexed, new InfinoAccess(null, null, f -> f.equals("a") ? hash : null));
        assertEquals(List.of("h(x)"), maskedA.field("a").getValues());
        assertEquals(List.of("x", "y"), maskedA.field("target").getValues());
    }

    public void testAValueLongerThanIgnoreAboveIsNoValueOfTheField() {
        InfinoNative.Column k = new InfinoNative.Column("k", "str", false, false);
        InfinoNative.Column t = new InfinoNative.Column("t", "str", true, false);
        Map<String, InfinoNative.Column> cols = Map.of("k", k, "o.k", new InfinoNative.Column("o.k", "str", false, false), "t", t, "t.raw", t, "alias", k);
        String keyword = "{\"type\":\"keyword\",\"ignore_above\":5}";
        Map<String, InfinoSourceRule> rules = InfinoNative.Mapping.of(
            "{\"properties\":{\"k\":" + keyword + ",\"o\":{\"properties\":{\"k\":" + keyword + "}},\"alias\":{\"type\":\"alias\",\"path\":\"k\"},"
                + "\"t\":{\"type\":\"text\",\"fields\":{\"raw\":" + keyword + "}}}}"
        ).sourceRules();
        String raw = "{\"k\":[\"b\",\"eps ilon\",\"a\",\"b\"],\"t\":[\"ab\",\"long text\"],\"o\":[{\"k\":\"abcdef\"},{\"k\":\"abcde\"}]}";
        List<FieldAndFormat> all = List.of(field("k"), field("alias"), field("o.*"), field("o.k"), field("t"), field("t.raw"));
        for (boolean docValues : new boolean[] { true, false }) {
            SearchHit h = hit(raw, docValues ? all : List.of(), docValues ? List.of() : all, cols, rules);
            List<String> kept = docValues ? List.of("a", "b") : List.of("b", "a", "b");
            assertEquals(kept, h.field("k").getValues());
            assertEquals(kept, h.field("alias").getValues());
            assertEquals(List.of("abcde"), h.field("o.k").getValues());
            assertEquals(List.of("ab"), h.field("t.raw").getValues());
            assertEquals("the text itself has no limit", List.of("ab", "long text"), h.field("t").getValues());
            // Lengths are counted in UTF-16 units, a number's by its text; a field left with no value is not shown.
            for (String value : List.of("\"abcdef\"", "123456", "\"\ud83d\ude00\ud83d\ude00\ud83d\ude00\"")) {
                SearchHit none = hit("{\"k\":" + value + "}", docValues ? all : List.of(), docValues ? List.of() : all, cols, rules);
                assertEquals(value, Set.of(), none.getDocumentFields().keySet());
            }
        }
    }

    private static SearchHit hit(
        String raw,
        List<FieldAndFormat> docValues,
        List<FieldAndFormat> fetched,
        Map<String, InfinoNative.Column> cols,
        Map<String, InfinoSourceRule> rules
    ) {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            raw,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            docValues,
            fetched,
            cols,
            List.of(),
            InfinoSearch.CopyTargets.of(Map.of(), rules, docValues, fetched, cols),
            Map.of(),
            InfinoAccess.NONE
        );
        return h;
    }

    public void testATargetFollowsTheCopyItsDocumentWasIndexedUnder() {
        // Indexed before the mapping gained the copy: the column holds the target's own value alone, as stock's doc values do.
        String raw = "{\"a\":\"x\",\"target\":\"y\"}";
        assertEquals(List.of("y"), copied(raw, Map.of("target", "y"), InfinoAccess.NONE).field("target").getValues());
        // Nothing indexed there: no doc values, though the current copy_to would copy a's value.
        assertNull(copied("{\"a\":\"x\"}", Map.of(), InfinoAccess.NONE).field("target"));
    }

    /** The doc values a hit of source {@code raw} shows of {@code target}, of columns {@code cols}, whose columns hold {@code indexed}. */
    private static List<Object> indexedAs(String raw, Map<String, InfinoNative.Column> cols, Map<String, Object> indexed) {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            raw,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(field("target")),
            List.of(),
            cols,
            List.of("target"),
            InfinoSearch.CopyTargets.of(A_TO_TARGET, Map.of(), List.of(field("target")), List.of(), cols),
            indexed,
            InfinoAccess.NONE
        );
        return h.field("target") == null ? null : h.field("target").getValues();
    }

    /** Numbers, booleans and addresses sent as another type are shown as the field's; a keyword's as text; a vector, a point and a masked field's as sent. */
    public void testDocValuesAreOfTheFieldsTypeWhateverWasSent() {
        String table = "doc_value_types";
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(
                table,
                "{\"properties\":{\"k\":{\"type\":\"keyword\"},\"l\":{\"type\":\"long\"},\"i\":{\"type\":\"integer\"},\"d\":{\"type\":\"double\"},\"f\":{\"type\":\"float\"},"
                    + "\"sf\":{\"type\":\"scaled_float\",\"scaling_factor\":100},\"b\":{\"type\":\"boolean\"},\"addr\":{\"type\":\"ip\"},\"point\":{\"type\":\"geo_point\"},\"xy\":{\"type\":\"xy_point\"},\"secret\":{\"type\":\"keyword\"},\"v\":{\"type\":\"knn_vector\",\"dimension\":16},\"bad\":{\"type\":\"long\",\"ignore_malformed\":true},\"text\":{\"type\":\"text\"}}}"
            );
            // A point's column is there once a document holds one.
            assertEquals(1, InfinoNative.indexBatch(table, new String[] { "p" }, new String[] { "{\"point\":[2.5,1.5],\"xy\":[9.5,8.5],\"v\":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}" }, 1).ok());
            Map<String, InfinoNative.Column> cols = new HashMap<>(InfinoNative.columns(table));
            assertTrue(cols.get("point").isString());
            cols.compute("secret", (name, c) -> c.masked(v -> "hidden"));
            String raw = "{\"k\":[true,3,1.5,12345678.9,0.0001,1e10,1e16,2.5e-7,-0.0,\"b\",\"3\"],\"l\":[5.7,\"4\"],\"i\":[3.9,\" 5 \",18446744073709551615],\"d\":2,\"f\":1.1,\"sf\":\"0.57\",\"b\":[true,\"false\"],\"addr\":[\"::ffff:10.0.0.2\",\"10.0.0.1\"],\"point\":[2.5,1.5],\"xy\":[9.5,8.5],\"secret\":[\"b\",\"a\"],\"v\":[0.9,0.1,0,0,0,0,0,0,0,0,0,0,0,0,0,1],\"bad\":\"x\",\"text\":7}";
            SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
            InfinoSearch.fillRequested(
                h,
                raw,
                InfinoMappingSource.WHOLE,
                InfinoRangeFetch.Requested.NONE,
                List.of(field("*")),
                List.of(),
                cols,
                List.of(),
                InfinoSearch.CopyTargets.NONE,
                Map.of(),
                InfinoAccess.NONE
            );
            Map<String, List<Object>> shown = new HashMap<>();
            h.getDocumentFields().forEach((name, field) -> shown.put(name, field.getValues()));
            assertEquals(List.of(7), shown.remove("text"));
            assertEquals(List.of(0.9, 0.1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1), shown.remove("v"));
            assertEquals(
                Map.ofEntries(
                    Map.entry("k", List.of("-0.0", "0.0001", "1.5", "10000000000.0", "12345678.9", "1e+16", "2.5e-7", "3", "b", "true")),
                    Map.entry("l", List.of(4L, 5L)),
                    Map.entry("i", List.of(3L, 5L, new BigInteger("18446744073709551615"))),
                    Map.entry("d", List.of(2.0)),
                    Map.entry("f", List.of((double) 1.1f)),
                    Map.entry("sf", List.of(0.5700000000000001)),
                    Map.entry("b", List.of(false, true)),
                    Map.entry("bad", List.of()),
                    Map.entry("addr", List.of("10.0.0.1", "10.0.0.2")),
                    Map.entry("point", List.of(2.5, 1.5)),
                    Map.entry("xy", List.of(9.5, 8.5)),
                    Map.entry("secret", List.of("b", "a"))
                ),
                shown
            );
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** {@code target} of column type {@code type}, with a list column of that element. */
    private static Map<String, InfinoNative.Column> target(String type) {
        return Map.of("target", new InfinoNative.Column("target", type, false, false), "target[]", InfinoNative.Column.list("target[]", type));
    }

    public void testATargetReadsItsIndexedValuesByItsType() {
        // A date: the instants the table read by the target's format, sorted as instants with duplicates kept, an unreadable one not there.
        String days = "{\"a\":[\"2024-05-07\",\"garbage\"],\"target\":1715299200000}";
        assertEquals(
            List.of("2024-05-07T00:00:00.000Z", "2024-05-10T00:00:00.000Z"),
            indexedAs(days, target("ts"), Map.of("target[]", List.of(1715299200000L, 1715040000000L)))
        );
        assertEquals(
            List.of("2024-05-06T00:00:00.000Z", "2024-05-06T00:00:00.000Z"),
            indexedAs("{\"a\":\"2024-05-06\",\"target\":\"2024-05-06\"}", target("ts"), Map.of("target[]", List.of(1714953600000L, 1714953600000L)))
        );
        // A format that reads numbers otherwise (epoch seconds): the column's instants as they are, printed in it.
        Map<String, InfinoNative.Column> seconds = Map.of(
            "target",
            new InfinoNative.Column("target", "ts", false, false, null, "epoch_second", null),
            "target[]",
            InfinoNative.Column.list("target[]", "ts")
        );
        assertEquals(List.of("1715040000"), indexedAs("{}", seconds, Map.of("target", 1715040000000L)));
        // A target the mapper ignored for its own malformed value: none indexed, none shown.
        assertNull(indexedAs("{\"target\":\"garbage\"}", target("ts"), Map.of()));
        // An integer target: the values in its range the table kept, not the source's others.
        assertEquals(List.of(5L), indexedAs("{\"a\":[\"3000000000\",\"5\"]}", target("i64"), Map.of("target", 5)));
        // Numbers sorted as longs with duplicates kept, past 2^53 too.
        assertEquals(
            List.of(2L, 2L, 9007199254740992L, 9007199254740993L),
            indexedAs("{}", target("i64"), Map.of("target[]", List.of(9007199254740993L, 2, 9007199254740992L, 2)))
        );
        // A keyword: sorted as bytes, each once.
        assertEquals(List.of("10", "2"), indexedAs("{}", target("str"), Map.of("target[]", List.of("2", "10", "2"))));
        // Booleans, false first.
        assertEquals(List.of(false, true), indexedAs("{}", target("bool"), Map.of("target[]", List.of(true, false))));
        // An ip: as stock prints it, ordered by its bytes, each once.
        Map<String, InfinoNative.Column> ip = Map.of(
            "target",
            new InfinoNative.Column("target", "str", false, false).typed(new InfinoNative.FieldType(InfinoNative.FieldType.IP, 0)),
            "target[]",
            InfinoNative.Column.list("target[]", "str")
        );
        assertEquals(
            List.of("10.0.0.2", "10.0.0.9", "10.0.0.10"),
            indexedAs("{}", ip, Map.of("target[]", List.of("::FFFF:10.0.0.2", "10.0.0.10", "10.0.0.9", "10.0.0.2")))
        );
        // A target whose own column is the list.
        assertEquals(List.of(2L, 10L), indexedAs("{}", Map.of("target", InfinoNative.Column.list("target", "i64")), Map.of("target", List.of(10, 2))));
    }

    public void testOnlyARequestThatNamesATargetReadsItsColumns() {
        Map<String, InfinoNative.Column> cols = new LinkedHashMap<>(KEYWORDS);
        // A field alias: a key of its own naming the target's column.
        cols.put("alias", new InfinoNative.Column("target", "str", false, false));
        Map<String, List<String>> copies = Map.of("a", List.of("target", "unmapped"));
        assertEquals(Set.of(), InfinoSearch.requestedTargets(List.of(field("a"), field("@timestamp")), copies, cols));
        assertEquals(Set.of("target"), InfinoSearch.requestedTargets(List.of(field("a"), field("target")), copies, cols));
        assertEquals(Set.of("target"), InfinoSearch.requestedTargets(List.of(field("*")), copies, cols));
        assertEquals(Set.of("target"), InfinoSearch.requestedTargets(List.of(field("alias")), copies, cols));
        assertEquals(Set.of(), InfinoSearch.requestedTargets(List.of(field("*")), Map.of(), cols));
        assertEquals(List.of("target", "target[]"), InfinoSearch.targetColumns(Set.of("target"), cols));
    }

    /** What the fields option shows of {@code all} for source {@code raw}, with {@code a} and {@code b} copying into it. */
    private static List<Object> fetchedTarget(String raw) {
        return fetchedTarget(raw, Map.of());
    }

    /** {@link #fetchedTarget(String)}, {@code all} read by the mapping {@code target} (none: as the source gives it). */
    private static List<Object> fetchedTarget(String raw, Map<String, Object> target) {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        Map<String, InfinoNative.Column> cols = Map.of("all", new InfinoNative.Column("all", "str", true, false));
        Map<String, InfinoSourceRule> rules = target.isEmpty() ? Map.of() : Map.of("all", InfinoSourceRule.of(target));
        InfinoSearch.fillRequested(
            h,
            raw,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(),
            List.of(field("all")),
            cols,
            List.of(),
            InfinoSearch.CopyTargets.of(Map.of("a", List.of("all"), "b", List.of("all")), rules, List.of(), List.of(field("all")), cols),
            Map.of(),
            InfinoAccess.NONE
        );
        return h.field("all") == null ? null : h.field("all").getValues();
    }

    public void testTheFieldsOptionReadsATargetsValuesByTheTargetsOwnMapping() {
        // A keyword target leaves out a value longer than its ignore_above, its own or a copied one, and shows a number as a string.
        Map<String, Object> keyword = Map.of("type", "keyword", "ignore_above", 5);
        assertEquals(List.of("ab", "42"), fetchedTarget("{\"a\":\"toolongvalue\",\"b\":42,\"all\":\"ab\"}", keyword));
        assertEquals(List.of("xy", "cd", "z"), fetchedTarget("{\"all\":[\"xy\",\"waytoolong\"],\"a\":\"cd\",\"b\":\"z\"}", keyword));
        // An integer target shows numbers, a fraction truncated; one it cannot read is left out.
        Map<String, Object> integer = Map.of("type", "integer", "ignore_malformed", true);
        assertEquals(List.of(8, 7, 9), fetchedTarget("{\"a\":\"7\",\"b\":[\"9.5\",\"x\"],\"all\":\"8\"}", integer));
        assertEquals(List.of(8), fetchedTarget("{\"a\":\"7.5\",\"b\":\"x\",\"all\":8}", Map.of("type", "integer", "coerce", false)));
        // A float target, a boolean target and an ip target, each as stock parses them.
        assertEquals(List.of(2.0f, 1.5f, 3.0f), fetchedTarget("{\"a\":\"1.5\",\"b\":\"3\",\"all\":2}", Map.of("type", "float")));
        assertEquals(List.of(false, true, false), fetchedTarget("{\"a\":\"true\",\"b\":\"false\",\"all\":false}", Map.of("type", "boolean")));
        assertEquals(
            List.of("10.0.0.1", "1.2.3.4", "::1"),
            fetchedTarget("{\"a\":\"::ffff:1.2.3.4\",\"b\":\"0:0:0:0:0:0:0:1\",\"all\":\"10.0.0.1\"}", Map.of("type", "ip"))
        );
        // A date target keeps the values its format reads, for the hit's format to print, and leaves out one it cannot read.
        Map<String, Object> date = Map.of("type", "date", "format", "yyyy-MM-dd||epoch_millis");
        assertEquals(List.of(1715299200000L, "2024-05-06"), fetchedTarget("{\"a\":\"2024-05-06\",\"b\":\"garbage\",\"all\":1715299200000}", date));
        // Every value left out: nothing shown, as stock shows nothing.
        assertNull(fetchedTarget("{\"a\":\"toolongvalue\",\"b\":\"waytoolong\",\"all\":\"longerstill\"}", keyword));
    }

    public void testTheFieldsOptionReadsATargetFromItsSourcePathsAsStockDoes() {
        // Stock reads the target's own path and each source's, in the order of its set of those paths.
        assertEquals(
            List.of("own value", "quick brown", "fox jumps"),
            fetchedTarget("{\"a\":\"quick brown\",\"b\":\"fox jumps\",\"all\":\"own value\"}")
        );
        assertEquals(List.of("own value", "x", "y", "z"), fetchedTarget("{\"a\":[\"x\",\"y\"],\"b\":\"z\",\"all\":\"own value\"}"));
        // Any of those paths missing: nothing at all, not even the target's own value.
        assertNull(fetchedTarget("{\"a\":\"quick brown\",\"all\":\"own value\"}"));
        assertNull(fetchedTarget("{\"a\":\"quick brown\",\"b\":\"fox jumps\"}"));
    }

    /** The one hit a {@code top_hits} shows of a row holding {@code raw} and target column values {@code target}, under {@code access}. */
    private static SearchHit topHit(String raw, Object target, InfinoAccess access) {
        TopHitsAggregationBuilder b = AggregationBuilders.topHits("top").docValueField("a").docValueField("target");
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(InfinoQueryTranslator.OSID, "d");
        row.put(InfinoQueryTranslator.SOURCE, raw);
        row.put("target[]", target);
        InternalTopHits top = (InternalTopHits) InfinoSearch.topHits(
            b,
            0,
            1,
            List.of(),
            null,
            List.of(field("a"), field("target")),
            List.of(),
            KEYWORDS,
            access,
            InfinoSearch.CopyTargets.of(A_TO_TARGET, Map.of(), List.of(field("a"), field("target")), List.of(), KEYWORDS),
            List.of(row),
            1,
            null,
            null
        );
        return top.getHits().getAt(0);
    }

    public void testATopHitShowsTheIndexedDocValuesAsAHitDoes() {
        // The row's target columns hold the copy, as on a page's hit.
        SearchHit h = topHit("{\"a\":\"x\"}", List.of("x"), InfinoAccess.NONE);
        assertEquals(List.of("x"), h.field("a").getValues());
        assertEquals(List.of("x"), h.field("target").getValues());
        // The target's own value beside the copy, and the target's own rules over both.
        assertEquals(List.of("x", "y"), topHit("{\"a\":\"x\",\"target\":\"y\"}", List.of("y", "x"), InfinoAccess.NONE).field("target").getValues());
        assertNull(topHit("{\"a\":\"x\",\"target\":\"y\"}", List.of("y", "x"), new InfinoAccess(null, f -> f.equals("a"), null)).field("target"));
        SearchHit hiddenA = topHit("{\"a\":\"x\"}", List.of("x"), new InfinoAccess(null, f -> f.equals("target"), null));
        assertNull(hiddenA.field("a"));
        assertEquals(List.of("x"), hiddenA.field("target").getValues());
    }

    public void testNoStoredFieldsRefusesSourceAndFieldsAsStockDoes() {
        StoredFieldsContext none = StoredFieldsContext.fromList(List.of(StoredFieldsContext._NONE_));
        IllegalArgumentException source = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearchChecks.checkNoStoredFields(new SearchSourceBuilder().storedFields(none).fetchSource(true))
        );
        assertEquals("[stored_fields] cannot be disabled if [_source] is requested", source.getMessage());
        IllegalArgumentException fields = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearchChecks.checkNoStoredFields(new SearchSourceBuilder().storedFields(none).fetchField("name"))
        );
        assertEquals("[stored_fields] cannot be disabled when using the [fields] option", fields.getMessage());
        InfinoSearchChecks.checkNoStoredFields(new SearchSourceBuilder().storedFields(none).docValueField("count"));
        InfinoSearchChecks.checkNoStoredFields(new SearchSourceBuilder().storedFields(none).fetchSource(false).docValueField("count"));
        InfinoSearchChecks.checkNoStoredFields(new SearchSourceBuilder().fetchSource(true).fetchField("name"));
    }

    public void testWithoutIdsDropsOnlyTheId() {
        SearchHit h = new SearchHit(3, "doc-1", Map.of("count", new DocumentField("count", List.of(2L))), Map.of());
        h.score(1.5f);
        h.version(4);
        h.setSeqNo(7);
        h.setPrimaryTerm(1);
        h.sourceRef(new BytesArray("{\"name\":\"a\"}"));
        h.sortValues(new Object[] { 10L, "b" }, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });
        SearchHits hits = new SearchHits(new SearchHit[] { h }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.5f);

        SearchHits bare = InfinoSearch.withoutIds(hits);

        assertEquals(1, bare.getHits().length);
        SearchHit b = bare.getHits()[0];
        assertNull(b.getId());
        assertEquals(1.5f, b.getScore(), 0f);
        assertEquals(4, b.getVersion());
        assertEquals(7, b.getSeqNo());
        assertEquals(1, b.getPrimaryTerm());
        assertEquals(h.getSourceRef(), b.getSourceRef());
        assertArrayEquals(new Object[] { 10L, "b" }, b.getSortValues());
        assertEquals(List.of(2L), b.field("count").getValues());
        assertEquals(hits.getTotalHits(), bare.getTotalHits());
        assertEquals(1.5f, bare.getMaxScore(), 0f);
    }
}
