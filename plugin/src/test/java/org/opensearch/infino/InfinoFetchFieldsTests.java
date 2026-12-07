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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/** What a search over a table asks by fields, docvalue_fields and stored_fields, and what each hit shows of it. */
public class InfinoFetchFieldsTests extends OpenSearchTestCase {

    /** A token_count field at the root, one under an object, a multi-field, one without doc values, and one under a nested object. */
    private static final Map<String, Object> PROPERTIES = Map.of(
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
    );

    private static FieldAndFormat field(String name) {
        return new FieldAndFormat(name, null);
    }

    public void testTokenCountFieldsAreFoundThroughObjectsAndMultiFieldsButNotNested() {
        Map<String, Boolean> expected = new LinkedHashMap<>();
        expected.put("count", true);
        expected.put("count_without_dv", false);
        expected.put("title.length", true);
        expected.put("meta.words", true);
        assertEquals(expected, new LinkedHashMap<>(InfinoTokenCounts.fields(PROPERTIES)));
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
            () -> InfinoSearchChecks.checkTokenCountDocValues(new SearchSourceBuilder().docValueField("count_*"), PROPERTIES)
        );
        assertEquals(
            "Can't load fielddata on [count_without_dv] because fielddata is unsupported on fields of type [integer]. Use doc values instead.",
            e.getMessage()
        );
        InfinoSearchChecks.checkTokenCountDocValues(new SearchSourceBuilder().docValueField("count"), PROPERTIES);
        InfinoSearchChecks.checkTokenCountDocValues(new SearchSourceBuilder().fetchField("count_without_dv"), PROPERTIES);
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

    /** {@code a} and {@code target}, which {@code a} copies into, as keyword columns. */
    private static final Map<String, InfinoNative.Column> KEYWORDS = Map.of(
        "a",
        new InfinoNative.Column("a", "str", false, false),
        "target",
        new InfinoNative.Column("target", "str", false, false)
    );

    /** The doc values a hit shows of {@code a} and of {@code target}, which {@code a} copies into, under {@code access}. */
    private static SearchHit copied(String raw, InfinoAccess access) {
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
            Map.of("a", List.of("target")),
            Map.of(),
            raw,
            access
        );
        return h;
    }

    public void testACopiedValueShowsByTheTargetsOwnFieldRules() {
        String raw = "{\"a\":\"x\",\"target\":\"y\"}";
        // Without rules the target holds its own value and the copied one.
        assertEquals(List.of("x", "y"), copied(raw, InfinoAccess.NONE).field("target").getValues());
        // Only a allowed: the target is hidden, its copied values with it.
        SearchHit onlyA = copied(raw, new InfinoAccess(null, f -> f.equals("a"), null));
        assertEquals(List.of("x"), onlyA.field("a").getValues());
        assertNull(onlyA.field("target"));
        // Only the target masked: a copied value leaves as the target's hash.
        UnaryOperator<String> hash = s -> "h(" + s + ")";
        SearchHit maskedTarget = copied(raw, new InfinoAccess(null, null, f -> f.equals("target") ? hash : null));
        assertEquals(List.of("x"), maskedTarget.field("a").getValues());
        assertEquals(List.of("h(x)", "h(y)"), maskedTarget.field("target").getValues());
        // a hidden or masked, the target not: stock reads the target's doc values by its own name.
        SearchHit hiddenA = copied(raw, new InfinoAccess(null, f -> f.equals("target"), null));
        assertNull(hiddenA.field("a"));
        assertEquals(List.of("x", "y"), hiddenA.field("target").getValues());
        SearchHit maskedA = copied(raw, new InfinoAccess(null, null, f -> f.equals("a") ? hash : null));
        assertEquals(List.of("h(x)"), maskedA.field("a").getValues());
        assertEquals(List.of("x", "y"), maskedA.field("target").getValues());
    }

    /** The doc values a hit shows of {@code target}, of column {@code c}, which {@code a} copies into. */
    private static List<Object> copiedInto(String raw, InfinoNative.Column c) {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            raw,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(field("target")),
            List.of(),
            c == null ? Map.of() : Map.of("target", c),
            List.of(),
            Map.of("a", List.of("target")),
            Map.of(),
            raw,
            InfinoAccess.NONE
        );
        return h.field("target") == null ? null : h.field("target").getValues();
    }

    public void testACopiedValueIsReadByTheTargetsType() {
        // Keyword strings copied into a long: numbers, sorted as numbers, as the long's doc values hold them.
        assertEquals(List.of(2L, 10L), copiedInto("{\"a\":[\"10\",\"2\"]}", new InfinoNative.Column("target", "i64", false, false)));
        assertEquals(List.of(2L, 7L, 10L), copiedInto("{\"a\":[\"10\",\"2\"],\"target\":7}", new InfinoNative.Column("target", "i64", false, false)));
        // A list column reads each value as its element.
        assertEquals(List.of(2L, 10L), copiedInto("{\"a\":[\"10\",\"2\"]}", InfinoNative.Column.list("target", "i64")));
        // Past 2^53 two longs read as the same double, and still sort apart.
        assertEquals(
            List.of(9007199254740992L, 9007199254740993L),
            copiedInto("{\"a\":[\"9007199254740993\",\"9007199254740992\"]}", new InfinoNative.Column("target", "i64", false, false))
        );
        assertEquals(
            List.of(9007199254740992L, 9007199254740993L),
            copiedInto("{\"a\":[9007199254740993,9007199254740992]}", new InfinoNative.Column("target", "i64", false, false))
        );
        // A double, and a float kept at its precision.
        assertEquals(List.of(1.5, 10.0), copiedInto("{\"a\":[\"10\",\"1.5\"]}", new InfinoNative.Column("target", "f64", false, false)));
        InfinoNative.Column floatColumn = new InfinoNative.Column("target", "f64", false, false).typed(
            new InfinoNative.FieldType(InfinoNative.FieldType.FLOAT, 0)
        );
        assertEquals(List.of((double) 1.1f), copiedInto("{\"a\":\"1.1\"}", floatColumn));
        // Numbers copied into a keyword: their text, sorted as bytes, each once.
        assertEquals(List.of("10", "2"), copiedInto("{\"a\":[2,10,2]}", new InfinoNative.Column("target", "str", false, false)));
        assertEquals(List.of("7", "x"), copiedInto("{\"a\":7,\"target\":\"x\"}", new InfinoNative.Column("target", "str", false, false)));
        // Strings copied into a boolean: booleans, false first.
        assertEquals(List.of(false, true), copiedInto("{\"a\":[\"true\",\"false\"]}", new InfinoNative.Column("target", "bool", false, false)));
        // A date is read by its mapping's format, as the target's own values are.
        assertEquals(List.of("2024-05-06T00:00:00.000Z"), copiedInto("{\"a\":\"2024-05-06\"}", new InfinoNative.Column("target", "ts", false, false)));
        // A target the index does not map holds no copy: it has no doc values.
        assertNull(copiedInto("{\"a\":[\"10\",\"2\"]}", null));
    }

    /**
     * The doc values a hit shows of {@code target}, of column {@code c},
     * which the field at {@code from} copies into, with the mapper having
     * ignored {@code ignored} and {@code target} ignoring keywords longer
     * than {@code ignoreAbove} when it is not null.
     */
    private static List<Object> copiedFrom(String raw, String from, InfinoNative.Column c, List<String> ignored, Integer ignoreAbove) {
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            raw,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(field("target")),
            List.of(),
            Map.of("target", c),
            ignored,
            Map.of(from, List.of("target")),
            ignoreAbove == null ? Map.of() : Map.of("target", ignoreAbove),
            raw,
            InfinoAccess.NONE
        );
        return h.field("target") == null ? null : h.field("target").getValues();
    }

    public void testATargetReadsEachCopiedValueByItsOwnRules() {
        InfinoNative.Column keyword = new InfinoNative.Column("target", "str", false, false);
        // A field under an array of objects copies each object's value.
        assertEquals(List.of("x", "y"), copiedFrom("{\"o\":[{\"a\":\"x\"},{\"a\":\"y\"}]}", "o.a", keyword, List.of(), null));
        assertEquals(List.of("x", "y", "z"), copiedFrom("{\"o\":[{\"a\":[\"x\",\"z\"]},{\"p\":{\"a\":1}},{\"a\":\"y\"}]}", "o.a", keyword, List.of(), null));
        // A long target that ignores malformed values keeps the ones it reads, its own and the copied, though the mapper ignored the target.
        InfinoNative.Column number = new InfinoNative.Column("target", "i64", false, false);
        assertEquals(List.of(1L), copiedFrom("{\"a\":[\"1\",\"bad\"]}", "a", number, List.of("target"), null));
        assertEquals(List.of(1L, 2L), copiedFrom("{\"a\":\"1\",\"target\":[\"2\",\"bad\"]}", "a", number, List.of("target"), null));
        // A keyword target leaves out the values longer than its ignore_above, a source's value it ignored itself copied all the same.
        assertEquals(List.of("x"), copiedFrom("{\"a\":[\"x\",\"longvalue\"]}", "a", keyword, List.of(), 2));
        assertEquals(List.of("longvalue", "x"), copiedFrom("{\"a\":[\"x\",\"longvalue\"]}", "a", keyword, List.of("a"), null));
        // An ip target gives each address as stock prints it, ordered by its bytes, each once.
        InfinoNative.Column ip = new InfinoNative.Column("target", "str", false, false).typed(new InfinoNative.FieldType(InfinoNative.FieldType.IP, 0));
        assertEquals(
            List.of("10.0.0.2", "10.0.0.9", "10.0.0.10"),
            copiedFrom("{\"a\":[\"::FFFF:10.0.0.2\",\"10.0.0.10\",\"10.0.0.9\",\"10.0.0.2\"]}", "a", ip, List.of(), null)
        );
    }

    /** The fields a hit shows of a source holding {@code a} alone, which copies into {@code target}. */
    private static SearchHit copiedAndFetched(List<FieldAndFormat> docValueFields, List<FieldAndFormat> fetchFields) {
        String raw = "{\"a\":\"x\"}";
        SearchHit h = new SearchHit(0, "d", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            raw,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            docValueFields,
            fetchFields,
            KEYWORDS,
            List.of(),
            Map.of("a", List.of("target")),
            Map.of(),
            raw,
            InfinoAccess.NONE
        );
        return h;
    }

    public void testTheFieldsOptionReadsNoCopiedValueBesideDocValues() {
        // The fields option reads the source, which holds no copy, whatever docvalue_fields asks for.
        SearchHit fetched = copiedAndFetched(List.of(field("a")), List.of(field("target")));
        assertEquals(List.of("x"), fetched.field("a").getValues());
        assertNull(fetched.field("target"));
        // The target's doc values hold the copy.
        SearchHit docValues = copiedAndFetched(List.of(field("target")), List.of(field("a")));
        assertEquals(List.of("x"), docValues.field("a").getValues());
        assertEquals(List.of("x"), docValues.field("target").getValues());
    }

    /** The one hit a {@code top_hits} shows of a row holding {@code raw}, under {@code access}, with {@code a} copying into {@code target}. */
    private static SearchHit topHit(String raw, InfinoAccess access) {
        TopHitsAggregationBuilder b = AggregationBuilders.topHits("top").docValueField("a").docValueField("target");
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
            Map.of("a", List.of("target")),
            Map.of(),
            List.of(Map.of(InfinoQueryTranslator.OSID, "d", InfinoQueryTranslator.SOURCE, raw)),
            1,
            null
        );
        return top.getHits().getAt(0);
    }

    public void testATopHitShowsTheCopiedDocValuesAsAHitDoes() {
        // A source holding a alone: the target's doc values hold the copy, as on a page's hit.
        SearchHit h = topHit("{\"a\":\"x\"}", InfinoAccess.NONE);
        assertEquals(List.of("x"), h.field("a").getValues());
        assertEquals(List.of("x"), h.field("target").getValues());
        // The target's own value beside the copy, and the target's own rules over both.
        assertEquals(List.of("x", "y"), topHit("{\"a\":\"x\",\"target\":\"y\"}", InfinoAccess.NONE).field("target").getValues());
        assertNull(topHit("{\"a\":\"x\",\"target\":\"y\"}", new InfinoAccess(null, f -> f.equals("a"), null)).field("target"));
        SearchHit hiddenA = topHit("{\"a\":\"x\"}", new InfinoAccess(null, f -> f.equals("target"), null));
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
