/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.search.SearchHit;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.fetch.subphase.FieldAndFormat;
import org.opensearch.test.OpenSearchTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** What a response carries of a document's source under the mapping's {@code _source}. */
public class InfinoMappingSourceTests extends OpenSearchTestCase {

    private static final String DOC = "{\"rank\":1,\"note\":\"a\",\"items\":[{\"name\":\"size\"}]}";

    private static InfinoMappingSource of(Map<String, Object> source) {
        return InfinoMappingSource.of(new MappingMetadata("_doc", Map.of("_source", source, "properties", Map.of())));
    }

    /** The source shown, as a map: the filters keep fields, not their order. */
    private static Map<String, Object> shown(InfinoMappingSource stored, FetchSourceContext request) {
        BytesReference b = stored.shown(DOC, request);
        return b == null ? null : XContentHelper.convertToMap(b, false, MediaTypeRegistry.JSON).v2();
    }

    private static Map<String, Object> json(String s) {
        return XContentHelper.convertToMap(new BytesArray(s), false, MediaTypeRegistry.JSON).v2();
    }

    public void testAMappingIsReadOnceAndAChangedOneAfresh() {
        MappingMetadata excluding = new MappingMetadata("_doc", Map.of("_source", Map.of("excludes", List.of("items")), "properties", Map.of()));
        InfinoMappingSource first = InfinoMappingSource.of(excluding);
        assertSame("the same mapping is not read again", first, InfinoMappingSource.of(excluding));
        MappingMetadata including = new MappingMetadata("_doc", Map.of("_source", Map.of("includes", List.of("rank")), "properties", Map.of()));
        InfinoMappingSource changed = InfinoMappingSource.of(including);
        assertNotSame("a changed mapping is read afresh", first, changed);
        assertArrayEquals(new String[] { "rank" }, changed.includes());
        assertArrayEquals(new String[] { "items" }, InfinoMappingSource.of(excluding).excludes());
    }

    public void testAMappingThatSaysNothingKeepsTheSourceWhole() {
        assertSame(InfinoMappingSource.WHOLE, InfinoMappingSource.of(null));
        assertSame(InfinoMappingSource.WHOLE, InfinoMappingSource.of(new MappingMetadata("_doc", Map.of("properties", Map.of()))));
        assertSame(InfinoMappingSource.WHOLE, of(Map.of("enabled", true)));
        assertEquals(json(DOC), shown(InfinoMappingSource.WHOLE, null));
    }

    public void testADisabledSourceIsNeverShown() {
        InfinoMappingSource off = of(Map.of("enabled", false));
        assertNull(shown(off, null));
        off.refuseFilters("i", null);
        off.refuseFilters("i", new FetchSourceContext(true));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> off.refuseFilters("i", new FetchSourceContext(true, new String[] { "rank" }, null))
        );
        assertEquals("unable to fetch fields from _source field: _source is disabled in the mappings for index [i]", e.getMessage());
        InfinoMappingSource.WHOLE.refuseFilters("i", new FetchSourceContext(true, new String[] { "rank" }, null));
    }

    public void testExcludesAndIncludesApplyBeforeTheRequestsFilter() {
        InfinoMappingSource ex = of(Map.of("excludes", List.of("items")));
        assertEquals(json("{\"rank\":1,\"note\":\"a\"}"), shown(ex, null));
        assertEquals(json("{\"rank\":1}"), shown(ex, new FetchSourceContext(true, new String[] { "rank", "items" }, null)));

        InfinoMappingSource in = of(Map.of("includes", List.of("rank", "items")));
        assertEquals(json("{\"rank\":1,\"items\":[{\"name\":\"size\"}]}"), shown(in, null));
        assertEquals(json("{\"items\":[{\"name\":\"size\"}]}"), shown(in, new FetchSourceContext(true, null, new String[] { "rank" })));
    }

    public void testASingleStringNamesOneField() {
        assertEquals(json("{\"rank\":1,\"note\":\"a\"}"), shown(of(Map.of("excludes", "items")), null));
    }

    public void testFieldsAreRefusedWhenTheSourceIsDisabled() {
        InfinoMappingSource off = of(Map.of("enabled", false));
        off.refuseFields("i", List.of());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> off.refuseFields("i", List.of(new FieldAndFormat("rank", null)))
        );
        assertEquals("Unable to retrieve the requested [fields] since _source is disabled in the mappings for index [i]", e.getMessage());
        of(Map.of("excludes", List.of("items"))).refuseFields("i", List.of(new FieldAndFormat("rank", null)));
    }

    public void testAFetchedHitIsRefusedWhenItsSourceIsDisabledAndTheRequestReadsIt() {
        InfinoMappingSource off = of(Map.of("enabled", false));
        List<FieldAndFormat> rank = List.of(new FieldAndFormat("rank", null));
        FetchSourceContext filtered = new FetchSourceContext(true, new String[] { "rank" }, null);
        expectThrows(IllegalArgumentException.class, () -> off.refuse("i", filtered, List.of()));
        expectThrows(IllegalArgumentException.class, () -> off.refuse("i", null, rank));
        expectThrows(IllegalArgumentException.class, () -> off.refuse("i", new FetchSourceContext(false), rank));
        // Nothing read from the source: the whole source, none, or a filter on a source not returned.
        off.refuse("i", null, List.of());
        off.refuse("i", new FetchSourceContext(true), List.of());
        off.refuse("i", new FetchSourceContext(false, new String[] { "rank" }, null), List.of());
        // A source the mapping keeps, whole or in part.
        InfinoMappingSource.WHOLE.refuse("i", filtered, rank);
        of(Map.of("excludes", List.of("items"))).refuse("i", filtered, rank);
    }

    public void testKeptIsWhatTheMappingKeeps() {
        assertSame(DOC, InfinoMappingSource.WHOLE.kept(DOC));
        assertEquals(json("{\"rank\":1,\"note\":\"a\"}"), json(of(Map.of("excludes", List.of("items"))).kept(DOC)));
        assertEquals(json("{\"rank\":1}"), json(of(Map.of("includes", List.of("rank"))).kept(DOC)));
    }

    public void testDocValueFieldsReadTheDocumentAndFieldsReadTheKeptSource() {
        InfinoMappingSource ex = of(Map.of("excludes", List.of("note")));
        List<FieldAndFormat> note = List.of(new FieldAndFormat("note", null));

        SearchHit fields = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(fields, DOC, ex, InfinoRangeFetch.Requested.NONE, List.of(), note, Map.of(), List.of());
        assertNull(fields.field("note"));

        SearchHit docValues = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(docValues, DOC, ex, InfinoRangeFetch.Requested.NONE, note, List.of(), Map.of(), List.of());
        assertEquals(List.of("a"), docValues.field("note").getValues());

        // Asked for both ways, the doc value stays when the source leaves the field out.
        SearchHit both = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(both, DOC, ex, InfinoRangeFetch.Requested.NONE, note, note, Map.of(), List.of());
        assertEquals(List.of("a"), both.field("note").getValues());

        // A whole source, read once for both: each group keeps its own fields.
        SearchHit whole = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(whole, DOC, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, note, List.of(new FieldAndFormat("rank", null)), Map.of(), List.of());
        assertEquals(List.of("a"), whole.field("note").getValues());
        assertEquals(List.of(1), whole.field("rank").getValues());
        assertNull(whole.field("items.name"));

        SearchHit kept = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(kept, DOC, ex, InfinoRangeFetch.Requested.NONE, List.of(), List.of(new FieldAndFormat("rank", null)), Map.of(), List.of());
        assertEquals(List.of(1), kept.field("rank").getValues());

        InfinoMappingSource off = of(Map.of("enabled", false));
        // A disabled source fills no fields; the hits a response carries are refused (see refuse).
        SearchHit offFields = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(offFields, DOC, off, InfinoRangeFetch.Requested.NONE, List.of(), note, Map.of(), List.of());
        assertNull(offFields.field("note"));
        SearchHit offDocValues = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(offDocValues, DOC, off, InfinoRangeFetch.Requested.NONE, note, List.of(), Map.of(), List.of());
        assertEquals(List.of("a"), offDocValues.field("note").getValues());
    }

    /**
     * docvalue_fields hands a field's values out as its doc values hold
     * them: a keyword's sorted and each once, a number's sorted with repeats,
     * an ip field's addresses canonical and each once, and a value the field
     * could not read left out. The fields option keeps the source's order.
     */
    public void testDocValueFieldsAreInDocValueOrder() {
        String doc = "{\"protocol\":[\"tcp\",\"http\",\"tcp\"],\"port\":[443,80,443],"
            + "\"addr\":[\"10.0.0.2\",\"::ffff:10.0.0.2\",\"10.0.0.10\"],\"code\":[443,80,\"n/a\",443]}";
        Map<String, InfinoNative.Column> cols = Map.of(
            "protocol",
            new InfinoNative.Column("protocol", "list", false, false, null, null, "str"),
            "port",
            new InfinoNative.Column("port", "list", false, false, null, null, "i64"),
            "addr",
            InfinoNative.Column.list("addr", "str").typed(new InfinoNative.FieldType(InfinoNative.FieldType.IP, 0)),
            "code",
            new InfinoNative.Column("code", "list", false, false, null, null, "i64")
        );
        List<FieldAndFormat> all = List.of(
            new FieldAndFormat("protocol", null),
            new FieldAndFormat("port", null),
            new FieldAndFormat("addr", null),
            new FieldAndFormat("code", null)
        );

        SearchHit docValues = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(docValues, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, all, List.of(), cols, List.of());
        assertEquals(List.of("http", "tcp"), docValues.field("protocol").getValues());
        assertEquals(List.of(80L, 443L, 443L), docValues.field("port").getValues());
        assertEquals(List.of("10.0.0.2", "10.0.0.10"), docValues.field("addr").getValues());
        assertEquals(List.of(80L, 443L, 443L), docValues.field("code").getValues());

        SearchHit fields = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(fields, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, List.of(), all, cols, List.of());
        assertEquals(List.of("tcp", "http", "tcp"), fields.field("protocol").getValues());
        assertEquals(List.of("10.0.0.2", "::ffff:10.0.0.2", "10.0.0.10"), fields.field("addr").getValues());
        assertEquals(List.of(443, 80, "n/a", 443), fields.field("code").getValues());
    }

    /**
     * docvalue_fields reads an address list as stock indexed it: each address
     * once, in the spelling stock prints, sorted by its 16-byte form, and text
     * that is no address left out (an empty field, which a response omits, as
     * stock's doc values give). A double field's whole numbers are doubles
     * too, and a number sent as text is a number.
     */
    public void testDocValueFieldsReadAddressesAndNumbersAsTheFieldDoes() {
        String doc = "{\"addr\":[\"10.0.0.2\",\"::ffff:10.0.0.1\",\"10.0.0.1\",\"::1\",\"not-an-ip\"],\"bad\":\"not-an-ip\","
            + "\"big\":[9007199254740993,9007199254740992,1.5],\"port\":[\"443\",80]}";
        InfinoNative.FieldType ip = new InfinoNative.FieldType("ip", 0);
        Map<String, InfinoNative.Column> cols = Map.of(
            "addr",
            InfinoNative.Column.list("addr", "str").typed(ip),
            "bad",
            new InfinoNative.Column("bad", "str", false, false).typed(ip),
            "big",
            InfinoNative.Column.list("big", "f64"),
            "port",
            InfinoNative.Column.list("port", "i64")
        );
        List<FieldAndFormat> all = List.of(
            new FieldAndFormat("addr", null),
            new FieldAndFormat("bad", null),
            new FieldAndFormat("big", null),
            new FieldAndFormat("port", null)
        );

        SearchHit h = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(h, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, all, List.of(), cols, List.of());
        assertEquals(List.of("::1", "10.0.0.1", "10.0.0.2"), h.field("addr").getValues());
        assertEquals(List.of(), h.field("bad").getValues());
        assertEquals(List.of(1.5, 0x1p53, 0x1p53), h.field("big").getValues());
        assertEquals(List.of(80L, 443L), h.field("port").getValues());
    }

    /**
     * docvalue_fields hands an ip field's addresses out as its doc values
     * hold them: in the one spelling stock prints, sorted by their bytes and
     * each once, with a value the field ignored as malformed left out. The
     * fields option keeps the source's spellings and order.
     */
    public void testDocValueFieldsReadIpAddressesAsTheyWereIndexed() {
        String doc = "{\"addr\":[\"10.0.0.10\",\"::ffff:10.0.0.2\",\"not-an-ip\",\"10.0.0.2\",\"2001:DB8::1\"]}";
        Map<String, InfinoNative.Column> cols = Map.of(
            "addr",
            InfinoNative.Column.list("addr", "str").typed(new InfinoNative.FieldType(InfinoNative.FieldType.IP, 0))
        );
        List<FieldAndFormat> addr = List.of(new FieldAndFormat("addr", null));

        SearchHit docValues = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(docValues, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, addr, List.of(), cols, List.of());
        assertEquals(List.of("10.0.0.2", "10.0.0.10", "2001:db8::1"), docValues.field("addr").getValues());

        SearchHit fields = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(fields, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, List.of(), addr, cols, List.of());
        assertEquals(
            List.of("10.0.0.10", "::ffff:10.0.0.2", "not-an-ip", "10.0.0.2", "2001:DB8::1"),
            fields.field("addr").getValues()
        );

        // A lone value is read as the field reads it too: a malformed one is left out, and a mapped spelling prints as its IPv4 address.
        String malformed = "{\"addr\":\"not-an-ip\"}";
        SearchHit none = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(none, malformed, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, addr, List.of(), cols, List.of());
        assertEquals(List.of(), none.field("addr").getValues());

        String lone = "{\"addr\":\"::ffff:10.0.0.2\"}";
        SearchHit one = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(one, lone, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, addr, List.of(), cols, List.of());
        assertEquals(List.of("10.0.0.2"), one.field("addr").getValues());
    }

    /**
     * A field under an array of objects carries the values each object holds
     * there, asked for as a doc value or in fields, as stock indexed each
     * object of the array under the field; a field none of them holds is left out.
     */
    public void testAFieldUnderAnArrayOfObjectsCarriesEveryObjectsValues() {
        String doc = "{\"cert\":[{\"notAfter\":1418212800000,\"alt\":\"a\"},{\"notAfter\":1648944000000}]}";
        List<FieldAndFormat> notAfter = List.of(new FieldAndFormat("cert.notAfter", null));

        SearchHit docValues = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(docValues, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, notAfter, List.of(), Map.of(), List.of());
        assertEquals(List.of(1418212800000L, 1648944000000L), docValues.field("cert.notAfter").getValues());

        SearchHit fields = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(fields, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, List.of(), notAfter, Map.of(), List.of());
        assertEquals(List.of(1418212800000L, 1648944000000L), fields.field("cert.notAfter").getValues());

        // Held by one object only.
        SearchHit alt = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(alt, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, List.of(new FieldAndFormat("cert.alt", null)), List.of(), Map.of(), List.of());
        assertEquals(List.of("a"), alt.field("cert.alt").getValues());

        SearchHit none = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(none, doc, InfinoMappingSource.WHOLE, InfinoRangeFetch.Requested.NONE, List.of(new FieldAndFormat("cert.issuer", null)), List.of(), Map.of(), List.of());
        assertNull(none.field("cert.issuer"));
    }

    /** An array of objects is no field itself, by name or by pattern; a pattern gives the fields mapped under it. */
    public void testAnArrayOfObjectsGivesOnlyTheFieldsUnderIt() {
        String doc = "{\"cert\":[{\"alt\":\"a\"},{\"alt\":\"b\"}],\"node\":\"n\"}";
        Map<String, InfinoNative.Column> cols = new HashMap<>();
        for (String field : List.of("cert.alt", "cert.hash", "node")) {
            cols.put(field, InfinoNative.Column.list(field, "str"));
        }
        for (boolean docValues : new boolean[] { true, false }) {
            Map<String, Set<String>> asked = Map.of("cert", Set.of(), "cer*", Set.of("cert.alt"), "cert.*", Set.of("cert.alt"), "*", Set.of("cert.alt", "node"));
            asked.forEach((name, expected) -> {
                List<FieldAndFormat> fields = List.of(new FieldAndFormat(name, null));
                SearchHit hit = new SearchHit(0, "d1", Map.of(), Map.of());
                InfinoSearch.fillRequested(
                    hit,
                    doc,
                    InfinoMappingSource.WHOLE,
                    InfinoRangeFetch.Requested.NONE,
                    docValues ? fields : List.of(),
                    docValues ? List.of() : fields,
                    cols,
                    List.of()
                );
                assertEquals(name, expected, hit.getFields().keySet());
                if (!expected.isEmpty()) {
                    assertEquals(List.of("a", "b"), hit.field("cert.alt").getValues());
                }
            });
        }
    }

    /**
     * Stock keeps each object of a {@code nested} array in a document of its
     * own, so a top-level hit has no doc value under one: {@code docvalue_fields}
     * leaves it out. The {@code fields} option reads the source, which holds
     * every object's value, as stock's does.
     */
    public void testAFieldUnderANestedArrayOfObjectsIsLeftOutOfDocValues() {
        String doc = "{\"cert\":[{\"notAfter\":1418212800000},{\"notAfter\":1648944000000}]}";
        List<FieldAndFormat> notAfter = List.of(new FieldAndFormat("cert.notAfter", null));
        Set<String> nested = Set.of("cert");

        SearchHit docValues = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            docValues,
            doc,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            notAfter,
            List.of(),
            Map.of(),
            List.of(),
            InfinoSearch.CopyTargets.NONE,
            Map.of(),
            InfinoAccess.NONE,
            nested,
            path -> false
        );
        assertNull(docValues.field("cert.notAfter"));

        SearchHit fields = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            fields,
            doc,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(),
            notAfter,
            Map.of(),
            List.of(),
            InfinoSearch.CopyTargets.NONE,
            Map.of(),
            InfinoAccess.NONE,
            nested,
            path -> false
        );
        assertEquals(List.of(1418212800000L, 1648944000000L), fields.field("cert.notAfter").getValues());

        // A single nested object is no doc value of the root either.
        String one = "{\"cert\":{\"notAfter\":1418212800000}}";
        SearchHit single = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            single,
            one,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            notAfter,
            List.of(),
            Map.of(),
            List.of(),
            InfinoSearch.CopyTargets.NONE,
            Map.of(),
            InfinoAccess.NONE,
            nested,
            path -> false
        );
        assertNull(single.field("cert.notAfter"));
    }

    /** A pattern over an array of plain objects leaves out the nested fields inside it too. */
    public void testAPatternLeavesNestedFieldsOutOfDocValues() {
        String doc = "{\"a\":[{\"x\":\"1\",\"b\":[{\"c\":\"q\"}]},{\"x\":\"2\"}]}";
        Map<String, InfinoNative.Column> cols = Map.of("a.x", new InfinoNative.Column("a.x", "str", false, false), "a.b.c", new InfinoNative.Column("a.b.c", "str", false, false));
        assertEquals(Set.of("a.x"), filled(doc, "a.*", true, cols));
        assertEquals(Set.of(), filled(doc, "a.b.*", true, cols));
        assertEquals(Set.of("a.x", "a.b.c"), filled(doc, "a.*", false, cols));
    }

    /** The names of the fields a hit holds when {@code pattern} asks for them, {@code a.b} being nested. */
    private static Set<String> filled(String doc, String pattern, boolean docValues, Map<String, InfinoNative.Column> cols) {
        List<FieldAndFormat> asked = List.of(new FieldAndFormat(pattern, null));
        SearchHit hit = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            hit,
            doc,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            docValues ? asked : List.of(),
            docValues ? List.of() : asked,
            cols,
            List.of(),
            InfinoSearch.CopyTargets.NONE,
            Map.of(),
            InfinoAccess.NONE,
            Set.of("a.b"),
            path -> false
        );
        return hit.getDocumentFields().keySet();
    }

    /**
     * A keyword list sorts by its UTF-8 bytes, as stock's doc values do: a
     * supplementary character (two UTF-16 surrogates) sorts after U+E000,
     * where UTF-16 order would put it before.
     */
    public void testDocValueFieldsSortKeywordsByTheirUtf8Bytes() {
        String emoji = new String(Character.toChars(0x1F600));
        String doc = "{\"tag\":[\"" + emoji + "\",\"\uE000\",\"b\",\"a\",\"b\"]}";
        Map<String, InfinoNative.Column> cols = Map.of("tag", InfinoNative.Column.list("tag", "str"));
        SearchHit h = new SearchHit(0, "d1", Map.of(), Map.of());
        InfinoSearch.fillRequested(
            h,
            doc,
            InfinoMappingSource.WHOLE,
            InfinoRangeFetch.Requested.NONE,
            List.of(new FieldAndFormat("tag", null)),
            List.of(),
            cols,
            List.of()
        );
        assertEquals(List.of("a", "b", "\uE000", emoji), h.field("tag").getValues());
        assertTrue(InfinoSearch.compareUtf8("\uE000", emoji) < 0);
        assertTrue(InfinoSearch.compareUtf8("ab", "abc") < 0);
        assertEquals(0, InfinoSearch.compareUtf8("abc", "abc"));
    }
}
