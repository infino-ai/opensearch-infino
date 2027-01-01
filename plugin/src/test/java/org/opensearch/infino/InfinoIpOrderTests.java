/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.common.network.NetworkAddress;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * An ip field's addresses, read through the engine, in the order stock
 * compares them: as numbers, by their 16-byte form, an IPv4 address as its
 * IPv4-mapped IPv6 address. The table holds each address as written, so
 * text order would put {@code 1.0.179.100} before {@code 1.0.6.192}, and
 * {@code 2001:db8::1} before {@code 255.0.0.1}. Ranges, sorts and search_after
 * pages must follow the address order for every form the table accepts.
 */
public class InfinoIpOrderTests extends OpenSearchTestCase {

    /** Every address below, one a document, and a document with none: sorted by address. */
    private static final String TABLE = "ip_order";
    /** The same, and a document with several addresses: ranged, since a sort over it is refused. */
    private static final String SEVERAL_TABLE = "ip_order_several";

    /**
     * Addresses in every written form: IPv4, IPv6 compressed, in full, in
     * upper case, with leading zeros, with an IPv4 tail, and IPv4-mapped.
     */
    private static final List<String> ADDRESSES = List.of(
        "1.0.179.100",
        "1.0.207.111",
        "1.0.6.192",
        "1.0.61.206",
        "9.255.255.255",
        "10.0.0.0",
        "10.0.0.1",
        "10.255.255.255",
        "11.0.0.0",
        "100.0.0.0",
        "100.0.0.1",
        "99.255.255.255",
        "255.255.255.255",
        "0.0.0.0",
        "::",
        "::1",
        "::2",
        "::ffff:10.1.2.3",
        "::FFFF:100.200.0.1",
        "::1.2.3.4",
        "64:ff9b::1.2.3.4",
        "2001:db8::",
        "2001:db8::1",
        "2001:DB8:0:0:0:0:0:2",
        "2001:0db8:0000:0000:0000:0000:0000:0003",
        "2001:db8:1::",
        "2001:db9::",
        "fe80::1",
        "1::",
        "1:2:3:4:5:6:7::",
        "1:2:3:4:5:6::8",
        "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"
    );

    /** A document with several addresses: it sorts by its least ascending and its greatest descending. */
    private static final List<String> SEVERAL = List.of("200.1.1.1", "3.3.3.3", "2001:db8::5");

    /** The id of the document with {@link #SEVERAL}, and of the one with no address. */
    private static final String SEVERAL_ID = "several";
    private static final String NONE_ID = "none";
    /** What an IPv4 address starts with when written as an IPv6 one. */
    private static final byte[] IPV4_MAPPED = { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xff, (byte) 0xff };

    @Override
    public void setUp() throws Exception {
        super.setUp();
        load(TABLE, false);
        load(SEVERAL_TABLE, true);
    }

    private static void load(String table, boolean several) {
        InfinoNative.dropTable(table);
        InfinoNative.ensureTable(table, "{\"properties\":{\"addr\":{\"type\":\"ip\"}}}");
        List<String> ids = new ArrayList<>();
        List<String> sources = new ArrayList<>();
        for (int i = 0; i < ADDRESSES.size(); i++) {
            ids.add(Integer.toString(i));
            sources.add("{\"addr\":\"" + ADDRESSES.get(i) + "\"}");
        }
        if (several) {
            ids.add(SEVERAL_ID);
            sources.add("{\"addr\":[" + SEVERAL.stream().map(a -> "\"" + a + "\"").collect(Collectors.joining(",")) + "]}");
        }
        ids.add(NONE_ID);
        sources.add("{}");
        int n = ids.size();
        assertEquals(n, InfinoNative.indexBatch(table, ids.toArray(new String[0]), sources.toArray(new String[0]), n).ok());
    }

    /** A sort over indices compares each one's values by the bytes it sorts them by, whichever index is named last. */
    public void testASortOverIndicesReadsEachAsItsIndexMapsIt() {
        Map<String, String> mappings = Map.of("ip", "{\"type\":\"ip\"}", "keyword", "{\"type\":\"keyword\"}", "none", "{\"type\":\"keyword\"}");
        Map<String, Index> indices = new TreeMap<>();
        try {
            for (Map.Entry<String, String> mapping : mappings.entrySet()) {
                String kind = mapping.getKey();
                Index index = new Index("ip_order_as_" + kind, "_na_");
                indices.put(kind, index);
                InfinoNative.dropTable(index.getName());
                String field = kind.equals("none") ? "other" : "addr";
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"" + field + "\":" + mapping.getValue() + "}}");
                String[] ids = IntStream.range(0, ADDRESSES.size()).mapToObj(i -> kind + i).toArray(String[]::new);
                String[] sources = ADDRESSES.stream().map(a -> kind.equals("none") ? "{}" : "{\"addr\":\"" + a + "\"}").toArray(String[]::new);
                assertEquals(ids.length, InfinoNative.indexBatch(index.getName(), ids, sources, ids.length).ok());
            }
            for (List<String> kinds : List.of(List.of("ip", "none"), List.of("ip", "keyword"), List.of("ip", "keyword", "none"))) {
                for (SortOrder order : SortOrder.values()) {
                    Map<String, BytesRef> values = new HashMap<>();
                    for (int i = 0; i < ADDRESSES.size(); i++) {
                        values.put("ip" + i, encoded(ADDRESSES.get(i)));
                        if (kinds.contains("keyword")) {
                            values.put("keyword" + i, new BytesRef(ADDRESSES.get(i)));
                        }
                    }
                    Comparator<BytesRef> byBytes = order == SortOrder.DESC ? Comparator.reverseOrder() : Comparator.naturalOrder();
                    List<BytesRef> expected = values.values().stream().sorted(byBytes).toList();
                    List<Index> named = new ArrayList<>(kinds.stream().map(indices::get).toList());
                    for (int turn = 0; turn < named.size(); turn++) {
                        Collections.rotate(named, 1);
                        SearchSourceBuilder source = new SearchSourceBuilder().size(100)
                            .sort(new FieldSortBuilder("addr").order(order).unmappedType("keyword"));
                        SearchHit[] hits = InfinoSearch.search(named, Index::getName, index -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
                            .response()
                            .getHits()
                            .getHits();
                        assertEquals(kinds.size() * ADDRESSES.size(), hits.length);
                        List<BytesRef> read = Arrays.stream(hits).limit(expected.size()).map(h -> values.get(h.getId())).toList();
                        assertEquals(named + " " + order, expected, read);
                    }
                }
            }
        } finally {
            indices.values().forEach(index -> InfinoNative.dropTable(index.getName()));
        }
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        InfinoNative.dropTable(SEVERAL_TABLE);
        super.tearDown();
    }

    /** An address's 16-byte form, the order stock compares addresses in. */
    private static BytesRef encoded(String address) {
        return new BytesRef(InetAddressPoint.encode(InetAddresses.forString(address)));
    }

    /** Every text gives the bytes stock reads, or fails as stock does. */
    public void testTextIsReadAsStockReadsIt() {
        List<String> texts = new ArrayList<>(List.of("0.0.0.0", "255.255.255.255", "1.2.3", "1.2.3.4.5", "1.2.3.4.", ".1.2.3.4", "1..2.3", "", ".", "256.1.1.1"));
        texts.addAll(List.of("01.2.3.4", "1.2.3.00", "1.2.3.4 ", "-1.2.3.4", "1.2.3.a", "4294967296.1.1.1", "::1", "::ffff:1.2.3.4", "2001:db8::1", "\u0661.2.3.4"));
        for (int i = 0; i < 1_000; i++) {
            texts.add(randomIntBetween(0, 300) + "." + randomIntBetween(0, 300) + "." + randomIntBetween(0, 255) + "." + randomIntBetween(0, 255));
            texts.add(NetworkAddress.format(randomIp(randomBoolean())));
        }
        for (String text : texts) {
            BytesRef expected;
            try {
                expected = encoded(text);
            } catch (IllegalArgumentException e) {
                assertEquals(text, e.getMessage(), expectThrows(IllegalArgumentException.class, () -> InfinoIp.encoded(text)).getMessage());
                continue;
            }
            assertEquals(text, expected, InfinoIp.encoded(text));
        }
    }

    /** Every spelling the table accepts of one address: groups with or without leading zeros, any run of zero groups left out, an IPv4 tail, either case. */
    private static List<String> spellings(byte[] address) {
        String[] groups = new String[8];
        for (int i = 0; i < groups.length; i++) {
            groups[i] = String.format(Locale.ROOT, randomBoolean() ? "%04x" : "%x", (address[2 * i] & 0xff) << 8 | address[2 * i + 1] & 0xff);
        }
        List<List<String>> written = new ArrayList<>(List.of(List.of(groups)));
        List<String> tailed = new ArrayList<>(List.of(groups).subList(0, 6));
        tailed.add((address[12] & 0xff) + "." + (address[13] & 0xff) + "." + (address[14] & 0xff) + "." + (address[15] & 0xff));
        written.add(tailed);
        List<String> out = new ArrayList<>();
        for (List<String> form : written) {
            out.add(String.join(":", form));
            for (int from = 0; from < form.size(); from++) {
                for (int to = from + 1; to <= form.size() && form.get(to - 1).matches("0+"); to++) {
                    out.add(String.join(":", form.subList(0, from)) + "::" + String.join(":", form.subList(to, form.size())));
                }
            }
        }
        return out.stream().map(text -> randomBoolean() ? text.toUpperCase(Locale.ROOT) : text).toList();
    }

    /** The pattern of a block finds the addresses stock finds in it, in every spelling, and the statement's test is that pattern's. */
    public void testABlockIsAPatternOfItsAddressesInEverySpelling() {
        for (int round = 0; round < 300; round++) {
            byte[] address = new byte[16];
            for (int i = 0; i < address.length; i++) {
                address[i] = randomFrom((byte) 0, (byte) 0, (byte) 0, (byte) 1, (byte) 0xff, randomByte());
            }
            if (Arrays.equals(address, 0, IPV4_MAPPED.length, IPV4_MAPPED, 0, IPV4_MAPPED.length)) {
                address[10] = 0; // a block of an IPv4-mapped address is refused, as stock refuses it
            }
            int bits = randomIntBetween(0, 96);
            String block = spellings(address).get(0) + "/" + bits;
            Pattern pattern = Pattern.compile(InfinoIp.blockPattern(block));
            for (int other = 0; other < 20; other++) {
                byte[] near = address.clone();
                // Alike up to about the block's length, where a wrong bound would show.
                int differs = Math.min(127, Math.max(0, bits + randomIntBetween(-20, 20)));
                near[differs / 8] ^= (byte) (0x80 >> differs % 8);
                if (randomBoolean()) {
                    Arrays.fill(near, randomIntBetween(differs / 8 + 1, 16), 16, (byte) 0);
                }
                for (String text : spellings(near)) {
                    assertEquals(text + " in " + block, InfinoIp.inBlock(text, block), pattern.matcher(text).find());
                }
            }
            String v4 = NetworkAddress.format(randomIp(true));
            assertEquals(v4 + " in " + block, InfinoIp.inBlock(v4, block), pattern.matcher(v4).find());
        }
        assertNull(InfinoIp.blockPattern("2001:db8::/97"));
    }

    /** A block in a term finds the documents with an address in it, read by the engine. */
    public void testABlockFindsTheAddressesInIt() {
        for (String block : List.of("::/0", "::/8", "::/64", "::/80", "::/96", "2001:db8::/32", "2001:db8::/47", "2001:db8::/64",
            "2001:db8::/126", "2001:db8::1/128", "fc00::/7", "fe80::/10", "ff00::/8", "1:2:3:4:5:6::/96", "1:2:3:4:5:6:7::/112", "10.0.0.0/8")) {
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < ADDRESSES.size(); i++) {
                if (InfinoIp.inBlock(ADDRESSES.get(i), block)) {
                    expected.add(Integer.toString(i));
                }
            }
            if (SEVERAL.stream().anyMatch(a -> InfinoIp.inBlock(a, block))) {
                expected.add(SEVERAL_ID);
            }
            expected.sort(Comparator.naturalOrder());
            List<String> got = ids(rows(new SearchSourceBuilder().query(QueryBuilders.termQuery("addr", block))));
            got.sort(Comparator.naturalOrder());
            assertEquals(block, expected, got);
        }
    }

    /** An address as stock prints it. */
    private static String shown(String address) {
        return NetworkAddress.format(InetAddresses.forString(address));
    }

    private static InfinoSearch.Plan plan(String table, SearchSourceBuilder source) {
        return InfinoSearch.plan(table, source, System.currentTimeMillis());
    }

    private static List<Map<String, Object>> rows(SearchSourceBuilder source) {
        return InfinoNative.sqlRows(InfinoSearch.hitStatement(plan(SEVERAL_TABLE, source), ADDRESSES.size() + 10, false));
    }

    /** The ids of the documents the range keeps, as stock reads it: any of a document's addresses in the range. */
    private static List<String> expectedIds(String from, boolean includeLower, String to, boolean includeUpper) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < ADDRESSES.size(); i++) {
            if (inRange(ADDRESSES.get(i), from, includeLower, to, includeUpper)) {
                out.add(Integer.toString(i));
            }
        }
        if (SEVERAL.stream().anyMatch(a -> inRange(a, from, includeLower, to, includeUpper))) {
            out.add(SEVERAL_ID);
        }
        out.sort(Comparator.naturalOrder());
        return out;
    }

    private static boolean inRange(String address, String from, boolean includeLower, String to, boolean includeUpper) {
        BytesRef x = encoded(address);
        if (from != null) {
            int c = x.compareTo(encoded(from));
            if (includeLower ? c < 0 : c <= 0) {
                return false;
            }
        }
        if (to != null) {
            int c = x.compareTo(encoded(to));
            if (includeUpper ? c > 0 : c >= 0) {
                return false;
            }
        }
        return true;
    }

    private static List<String> ids(List<Map<String, Object>> rows) {
        List<String> out = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            out.add(row.get(InfinoQueryTranslator.OSID).toString());
        }
        return out;
    }

    private void assertRange(String from, boolean includeLower, String to, boolean includeUpper) {
        RangeQueryBuilder r = QueryBuilders.rangeQuery("addr");
        if (from != null) {
            r.from(from, includeLower);
        }
        if (to != null) {
            r.to(to, includeUpper);
        }
        List<String> got = ids(rows(new SearchSourceBuilder().query(r)));
        got.sort(Comparator.naturalOrder());
        assertEquals(r.toString(), expectedIds(from, includeLower, to, includeUpper), got);
    }

    /** The key the statement computes for every written form is the hex of its 16-byte form. */
    public void testTheKeyOfEveryWrittenFormIsItsAddress() {
        String key = InfinoIp.key(InfinoQueryTranslator.quoteIdent("addr"));
        List<Map<String, Object>> rows = InfinoNative.sqlRows(
            "SELECT " + InfinoQueryTranslator.OSID + ", addr, " + key + " AS k FROM " + InfinoQueryTranslator.quoteIdent(TABLE)
        );
        assertEquals(ADDRESSES.size() + 1, rows.size());
        for (Map<String, Object> row : rows) {
            if (row.get("addr") == null) {
                // No address, no key.
                assertNull(row.get("k"));
                continue;
            }
            String address = row.get("addr").toString();
            assertEquals(address, InfinoIp.keyOf(address), row.get("k"));
            assertEquals(address, shown(address), InfinoIp.shown(row.get("k")));
        }
    }

    /**
     * The ranges the issue found wrong, and their v6 kin: each keeps
     * the documents whose address lies in it as a number, not as text (the
     * text range 10.0.0.0 to 10.255.255.255 would also keep 10.0.0.1's
     * neighbour 100.0.0.0, and miss ::ffff:10.1.2.3).
     */
    public void testARangeComparesAddressesAsNumbers() {
        assertRange("10.0.0.0", true, "10.255.255.255", true);
        assertRange("100.0.0.0", false, null, false);
        assertRange(null, false, "100.0.0.0", false);
        assertRange("10.0.0.0", false, "10.255.255.255", false);
        assertRange("::1", true, null, false);
        assertRange("::1", false, "::ffff:0:0", false);
        assertRange("2001:db8::", true, "2001:db9::", false);
        assertRange("2001:DB8::", true, "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff", true);
        assertRange("0.0.0.0", true, "255.255.255.255", true);
        assertRange("255.255.255.255", false, null, false);
        assertRange("::", true, null, false);
        assertRange("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", false, null, false);
        assertRange("1.0.6.192", true, "1.0.61.206", true);
    }

    /** A bound that is not an address is refused with stock's message. */
    public void testARangeBoundThatIsNotAnAddressIsRefused() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rows(new SearchSourceBuilder().query(QueryBuilders.rangeQuery("addr").gte("10.0.0")))
        );
        assertEquals("'10.0.0' is not an IP string literal.", e.getMessage());
    }

    /** Every document's address in stock's order, the one with none last. */
    private static List<String> expectedOrder(boolean desc) {
        List<String[]> docs = new ArrayList<>();
        for (int i = 0; i < ADDRESSES.size(); i++) {
            docs.add(new String[] { Integer.toString(i), ADDRESSES.get(i) });
        }
        Comparator<String[]> order = Comparator.comparing((String[] d) -> encoded(d[1]));
        if (desc) {
            order = order.reversed();
        }
        // Equal addresses written apart tie; the id breaks the tie here and in the request.
        docs.sort(order.thenComparing(d -> d[0]));
        List<String> out = new ArrayList<>();
        for (String[] d : docs) {
            out.add(d[0] + "=" + shown(d[1]));
        }
        out.add(NONE_ID + "=null");
        return out;
    }

    private static List<String> sorted(SearchSourceBuilder source) {
        InfinoSearch.Plan plan = plan(TABLE, source);
        InfinoSearch.SortSpec sort = plan.sorts().get(0);
        assertTrue(sort.ip());
        List<String> out = new ArrayList<>();
        for (Map<String, Object> row : InfinoNative.sqlRows(InfinoSearch.hitStatement(plan, ADDRESSES.size() + 10, false))) {
            out.add(row.get(InfinoQueryTranslator.OSID) + "=" + sort.orStandIn(row.get(sort.name())));
        }
        return out;
    }

    private static SearchSourceBuilder sortedBy(SortOrder order) {
        return new SearchSourceBuilder().sort(new FieldSortBuilder("addr").order(order)).sort(new FieldSortBuilder("_id").order(SortOrder.ASC));
    }

    /**
     * A sort on the field orders the documents by address, each hit carrying
     * the address as stock prints it: the issue's 1.0.6.192 before
     * 1.0.61.206 before 1.0.179.100, every IPv4 address before 2001:db8::.
     */
    public void testASortOrdersAddressesAsNumbers() {
        assertEquals(expectedOrder(false), sorted(sortedBy(SortOrder.ASC)));
        assertEquals(expectedOrder(true), sorted(sortedBy(SortOrder.DESC)));
    }

    /** A page after a hit's sort values continues in address order, from the address as the hit printed it. */
    public void testSearchAfterContinuesInAddressOrder() {
        List<String> all = expectedOrder(false);
        for (int at : new int[] { 0, 3, 12, 20, all.size() - 3 }) {
            String[] last = all.get(at).split("=", 2);
            List<String> rest = sorted(sortedBy(SortOrder.ASC).searchAfter(new Object[] { last[1], last[0] }));
            assertEquals("after " + all.get(at), all.subList(at + 1, all.size()), rest);
        }
    }

    /**
     * A sort on an ip field some documents give several values is refused:
     * such a document sorts by its least or greatest address, which the
     * engine's least or greatest of the list, by text, is not.
     */
    public void testASortOverSeveralAddressesIsRefused() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> plan(SEVERAL_TABLE, sortedBy(SortOrder.ASC)));
        assertEquals("[infino] sort on [addr], an ip field some documents give several values, is not served", e.getMessage());
    }

    /**
     * A missing value on an ip sort is refused: stock compares its text with
     * the addresses' 16-byte form, so it does not stand in as the address it
     * names. {@code _first} and {@code _last} are served.
     */
    public void testAMissingAddressOnASortIsRefused() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> plan(TABLE, new SearchSourceBuilder().sort(new FieldSortBuilder("addr").missing("1.2.3.4")))
        );
        assertEquals("[infino] sort missing value [1.2.3.4] on [addr], an ip field, is not served", e.getMessage());
        List<String> first = sorted(new SearchSourceBuilder().sort(new FieldSortBuilder("addr").missing("_first")).sort(new FieldSortBuilder("_id")));
        assertEquals(NONE_ID + "=null", first.get(0));
        assertEquals(expectedOrder(false).subList(0, expectedOrder(false).size() - 1), first.subList(1, first.size()));
    }
}
