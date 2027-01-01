/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.aggregations.bucket.terms.IncludeExclude;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.common.settings.Settings;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.Version;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.infino.InfinoAggregationProcessor.Unsupported;
import org.opensearch.infino.InfinoIncludeExclude.KeyFilter;
import org.opensearch.infino.InfinoIncludeExclude.KeyType;
import org.opensearch.search.aggregations.AggregationExecutionException;
import org.opensearch.test.OpenSearchTestCase;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public class InfinoIncludeExcludeTests extends OpenSearchTestCase {

    /**
     * Patterns read the same by Lucene and by the translation, quirks
     * included, or refused where this release's Lucene reads them otherwise.
     */
    private static final List<String> PATTERNS = List.of(
        "",
        ".*",
        "ap.*",
        "a\\.b.*",
        "err.*|warn",
        "a|b|c",
        "(ab)+c?",
        "[a-c]x",
        "[^a-c]x",
        "[]a]",
        "[\\]]",
        "[a\\-z]",
        "a{2}",
        "a{1,3}",
        "a{2,}",
        "a{0}",
        "a**",
        "a*?",
        "a+?b",
        "*a",
        "|a",
        "a||b",
        "(|a)",
        "()",
        "a()b",
        "^a$",
        "\\^",
        "\\d+",
        "[\\d.]+",
        "\\w\\W\\s\\S\\D",
        "@",
        "a@",
        "\"a.b\"c",
        "~a",
        "{",
        "}",
        "]",
        "a{1",
        "[ab",
        "(a",
        "a)",
        "a|",
        "\\",
        "\\q",
        "[b-a]",
        "a{3,1}",
        ".",
        "é.",
        "[\\\\]",
        "\\\\.*"
    );

    /** Strings the patterns are matched against. */
    private static final List<String> SUBJECTS = List.of(
        "",
        "a",
        "b",
        "c",
        "ab",
        "abc",
        "ababc",
        "aa",
        "aaa",
        "aaaa",
        "api",
        "apigw",
        "ap",
        "xap",
        "a.b",
        "a.bc",
        "axb",
        "err",
        "error",
        "warn",
        "warning",
        "ax",
        "bx",
        "dx",
        "]",
        "-",
        "z",
        "^a$",
        "^",
        "123",
        "1.2",
        "a_ \tZ",
        "a\n",
        "\n",
        "a.bc",
        "~a",
        "|a",
        "*a",
        "{",
        "}",
        "é",
        "éa",
        "\\",
        "\\x",
        "😀"
    );

    private static boolean lucene(String pattern, String subject) {
        return new CharacterRunAutomaton(Operations.determinize(new RegExp(pattern).toAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT)).run(
            subject
        );
    }

    /** Whether Lucene reads {@code pattern}, as stock's include does; false where it refuses it. */
    private static boolean luceneReads(String pattern) {
        try {
            new RegExp(pattern).toAutomaton();
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static void assertSameLanguage(String pattern, List<String> subjects) {
        if (luceneReads(pattern) == false) {
            // This release's Lucene refuses it, so stock answers a 400; the key test refuses it too.
            expectThrows(IllegalArgumentException.class, () -> filter(Map.of("include", pattern), KeyType.KEYWORD));
            return;
        }
        KeyFilter f;
        try {
            f = filter(Map.of("include", pattern), KeyType.KEYWORD);
        } catch (Unsupported e) {
            // A construct the engine's patterns have no counterpart for, or one
            // this release's Lucene reads otherwise (~ on Lucene 9), refused by name.
            return;
        }
        if (f.test() == null) {
            // It keeps every string, so it is no test and nothing is translated.
            for (String subject : subjects) {
                assertTrue("[" + pattern + "] on [" + subject + "]", lucene(pattern, subject));
            }
            return;
        }
        // Served: the engine's dialect and Java's agree on everything the translation writes.
        String translated = InfinoIncludeExclude.anchored(pattern);
        Pattern p = Pattern.compile(translated);
        for (String subject : subjects) {
            assertEquals("[" + pattern + "] as [" + translated + "] on [" + subject + "]", lucene(pattern, subject), p.matcher(subject).matches());
        }
        // The key test serves it, with stock's own filter keeping what Lucene keeps.
        for (String subject : subjects) {
            boolean kept = f.keeps().test(subject);
            assertEquals("[" + pattern + "] on [" + subject + "]", lucene(pattern, subject), kept);
        }
    }

    public void testRegularExpressionsMatchWhatLuceneMatches() {
        for (String pattern : PATTERNS) {
            assertSameLanguage(pattern, SUBJECTS);
        }
    }

    public void testDashboardsSuggestionPatterns() {
        String suggest = InfinoIncludeExclude.anchored("ap.*");
        assertTrue(Pattern.compile(suggest).matcher("api").matches());
        assertTrue(Pattern.compile(suggest).matcher("apigw").matches());
        assertFalse(Pattern.compile(suggest).matcher("xapi").matches());
        assertTrue(Pattern.compile(InfinoIncludeExclude.anchored(".*")).matcher("anything\nat all").matches());
    }

    public void testRandomRegularExpressionsMatchWhatLuceneMatches() {
        String alphabet = "ab.*+?|()[]^-{},\\\"@~d10";
        for (int i = 0; i < 2000; i++) {
            StringBuilder pattern = new StringBuilder();
            int length = between(1, 8);
            for (int j = 0; j < length; j++) {
                pattern.append(alphabet.charAt(between(0, alphabet.length() - 1)));
            }
            List<String> subjects = new ArrayList<>(SUBJECTS);
            for (int j = 0; j < 20; j++) {
                subjects.add(randomFrom("a", "b", "ab", "ba", ".", "*", "-", "d", "\"", "]", "")
                    + randomFrom("", "a", "b", "aa", "\n", "^", "@", "~", "ab", "{1}"));
            }
            assertSameLanguage(pattern.toString(), subjects);
        }
    }

    public void testConstructsWithoutACounterpartAreRefusedByName() {
        Unsupported and = expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("a.*&.*b"));
        assertTrue(and.getMessage(), and.getMessage().contains("intersection"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("#"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("<1-10>"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("(".repeat(150) + "a" + ")".repeat(150)));
    }

    public void testRepetitionsAreBoundedByWhatTheyStandForWrittenOut() {
        // Each repetition alone is small; written out they are a million characters.
        Unsupported nested = expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("(a{1000}){1000}"));
        assertTrue(nested.getMessage(), nested.getMessage().contains("once its repetitions are written out"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("(ab{100}){100}"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("a{10001}"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("a{99999999999}"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("(a{100}){100,}"));
        assertTrue(Pattern.compile(InfinoIncludeExclude.anchored("(a{100}){99}")).matcher("a".repeat(9900)).matches());
        assertTrue(Pattern.compile(InfinoIncludeExclude.anchored("a{1001}")).matcher("a".repeat(1001)).matches());
        // A class counts once per range it keeps: \W keeps five.
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("(\\W{100}){100}"));
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.anchored("[^ac]{5000}"));
        assertTrue(Pattern.compile(InfinoIncludeExclude.anchored("\\W{2000}")).matcher("-".repeat(2000)).matches());
    }

    /** Short patterns whose automaton would take a node's heap are refused before Lucene builds one; long plain ones are served. */
    public void testAPatternTooLargeToBuildIsRefusedUnbuilt() {
        for (String pattern : List.of("(a{1000}){1000}", "x&(a{1000}){1000}", "a{200}&a{200}", "<1-9>(a{1000}){1000}", "(<1-999999999>){1000}", "(a{0,100}b?){1000}", "(){1000000}", "(){1000000,}")) {
            Unsupported refused = expectThrows(Unsupported.class, () -> filter(Map.of("include", pattern), KeyType.KEYWORD));
            assertTrue(refused.getMessage(), refused.getMessage().contains("once its repetitions are written out"));
            expectThrows(Unsupported.class, () -> filter(Map.of("exclude", pattern), KeyType.KEYWORD));
        }
        for (String pattern : List.of("(a?){5000}", "((a|b)?c?){3000}", "(x(a?){900}){10}", "(a?&b?){1001}", "(<1-999999999>?){100}")) {
            Unsupported refused = expectThrows(Unsupported.class, () -> filter(Map.of("include", pattern), KeyType.KEYWORD));
            assertTrue(refused.getMessage(), refused.getMessage().contains("can match nothing"));
        }
        Unsupported both = expectThrows(
            Unsupported.class,
            () -> filter(Map.of("include", "(a*b){2500}", "exclude", "(b*a){2500}"), KeyType.KEYWORD)
        );
        assertTrue(both.getMessage(), both.getMessage().contains("together"));

        for (String pattern : List.of("a{9900}", "a{0,3000}", "x.{0,3000}y", "(a?){300}", "(ab?c?){3000}")) {
            assertNotNull(pattern, filter(Map.of("include", pattern), KeyType.KEYWORD).test());
        }
        // As long as an index lets a pattern be by default, both ways.
        String names = "service-" + "a|service-".repeat(98) + "b";
        assertNotNull(filter(Map.of("include", names, "exclude", names.replace("b", "c")), KeyType.KEYWORD).test());
    }

    /** Whether a part can match nothing, which decides what its repetition costs, is what its automaton says. */
    public void testWhatCanMatchNothingIsReadAsLuceneReadsIt() {
        // A Lucene that reads ~ as a plain character by default still has the complement behind a flag of its own.
        int flags = lucene("~a", "b") ? RegExp.ALL : RegExp.ALL | 0x10000;
        for (String pattern : List.of("~a", "~(a?)", "a?&b?", "a?&b", "a&b", "a?|b", "a|b", "a?b?", "a?b", "[^a]", "<0-9>", "<1-20>?", "@", "()", "(~a){2}")) {
            RegExp parsed = new RegExp(pattern, flags);
            boolean matchesNothing = Operations.run(Operations.determinize(parsed.toAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT), "");
            assertEquals(pattern, matchesNothing, InfinoIncludeExclude.extent(parsed, pattern).empty());
        }
        expectThrows(Unsupported.class, () -> InfinoIncludeExclude.extent(new RegExp("(~a){1001}", flags), "(~a){1001}"));
        assertEquals(0, InfinoIncludeExclude.extent(new RegExp("(~(a?)){1001}", flags), "(~(a?)){1001}").pairs());
    }

    /**
     * A pattern is served only where this release's Lucene reads it as the
     * translation does. Two readings changed between Lucene releases the
     * plugin builds for: {@code ~} is a complement on Lucene 9 and a plain
     * character on Lucene 10, and an escaped character before {@code -} in a
     * class starts a range up to Lucene 10.1 and is one character after it.
     */
    public void testAPatternThisReleaseReadsOtherwiseIsRefused() {
        boolean complement = lucene("~a", "b");
        if (complement) {
            Unsupported refused = expectThrows(Unsupported.class, () -> filter(Map.of("include", "~(ap.*)"), KeyType.KEYWORD));
            assertTrue(refused.getMessage(), refused.getMessage().contains("reads differently"));
        } else {
            KeyFilter f = filter(Map.of("include", "~(ap.*)"), KeyType.KEYWORD);
            assertTrue(f.keeps().test("~apple"));
            assertFalse(f.keeps().test("banana"));
        }
        String escapedRange = "[\\.-_]+";
        if (lucene(escapedRange, "A1")) {
            expectThrows(Unsupported.class, () -> filter(Map.of("include", escapedRange), KeyType.KEYWORD));
        } else {
            KeyFilter f = filter(Map.of("include", escapedRange), KeyType.KEYWORD);
            assertTrue(f.keeps().test("-._"));
            assertFalse(f.keeps().test("A1"));
        }
    }

    public void testAnIncludeOfEveryStringIsNoTest() {
        // Dashboards' suggestion request for an empty box.
        assertSame(KeyFilter.ALL, filter(Map.of("include", ".*"), KeyType.KEYWORD));
        assertSame(KeyFilter.ALL, filter(Map.of("include", "@"), KeyType.KEYWORD));
        assertSame(KeyFilter.ALL, filter(Map.of("include", "(.|a)*"), KeyType.KEYWORD));
        assertNotNull(filter(Map.of("include", ".*", "exclude", "a"), KeyType.KEYWORD).test());
        assertNotNull(filter(Map.of("include", ".+"), KeyType.KEYWORD).test());
    }

    // ---- ip addresses ----

    /** One random way of writing {@code address} that Rust's address parser reads. */
    private static String randomForm(InetAddress address) {
        byte[] bytes = InetAddressPoint.encode(address);
        int[] g = new int[8];
        for (int i = 0; i < 8; i++) {
            g[i] = (bytes[2 * i] & 0xff) << 8 | bytes[2 * i + 1] & 0xff;
        }
        boolean mapped = g[0] == 0 && g[1] == 0 && g[2] == 0 && g[3] == 0 && g[4] == 0 && g[5] == 0xffff;
        String dotted = (bytes[12] & 0xff) + "." + (bytes[13] & 0xff) + "." + (bytes[14] & 0xff) + "." + (bytes[15] & 0xff);
        if (mapped && randomBoolean()) {
            return dotted;
        }
        boolean v4tail = randomBoolean();
        int groups = v4tail ? 6 : 8;
        List<String> parts = new ArrayList<>();
        for (int i = 0; i < groups; i++) {
            String hex = Integer.toHexString(g[i]);
            hex = "0".repeat(between(0, 4 - hex.length())) + hex;
            parts.add(randomBoolean() ? hex.toUpperCase(Locale.ROOT) : hex);
        }
        if (v4tail) {
            parts.add(dotted);
        }
        // Compress a random run of zero groups, if any and if wanted.
        List<int[]> runs = new ArrayList<>();
        for (int s = 0; s < groups; s++) {
            for (int e = s + 1; e <= groups && g[e - 1] == 0; e++) {
                runs.add(new int[] { s, e });
            }
        }
        if (runs.isEmpty() || randomBoolean()) {
            return String.join(":", parts);
        }
        int[] run = randomFrom(runs);
        return String.join(":", parts.subList(0, run[0])) + "::" + String.join(":", parts.subList(run[1], parts.size()));
    }

    public void testAnyWritingOfAnAddressIsTheSpellingTheColumnKeeps() {
        Map<String, String> kept = Map.ofEntries(
            Map.entry("0.0.0.0", "0.0.0.0"),
            Map.entry("127.0.0.1", "127.0.0.1"),
            Map.entry("10.1.2.3", "10.1.2.3"),
            Map.entry("::1", "::1"),
            Map.entry("::", "::"),
            Map.entry("2001:db8::1", "2001:db8::1"),
            Map.entry("2001:db8:0:0:1:0:0:1", "2001:db8::1:0:0:1"),
            Map.entry("fe80::abcd:0:12", "fe80::abcd:0:12"),
            Map.entry("::ffff:192.168.0.1", "192.168.0.1"),
            Map.entry("::1.2.3.4", "::102:304"),
            Map.entry("1:2:3:4:5:6:7:8", "1:2:3:4:5:6:7:8")
        );
        for (Map.Entry<String, String> e : kept.entrySet()) {
            InetAddress a = InetAddresses.forString(e.getKey());
            for (int i = 0; i < 50; i++) {
                String form = randomForm(a);
                assertEquals(form + " is " + e.getKey(), a, InetAddresses.forString(form));
                assertEquals(form, "(k IN ('" + e.getValue() + "'))", test(Map.of("include", List.of(form)), KeyType.IP).apply("k"));
            }
        }
        // Two writings of one address are one value.
        assertEquals("(k IN ('0.0.0.0'))", test(Map.of("include", List.of("0.0.0.0", "::FFFF:0:0")), KeyType.IP).apply("k"));
    }

    public void testManyAddressesAreOneList() {
        // An application lists a hundred addresses or more; stock sets no limit.
        List<String> addresses = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            addresses.add("10.0." + (i / 256) + "." + (i % 256));
        }
        // Every address, the last included, in the one spelling the column keeps (already this one).
        String list = "k IN ('" + String.join("', '", addresses) + "')";
        assertEquals("(" + list + ")", test(Map.of("include", addresses), KeyType.IP).apply("k"));
        assertEquals("(NOT " + list + ")", test(Map.of("exclude", addresses), KeyType.IP).apply("k"));
    }

    // ---- the key test ----

    private static KeyFilter filter(Map<String, Object> body, KeyType type) {
        return InfinoIncludeExclude.keyTest("t", body, type);
    }

    private static UnaryOperator<String> test(Map<String, Object> body, KeyType type) {
        return filter(body, type).test();
    }

    public void testValuesAreReadAsTheFieldReadsThem() {
        assertEquals("(k IN ('a', 'b''c'))", test(Map.of("include", List.of("a", "b'c")), KeyType.KEYWORD).apply("k"));
        assertEquals("(NOT k IN (1, 2))", test(Map.of("exclude", List.of("1", "2.7")), KeyType.LONG).apply("k"));
        assertEquals("(CAST(k AS DOUBLE) IN (1.5))", test(Map.of("include", List.of("1.5")), KeyType.DOUBLE).apply("k"));
        assertEquals("(k IN (true) AND NOT k IN (false))", test(Map.of("include", List.of("true"), "exclude", List.of("false")), KeyType.BOOLEAN).apply("k"));
        assertEquals("(FALSE)", test(Map.of("include", List.of()), KeyType.KEYWORD).apply("k"));
        assertEquals("(FALSE)", test(Map.of("include", List.of()), KeyType.IP).apply("k"));
        assertFalse(filter(Map.of("include", List.of()), KeyType.KEYWORD).keeps().test("a"));
        assertTrue(filter(Map.of("include", List.of("a")), KeyType.KEYWORD).keeps().test("a"));
        assertFalse(filter(Map.of("exclude", List.of("a")), KeyType.KEYWORD).keeps().test("a"));
        Predicate<Object> numbers = filter(Map.of("include", List.of("2.7", "9007199254740993")), KeyType.LONG).keeps();
        assertEquals(List.of(true, true, true, false), Stream.of(2, 2L, 9007199254740993L, 3).map(numbers::test).toList());
        assertEquals(List.of(true, false), Stream.of(true, false).map(filter(Map.of("include", List.of("true")), KeyType.BOOLEAN).keeps()::test).toList());
        Predicate<Object> addresses = filter(Map.of("exclude", List.of("::ffff:10.0.0.4", "0::1")), KeyType.IP).keeps();
        assertEquals(List.of(false, false, true), Stream.of("10.0.0.4", "::1", "10.0.0.5").map(addresses::test).toList());
        assertNull(filter(Map.of("include", List.of("1.5")), KeyType.DOUBLE).keeps());
        assertEquals("(NOT k IN ('0.0.0.0'))", test(Map.of("exclude", List.of("::ffff:0.0.0.0")), KeyType.IP).apply("k"));
        String both = test(Map.of("include", "a.*", "exclude", "ab"), KeyType.KEYWORD).apply("k");
        assertEquals("(regexp_like(k, '^(?:a(?:(?s:.))*)$') AND NOT regexp_like(k, '^(?:ab)$'))", both);
    }

    public void testAnEmptyListOfNumbersIsNoList() {
        // Stock's long filter keeps every value when given no values to include.
        for (KeyType type : List.of(KeyType.LONG, KeyType.DOUBLE, KeyType.BOOLEAN, KeyType.DATE)) {
            assertSame(type.toString(), KeyFilter.ALL, filter(Map.of("include", List.of()), type));
        }
        for (KeyType type : KeyType.values()) {
            assertSame(type.toString(), KeyFilter.ALL, filter(Map.of("exclude", List.of()), type));
        }
        assertEquals("(NOT k IN (1))", test(Map.of("include", List.of(), "exclude", List.of(1)), KeyType.LONG).apply("k"));
    }

    public void testMalformedValuesAreRefusedAsStockRefusesThem() {
        expectThrows(NumberFormatException.class, () -> test(Map.of("include", List.of("x")), KeyType.LONG));
        expectThrows(NumberFormatException.class, () -> test(Map.of("include", List.of("x")), KeyType.DOUBLE));
        IllegalArgumentException bool = expectThrows(IllegalArgumentException.class, () -> test(Map.of("include", List.of("yes")), KeyType.BOOLEAN));
        assertTrue(bool.getMessage(), bool.getMessage().contains("expected either [true] or [false]"));
        expectThrows(IllegalArgumentException.class, () -> test(Map.of("include", List.of("not-an-ip")), KeyType.IP));
    }

    public void testWhatIsNotServedIsRefused() {
        Unsupported partition = expectThrows(Unsupported.class, () -> test(Map.of("include", Map.of("partition", 0, "num_partitions", 2)), KeyType.KEYWORD));
        assertTrue(partition.getMessage(), partition.getMessage().contains("partition"));
        AggregationExecutionException regexOnIp = expectThrows(AggregationExecutionException.class, () -> test(Map.of("exclude", "127.*"), KeyType.IP));
        assertTrue(regexOnIp.getMessage(), regexOnIp.getMessage().contains("cannot support regular expression style include/exclude"));
        expectThrows(AggregationExecutionException.class, () -> test(Map.of("include", "1.*"), KeyType.LONG));
        expectThrows(Unsupported.class, () -> test(Map.of("include", List.of("2020-01-01")), KeyType.DATE));
    }

    public void testASearchIsRefusedBeforeStockBuildsItsLargePattern() throws Exception {
        IndexMetadata index = IndexMetadata.builder("i")
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping("{\"properties\":{\"tag\":{\"type\":\"keyword\"}}}")
            .build();
        String large = "((a{1000}){1000}){1000}";
        String tooLong = "b".repeat(1001);
        for (String[] pair : new String[][] { { large, null }, { null, large }, { large, tooLong } }) {
            Unsupported e = expectThrows(Unsupported.class, () -> InfinoSearchChecks.check(termsOverTag(pair[0], pair[1]), List.of(index), true));
            assertTrue(e.getMessage(), e.getMessage().contains("once its repetitions are written out"));
        }
        // Past index.max_regex_length, the refusal is stock's own.
        for (String[] pair : new String[][] { { tooLong, null }, { null, tooLong }, { tooLong, large } }) {
            Exception e = expectThrows(IllegalArgumentException.class, () -> InfinoSearchChecks.check(termsOverTag(pair[0], pair[1]), List.of(index), true));
            assertTrue(e.getMessage(), e.getMessage().contains("The length of regex [1001]"));
        }
    }

    private static SearchSourceBuilder termsOverTag(String include, String exclude) {
        return new SearchSourceBuilder().aggregation(AggregationBuilders.terms("t").field("tag").includeExclude(new IncludeExclude(include, exclude)));
    }
}
