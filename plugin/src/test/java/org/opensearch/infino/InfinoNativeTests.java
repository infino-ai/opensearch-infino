/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoNative.Mapping;
import org.opensearch.test.OpenSearchTestCase;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** What a mapping declares beyond the columns, read as the cluster keeps it. */
public class InfinoNativeTests extends OpenSearchTestCase {
    /** A local storage URI for the storage check's tests. */
    private static final String LOCAL = "file:///var/lib/infino/data";
    /** How long a storage check that never answers is waited for in a test. */
    private static final long SHORT_WAIT_MILLIS = 200;
    /** The table the column-cache tests look up. */
    private static final String COLUMNS_TABLE = "columns-race";
    /** The field a write or mapping adds to {@link #COLUMNS_TABLE} in the column-cache tests. */
    private static final String ADDED = "added";
    /** The columns of {@link #COLUMNS_TABLE} before the change. */
    private static final String BEFORE = "[{\"name\":\"msg\",\"type\":\"string\"}]";
    /** The columns of {@link #COLUMNS_TABLE} once the change adds {@link #ADDED}. */
    private static final String AFTER = "[{\"name\":\"msg\",\"type\":\"string\"},{\"name\":\"" + ADDED + "\",\"type\":\"string\"}]";
    /** The table the drop-and-recreate column-cache test looks up; no other test uses it, so its count starts afresh. */
    private static final String RECREATED_TABLE = "columns-recreated";
    /** What the stand-in bridge answers a write that took every row. */
    private static final String WRITTEN_ALL = "{\"ok\":1,\"failed\":[]}";

    /** A mapping with an alias at the root and one inside an object, multi-fields, dates with and without a format. */
    private static final String MAPPING = """
        {"_doc":{"properties":{
          "timestamp":{"type":"date"},
          "@timestamp":{"type":"alias","path":"timestamp"},
          "when":{"type":"date_nanos","format":"yyyy-MM-dd HH:mm:ss||strict_date_optional_time"},
          "agent":{"type":"text","fields":{"keyword":{"type":"keyword"}}},
          "geo":{"properties":{"src":{"type":"keyword"},"origin":{"type":"alias","path":"geo.src"}}}
        }}}""";

    public void testEveryPathAliasAndDateFormatIsRead() {
        Mapping m = Mapping.of(MAPPING);
        assertEquals(
            Set.of("timestamp", "@timestamp", "when", "agent", "agent.keyword", "geo.src", "geo.origin"),
            m.paths()
        );
        assertEquals(Map.of("@timestamp", "timestamp", "geo.origin", "geo.src"), m.aliases());
        assertEquals(Map.of("agent.keyword", "agent"), m.keywordFields());
        assertEquals(Map.of("when", "yyyy-MM-dd HH:mm:ss||strict_date_optional_time"), m.dateFormats());
    }

    /** The float, half_float, scaled_float and ip fields carry their type, which their columns do not; a malformed scaling factor none. */
    public void testFieldTypesTheColumnsDoNotCarryAreRead() {
        Mapping m = Mapping.of("""
            {"properties":{
              "f":{"type":"float"},"h":{"type":"half_float"},"d":{"type":"double"},
              "s":{"type":"scaled_float","scaling_factor":100},"t":{"type":"scaled_float","scaling_factor":"10"},
              "bad":{"type":"scaled_float","scaling_factor":"x"},
              "obj":{"properties":{"ip":{"type":"ip"}}}}}""");
        assertEquals(
            Map.of(
                "f",
                new InfinoNative.FieldType("float", 0),
                "h",
                new InfinoNative.FieldType("half_float", 0),
                "s",
                new InfinoNative.FieldType("scaled_float", 100),
                "t",
                new InfinoNative.FieldType("scaled_float", 10),
                "obj.ip",
                new InfinoNative.FieldType("ip", 0)
            ),
            m.fieldTypes()
        );
    }

    /**
     * A keyword multi-field is read by its own name, whatever the mapping calls it (the logs
     * track's {@code request.raw}); one of another type indexes the value differently and is
     * not read as its field.
     */
    public void testAKeywordMultiFieldOfAnyNameReadsItsField() {
        Mapping m = Mapping.of("""
            {"properties":{"request":{"type":"match_only_text","fields":{
              "raw":{"type":"keyword","ignore_above":256},
              "english":{"type":"text","analyzer":"english"}}}}}""");
        assertEquals(Set.of("request", "request.raw", "request.english"), m.paths());
        assertEquals(Map.of("request.raw", "request"), m.keywordFields());
    }

    /** A keyword field, or a keyword multi-field, mapped with use_similarity is read as one whose terms Lucene scores by BM25. */
    public void testUseSimilarityKeywordFieldsAreRead() {
        Mapping m = Mapping.of("""
            {"properties":{
              "tag":{"type":"keyword","use_similarity":true},
              "plain":{"type":"keyword"},
              "off":{"type":"keyword","use_similarity":false},
              "title":{"type":"text","fields":{"raw":{"type":"keyword","use_similarity":"true"}}}}}""");
        assertEquals(Set.of("tag", "title.raw"), m.similarityFields());
    }

    /**
     * A copy_to under an object with enabled: false, at any depth, copies nothing, as stock
     * never parses what such an object holds; one under an enabled object, or beside the
     * disabled one, still copies.
     */
    public void testACopyUnderADisabledObjectCopiesNothing() {
        Mapping m = Mapping.of("""
            {"properties":{
              "o":{"type":"object","enabled":false,"properties":{
                "a":{"type":"keyword","copy_to":"target"},
                "in":{"properties":{"b":{"type":"keyword","copy_to":["target"]}}}}},
              "s":{"enabled":"false","properties":{"c":{"type":"keyword","copy_to":"target"}}},
              "on":{"enabled":true,"properties":{"d":{"type":"keyword","copy_to":"target"}}},
              "e":{"type":"keyword","copy_to":"other"},
              "target":{"type":"keyword"},"other":{"type":"keyword"}}}""");
        assertEquals(Map.of("on.d", List.of("target"), "e", List.of("other")), m.copies());
        assertEquals(Set.of("target", "other"), m.copyTargets());
    }

    /**
     * A mapping update that declares a field again without one of the targets its copy_to
     * named is refused when no field copies into that target any longer: the target's column
     * keeps the values copied before. One that keeps every target, adds one, leaves the field
     * out, or drops a target another field still copies into is served.
     */
    public void testAMappingUpdateThatDropsACopyIsRefused() {
        Mapping m = Mapping.of("""
            {"properties":{"a":{"type":"keyword","copy_to":["t","u"]},"b":{"type":"keyword","copy_to":"t"},"t":{"type":"keyword"},"u":{"type":"keyword"}}}""");
        String dropped = m.droppedCopyRefusal(Mapping.of("""
            {"properties":{"a":{"type":"keyword","copy_to":"t"}}}"""));
        assertNotNull(dropped);
        assertTrue(dropped, dropped.contains("drops [u] from the copy_to of field [a], the last field that copies into it, is not served"));
        // b drops t, but a still copies into it: t stays a target.
        assertNull(m.droppedCopyRefusal(Mapping.of("""
            {"properties":{"b":{"type":"keyword"}}}""")));
        // Both drop t in one update: it loses its last source.
        assertNotNull(m.droppedCopyRefusal(Mapping.of("""
            {"properties":{"a":{"type":"keyword","copy_to":"u"},"b":{"type":"keyword"}}}""")));
        // b drops t while a new field c copies into it.
        assertNull(m.droppedCopyRefusal(Mapping.of("""
            {"properties":{"b":{"type":"keyword"},"c":{"type":"keyword","copy_to":"t"}}}""")));
        assertNull(m.droppedCopyRefusal(Mapping.of("""
            {"properties":{"a":{"type":"keyword","copy_to":["u","t","v"]}}}""")));
        assertNull(m.droppedCopyRefusal(Mapping.of("""
            {"properties":{"c":{"type":"keyword"}}}""")));
    }

    /** A mapping with enabled: false at its root copies nothing. */
    public void testACopyUnderADisabledRootCopiesNothing() {
        Mapping m = Mapping.of("""
            {"_doc":{"enabled":false,"properties":{"a":{"type":"keyword","copy_to":"target"}}}}""");
        assertTrue(m.copies().isEmpty());
    }

    /**
     * A wildcard multi-field reads its field's value whole, as a keyword one; one with a
     * normalizer, and a keyword or wildcard field with one, are normalized, not read as written.
     */
    public void testWildcardMultiFieldsAndNormalizedFieldsAreRead() {
        Mapping m = Mapping.of("""
            {"properties":{
              "w":{"type":"wildcard","fields":{
                "lower":{"type":"wildcard","normalizer":"lowercase"},
                "dv":{"type":"wildcard","doc_values":true},
                "num":{"type":"long"}}},
              "k":{"type":"keyword","normalizer":"lowercase"},
              "t":{"type":"text","fields":{"keyword":{"type":"keyword","normalizer":"lowercase"}}}}}""");
        assertEquals(Map.of("w.dv", "w"), m.keywordFields());
        assertEquals(Set.of("w.lower", "w.dv", "w.num", "t.keyword"), m.multiFields());
        assertEquals(Set.of("w.lower", "k", "t.keyword"), m.normalized());
    }

    public void testAMappingWithoutTheTypeNameIsReadTheSame() {
        Mapping m = Mapping.of("{\"properties\":{\"a\":{\"type\":\"alias\",\"path\":\"b\"},\"b\":{\"type\":\"long\"}}}");
        assertEquals(Set.of("a", "b"), m.paths());
        assertEquals(Map.of("a", "b"), m.aliases());
    }

    public void testAnEmptyMappingDeclaresNothing() {
        Mapping m = Mapping.of("{}");
        assertTrue(m.paths().isEmpty());
        assertTrue(m.aliases().isEmpty());
        assertTrue(m.keywordFields().isEmpty());
        assertTrue(m.dateFormats().isEmpty());
    }

    /**
     * A table's columns carry the aliases its mapping declares, and the
     * cached lookup keeps returning the {@link InfinoNative.ColumnView} that
     * holds them, rather than a plain map whose aliases are found again for
     * every field of every hit.
     */
    public void testColumnsKeepsTheAliasEntriesItDeclares() {
        String table = "columns-view-aliases";
        String mapping = "{\"properties\":{\"message\":{\"type\":\"text\"},\"msg\":{\"type\":\"alias\",\"path\":\"message\"}}}";
        Map<String, Supplier<Object>> bridge = Map.of(
            "infino_ensure_table",
            () -> cString("{\"created\":true}"),
            "infino_columns",
            () -> cString("[{\"name\":\"message\",\"type\":\"str\",\"fts\":true}]")
        );
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            InfinoNative.ensureTable(table, mapping);
            Map<String, InfinoNative.Column> columns = InfinoNative.columns(table);
            assertTrue(columns instanceof InfinoNative.ColumnView);
            assertSame(columns, InfinoNative.columns(table));
            List<Map.Entry<String, InfinoNative.Column>> aliases = InfinoNative.aliases(columns);
            assertEquals(List.of(Map.entry("msg", columns.get("message"))), aliases);
            assertSame(aliases, InfinoNative.aliases(columns));
        });
    }

    /**
     * A field the mapping lists for another engine analyzer, which the bridge
     * says the table indexes with {@code standard} as an earlier release made
     * it, is not read as one of that analyzer's: its queries stay those of
     * that release. The fields the bridge does not name are.
     */
    public void testAFieldTheTableIndexesWithStandardIsNotReadAsSplit() {
        String table = "split-fields-kept";
        String mapping = "{\"_split_by_non_alpha_analyzer\":[\"body\",\"late\"],\"properties\":{\"body\":{\"type\":\"text\"},\"late\":{\"type\":\"text\"}}}";
        Map<String, Supplier<Object>> bridge = Map.of("infino_ensure_table", () -> cString("{\"created\":false,\"added\":0,\"kept\":[\"body\"]}"));
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            InfinoNative.ensureTable(table, mapping);
            assertEquals(Map.of("late", InfinoPatternAnalyzer.Split.NON_ALPHA), InfinoNative.patternFields(table));
            assertNull(InfinoNative.patternField(table, "body"));
        });
    }

    /**
     * A mapping change forgets a table's kept columns, aliases and all: the
     * next lookup keeps a new {@link InfinoNative.ColumnView} whose aliases
     * are the new mapping's, not the ones found before the change.
     */
    public void testAMappingChangeFindsTheNewAliases() {
        String table = "columns-view-new-aliases";
        String before = "{\"properties\":{\"message\":{\"type\":\"text\"},\"msg\":{\"type\":\"alias\",\"path\":\"message\"}}}";
        String after = "{\"properties\":{\"message\":{\"type\":\"text\"},\"msg\":{\"type\":\"alias\",\"path\":\"message\"},"
            + "\"body\":{\"type\":\"alias\",\"path\":\"message\"}}}";
        Map<String, Supplier<Object>> bridge = Map.of(
            "infino_ensure_table",
            () -> cString("{\"created\":true}"),
            "infino_columns",
            () -> cString("[{\"name\":\"message\",\"type\":\"str\",\"fts\":true}]")
        );
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            InfinoNative.ensureTable(table, before);
            Map<String, InfinoNative.Column> first = InfinoNative.columns(table);
            assertEquals(Set.of("msg"), aliasKeys(InfinoNative.aliases(first)));
            InfinoNative.ensureTable(table, after);
            assertNull("a mapping change left the old columns kept", InfinoNative.keptColumns(table));
            Map<String, InfinoNative.Column> second = InfinoNative.columns(table);
            assertNotSame(first, second);
            assertTrue(second instanceof InfinoNative.ColumnView);
            assertSame(second, InfinoNative.keptColumns(table));
            assertEquals(Set.of("msg", "body"), aliasKeys(InfinoNative.aliases(second)));
        });
    }

    private static Set<String> aliasKeys(List<Map.Entry<String, InfinoNative.Column>> aliases) {
        Set<String> keys = new HashSet<>();
        for (Map.Entry<String, InfinoNative.Column> e : aliases) {
            keys.add(e.getKey());
        }
        return keys;
    }

    /**
     * A read of a few columns of the rows under a batch of ids looks each id
     * up as one whole value, an {@code IN} list of quoted ids: no id is split
     * into its terms, so a uuid does not match every row sharing one of its
     * groups, and a leading + or - or a quote is part of the value, not query
     * syntax.
     */
    public void testIdsAreLookedUpAsWholeValues() {
        assertEquals(
            "SELECT osid FROM \"t\" WHERE osid IN ('550e8400-e29b-41d4-a716-446655440000', '+15551234', 'it''s', '---')",
            InfinoNative.byIds("t", "osid", List.of("550e8400-e29b-41d4-a716-446655440000", "+15551234", "it's", "---"), null)
        );
    }

    /**
     * The lookup ahead of an append is one call to the bridge for the whole
     * batch, each id named once, and plans no statement: it reads each row's
     * sequence number and version, a row that holds neither reads as stock's
     * untracked numbers, and an id spelled {@code error} is an id like any
     * other. No ids ask the bridge nothing, and a lookup that fails throws
     * with the bridge's status rather than answering that the table holds
     * none of the ids.
     */
    public void testTheLookupAheadOfAnAppendIsOneCallForTheBatch() {
        List<Object[]> calls = new ArrayList<>();
        AtomicReference<String> answer = new AtomicReference<>(
            "{\"stored\":{\"error\":{\"seq\":7,\"version\":3},\"u\":{\"seq\":null,\"version\":null}}}"
        );
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> switch (m.getName()) {
            case "infino_open_with" -> new Memory(1);
            case "infino_stored" -> {
                calls.add(a);
                yield cString(answer.get());
            }
            case "infino_sql", "infino_sql_latest" -> throw new AssertionError("the lookup planned a statement");
            default -> null;
        }));
        InfinoNative.configure(new InfinoNative.Target(LOCAL, null, false, LOCAL));
        try {
            assertEquals(
                Map.of(
                    "error",
                    new InfinoNative.Stored(7, 3),
                    "u",
                    new InfinoNative.Stored(InfinoDocumentVersion.UNTRACKED_SEQ_NO, InfinoDocumentVersion.VERSION)
                ),
                InfinoNative.stored("t", List.of("error", "u", "missing", "u"), true)
            );
            assertEquals(1, calls.size());
            assertEquals("t", calls.get(0)[1]);
            assertEquals(Set.of("error", "u", "missing"), Set.of((String[]) calls.get(0)[2]));
            assertEquals(3, calls.get(0)[3]);
            assertEquals("as of the latest commit", 1, calls.get(0)[4]);

            assertEquals(Set.of("error", "u"), InfinoNative.existingOsids("t", List.of("error", "u")));
            assertEquals("through the node's own view", 0, calls.get(1)[4]);

            assertTrue(InfinoNative.existingOsidsLatest("t", List.of()).isEmpty());
            assertEquals("no ids, no call", 2, calls.size());

            answer.set("{\"error\":\"stored t: over connection memory budget\",\"status\":429,\"over_budget\":true}");
            InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, () -> InfinoNative.stored("t", List.of("a"), false));
            assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
        } finally {
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
        }
    }

    /**
     * A table with no row has performed no operation, so its first write is
     * given 0 as stock's first is; one whose rows were all written without a
     * number reports them at the untracked number, so the next is past it.
     */
    public void testTheHighestSequenceNumberTellsAnEmptyTableFromOneAtZero() {
        assertEquals(SequenceNumbers.NO_OPS_PERFORMED, InfinoNative.highestSeq(null, () -> false));
        assertEquals(InfinoDocumentVersion.UNTRACKED_SEQ_NO, InfinoNative.highestSeq(null, () -> true));
        assertEquals(0L, InfinoNative.highestSeq(0L, () -> { throw new AssertionError("a stored number needs no row check"); }));
        assertEquals(41L, InfinoNative.highestSeq(41, () -> { throw new AssertionError("a stored number needs no row check"); }));
    }

    /** A storage the node can use passes the check: nothing is logged as an error and the node starts. */
    public void testAUsableStoragePasses() {
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), Map.of("infino_check_storage", () -> cString("")), () -> {
            assertNull(InfinoNative.checkStorage());
        });
    }

    /**
     * A directory the node may not write will not become writable on its
     * own: the node stops, with one message that names the storage, the
     * reason and what to check.
     */
    public void testARefusedDirectoryStopsTheNodeSayingWhy() {
        String reason = "/var/lib/infino/data: Permission denied (os error 13)";
        String answer = "{\"error\":\"" + reason + "\",\"permanent\":true}";
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), Map.of("infino_check_storage", () -> cString(answer)), () -> {
            IllegalStateException e = expectThrows(IllegalStateException.class, InfinoNative::checkStorage);
            assertTrue(e.getMessage(), e.getMessage().contains("cannot use its storage at " + LOCAL + ": " + reason));
            assertTrue(e.getMessage(), e.getMessage().contains("may read and write it"));
            assertTrue(e.getMessage(), e.getMessage().contains("The node stops"));
        });
    }

    /** A store that fails for now (a 5xx, a dropped connection) is logged, and the node keeps starting. */
    public void testAStorageThatMayRecoverIsLoggedAndTheNodeKeepsStarting() {
        String answer = "{\"error\":\"io: transient error after retry: 503 Slow Down\",\"permanent\":false}";
        InfinoNative.Target s3 = new InfinoNative.Target("s3://bucket/prefix", null, false, "s3://bucket/prefix");
        withBridge(s3, Map.of("infino_check_storage", () -> cString(answer)), () -> {
            String logged = InfinoNative.checkStorage();
            assertNotNull("the failure is logged", logged);
            assertTrue(logged, logged.contains("503 Slow Down"));
            assertTrue(logged, logged.contains("hop limit to 2"));
            assertTrue(logged, logged.contains("The node keeps starting"));
        });
    }

    /** No answer from the bridge (it failed) fails the check rather than passing it. */
    public void testNoAnswerFromTheBridgeFailsTheCheck() {
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), Map.of("infino_check_storage", () -> null), () -> {
            String logged = InfinoNative.checkStorage();
            assertNotNull("no answer is not a pass", logged);
            assertTrue(logged, logged.contains("no answer"));
        });
    }

    /**
     * A hosted key the service refuses will not be taken however often it is
     * sent: the node stops, says to check the platform URL, names the service
     * once and never shows the key, even where the service's reason repeats it.
     */
    public void testARefusedKeyStopsAHostedNodeWithoutShowingTheKey() {
        String key = "ik_live_5ecret";
        InfinoNative.Target hosted = InfinoNative.Target.hosted("https://service.example", "logs", key);
        String why = "{\"error\":\"list_tables: server returned 401 Unauthorized: key " + key + " is not valid\",\"status\":401}";
        Map<String, Supplier<Object>> bridge = Map.of("infino_open_with", () -> null, "infino_open_error", () -> cString(why));
        withBridge(hosted, bridge, () -> {
            IllegalStateException e = expectThrows(IllegalStateException.class, InfinoNative::checkStorage);
            String message = e.getMessage();
            assertTrue(message, message.contains("A key belongs to one platform URL"));
            assertTrue(message, message.contains(InfinoPlugin.PLATFORM_URL.getKey()));
            assertFalse(message, message.contains(key));
            assertEquals(message, 1, message.split(Pattern.quote(hosted.name()), -1).length - 1);
        });
    }

    /**
     * A hosted service that fails for now (here a 503 while it deploys) lets
     * the node start, and the reason is no refused key just because the
     * database's name holds the digits 401.
     */
    public void testAHostedServiceThatFailsForNowLetsTheNodeStart() {
        InfinoNative.Target hosted = InfinoNative.Target.hosted("https://service.example:4013", "logs-2401", "ik_x");
        String why = "{\"error\":\"list_tables: server returned 503 Service Unavailable\",\"status\":503}";
        Map<String, Supplier<Object>> bridge = Map.of("infino_open_with", () -> null, "infino_open_error", () -> cString(why));
        withBridge(hosted, bridge, () -> {
            String logged = InfinoNative.checkStorage();
            assertNotNull(logged);
            assertTrue(logged, logged.contains("can reach the service"));
            assertFalse(logged, logged.contains("refused the key"));
        });
    }

    /** A storage that does not answer in time is reported, and the node's start does not wait for it. */
    public void testACheckThatDoesNotAnswerInTimeLetsTheNodeStart() {
        CountDownLatch release = new CountDownLatch(1);
        Supplier<Object> stuck = () -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return cString("");
        };
        try {
            withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), Map.of("infino_check_storage", stuck), () -> {
                String logged = InfinoNative.checkStorage(TimeValue.timeValueMillis(SHORT_WAIT_MILLIS));
                assertNotNull(logged);
                assertTrue(logged, logged.contains("did not answer within"));
            });
        } finally {
            release.countDown();
        }
    }

    /**
     * A bridge that does not link (a wrong {@code -Dinfino.lib}) stops the
     * node with the loader's error: no retry fixes it, so it is not logged as
     * a storage that may recover.
     */
    public void testABridgeThatDoesNotLinkStopsTheNode() {
        String why = "Unable to load library '/wrong/libinfino_capi.so'";
        Supplier<Object> unlinked = () -> { throw new UnsatisfiedLinkError(why); };
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), Map.of("infino_open_with", unlinked), () -> {
            UnsatisfiedLinkError e = expectThrows(UnsatisfiedLinkError.class, InfinoNative::checkStorage);
            assertEquals(why, e.getMessage());
        });
    }

    /** -Dinfino.lib wins over a bundled bridge. */
    public void testTheLibPropertyWinsOverTheBundledBridge() throws Exception {
        Path plugin = pluginWithBridges("x86_64");
        InfinoNative.Bridge bridge = InfinoNative.bridge("/opt/lib/libinfino_capi.so", plugin, "Linux", "amd64");
        assertEquals("/opt/lib/libinfino_capi.so", bridge.path());
        assertEquals("-Dinfino.lib", bridge.source());
    }

    /** Without -Dinfino.lib, a Linux node loads the bridge the zip bundles for its arch. */
    public void testALinuxNodeLoadsTheBridgeBundledForItsArch() throws Exception {
        Path plugin = pluginWithBridges("x86_64", "aarch64");
        for (String arch : List.of("amd64", "x86_64")) {
            InfinoNative.Bridge bridge = InfinoNative.bridge(null, plugin, "Linux", arch);
            assertEquals(plugin.resolve("native/linux-x86_64/libinfino_capi.so").toString(), bridge.path());
        }
        for (String arch : List.of("aarch64", "arm64")) {
            InfinoNative.Bridge bridge = InfinoNative.bridge("", plugin, "Linux", arch);
            assertEquals(plugin.resolve("native/linux-aarch64/libinfino_capi.so").toString(), bridge.path());
            assertTrue(bridge.source(), bridge.source().contains("linux-aarch64"));
        }
    }

    /**
     * With no bridge bundled for the machine (another OS or arch, a zip built
     * without bridges, a node built for a unit test), the bare name is loaded,
     * from java.library.path.
     */
    public void testWithNoBundledBridgeTheBareNameIsLoaded() throws Exception {
        Path onlyX86 = pluginWithBridges("x86_64");
        assertEquals(InfinoNative.LIB_NAME, InfinoNative.bridge(null, onlyX86, "Linux", "aarch64").path());
        assertEquals(InfinoNative.LIB_NAME, InfinoNative.bridge(null, onlyX86, "Mac OS X", "x86_64").path());
        assertEquals(InfinoNative.LIB_NAME, InfinoNative.bridge(null, onlyX86, "Linux", "ppc64le").path());
        assertEquals(InfinoNative.LIB_NAME, InfinoNative.bridge(null, null, "Linux", "amd64").path());
        assertEquals(InfinoNative.LIB_NAME, InfinoNative.bridge(null, createTempDir(), "Linux", "amd64").path());
        String source = InfinoNative.bridge(null, onlyX86, "Linux", "ppc64le").source();
        assertTrue(source, source.contains("Linux on ppc64le"));
    }

    /** A plugin directory holding a bundled bridge for each of {@code arches}, as the release zip unpacks it. */
    private Path pluginWithBridges(String... arches) throws Exception {
        Path plugin = createTempDir();
        for (String arch : arches) {
            Path dir = Files.createDirectories(plugin.resolve("native").resolve("linux-" + arch));
            Files.write(dir.resolve(InfinoNative.LIB_NAME), new byte[] { 0x7f, 'E', 'L', 'F' });
        }
        return plugin;
    }

    /** A node in memory has nothing to check, however its URI is spelled. */
    public void testANodeInMemoryChecksNothing() {
        for (String uri : List.of("memory://", "memory:", "memory")) {
            withBridge(new InfinoNative.Target(uri, null, false, uri), Map.of(), () -> assertNull(InfinoNative.checkStorage()));
        }
    }

    /** What a node that cannot use its storage says to check depends on the storage. */
    public void testWhatToCheckFollowsTheStorage() {
        InfinoNative.StorageFailure failed = new InfinoNative.StorageFailure("failed", true);
        InfinoNative.Target s3 = new InfinoNative.Target("s3://bucket/prefix", null, false, "s3://bucket/prefix");
        assertTrue(InfinoNative.storageHint(s3, failed).contains("hop limit to 2"));
        for (String path : List.of("file:///data/infino", "/data/infino", "./data")) {
            InfinoNative.Target local = new InfinoNative.Target(path, null, false, path);
            assertTrue(path, InfinoNative.storageHint(local, failed).contains("may read and write it"));
        }
        InfinoNative.Target gcs = new InfinoNative.Target("gs://bucket", null, false, "gs://bucket");
        assertTrue(InfinoNative.storageHint(gcs, failed).contains("credentials for this storage"));
    }

    /** A user and password in a storage URI never reach the message, wherever the URI appears in it. */
    public void testAPasswordInTheUriIsNeverShown() {
        String uri = "s3://user:s3cret@host/bucket";
        InfinoNative.Target s3 = new InfinoNative.Target(uri, null, false, uri);
        String message = InfinoNative.unusableStorage(s3, new InfinoNative.StorageFailure("not found: " + uri + "/catalog.json", false));
        assertFalse(message, message.contains("s3cret"));
        assertTrue(message, message.contains("s3://***@host/bucket"));
        assertEquals("file:///data", InfinoNative.scrubbed(s3, "file:///data"));
    }

    /** A set Azure account reaches the bridge trimmed; an unset or blank one makes no call. */
    public void testTheAzureAccountIsSentOnlyWhenSet() {
        List<Object> sent = new ArrayList<>();
        InfinoLib bridge = (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            sent.add(m.getName() + "=" + a[0]);
            return null;
        });
        InfinoNative.nameAzureAccount(bridge, null);
        InfinoNative.nameAzureAccount(bridge, " ");
        assertEquals(List.of(), sent);
        InfinoNative.nameAzureAccount(bridge, " acct ");
        assertEquals(List.of("infino_set_azure_account=acct"), sent);
    }

    /** A set Azure account on a bridge without the call fails naming what it cannot do, not with the link error. */
    public void testAnAzureAccountOnAnOlderBridgeSaysItCannotOpenAzure() {
        InfinoLib older = (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            throw new UnsatisfiedLinkError(m.getName());
        });
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> InfinoNative.nameAzureAccount(older, "acct"));
        assertTrue(e.getMessage(), e.getMessage().contains("cannot open az://"));
    }

    /**
     * A lookup that read a table's columns before a write added a field, and
     * keeps them once the write is done, does not hide the field: a search
     * on it after the write finds it, not only after the next write.
     */
    public void testALookupThatOverlapsAWriteDoesNotHideWhatTheWriteAdded() {
        assertALookupThatOverlapsAChangeSeesIt("infino_index_batch_buf", () -> InfinoNative.indexBatch(COLUMNS_TABLE, new String[] { "1" }, new String[] { "{}" }, 1));
    }

    /** As a write, a mapping that adds a field is not hidden by a lookup that overlapped it. */
    public void testALookupThatOverlapsAMappingDoesNotHideWhatTheMappingAdded() {
        assertALookupThatOverlapsAChangeSeesIt("infino_ensure_table", () -> InfinoNative.ensureTable(COLUMNS_TABLE, "{}"));
    }

    /**
     * A lookup made while a write runs reads the columns from before the
     * write; what it read is not kept past the write, so the field the write
     * added is found once it is done.
     */
    public void testALookupDuringAWriteIsNotKeptPastIt() {
        AtomicReference<String> schema = new AtomicReference<>(BEFORE);
        Map<String, Supplier<Object>> bridge = new HashMap<>();
        bridge.put("infino_columns", () -> cString(schema.get()));
        bridge.put("infino_index_batch_buf", () -> {
            // A search on another thread looks the table up while the write runs.
            Thread lookup = new Thread(() -> InfinoNative.columns(COLUMNS_TABLE));
            lookup.start();
            try {
                lookup.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            schema.set(AFTER);
            return cString(WRITTEN_ALL);
        });
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            assertFalse(InfinoNative.columns(COLUMNS_TABLE).containsKey(ADDED));
            InfinoNative.indexBatch(COLUMNS_TABLE, new String[] { "1" }, new String[] { "{}" }, 1);
            assertTrue(InfinoNative.columns(COLUMNS_TABLE).containsKey(ADDED));
        });
    }

    /**
     * A lookup that read a table's columns before a write added a field, and
     * is still keeping them once the write is done, never lets a search that
     * starts after the write find them: the search reads the field the write
     * added, though the lookup has not yet returned.
     */
    public void testASearchAfterAWriteNeverFindsWhatAnOverlappingLookupKept() {
        AtomicReference<String> schema = new AtomicReference<>(BEFORE);
        AtomicBoolean pauseNext = new AtomicBoolean();
        CountDownLatch read = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch kept = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Map<String, Supplier<Object>> bridge = new HashMap<>();
        bridge.put("infino_columns", () -> {
            String seen = schema.get();
            if (pauseNext.compareAndSet(true, false)) {
                read.countDown();
                awaitLatch(resume);
            }
            return cString(seen);
        });
        bridge.put("infino_index_batch_buf", () -> {
            schema.set(AFTER);
            return cString(WRITTEN_ALL);
        });
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            assertFalse(InfinoNative.columns(COLUMNS_TABLE).containsKey(ADDED));
            InfinoNative.forgetColumns(COLUMNS_TABLE);
            pauseNext.set(true);
            Thread lookup = new Thread(() -> InfinoNative.columns(COLUMNS_TABLE));
            // The lookup stops inside its keep, once it has decided whether to keep its columns:
            // where a lookup that kept them first and checked after would have them on show.
            InfinoNative.onColumnsKept(() -> {
                if (Thread.currentThread() == lookup) {
                    kept.countDown();
                    awaitLatch(release);
                }
            });
            try {
                lookup.start();
                awaitLatch(read);
                InfinoNative.indexBatch(COLUMNS_TABLE, new String[] { "1" }, new String[] { "{}" }, 1);
                resume.countDown();
                awaitLatch(kept);
                // A search finds kept columns without waiting on the paused lookup, so it reads
                // what is kept now. (One that finds none would wait on the lookup to keep its own.)
                Map<String, Column> found = InfinoNative.keptColumns(COLUMNS_TABLE);
                assertTrue("a search after the write found the columns from before it", found == null || found.containsKey(ADDED));
            } finally {
                release.countDown();
                joinThread(lookup);
                InfinoNative.onColumnsKept(() -> {});
            }
            Map<String, Column> after = InfinoNative.columns(COLUMNS_TABLE);
            assertTrue(after.containsKey(ADDED));
            // What is kept after the race is still the view that carries the table's aliases.
            assertTrue(after instanceof InfinoNative.ColumnView);
            assertSame(after, InfinoNative.keptColumns(COLUMNS_TABLE));
        });
    }

    /**
     * A lookup that read a table's columns before the table was dropped and
     * created again does not keep the dropped table's columns: a search on
     * the new table finds its own.
     */
    public void testALookupThatOverlapsADropAndRecreateDoesNotKeepTheDroppedColumns() {
        AtomicReference<String> schema = new AtomicReference<>(BEFORE);
        AtomicReference<String> created = new AtomicReference<>(BEFORE);
        AtomicBoolean pauseNext = new AtomicBoolean();
        CountDownLatch read = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Map<String, Supplier<Object>> bridge = new HashMap<>();
        bridge.put("infino_columns", () -> {
            String seen = schema.get();
            if (pauseNext.compareAndSet(true, false)) {
                read.countDown();
                awaitLatch(resume);
            }
            return cString(seen);
        });
        bridge.put("infino_ensure_table", () -> {
            schema.set(created.get());
            return cString(WRITTEN_ALL);
        });
        bridge.put("infino_drop", () -> 0);
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            InfinoNative.dropTable(RECREATED_TABLE);
            InfinoNative.ensureTable(RECREATED_TABLE, "{}");
            pauseNext.set(true);
            Thread lookup = new Thread(() -> InfinoNative.columns(RECREATED_TABLE));
            lookup.start();
            awaitLatch(read);
            // The table is dropped and created again, with the added field, while the lookup reads the old one.
            InfinoNative.dropTable(RECREATED_TABLE);
            created.set(AFTER);
            InfinoNative.ensureTable(RECREATED_TABLE, "{}");
            resume.countDown();
            joinThread(lookup);
            assertTrue("a lookup that overlapped the drop kept the dropped table's columns", InfinoNative.columns(RECREATED_TABLE).containsKey(ADDED));
        });
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void joinThread(Thread thread) {
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    /**
     * Run {@code change}, which the stand-in bridge answers at {@code call}
     * by adding {@link #ADDED} to the table's columns, while a lookup on
     * another thread has read the columns from before it and has not yet
     * kept them; once both are done, a lookup finds {@link #ADDED}.
     */
    private void assertALookupThatOverlapsAChangeSeesIt(String call, Runnable change) {
        AtomicReference<String> schema = new AtomicReference<>(BEFORE);
        AtomicBoolean pauseNext = new AtomicBoolean();
        CountDownLatch read = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Map<String, Supplier<Object>> bridge = new HashMap<>();
        bridge.put("infino_columns", () -> {
            String seen = schema.get();
            if (pauseNext.compareAndSet(true, false)) {
                read.countDown();
                try {
                    resume.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return cString(seen);
        });
        bridge.put(call, () -> {
            schema.set(AFTER);
            return cString(WRITTEN_ALL);
        });
        withBridge(new InfinoNative.Target(LOCAL, null, false, LOCAL), bridge, () -> {
            assertFalse(InfinoNative.columns(COLUMNS_TABLE).containsKey(ADDED));
            InfinoNative.forgetColumns(COLUMNS_TABLE);
            pauseNext.set(true);
            Thread lookup = new Thread(() -> InfinoNative.columns(COLUMNS_TABLE));
            lookup.start();
            try {
                read.await();
                change.run();
                resume.countDown();
                lookup.join();
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            assertTrue("a lookup that overlapped the change hid what it added", InfinoNative.columns(COLUMNS_TABLE).containsKey(ADDED));
        });
    }

    /**
     * Run {@code test} with a stand-in bridge configured for {@code target}:
     * each named call answers from {@code answers}, the open succeeds unless
     * an answer says otherwise, and every other call answers null.
     */
    static void withBridge(InfinoNative.Target target, Map<String, Supplier<Object>> answers, Runnable test) {
        InfinoLib bridge = (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            Supplier<Object> answer = answers.get(m.getName());
            if (answer != null) {
                return answer.get();
            }
            return m.getName().equals("infino_open_with") ? new Memory(1) : null;
        });
        InfinoNative.useLib(bridge);
        InfinoNative.configure(target);
        try {
            test.run();
        } finally {
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
        }
    }

    static Pointer cString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }
}
