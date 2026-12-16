/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.test.OpenSearchTestCase;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

public class InfinoApiTests extends OpenSearchTestCase {

    public void testOnlyTheServedCallsAreTaken() {
        InfinoApi.checkServed("find", "POST");
        InfinoApi.checkServed("table_card", "GET");
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.checkServed("find", "DELETE"));
        // Writes go through the bulk API, not here.
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.checkServed("append", "POST"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.checkServed("drop_table", "POST"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.checkServed("../sql", "POST"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.checkServed(null, "POST"));
    }

    public void testACallReadsTheIndicesItNames() {
        assertEquals(List.of("logs"), InfinoApi.indices("find", Map.of(), body("table_name", "logs")));
        assertEquals(List.of("logs", "users"), InfinoApi.indices("join_keys", Map.of(), body("tables", List.of("logs", "users"))));
        assertEquals(List.of("logs"), InfinoApi.indices("table_card", Map.of("table", "logs"), Map.of()));
        assertEquals(List.of("logs", "users"), InfinoApi.indices("table_card", Map.of("tables", "logs, users"), Map.of()));
        assertEquals(List.of("logs", "users"), InfinoApi.indices("sub_agent", Map.of(), body("table", "logs", "tables", List.of("users"))));
    }

    public void testACallThatNamesNoIndexReadsEveryIndexTheCallerMay() {
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("list_tables", Map.of(), Map.of()));
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("graph_facts", Map.of(), body("sql", "SELECT * FROM facts")));
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("sub_agent", Map.of(), body("question", "why")));
    }

    public void testACallMissingWhatNamesItsIndicesIsRefused() {
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.indices("find", Map.of(), Map.of()));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.indices("join_keys", Map.of(), body("tables", List.of())));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.indices("table_card", Map.of(), Map.of()));
    }

    public void testTheServiceAnswersTheContextLayerAndWhatOnlyItHas() {
        for (String op : InfinoApi.FORWARDED) {
            assertTrue(op, InfinoApi.forwarded(op, Map.of()));
        }
        assertFalse(InfinoApi.forwarded("bm25_search", Map.of()));
        assertTrue(InfinoApi.forwarded("bm25_search", body("rerank", Map.of("question", "q"))));
        assertTrue(InfinoApi.forwarded("bm25_search", body("k1", 1.2)));
        assertTrue(InfinoApi.forwarded("query_sql", body("validate", Map.of("table_name", "logs"))));
        assertTrue(InfinoApi.forwarded("vector_search", body("query_text", "a question")));
        assertTrue(InfinoApi.forwarded("vector_search", body("filter", Map.of())));
        assertFalse(InfinoApi.forwarded("hybrid_search", body("mode", "Or")));
        // The engine's hybrid search in SQL is Or only.
        assertTrue(InfinoApi.forwarded("hybrid_search", body("mode", "And")));
    }

    public void testALocalSearchIsTheEnginesSearchOverTheNameItGives() {
        assertEquals(
            "SELECT \"_id\", score FROM bm25_search('logs', 'body', 'disk full', 10, 'or') ORDER BY score DESC",
            InfinoApi.statement("bm25_search", body("table_name", "logs", "field_name", "body", "query", "disk full", "k", 10, "mode", "Or"))
        );
        assertEquals(
            "SELECT \"host\", \"msg\" FROM token_match('logs', 'msg', 'it''s', 'and')",
            InfinoApi.statement(
                "token_match",
                body("table_name", "logs", "field_name", "msg", "query", "it's", "mode", "And", "projection", List.of("host", "msg"))
            )
        );
        assertEquals("SELECT \"_id\" FROM exact_match('logs', 'host', 'a')", InfinoApi.statement("exact_match", body("table_name", "logs", "field_name", "host", "value", "a")));
        assertEquals(
            "SELECT \"_id\", score FROM vector_search('docs', 'emb', '0.5,1.0', 3) ORDER BY score ASC",
            InfinoApi.statement("vector_search", body("table_name", "docs", "field_name", "emb", "query", List.of(0.5, 1), "k", 3))
        );
        assertEquals(
            "SELECT count(*) AS \"count\" FROM token_match('logs', 'msg', 'error', 'or')",
            InfinoApi.statement("count", body("table_name", "logs", "field_name", "msg", "query", "error", "mode", "Or"))
        );
        assertEquals(
            "SELECT v.* FROM (SELECT 1 AS one) AS o LEFT JOIN (SELECT * FROM \"logs\" LIMIT 1) AS v ON true",
            InfinoApi.statement("schema", body("table_name", "logs"))
        );
    }

    public void testALocalSearchWithAWrongArgumentIsRefused() {
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.statement("bm25_search", body("table_name", "logs", "field_name", "b", "query", "q", "k", 0)));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.statement("bm25_search", body("table_name", "logs", "field_name", "b", "query", "q", "k", 1.5)));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.statement("token_match", body("table_name", "logs", "field_name", "b", "query", "q", "mode", "xor")));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.statement("vector_search", body("table_name", "d", "field_name", "e", "query", List.of("a"), "k", 1)));
    }

    public void testTheViewsRideInTheBodyAsTheCallerWroteIt() {
        assertEquals("{\"views\":{}}", InfinoApi.withViews(null, "{}"));
        assertEquals("{\"views\":{}}", InfinoApi.withViews("{ }", "{}"));
        // A 128-bit row id keeps every digit: the body is not parsed and written again.
        String body = "{\"table_name\":\"logs\",\"rows\":[{\"_id\":33023604937666786634178324594870}]}";
        assertEquals(
            "{\"views\":{\"logs\":{}},\"table_name\":\"logs\",\"rows\":[{\"_id\":33023604937666786634178324594870}]}",
            InfinoApi.withViews(body, "{\"logs\":{}}")
        );
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.withViews("[1]", "{}"));
    }

    public void testEachNamesViewSaysWhatTheServiceReadsThroughIt() {
        InfinoSql.Reads reads = new InfinoSql.Reads(
            Map.of("logs", "SELECT \"msg\" FROM \"os_logs\" WHERE \"tenant\" = 'a'"),
            Map.of("logs", "SELECT \"msg\", \"score\" FROM infino_search('os_logs') WHERE \"tenant\" = 'a'"),
            Map.of("logs", Set.of("secret")),
            Map.of(),
            Map.of(),
            Map.of("logs", List.of("os_logs"))
        );
        Map<String, Object> views = InfinoNative.object(InfinoApi.viewsJson(reads));
        @SuppressWarnings("unchecked")
        Map<String, Object> logs = (Map<String, Object>) views.get("logs");
        assertEquals("SELECT \"msg\" FROM \"os_logs\" WHERE \"tenant\" = 'a'", logs.get("relation"));
        assertEquals("SELECT \"msg\", \"score\" FROM infino_search('os_logs') WHERE \"tenant\" = 'a'", logs.get("search"));
        assertEquals(List.of("secret"), logs.get("unsearchable"));
        assertEquals(List.of("os_logs"), logs.get("tables"));
        // Read under a rule, the index is not read whole.
        assertFalse(logs.containsKey("whole"));
    }

    public void testAFieldMaskedByARuleSqlCannotComputeIsLeftOutOfAForwardedView() {
        Map<String, InfinoNative.Column> columns = new LinkedHashMap<>();
        for (String name : List.of("osid", "msg", "ip")) {
            columns.put(name, new InfinoNative.Column(name, "str", false, false));
        }
        UnaryOperator<String> blake = v -> "masked";
        // The security plugin's default mask, a salted BLAKE2b, which SQL has no function for.
        InfinoAccess masking = new InfinoAccess(null, null, f -> f.equals("ip") ? blake : null, null, f -> f.equals("ip") ? "ip" : null, null);
        InfinoSql.Part sql = InfinoSql.part("os_a", columns, masking, 0);
        // A SQL read gives it as stored, for the plugin to mask in the result.
        assertTrue(sql.columns().containsKey("ip"));
        assertTrue(sql.onOutput().containsKey("ip"));
        InfinoSql.Part forwarded = InfinoSql.part("os_a", columns, masking, 0, true);
        // The service's answer is no one's to mask: the field is not read at all.
        assertFalse(forwarded.columns().containsKey("ip"));
        assertTrue(forwarded.onOutput().isEmpty());
        assertTrue(forwarded.unsearchable().contains("ip"));
        assertTrue(forwarded.columns().containsKey("msg"));
    }

    public void testAFieldMaskedByARuleSqlComputesIsItsMaskInAForwardedView() {
        Map<String, InfinoNative.Column> columns = new LinkedHashMap<>();
        for (String name : List.of("osid", "ip")) {
            columns.put(name, new InfinoNative.Column(name, "str", false, false));
        }
        InfinoAccess masking = new InfinoAccess(null, null, f -> f.equals("ip") ? v -> "x" : null, null, f -> f.equals("ip") ? "ip::SHA-256" : null, null);
        InfinoSql.Part forwarded = InfinoSql.part("os_a", columns, masking, 0, true);
        assertEquals("encode(digest(CAST(\"ip\" AS VARCHAR), 'sha256'), 'hex')", forwarded.columns().get("ip"));
    }

    public void testAColumnIsDescribedAsTheServiceDescribesIt() {
        assertEquals(Map.of("type", "utf8"), InfinoApi.typeOf("Utf8"));
        assertEquals(Map.of("type", "i64"), InfinoApi.typeOf("Int64"));
        assertEquals(Map.of("type", "f64"), InfinoApi.typeOf("Float64"));
        assertEquals(Map.of("type", "bool"), InfinoApi.typeOf("Boolean"));
        assertEquals(Map.of("type", "timestamp_ms"), InfinoApi.typeOf("Timestamp(Millisecond, None)"));
        assertEquals(Map.of("type", "timestamp_us", "tz", "UTC"), InfinoApi.typeOf("Timestamp(Microsecond, Some(\"UTC\"))"));
        assertEquals(Map.of("type", "decimal", "precision", 38, "scale", 0), InfinoApi.typeOf("Decimal128(38, 0)"));
        assertEquals("list", InfinoApi.typeOf("List(Field { name: \"item\", data_type: Utf8 })").get("type"));
        assertEquals(Map.of("type", "utf8"), InfinoApi.typeOf("Dictionary(Int32, Utf8)"));
        assertEquals(Map.of("type", "interval"), InfinoApi.typeOf("Interval"));
        List<Map<String, Object>> described = InfinoApi.describe(
            List.of(Map.of("name", "msg", "type", "Utf8"), Map.of("name", InfinoSql.ROW_TABLE, "type", "Utf8"))
        );
        // The view's row-table column is the view's, not the index's.
        assertEquals(List.of(Map.of("name", "msg", "type", "utf8", "nullable", true)), described);
    }

    public void testOnlyAServiceThatSaysItReadsViewsIsSentACall() {
        assertTrue(InfinoApi.readsViews("{\"agent_apis\":true,\"views\":true}"));
        assertFalse(InfinoApi.readsViews("{\"agent_apis\":true}"));
        assertFalse(InfinoApi.readsViews("{\"views\":\"yes\"}"));
        assertFalse(InfinoApi.readsViews("not json"));
        assertFalse(InfinoApi.readsViews("[]"));
    }

    public void testABodyIsAJsonObject() {
        assertTrue(InfinoApi.object(null).isEmpty());
        assertEquals("logs", InfinoApi.object("{\"table_name\":\"logs\"}").get("table_name"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.object("[1]"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.object("{nope"));
    }

    /** A body of alternating keys and values, in order. */
    private static Map<String, Object> body(Object... kv) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            out.put((String) kv[i], kv[i + 1]);
        }
        return out;
    }
}
