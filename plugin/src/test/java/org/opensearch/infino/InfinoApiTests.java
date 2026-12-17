/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.support.ActionFilters;
import org.opensearch.core.action.ActionListener;
import org.opensearch.rest.RestRequest;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.UnaryOperator;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
    }

    public void testABodySentAsTheSourceParameterIsTheCallsBody() {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("op", "count");
        params.put("database", "any");
        params.put("source", "{\"table_name\":\"logs\",\"field_name\":\"title\",\"query\":\"scarf\",\"mode\":\"Or\"}");
        params.put("source_content_type", "application/json");
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_plugins/_infino/v1/count/any")
            .withParams(params)
            .build();
        InfinoApiRequest call = InfinoApiRoute.call(request);
        assertEquals("scarf", InfinoApi.object(call.body()).get("query"));
        assertArrayEquals(new String[] { "logs" }, call.indices());
        // Neither parameter is one of the call's own.
        assertTrue(call.query().isEmpty());
    }

    public void testACallThatNamesNoIndexReadsEveryIndexTheCallerMay() {
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("list_tables", Map.of(), Map.of()));
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("graph_facts", Map.of(), body("sql", "SELECT * FROM facts")));
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("sub_agent", Map.of(), body("question", "why", "tables", List.of("logs"))));
        // Its answer may come from any table: what the graph links a row to.
        assertEquals(List.of(InfinoApi.EVERY_INDEX), InfinoApi.indices("graph_expand", Map.of(), body("table_name", "logs")));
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

    public void testASearchTheServiceAnswersRunsOffTheSearchPool() {
        ThreadPool pool = mock(ThreadPool.class);
        when(pool.executor(anyString())).thenReturn(mock(ExecutorService.class));
        InfinoServices.bind(null, pool);
        try {
            TransportInfinoApiAction action = new TransportInfinoApiAction(mock(TransportService.class), mock(ActionFilters.class));
            ActionListener<InfinoApiResponse> listener = ActionListener.wrap(response -> {}, e -> {});
            action.doExecute(null, search("{\"table_name\":\"logs\"}"), listener);
            verify(pool).executor(ThreadPool.Names.SEARCH);
            // A search the service reranks waits on it, off the search pool.
            action.doExecute(null, search("{\"table_name\":\"logs\",\"rerank\":{\"question\":\"q\"}}"), listener);
            verify(pool).executor(ThreadPool.Names.GENERIC);
        } finally {
            InfinoServices.bind(null, null);
        }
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


    public void testABodyIsAJsonObject() {
        assertTrue(InfinoApi.object(null).isEmpty());
        assertEquals("logs", InfinoApi.object("{\"table_name\":\"logs\"}").get("table_name"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.object("[1]"));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.object("{nope"));
    }

    public void testAnIndexIsNamedByItsTableGoingAndBackComing() {
        Map<String, String> toTable = Map.of("logs", "os_logs", "logs-old", "os_logs-old");
        assertEquals("SELECT a FROM os_logs JOIN os_logs-old ON os_logs.id = os_logs-old.id", InfinoApiContext.renamed("SELECT a FROM logs JOIN logs-old ON logs.id = logs-old.id", toTable));
        // A name inside a longer one is not the name.
        assertEquals("catalogs blogs logsx", InfinoApiContext.renamed("catalogs blogs logsx", toTable));
        assertEquals("bm25_search('os_logs', 'msg', 'q', 5)", InfinoApiContext.renamed("bm25_search('logs', 'msg', 'q', 5)", toTable));
        assertEquals("os_logs,os_logs-old", InfinoApiContext.renamed("logs,logs-old", toTable));
        Object back = InfinoApiContext.renamedValue(
            Map.of("joins", List.of(Map.of("from_table", "os_logs", "predicate", "os_logs.id = os_logs-old.id"))),
            InfinoApiContext.inverse(toTable)
        );
        assertEquals(Map.of("joins", List.of(Map.of("from_table", "logs", "predicate", "logs.id = logs-old.id"))), back);
    }

    public void testOnlyIdentifiersOutsideQuotedLiteralsAreRenamed() {
        Map<String, String> toTable = Map.of("logs", "os_logs", "logs-old", "os_logs-old");
        assertEquals(
            "SELECT * FROM os_logs WHERE tag = 'logs' AND note = 'it''s logs'",
            InfinoApiContext.renamed("SELECT * FROM logs WHERE tag = 'logs' AND note = 'it''s logs'", toTable)
        );
        // A double-quoted identifier is a name; a single-quoted literal is not.
        assertEquals(
            "SELECT * FROM \"os_logs\" WHERE tag = 'logs'",
            InfinoApiContext.renamed("SELECT * FROM \"logs\" WHERE tag = 'logs'", toTable)
        );
        // A table function names its table in a string literal, but its other arguments are the caller's text.
        assertEquals(
            "bm25_search('os_logs', 'logs', 'q', 5)",
            InfinoApiContext.renamed("bm25_search('logs', 'logs', 'q', 5)", toTable)
        );
        assertEquals(
            "token_match('os_logs', 'logs', 'logs')",
            InfinoApiContext.renamed("token_match('logs', 'logs', 'logs')", toTable)
        );
        assertEquals(
            "graph_walk('os_logs', 'os_logs', 'os_logs', 'logs')",
            InfinoApiContext.renamed("graph_walk('logs', 'logs', 'logs', 'logs')", toTable)
        );
        Map<String, String> back = InfinoApiContext.inverse(toTable);
        assertEquals(
            Map.of("query", "SELECT * FROM logs WHERE tag = 'os_logs'", "table", "logs"),
            InfinoApiContext.parse(
                InfinoApiContext.renamedBody(
                    InfinoApi.json(Map.of("query", "SELECT * FROM os_logs WHERE tag = 'os_logs'", "table", "os_logs")),
                    back
                )
            )
        );
    }

    public void testARequestNamesItsIndicesByTheirTables() {
        Map<String, Object> body = new LinkedHashMap<>(
            body("table_name", "logs", "tables", List.of("logs", "users"), "statement", "SELECT * FROM logs", "query", "logs", "validate", Map.of("table_name", "users"))
        );
        InfinoApiContext.renameRequest(body, Map.of("logs", "os_logs", "users", "os_users"));
        assertEquals("os_logs", body.get("table_name"));
        assertEquals(List.of("os_logs", "os_users"), body.get("tables"));
        assertEquals("SELECT * FROM os_logs", body.get("statement"));
        assertEquals(Map.of("table_name", "os_users"), body.get("validate"));
        // A search's text is the caller's words, not a name.
        assertEquals("logs", body.get("query"));
    }

    public void testAFindCutsTheRowsIntoTheLinesHoldingTheLiteral() {
        List<Map<String, Object>> rows = List.of(
            Map.of("path", "b.rs", "text", "fn main() {\n    env::var(\"X\")\n}"),
            Map.of("path", "a.rs", "text", "use std::env;\nlet v = env::var(\"Y\");\nlet w = ENV::VAR;")
        );
        Map<String, Object> found = InfinoApiContext.lines(rows, null, "text", "env::var", false, List.of("path"), "path", null, 500);
        assertEquals(2, found.get("total"));
        assertEquals(false, found.get("truncated"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> lines = (List<Map<String, Object>>) found.get("lines");
        // Ordered by the placing columns, then by line.
        assertEquals(Map.of("path", "a.rs"), lines.get(0).get("columns"));
        assertEquals(1, lines.get(0).get("line_index"));
        assertEquals("let v = env::var(\"Y\");", lines.get(0).get("line"));
        assertEquals(Map.of("path", "b.rs"), lines.get(1).get("columns"));
        assertEquals(2, found.get("groups_total"));
        // Regardless of case, the third line counts too.
        Map<String, Object> folded = InfinoApiContext.lines(rows, null, "text", "env::var", true, List.of("path"), null, null, 1);
        assertEquals(3, folded.get("total"));
        assertEquals(true, folded.get("truncated"));
    }

    public void testAFindOverOverlappingChunksCountsALineOnce() {
        // Two chunks of one file, overlapping on line 11.
        List<Map<String, Object>> rows = List.of(
            Map.of("path", "a.rs", "start_line", 10, "text", "x\nneedle here"),
            Map.of("path", "a.rs", "start_line", 11, "text", "needle here\ny")
        );
        Map<String, Object> found = InfinoApiContext.lines(rows, null, "text", "needle", false, List.of("path", "start_line"), null, "start_line", 500);
        assertEquals(1, found.get("total"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> lines = (List<Map<String, Object>>) found.get("lines");
        assertEquals(11L, lines.get(0).get("file_line"));
    }

    public void testALongLineIsCutAroundTheLiteral() {
        String line = "a".repeat(300) + "needle" + "b".repeat(300);
        String cut = InfinoApiContext.excerpt(line, 300);
        String mark = InfinoApiContext.TRUNCATION_MARK;
        assertEquals(InfinoApiContext.FIND_EXCERPT_CHARS + 2 * mark.length(), cut.length());
        assertTrue(cut.startsWith(mark) && cut.endsWith(mark) && cut.contains("needle"));
        // Cut at the line's start, only the end is marked.
        assertTrue(InfinoApiContext.excerpt(line, 0).startsWith("aaa"));
        assertEquals("short", InfinoApiContext.excerpt("short", 0));
    }

    public void testValuesOrderAsTheServicesFindOrdersThem() {
        assertTrue(InfinoApiContext.compareValues(2, "a") < 0);
        assertTrue(InfinoApiContext.compareValues("a", true) < 0);
        assertTrue(InfinoApiContext.compareValues(true, null) < 0);
        assertTrue(InfinoApiContext.compareValues(10, 9.5) > 0);
        assertTrue(InfinoApiContext.compareValues("a", "b") < 0);
    }

    public void testAFullTextQueryReadsALiteralAsWords() {
        assertEquals("env  var", InfinoApiContext.searchable("env::var"));
        assertEquals("a  b", InfinoApiContext.searchable("\"a\" +b"));
    }

    /** A bm25 search over logs, with {@code body} as its JSON body. */
    private static InfinoApiRequest search(String body) {
        return new InfinoApiRequest("bm25_search", "POST", Map.of(), body, new String[] { "logs" });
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
