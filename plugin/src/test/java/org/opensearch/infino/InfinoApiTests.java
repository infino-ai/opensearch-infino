/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.infino.InfinoSql.Reads;
import org.opensearch.rest.RestRequest;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.UnaryOperator;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class InfinoApiTests extends OpenSearchTestCase {

    /** A table read under a rule in the tests that read through the engine: two rows, one the caller's. */
    private static final String HELD = "os_api_held";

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

    public void testTheTableACheckOfTheResultNamesIsAmongTheIndicesItReads() {
        Map<String, Object> check = Map.of("table_name", "secret", "field_name", "ssn", "question", "who has 123-45-6789");
        Map<String, Object> search = body("table_name", "logs", "field_name", "msg", "query", "x", "k", 10, "validate", check);
        assertEquals(List.of("logs", "secret"), InfinoApi.indices("bm25_search", Map.of(), search));
        assertEquals(List.of("logs", "secret"), InfinoApi.indices("query_sql", Map.of(), body("query", "SELECT * FROM logs", "validate", check)));
        // A check that names no table is refused, not sent unauthorized.
        expectThrows(
            IllegalArgumentException.class,
            () -> InfinoApi.indices("bm25_search", Map.of(), body("table_name", "logs", "validate", Map.of("field_name", "ssn")))
        );
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.indices("bm25_search", Map.of(), body("table_name", "logs", "validate", true)));
    }

    public void testAPageReadsTheTableItNamesAsTheServiceTakesIt() {
        assertEquals(List.of("secret"), InfinoApi.indices("page", Map.of(), body("table", "secret", "document", "d", "page", 1)));
        assertEquals(List.of("logs"), InfinoApi.indices("page", Map.of(), body("table_name", "logs", "document", "d", "page", 1)));
        assertEquals(List.of("logs"), InfinoApi.indices("page", Map.of(), body("table", "logs", "table_name", "logs", "page", 1)));
        // Two names for its table are refused: the service reads [table], whatever else was authorized.
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.indices("page", Map.of(), body("table", "secret", "table_name", "logs")));
        expectThrows(IllegalArgumentException.class, () -> InfinoApi.indices("page", Map.of(), body("document", "d", "page", 1)));
    }

    public void testAWithNameHidesATableFromTheCheckOnlyInItsScope() {
        String sql = "SELECT s.* FROM secret s WHERE EXISTS (SELECT 1 FROM logs) "
            + "AND EXISTS (WITH secret AS (SELECT 1 AS z) SELECT z FROM secret)";
        assertEquals(List.of("secret", "logs"), InfinoApi.indices("query_sql", Map.of(), body("query", sql)));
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

    public void testACallThatMayReadAnyTableIsServedOnlyOverEveryTableReadWhole() {
        Reads reads = reads(Map.of("logs", List.of("os_logs"), "metrics", List.of("os_metrics_0", "os_metrics_1")), Set.of("logs", "metrics"));
        assertEquals(List.of(), InfinoApiContext.unreadTables(List.of("os_logs", "os_metrics_0", "os_metrics_1"), reads));
        // A closed or hidden index's table, a table of no index: neither is read through an authorized index.
        // The registry is not counted: a caller who may manage the cluster, as these calls require, reads it already.
        List<String> database = List.of("os_logs", "os_metrics_0", "os_metrics_1", "os_payroll", InfinoRegistry.TABLE, "orders");
        assertEquals(List.of("os_payroll", "orders"), InfinoApiContext.unreadTables(database, reads));
        // A table read under a rule is not read whole.
        Reads ruled = reads(Map.of("logs", List.of("os_logs"), "metrics", List.of("os_metrics_0", "os_metrics_1")), Set.of("logs"));
        assertEquals(List.of("os_metrics_0", "os_metrics_1"), InfinoApiContext.unreadTables(List.of("os_logs", "os_metrics_0", "os_metrics_1"), ruled));
    }

    public void testACallThatMayReadAnyTableAsksTheRightToManageTheCluster() {
        assertEquals(Set.of("graph_facts", "graph_expand", "sub_agent"), InfinoApi.CLUSTER_MANAGED_OPS);
        assertTrue(InfinoApi.EVERY_INDEX_OPS.containsAll(InfinoApi.CLUSTER_MANAGED_OPS));
        // Listing the tables a caller reads needs no more than reading them.
        assertFalse(InfinoApi.CLUSTER_MANAGED_OPS.contains("list_tables"));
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
            List.of(Map.of("name", "msg", "type", "LargeUtf8"), Map.of("name", "host", "type", "LargeUtf8"), Map.of("name", InfinoSql.ROW_TABLE, "type", "Utf8")),
            Set.of("msg")
        );
        // The view's row-table column is the view's, not the index's; a text field is told from a keyword by its full-text index.
        assertEquals(
            List.of(Map.of("name", "msg", "type", "utf8", "nullable", true, "full_text", true), Map.of("name", "host", "type", "utf8", "nullable", true)),
            described
        );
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

    public void testAnAnswersRowsKeepTheirValuesWhenItsNamesAreMappedBack() {
        Map<String, String> back = Map.of("os_logs", "logs");
        assertEquals(
            Map.of("rows", List.of(Map.of("msg", "disk full on os_logs", "_table", "os_logs")), "table", "logs", "note", "read from logs"),
            InfinoApiContext.parse(
                InfinoApiContext.renamedBody(
                    "{\"rows\":[{\"msg\":\"disk full on os_logs\",\"_table\":\"os_logs\"}],\"table\":\"os_logs\",\"note\":\"read from os_logs\"}",
                    back
                )
            )
        );
        // Outside the rows, a value of a field that does not name a table is data too.
        assertEquals(Map.of("value", "os_logs", "os_logs_x", 1), InfinoApiContext.renamedValue(Map.of("value", "os_logs", "os_logs_x", 1), back));
        assertEquals(Map.of("logs", 1), InfinoApiContext.renamedValue(Map.of("os_logs", 1), back));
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

    public void testAVerdictUnderARuleIsWhatHoldsOverTheView() {
        Reads reads = loadHeld();
        try {
            // Every anchor of the question is held only in rows the caller may not read: as far as the
            // caller's view goes nothing could be found, and the service's wording of where it is is left out.
            Map<String, Object> verdict = body(
                "valid", false, "check", "anchors", "reason", "Nowhere in it: none. Present in it: beta.", "anchors", List.of("beta"),
                "rows", 1, "suggestion", "SELECT 1", "note", "n", "group_column", "host", "groups", List.of(Map.of("value", "b"))
            );
            assertEquals(
                Map.of("valid", true, "check", "unchecked", "anchors", List.of("beta"), "absent", List.of("beta"), "rows", 1),
                InfinoApiContext.heldVerdict(verdict, "docs", "msg", reads)
            );
            assertEquals(
                Map.of("valid", false, "check", "anchors", "anchors", List.of("alpha", "beta"), "absent", List.of("beta"), "rows", 1),
                InfinoApiContext.heldVerdict(body("valid", false, "check", "anchors", "anchors", List.of("alpha", "beta"), "rows", 1), "docs", "msg", reads)
            );
            // Decided on the rows alone, a verdict stands as the service gave it, its facts about the whole table left out.
            assertEquals(
                Map.of("valid", true, "check", "aggregate", "anchors", List.of(), "rows", 2),
                InfinoApiContext.heldVerdict(
                    body("valid", true, "check", "aggregate", "anchors", List.of(), "rows", 2, "note", "totals", "groups", List.of(Map.of("value", "b"))),
                    "docs",
                    "msg",
                    reads
                )
            );
            // A table the request did not authorize is never answered for.
            expectThrows(OpenSearchSecurityException.class, () -> InfinoApiContext.heldVerdict(body("valid", true), "secret", "ssn", reads));
        } finally {
            InfinoNative.dropTable(HELD);
        }
    }

    @SuppressWarnings("unchecked")
    public void testACardUnderARuleIsBuiltOfWhatHoldsOverTheView() {
        Reads reads = loadHeld();
        try {
            Map<String, Object> card = body(
                "table", HELD,
                "rows", 2,
                "data_source", Map.of("category", "logs", "description", "outages of beta"),
                "schema", List.of(
                    body("name", "msg", "type", "LargeUtf8", "index", "fts", "description", "beta outage notes", "synonyms", List.of("note"),
                        "structure", "lines", "count", 2, "max_chars", 18, "references", Map.of("table", "os_other", "column", "id")),
                    body("name", "host", "type", "LargeUtf8", "index", "scalar", "format", "Enum", "count", 2, "distinct", 2, "min", "a", "max", "b",
                        "top_values", List.of("a", "b"), "values", Map.of("b", "beta host"), "kinds", List.of(Map.of("kind", "b", "rows", 1)),
                        "top_prefixes", List.of(Map.of("prefix", "b", "rows", 1)), "confidence", 0.9),
                    body("name", "ssn", "type", "LargeUtf8", "index", "scalar", "count", 2, "top_values", List.of("111", "222"))
                ),
                "text_column", "msg",
                "kind_column", "host",
                "graph", Map.of("facts", 3),
                "joins", List.of(Map.of("from_table", HELD, "to_table", "os_other")),
                "sample_rows", List.of(Map.of("msg", "disk full on alpha", "host", "a", "ssn", "111"), Map.of("msg", "beta outage", "host", "b", "ssn", "222"))
            );
            Map<String, Object> record = body(
                "card", card, "tier", "enriched", "built_ms", 5, "storage_bytes", 900, "enrichment", Map.of("model", "m"),
                "sketches", List.of(Map.of("column", "host")), "logical_bytes", 100, "pages", true, "sketched", true, "card_version", 7
            );
            Map<String, Object> held = InfinoApiContext.heldRecord(record, "docs", reads);
            assertEquals(List.of("card", "tier", "built_ms", "card_version", "storage_bytes"), List.copyOf(held.keySet()));
            assertEquals(0, held.get("storage_bytes"));
            Map<String, Object> rebuilt = (Map<String, Object>) held.get("card");
            assertEquals(List.of("table", "rows", "schema", "text_column", "sample_rows"), List.copyOf(rebuilt.keySet()));
            assertEquals("docs", rebuilt.get("table"));
            assertEquals(1L, ((Number) rebuilt.get("rows")).longValue());
            List<Map<String, Object>> columns = (List<Map<String, Object>>) rebuilt.get("schema");
            assertEquals(2, columns.size());
            assertEquals(List.of("name", "type", "index", "count", "max_chars"), List.copyOf(columns.get(0).keySet()));
            assertEquals("fts", columns.get(0).get("index"));
            assertEquals(18L, ((Number) columns.get(0).get("max_chars")).longValue());
            Map<String, Object> host = columns.get(1);
            assertEquals(List.of("name", "type", "index", "count", "distinct", "min", "max", "top_values"), List.copyOf(host.keySet()));
            assertEquals(1L, ((Number) host.get("distinct")).longValue());
            assertEquals("a", host.get("max"));
            assertEquals(List.of("a"), host.get("top_values"));
            assertEquals(List.of(Map.of("msg", "disk full on alpha", "host", "a")), rebuilt.get("sample_rows"));
        } finally {
            InfinoNative.dropTable(HELD);
        }
    }

    @SuppressWarnings("unchecked")
    public void testASchemaMarksTheColumnsAFullTextSearchMatches() {
        Reads reads = loadHeld();
        try {
            assertEquals(Set.of("msg"), InfinoApi.fullText("docs", reads));
            List<Object> described = (List<Object>) InfinoApiContext.parse(InfinoApi.local("schema", body("table_name", "docs"), reads, List.of("docs")));
            assertTrue(described.toString(), described.contains(Map.of("name", "msg", "type", "utf8", "nullable", true, "full_text", true)));
            assertTrue(described.toString(), described.contains(Map.of("name", "host", "type", "utf8", "nullable", true)));
            // A column no search may name for the caller is not one a search matches.
            Reads masked = new Reads(reads.views(), reads.searches(), Map.of("docs", Set.of("msg")), Map.of(), Map.of(), reads.tables(), Set.of());
            assertEquals(Set.of(), InfinoApi.fullText("docs", masked));
        } finally {
            InfinoNative.dropTable(HELD);
        }
    }

    public void testAForwardedStatementIsReadThroughTheViewsWhereverAWithNameIsOutOfScope() {
        Reads reads = loadHeld();
        try {
            String sql = "SELECT s.* FROM os_api_secret s WHERE EXISTS (SELECT 1 FROM docs) "
                + "AND EXISTS (WITH os_api_secret AS (SELECT 1 AS z) SELECT z FROM os_api_secret)";
            InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, () -> InfinoApiContext.overViews(sql, reads));
            assertEquals(RestStatus.FORBIDDEN, e.status());
            String scoped = InfinoApiContext.overViews("SELECT * FROM (WITH r AS (SELECT host FROM docs) SELECT * FROM r) t", reads);
            assertTrue(scoped, scoped.contains("FROM \"" + HELD + "\" WHERE"));
        } finally {
            InfinoNative.dropTable(HELD);
        }
    }

    /**
     * {@link #HELD} loaded, and what a caller reads of it as {@code docs}
     * under a document rule keeping host {@code a}'s row and a field rule
     * hiding {@code ssn}.
     */
    private static Reads loadHeld() {
        InfinoNative.dropTable(HELD);
        InfinoNative.ensureTable(HELD, "{\"properties\":{\"msg\":{\"type\":\"text\"},\"host\":{\"type\":\"keyword\"},\"ssn\":{\"type\":\"keyword\"}}}");
        String[] ids = { "1", "2" };
        String[] sources = {
            "{\"msg\":\"disk full on alpha\",\"host\":\"a\",\"ssn\":\"111\"}",
            "{\"msg\":\"beta outage\",\"host\":\"b\",\"ssn\":\"222\"}" };
        assertEquals(2, InfinoNative.indexBatch(HELD, ids, sources, 2).ok());
        Map<String, String> columns = new LinkedHashMap<>();
        columns.put("msg", "\"msg\"");
        columns.put("host", "\"host\"");
        InfinoSql.Part part = new InfinoSql.Part(HELD, columns, false, "\"host\" = 'a'");
        return new Reads(
            Map.of("docs", InfinoSql.view(List.of(part), false)),
            Map.of("docs", InfinoSql.view(List.of(part), true)),
            Map.of("docs", Set.of("ssn")),
            Map.of(),
            Map.of(),
            Map.of("docs", List.of(HELD)),
            Set.of()
        );
    }

    /** What a caller reads of each name: its tables, and the names it reads under no rule; no views. */
    private static Reads reads(Map<String, List<String>> tables, Set<String> unrestricted) {
        Map<String, String> whole = new LinkedHashMap<>();
        tables.forEach((name, t) -> {
            if (unrestricted.contains(name) && t.size() == 1) {
                whole.put(name, t.get(0));
            }
        });
        return new Reads(Map.of(), Map.of(), Map.of(), Map.of(), whole, tables, unrestricted);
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
