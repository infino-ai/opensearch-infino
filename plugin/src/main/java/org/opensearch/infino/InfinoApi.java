/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexAbstraction;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.infino.InfinoSql.Reads;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The Infino Cloud API, served over Infino-backed indices and held to what
 * the security plugin lets the caller see, as {@link InfinoSql} holds a SQL
 * read: {@code /_plugins/_infino/v1/<op>/<database>} takes the request
 * {@code /v1/<op>/<database>} of the hosted service takes and answers as it
 * does, with each index the caller may read as a table. A client of the
 * hosted API (an agent's tools over it) is pointed at the cluster instead,
 * sends the cluster's credentials in place of a key, and reads only what
 * the caller's roles let it.
 *
 * <p>Every call names the indices it reads (its {@code table_name}, its
 * {@code tables}, the indices its statement reads); the route sends them in
 * the request, so the security plugin authorizes the caller for each as for
 * a search ({@link InfinoApiAction}). Then each name is read through the
 * caller's view of it, the view a SQL read gets ({@link InfinoSql#reads}):
 * the rows the document rule and any filtering alias keep, the columns the
 * field rule leaves, each masked field as its mask. A call that names no
 * index ({@code list_tables}, {@code graph_facts}, a {@code sub_agent} over
 * the whole database) reads every Infino-backed index the security plugin
 * lets it.
 *
 * <p>Two kinds of call:
 *
 * <ul>
 *   <li>The reads the plugin answers itself, as SQL over the views:
 *       {@code list_tables}, {@code schema}, {@code query_sql}, {@code count}
 *       and the searches ({@code bm25_search}, {@code token_match},
 *       {@code exact_match}, {@code vector_search}, {@code hybrid_search}),
 *       on any node.</li>
 *   <li>The context layer and what only the service has, the calls the
 *       engine's hosted client makes ({@link InfinoApiContext}): the call
 *       goes to the hosted database its indices' tables are in with each
 *       index named by its table, and the answer comes back with each table
 *       named by its index and held to the caller's rules. Only on a node on
 *       Infino Cloud.</li>
 * </ul>
 *
 * <p>An index may keep its table in a database apart from the node's own
 * ({@link InfinoPlugin#INFINO_DATABASE}). A call reads the indices of one
 * database, through its connection, and a call the service answers goes to
 * that database with its key; a call over indices of two databases is
 * refused, as one statement over them is. {@code list_tables}, which reads
 * no table, lists the indices of every database the caller reads.
 *
 * <p>Writes are not served here: an index is written through the bulk API.
 */
final class InfinoApi {

    /** The routes' prefix: the hosted API's {@code /v1}, under the plugin's own path. */
    static final String ROUTE = "/_plugins/_infino/v1/{op}/{database}";
    /** What a refusal calls the request, and what reads the indices. */
    static final String WHAT = "an Infino API call";
    static final String READER = "the Infino API";
    /** How long a call to the service may take, and the retrieval loop's own budget past its wall clock. */
    static final long CALL_TIMEOUT_SECS = 120;
    static final long ASK_TIMEOUT_SECS = 660;
    static final long ASK_MARGIN_SECS = 30;
    /** What a call that names no index reads: every index the security plugin lets it. */
    static final String EVERY_INDEX = "*";
    private static final String JSON = "application/json; charset=UTF-8";
    private static final Pattern OP = Pattern.compile("[a-z0-9_]+");

    /** The calls the plugin answers itself, unless one asks for what only the service has. */
    static final Set<String> LOCAL = Set.of(
        "list_tables",
        "schema",
        "query_sql",
        "count",
        "bm25_search",
        "token_match",
        "exact_match",
        "vector_search",
        "hybrid_search"
    );
    /** The calls the service answers, through the caller's views. */
    static final Set<String> FORWARDED = Set.of(
        "table_card",
        "join_keys",
        "find",
        "validate",
        "cite",
        "graph_expand",
        "graph_facts",
        "sub_agent",
        "page"
    );
    /**
     * The calls answered over every index the caller may read: a listing, and
     * the calls whose answer may come from any table of the database (the
     * graph's facts and expansions, the retrieval loop).
     */
    static final Set<String> EVERY_INDEX_OPS = Set.of("list_tables", "graph_facts", "graph_expand", "sub_agent");

    /**
     * The calls whose answer may come from any table of the database: served
     * only to a caller who may manage the cluster, and who reads every table
     * of the database whole ({@code InfinoApiContext.everyIndexWhole}).
     */
    static final Set<String> CLUSTER_MANAGED_OPS = Set.of("graph_facts", "graph_expand", "sub_agent");

    private InfinoApi() {}

    /** An answer: its status, its body, and its content type. */
    record Answer(int status, String body, String contentType) {}

    /**
     * Whether {@code op} is a call the mirror serves, sent with
     * {@code method}: a GET or a POST, whichever the call. The service reads
     * a table's card as a GET, its parameters in the query string, and every
     * other call as a POST with a JSON body; a client sending either way
     * reaches the same call here.
     */
    static void checkServed(String op, String method) {
        if (op == null || !OP.matcher(op).matches() || (!LOCAL.contains(op) && !FORWARDED.contains(op))) {
            throw new IllegalArgumentException("[infino] [" + op + "] is not a call the Infino API serves here");
        }
        if (!method.equals("GET") && !method.equals("POST")) {
            throw new IllegalArgumentException("[infino] [" + op + "] is sent as a GET or a POST");
        }
    }

    /** {@code body} as a JSON object; an empty body is an empty object. */
    static Map<String, Object> object(String body) {
        if (body == null || body.isBlank()) {
            return new LinkedHashMap<>();
        }
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, body)) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException("[infino] the body is a JSON object");
            }
            return parser.mapOrdered();
        } catch (IOException e) {
            throw new IllegalArgumentException("[infino] the body is not JSON: " + e.getMessage(), e);
        }
    }

    /**
     * The index expressions a call reads, as the security plugin authorizes
     * them: those it names (its {@code table_name}, {@code tables} or
     * {@code table}, the indices its statement reads, the table its
     * {@code validate} check names), or every index ({@link #EVERY_INDEX})
     * for a call that names none.
     */
    static List<String> indices(String op, Map<String, String> query, Map<String, Object> body) {
        Set<String> out = new LinkedHashSet<>();
        if (EVERY_INDEX_OPS.contains(op)) {
            return List.of(EVERY_INDEX);
        }
        switch (op) {
            case "query_sql" -> out.addAll(InfinoNative.sqlIndices(string(body, "query", true)));
            case "page" -> out.add(pageTable(body));
            case "table_card" -> {
                String table = query.get("table");
                String tables = query.get("tables");
                if (table != null && !table.isBlank()) {
                    out.add(table);
                }
                if (tables != null) {
                    Arrays.stream(tables.split(",")).map(String::trim).filter(t -> !t.isEmpty()).forEach(out::add);
                }
                if (out.isEmpty()) {
                    throw new IllegalArgumentException("[infino] table_card names its table as [table] or its tables as [tables]");
                }
            }
            case "join_keys" -> out.addAll(strings(body, "tables", true));
            default -> {
                out.add(string(body, "table_name", true));
                // A statement the call checks or expands from reads indices of its own.
                if (body.get("statement") instanceof String statement && !statement.isBlank()) {
                    out.addAll(InfinoNative.sqlIndices(statement));
                }
            }
        }
        // A check of the result reads the table it names, a search's as a statement's.
        String validated = validateTable(body);
        if (validated != null) {
            out.add(validated);
        }
        return new ArrayList<>(out);
    }

    /** The table a call's {@code validate} check names, or null for a call with no check. */
    static String validateTable(Map<String, Object> body) {
        Object validate = body.get("validate");
        if (validate == null) {
            return null;
        }
        if (!(validate instanceof Map<?, ?> check) || !(check.get("table_name") instanceof String table) || table.isBlank()) {
            throw new IllegalArgumentException("[infino] [validate] names the table it checks against as [table_name], a string");
        }
        return table;
    }

    /**
     * The table a {@code page} call reads: its {@code table}, as the service
     * takes it, or its {@code table_name}, as the other calls name theirs.
     * Both may be sent only naming the same table.
     */
    static String pageTable(Map<String, Object> body) {
        String table = string(body, "table", false);
        String tableName = string(body, "table_name", false);
        if (table == null && tableName == null) {
            throw new IllegalArgumentException("[infino] [table] is required, as a string");
        }
        if (table != null && tableName != null && !table.equals(tableName)) {
            throw new IllegalArgumentException("[infino] page reads the table it names as [table]; [table_name] names another");
        }
        return table != null ? table : tableName;
    }

    /** Answer the request as its caller may read: the call's indices read through the caller's views. */
    static Answer run(InfinoApiRequest request) {
        String op = request.op();
        checkServed(op, request.method());
        Map<String, Object> body = object(request.body());
        List<String> named = indices(op, request.query(), body);
        boolean service = forwarded(op, body);
        // A call over every index reads those the security plugin left it;
        // one that names indices reads them, each as authorized.
        List<String> names = named.equals(List.of(EVERY_INDEX)) ? readable(request.indices()) : named;
        if (names.isEmpty()) {
            if (op.equals("list_tables")) {
                return new Answer(RestStatus.OK.getStatus(), json(List.of()), JSON);
            }
            throw InfinoAccess.refused("the call reads every index, and no Infino-backed index was authorized for it");
        }
        // A read the service answers is not the plugin's to mask: a field
        // masked by a rule SQL has no function for is left out of its views.
        Reads reads = InfinoSql.reads(names, request.indices(), WHAT, READER, service);
        // A listing reads no table: it lists the indices of every database the caller reads.
        String database = op.equals("list_tables") && !service ? "" : database(op, reads, named.equals(List.of(EVERY_INDEX)));
        if (service) {
            return InfinoApiContext.answer(new InfinoApiContext.Call(request, body, reads, names, database));
        }
        return new Answer(RestStatus.OK.getStatus(), local(op, body, reads, names), JSON);
    }

    /**
     * The one database the indices of a call ({@code reads}) keep their
     * tables in: {@code ""} for the node's own. Each database is a catalog of
     * its own, read through a connection of its own, and the hosted service
     * answers a call within one database, so a call reads the indices of
     * one; indices of two are refused (400). {@code everyIndex} says the call
     * named no index and reads every one the caller may.
     */
    static String database(String op, Reads reads, boolean everyIndex) {
        String found = null;
        String first = null;
        for (Map.Entry<String, List<String>> read : reads.tables().entrySet()) {
            for (String table : read.getValue()) {
                String database = InfinoNative.databaseOf(table);
                if (found == null) {
                    found = database;
                    first = read.getKey();
                } else if (!found.equals(database)) {
                    String which = "["
                        + first
                        + "] in "
                        + inDatabase(found)
                        + " and ["
                        + read.getKey()
                        + "] in "
                        + inDatabase(database);
                    throw new InfinoNative.InfinoException(
                        everyIndex
                            ? "[infino] ["
                                + op
                                + "] reads every index you may read, and those keep their tables in different databases ("
                                + which
                                + "); a call reads one database, so it is not served while you read indices of several"
                            : "[infino] ["
                                + op
                                + "] reads indices that keep their tables in different databases ("
                                + which
                                + "); a call reads one database, so read the indices of each database apart",
                        RestStatus.BAD_REQUEST
                    );
                }
            }
        }
        return found == null ? "" : found;
    }

    /** A database as a refusal names where an index's table is. */
    private static String inDatabase(String database) {
        return database.isEmpty() ? "the node's own database" : "database [" + database + "]";
    }

    /** Whether the service answers the call: a context call, or a read asking for what only the service has. */
    static boolean forwarded(String op, Map<String, Object> body) {
        if (FORWARDED.contains(op)) {
            return true;
        }
        if (body.get("rerank") != null || body.get("validate") != null) {
            return true;
        }
        return switch (op) {
            case "bm25_search" -> body.get("k1") != null || body.get("b") != null;
            case "vector_search" -> body.get("filter") != null || body.get("query_text") != null;
            case "hybrid_search" -> body.get("vector_text") != null || !"or".equals(mode(body));
            default -> false;
        };
    }

    /**
     * The Infino-backed indices among those the security plugin authorized
     * for a call over every index ({@code authorized}, which it may have cut
     * down to those the caller may read), each by its own name: not a system
     * index, not one Infino does not back.
     */
    static List<String> readable(String[] authorized) {
        ClusterState state = InfinoServices.clusterService().state();
        IndexNameExpressionResolver resolver = InfinoServices.indexNameExpressionResolver();
        Set<String> out = new LinkedHashSet<>();
        for (String expression : authorized) {
            for (String index : resolver.concreteIndexNames(state, InfinoApiRequest.EVERY_INDEX_OPTIONS, true, expression)) {
                IndexMetadata md = state.metadata().index(index);
                if (md == null || md.isSystem() || !md.getSettings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)) {
                    continue;
                }
                IndexAbstraction found = state.metadata().getIndicesLookup().get(index);
                boolean backing = found != null && found.getParentDataStream() != null;
                if (index.startsWith(".") && !backing) {
                    continue;
                }
                out.add(index);
            }
        }
        return new ArrayList<>(out);
    }

    // --- the calls the plugin answers ---------------------------------------------------------

    /** A local call's answer, as the service answers it, from SQL over {@code reads}. */
    static String local(String op, Map<String, Object> body, Reads reads, List<String> names) {
        return switch (op) {
            case "list_tables" -> json(names);
            case "schema" -> {
                String name = string(body, "table_name", true);
                yield json(describe(rowsOf(InfinoSql.read(statement(op, body), reads), true), fullText(name, reads)));
            }
            case "count" -> {
                List<Map<String, Object>> rows = rows(InfinoSql.read(statement(op, body), reads));
                Object count = rows.isEmpty() ? 0 : rows.get(0).get("count");
                yield json(Map.of("count", count == null ? 0 : count));
            }
            default -> json(rows(InfinoSql.read(statement(op, body), reads)));
        };
    }

    /**
     * The statement a local call runs, over the name it gives its index,
     * which the SQL read puts the caller's view in place of.
     */
    static String statement(String op, Map<String, Object> body) {
        if (op.equals("query_sql")) {
            return string(body, "query", true);
        }
        String table = InfinoQueryTranslator.literal(string(body, "table_name", true));
        return switch (op) {
            // One row whatever the index holds, so the answer carries the
            // view's columns: a read with no rows comes back with no schema.
            case "schema" -> "SELECT v.* FROM (SELECT 1 AS one) AS o LEFT JOIN (SELECT * FROM "
                + InfinoQueryTranslator.quoteIdent(string(body, "table_name", true))
                + " LIMIT 1) AS v ON true";
            case "count" -> "SELECT count(*) AS " + InfinoQueryTranslator.quoteIdent("count") + " FROM token_match(" + table + ", " + lit(body, "field_name") + ", " + lit(body, "query")
                + ", " + InfinoQueryTranslator.literal(mode(body)) + ")";
            case "bm25_search" -> select(body, true) + " FROM bm25_search(" + table + ", " + lit(body, "field_name") + ", " + lit(body, "query")
                + ", " + k(body) + ", " + InfinoQueryTranslator.literal(mode(body)) + ") ORDER BY score DESC";
            case "token_match" -> select(body, false) + " FROM token_match(" + table + ", " + lit(body, "field_name") + ", " + lit(body, "query")
                + ", " + InfinoQueryTranslator.literal(mode(body)) + ")";
            case "exact_match" -> select(body, false) + " FROM exact_match(" + table + ", " + lit(body, "field_name") + ", " + lit(body, "value") + ")";
            case "vector_search" -> select(body, true) + " FROM vector_search(" + table + ", " + lit(body, "field_name") + ", "
                + vector(body, "query") + ", " + k(body) + ") ORDER BY score ASC";
            case "hybrid_search" -> select(body, true) + " FROM hybrid_search(" + table + ", " + lit(body, "text_field") + ", "
                + lit(body, "text_query") + ", " + lit(body, "vector_field") + ", " + vector(body, "vector_query") + ", " + k(body)
                + ") ORDER BY score DESC";
            default -> throw new IllegalArgumentException("[infino] [" + op + "] is not answered by the plugin");
        };
    }

    /**
     * A search's select list: its {@code projection}, else the engine's row
     * id, as the service gives a search without one; a ranked search's score
     * beside it.
     */
    private static String select(Map<String, Object> body, boolean ranked) {
        List<String> projection = strings(body, "projection", false);
        List<String> columns = new ArrayList<>();
        if (projection.isEmpty()) {
            columns.add(InfinoQueryTranslator.quoteIdent(InfinoSql.ROW_ID));
        } else {
            projection.stream().map(InfinoQueryTranslator::quoteIdent).forEach(columns::add);
        }
        if (ranked && !projection.contains("score")) {
            columns.add("score");
        }
        return "SELECT " + String.join(", ", columns);
    }

    /** A query vector as the engine's search functions take it: its values, comma-separated, as a string. */
    private static String vector(Map<String, Object> body, String field) {
        if (!(body.get(field) instanceof List<?> values) || values.isEmpty()) {
            throw new IllegalArgumentException("[infino] [" + field + "] is the query vector, an array of numbers");
        }
        List<String> out = new ArrayList<>(values.size());
        for (Object v : values) {
            if (!(v instanceof Number n)) {
                throw new IllegalArgumentException("[infino] [" + field + "] is the query vector, an array of numbers");
            }
            out.add(String.valueOf(n.doubleValue()));
        }
        return InfinoQueryTranslator.literal(String.join(",", out));
    }

    /** A search's row count, a positive whole number. */
    private static String k(Map<String, Object> body) {
        if (!(body.get("k") instanceof Number n) || n.longValue() < 1 || n.doubleValue() != n.longValue()) {
            throw new IllegalArgumentException("[infino] [k] is the number of rows, a positive whole number");
        }
        return Long.toString(n.longValue());
    }

    /** A search's mode as the engine's functions spell it: {@code or} (the default) or {@code and}. */
    static String mode(Map<String, Object> body) {
        Object mode = body.get("mode");
        if (mode == null) {
            return "or";
        }
        String m = String.valueOf(mode).toLowerCase(Locale.ROOT);
        if (!m.equals("or") && !m.equals("and")) {
            throw new IllegalArgumentException("[infino] [mode] is Or or And");
        }
        return m;
    }

    private static String lit(Map<String, Object> body, String field) {
        return InfinoQueryTranslator.literal(string(body, field, true));
    }

    static String string(Map<String, Object> body, String field, boolean required) {
        Object v = body.get(field);
        if (v instanceof String s && !s.isBlank()) {
            return s;
        }
        if (v == null && !required) {
            return null;
        }
        throw new IllegalArgumentException("[infino] [" + field + "] is required, as a string");
    }

    static List<String> strings(Map<String, Object> body, String field, boolean required) {
        Object v = body.get(field);
        if (v == null && !required) {
            return List.of();
        }
        if (!(v instanceof List<?> list) || (required && list.isEmpty())) {
            throw new IllegalArgumentException("[infino] [" + field + "] is required, as an array of strings");
        }
        List<String> out = new ArrayList<>(list.size());
        for (Object item : list) {
            if (!(item instanceof String s) || s.isBlank()) {
                throw new IllegalArgumentException("[infino] [" + field + "] is an array of strings");
            }
            out.add(s);
        }
        return out;
    }

    /**
     * A table's columns as the service describes them ({@code [{name, type,
     * nullable}]}), from a read's schema: each column the caller's view
     * gives, the view's own row-table column aside. A column in
     * {@code fullText} carries {@code "full_text": true}: an index's
     * {@code text} field, which the full-text searches match, as its
     * {@code keyword} field, stored as the same type, is not.
     */
    static List<Map<String, Object>> describe(List<Map<String, Object>> schema, Set<String> fullText) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> field : schema) {
            String name = String.valueOf(field.get("name"));
            if (name.equals(InfinoSql.ROW_TABLE)) {
                continue;
            }
            Map<String, Object> column = new LinkedHashMap<>();
            column.put("name", name);
            column.putAll(typeOf(String.valueOf(field.get("type"))));
            column.put("nullable", true);
            if (fullText.contains(name)) {
                column.put("full_text", true);
            }
            out.add(column);
        }
        return out;
    }

    /**
     * The columns of {@code name} a full-text search may match for the
     * caller: the fields full-text indexed in each of its tables (not the
     * document's id or source, which are no field of it), less those hidden
     * or masked for the caller, which no search may name.
     */
    static Set<String> fullText(String name, Reads reads) {
        List<String> tables = reads.tables().getOrDefault(name, List.of());
        Set<String> out = new LinkedHashSet<>();
        for (int i = 0; i < tables.size(); i++) {
            Set<String> indexed = new LinkedHashSet<>();
            for (InfinoNative.Column c : InfinoNative.columns(tables.get(i)).values()) {
                if (c.fts() && !c.name().equals(InfinoQueryTranslator.OSID) && !c.name().equals(InfinoQueryTranslator.SOURCE)) {
                    indexed.add(c.name());
                }
            }
            if (i == 0) {
                out.addAll(indexed);
            } else {
                out.retainAll(indexed);
            }
        }
        out.removeAll(reads.unsearchable().getOrDefault(name, Set.of()));
        return out;
    }

    private static final Pattern TIMESTAMP = Pattern.compile("Timestamp\\((\\w+), *(?:None|Some\\(\"?([^\")]*)\"?\\))\\)");
    private static final Pattern DECIMAL = Pattern.compile("Decimal(?:128|256)\\((\\d+), *(-?\\d+)\\)");
    private static final Pattern FIXED_LIST = Pattern.compile("FixedSizeList\\(.*?(\\d+)\\)|FixedSizeList\\((\\d+) x .*\\)");

    /**
     * An Arrow type, as a read's schema names it, in the vocabulary the
     * service describes columns in ({@code utf8}, {@code i64}, {@code f64},
     * {@code bool}, {@code timestamp_ms}, a decimal with its precision and
     * scale, a vector with its dimension, a list); a type outside it by its
     * Arrow name, lower-cased.
     */
    static Map<String, Object> typeOf(String arrow) {
        Map<String, Object> out = new LinkedHashMap<>();
        String simple = switch (arrow) {
            case "Utf8", "Utf8View", "LargeUtf8" -> "utf8";
            case "Boolean" -> "bool";
            case "Int8", "Int16", "Int32" -> "i32";
            case "Int64" -> "i64";
            case "UInt8", "UInt16", "UInt32" -> "u32";
            case "UInt64" -> "u64";
            case "Float16", "Float32" -> "f32";
            case "Float64" -> "f64";
            case "Date32" -> "date32";
            case "Date64" -> "date64";
            default -> null;
        };
        if (simple != null) {
            out.put("type", simple);
            return out;
        }
        var ts = TIMESTAMP.matcher(arrow);
        if (ts.matches()) {
            String unit = switch (ts.group(1)) {
                case "Second" -> "s";
                case "Millisecond" -> "ms";
                case "Microsecond" -> "us";
                default -> "ns";
            };
            out.put("type", "timestamp_" + unit);
            if (ts.group(2) != null && !ts.group(2).isEmpty()) {
                out.put("tz", ts.group(2));
            }
            return out;
        }
        var dec = DECIMAL.matcher(arrow);
        if (dec.matches()) {
            out.put("type", "decimal");
            out.put("precision", Integer.parseInt(dec.group(1)));
            out.put("scale", Integer.parseInt(dec.group(2)));
            return out;
        }
        var fixed = FIXED_LIST.matcher(arrow);
        if (fixed.matches()) {
            out.put("type", "vector");
            out.put("dim", Integer.parseInt(fixed.group(1) != null ? fixed.group(1) : fixed.group(2)));
            return out;
        }
        if (arrow.startsWith("Dictionary(") && arrow.contains("Utf8")) {
            out.put("type", "utf8");
            return out;
        }
        if (arrow.startsWith("List(") || arrow.startsWith("LargeList(")) {
            out.put("type", "list");
            return out;
        }
        out.put("type", arrow.toLowerCase(Locale.ROOT));
        return out;
    }

    // --- JSON ---------------------------------------------------------------------------------

    /** The rows of a SQL read's answer. */
    static List<Map<String, Object>> rows(String answer) {
        return rowsOf(answer, false);
    }

    /** The schema of a SQL read's answer (each column a name and an Arrow type), or its rows. */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> rowsOf(String answer, boolean schema) {
        Object out = InfinoNative.object(answer).get(schema ? "schema" : "rows");
        return out instanceof List<?> list ? (List<Map<String, Object>>) list : List.of();
    }

    static String json(Object value) {
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.value(value);
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
