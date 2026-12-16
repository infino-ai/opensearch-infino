/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchSecurityException;
import org.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.infino.InfinoApi.Answer;
import org.opensearch.infino.InfinoNative.HostedAnswer;
import org.opensearch.infino.InfinoSql.Reads;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The context layer of the Infino API, and what only the service has (see
 * {@link InfinoApi}): the calls the engine's hosted client makes
 * ({@code table_card}, {@code join_keys}, {@code find}, {@code validate},
 * {@code cite}, {@code graph_expand}, {@code graph_facts}, {@code sub_agent},
 * {@code page}, and a search or statement with a {@code rerank}, a
 * {@code validate} check or another of the service's own options), sent to
 * the hosted database the node is on and held to the caller's rules, as a
 * SQL read is.
 *
 * <p>A call over indices the caller reads under no rule, each one table, goes
 * to the service as it came, each index named by its table, and comes back
 * with each table named by its index.
 *
 * <p>Under a rule (a document rule, a filtering alias, a field rule, a mask)
 * the caller sees only what a SQL read would give it:
 *
 * <ul>
 *   <li>a table's card keeps only the columns the caller may read, its
 *       counts, ranges, common values and sample rows read again over the
 *       caller's view; a model's reading of values the caller may not see
 *       (a value's meaning, a column's kinds and prefixes) is left out;</li>
 *   <li>the keys tables join on keep only the columns the caller may read on
 *       both sides, each share counted again over the caller's views;</li>
 *   <li>{@code find} runs over the caller's view: the rows the engine's
 *       search finds there, cut into lines as the service cuts them;</li>
 *   <li>a statement or search the service reranks or checks is the
 *       statement over the caller's views, so the service reads only what
 *       they give; a check's terms absent from the searched column are
 *       counted again over the caller's view;</li>
 *   <li>{@code validate} has its absent terms counted again over the
 *       caller's view.</li>
 * </ul>
 *
 * <p>{@code find} without a {@code rerank} is answered on any node: on one
 * whose tables are in storage of its own, the plugin finds the lines itself.
 *
 * <p>A call that reads the tables itself in ways the plugin cannot hold to a
 * rule ({@code cite}, {@code page}) is refused over an index the caller reads
 * under one. A call whose answer may come from any table of the database
 * ({@code graph_expand}, {@code graph_facts}, {@code sub_agent}) is served to
 * a caller who reads every Infino-backed index under no rule.
 */
final class InfinoApiContext {

    /** A call, its body as read, what the caller may read of each name, and the names. */
    record Call(InfinoApiRequest request, Map<String, Object> body, Reads reads, List<String> names) {
        String op() {
            return request.op();
        }
    }

    private static final String JSON = "application/json; charset=UTF-8";
    /** The column a read's row count is given under. */
    private static final String ROWS = "rows";
    /** Lines a find returns at most, as the service's find does. */
    static final int FIND_MAX_LINES = 500;
    /** Characters of a long line a find returns, around the literal, as the service's find does. */
    static final int FIND_EXCERPT_CHARS = 240;
    /** What marks a line's cut edge, as the service's find marks it. */
    static final String TRUNCATION_MARK = "\u2026";
    /** Groups a find counts lines in at most, as the service's find does. */
    static final int FIND_MAX_GROUPS = 500;
    /** Sample rows a rebuilt card holds when the service's card names none. */
    private static final int SAMPLE_ROWS = 3;
    /** What a table name may hold beside letters and digits, for finding one in text. */
    private static final String NAME_CHARS = "A-Za-z0-9_\\-";

    /** The engine's table functions whose first argument names a table as a string literal. */
    private static final Set<String> SEARCH_FUNCTIONS = Set.of(
        "bm25_search",
        "bm25_search_prefix",
        "bm25_search_fields",
        "vector_search",
        "token_match",
        "exact_match",
        "hybrid_search",
        "infino_search"
    );
    /** The engine's graph functions, whose first three arguments name tables as string literals. */
    private static final Set<String> GRAPH_FUNCTIONS = Set.of("graph_walk", "graph_rank");

    private InfinoApiContext() {}

    /** Answer {@code call} through the service, held to the caller's rules. */
    static Answer answer(Call call) {
        String op = call.op();
        if (InfinoApi.LOCAL.contains(op)) {
            return checkedRows(call);
        }
        return switch (op) {
            case "table_card" -> whole(call) ? passThrough(call) : tableCard(call);
            case "join_keys" -> whole(call) ? passThrough(call) : joinKeys(call);
            // On a node whose tables are in storage of its own, the plugin finds the lines itself.
            case "find" -> whole(call) && InfinoNative.hosted() ? passThrough(call) : find(call);
            case "validate" -> whole(call) ? passThrough(call) : validate(call);
            case "cite", "page" -> {
                if (!whole(call)) {
                    throw restricted(call);
                }
                yield passThrough(call);
            }
            case "graph_expand", "graph_facts", "sub_agent" -> {
                everyIndexWhole(call);
                yield passThrough(call);
            }
            default -> throw new IllegalArgumentException("[infino] [" + op + "] is not a call the Infino API serves here");
        };
    }

    /** Whether the caller reads every name of the call under no rule, each as one table. */
    static boolean whole(Call call) {
        return call.reads().whole().keySet().containsAll(call.names());
    }

    /**
     * Refuse a call whose answer may come from any table of the database
     * unless the caller reads every Infino-backed index under no rule.
     */
    private static void everyIndexWhole(Call call) {
        List<String> every = InfinoApi.readable(new String[] { InfinoApi.EVERY_INDEX });
        if (!call.names().containsAll(every) || !whole(call)) {
            throw InfinoAccess.refused(
                "[" + call.op() + "] may answer from any table of the database, so it is served to a caller who reads every "
                    + "Infino-backed index under no document, field or masking rule or filtering alias"
            );
        }
        String table = call.body().get("table_name") instanceof String t ? t : null;
        if (table != null && !call.reads().whole().containsKey(table)) {
            throw InfinoAccess.refused("[" + call.op() + "] names [" + table + "], which is not an index you read whole");
        }
    }

    /** The refusal of a call the plugin cannot hold to the caller's rules over the names it reads under one. */
    private static OpenSearchSecurityException restricted(Call call) {
        List<String> under = call.names().stream().filter(n -> !call.reads().whole().containsKey(n)).toList();
        return InfinoAccess.refused(
            "["
                + call.op()
                + "] reads the tables itself, and you read "
                + under
                + " under a document, field or masking rule or a filtering alias, or as several tables, which it cannot be held to"
        );
    }

    // --- under no rule: the call as it came, by table ------------------------------------------

    /**
     * The call sent to the service as it came, each index it names by its
     * table, and the answer with each table by its index.
     */
    static Answer passThrough(Call call) {
        Map<String, String> toTable = new LinkedHashMap<>(call.reads().whole());
        Map<String, Object> body = new LinkedHashMap<>(call.body());
        renameRequest(body, toTable);
        if (call.op().equals("query_sql") && body.get("query") instanceof String statement) {
            body.put("query", renamed(statement, toTable));
        }
        Map<String, String> query = new LinkedHashMap<>(call.request().query());
        for (String param : List.of("table", "tables")) {
            if (query.containsKey(param)) {
                query.put(param, renamed(query.get(param), toTable));
            }
        }
        String method = call.op().equals("table_card") ? "GET" : "POST";
        HostedAnswer answer = InfinoNative.hostedCall(method, call.op(), query, method.equals("GET") ? null : InfinoApi.json(body), timeout(call));
        return new Answer(answer.status(), renamedBody(answer.body(), inverse(toTable)), JSON);
    }

    /** The fields of a request that name indices, or a statement over them, named by their tables. */
    @SuppressWarnings("unchecked")
    static void renameRequest(Map<String, Object> body, Map<String, String> toTable) {
        for (String field : List.of("table_name", "table", "statement")) {
            if (body.get(field) instanceof String s) {
                body.put(field, renamed(s, toTable));
            }
        }
        if (body.get("tables") instanceof List<?> tables) {
            List<Object> out = new ArrayList<>();
            for (Object t : tables) {
                out.add(t instanceof String s ? renamed(s, toTable) : t);
            }
            body.put("tables", out);
        }
        if (body.get("validate") instanceof Map<?, ?> validate) {
            Map<String, Object> v = new LinkedHashMap<>((Map<String, Object>) validate);
            if (v.get("table_name") instanceof String t) {
                v.put("table_name", renamed(t, toTable));
            }
            body.put("validate", v);
        }
    }

    /** How long the service may take: the retrieval loop its wall clock and a margin, any other call the default. */
    private static long timeout(Call call) {
        if (call.op().equals("sub_agent")) {
            return call.body().get("max_wall_secs") instanceof Number n && n.longValue() > 0
                ? n.longValue() + InfinoApi.ASK_MARGIN_SECS
                : InfinoApi.ASK_TIMEOUT_SECS;
        }
        return InfinoApi.CALL_TIMEOUT_SECS;
    }

    // --- names, both ways ----------------------------------------------------------------------

    /**
     * {@code text} with each name in {@code names} that stands as an identifier replaced: a name inside a quoted
     * literal is left alone, except a table function's table argument, which is an identifier SQL writes as a
     * string literal. A double-quoted identifier is a name, so it is replaced.
     */
    static String renamed(String text, Map<String, String> names) {
        if (text == null || names.isEmpty()) {
            return text;
        }
        if (names.containsKey(text)) {
            return names.get(text);
        }
        Pattern p = namePattern(names);
        StringBuilder out = new StringBuilder();
        List<SqlCall> calls = new ArrayList<>();
        int copied = 0;
        int i = 0;
        String word = null;
        boolean wordPending = false;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == '\'' || c == '"') {
                int end = quotedEnd(text, i);
                if (end < 0) {
                    // An unclosed quote is no literal; leave it as ordinary text.
                    i++;
                    continue;
                }
                out.append(replaced(text.substring(copied, i), p, names));
                String quoted = text.substring(i, end);
                if (c == '"') {
                    // A double-quoted identifier.
                    out.append(renamedQuoted(quoted, names));
                } else if (tableArgument(calls.isEmpty() ? null : calls.get(calls.size() - 1))) {
                    out.append(renamedQuoted(quoted, names));
                } else {
                    out.append(quoted);
                }
                if (!calls.isEmpty()) {
                    calls.get(calls.size() - 1).start = false;
                }
                i = end;
                copied = end;
                word = null;
                wordPending = false;
                continue;
            }
            if (c == '-' && i + 1 < text.length() && text.charAt(i + 1) == '-' && (i == 0 || Character.isWhitespace(text.charAt(i - 1)) || (i + 2 < text.length() && Character.isWhitespace(text.charAt(i + 2))))) {
                int end = lineCommentEnd(text, i);
                out.append(replaced(text.substring(copied, i), p, names));
                out.append(text.substring(i, end));
                i = end;
                copied = end;
                continue;
            }
            if (c == '/' && i + 1 < text.length() && text.charAt(i + 1) == '*') {
                int end = blockCommentEnd(text, i);
                out.append(replaced(text.substring(copied, i), p, names));
                out.append(text.substring(i, end));
                i = end;
                copied = end;
                continue;
            }
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (isWordStart(c)) {
                int end = i + 1;
                while (end < text.length() && isWordPart(text.charAt(end))) {
                    end++;
                }
                word = text.substring(i, end).toLowerCase(Locale.ROOT);
                wordPending = true;
                if (!calls.isEmpty()) {
                    calls.get(calls.size() - 1).start = false;
                }
                i = end;
                continue;
            }
            if (c == '(') {
                if (!calls.isEmpty()) {
                    calls.get(calls.size() - 1).start = false;
                }
                calls.add(new SqlCall(wordPending ? word : null));
                word = null;
                wordPending = false;
                i++;
                continue;
            }
            if (c == ')') {
                if (!calls.isEmpty()) {
                    calls.remove(calls.size() - 1);
                }
                if (!calls.isEmpty()) {
                    calls.get(calls.size() - 1).start = false;
                }
                word = null;
                wordPending = false;
                i++;
                continue;
            }
            if (c == ',') {
                if (!calls.isEmpty()) {
                    SqlCall call = calls.get(calls.size() - 1);
                    call.argument++;
                    call.start = true;
                }
                word = null;
                wordPending = false;
                i++;
                continue;
            }
            if (!calls.isEmpty()) {
                calls.get(calls.size() - 1).start = false;
            }
            word = null;
            wordPending = false;
            i++;
        }
        out.append(replaced(text.substring(copied), p, names));
        return out.toString();
    }

    /** The pattern that finds a name in {@code names} where it is not part of a longer name. */
    private static Pattern namePattern(Map<String, String> names) {
        List<String> keys = new ArrayList<>(names.keySet());
        // The longer first, so a name inside another is not replaced in it.
        keys.sort(Comparator.comparingInt(String::length).reversed());
        StringBuilder alternation = new StringBuilder();
        for (String key : keys) {
            if (alternation.length() > 0) {
                alternation.append('|');
            }
            alternation.append(Pattern.quote(key));
        }
        return Pattern.compile("(?<![" + NAME_CHARS + "])(" + alternation + ")(?![" + NAME_CHARS + "])");
    }

    /** {@code text} with every match of {@code pattern} replaced by the name it stands for. */
    private static String replaced(String text, Pattern pattern, Map<String, String> names) {
        Matcher m = pattern.matcher(text);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, Matcher.quoteReplacement(names.get(m.group(1))));
        }
        m.appendTail(out);
        return out.toString();
    }

    /** A quoted identifier or string literal whose whole text is one of {@code names}, renamed; any other is unchanged. */
    private static String renamedQuoted(String quoted, Map<String, String> names) {
        char quote = quoted.charAt(0);
        String body = quoted.substring(1, quoted.length() - 1);
        String name = quote == '\'' ? body.replace("''", "'") : body.replace("\"\"", "\"");
        if (!names.containsKey(name)) {
            return quoted;
        }
        String replacement = names.get(name);
        String escaped = quote == '\'' ? replacement.replace("'", "''") : replacement.replace("\"", "\"\"");
        return quote + escaped + quote;
    }

    /** A parenthesis in the statement being read: its function, if it calls one, and the argument being read. */
    private static final class SqlCall {
        final String function;
        int argument;
        boolean start = true;

        SqlCall(String function) {
            this.function = function;
        }
    }

    /** Whether the quote opening here starts an argument that names a table. */
    private static boolean tableArgument(SqlCall call) {
        if (call == null || !call.start || call.function == null) {
            return false;
        }
        if (SEARCH_FUNCTIONS.contains(call.function)) {
            return call.argument == 0;
        }
        return GRAPH_FUNCTIONS.contains(call.function) && call.argument < 3;
    }

    /** The first index past the quoted text opening at {@code start}, or -1 when the quote is not closed. */
    private static int quotedEnd(String text, int start) {
        char quote = text.charAt(start);
        for (int i = start + 1; i < text.length(); i++) {
            if (text.charAt(i) != quote) {
                continue;
            }
            if (i + 1 < text.length() && text.charAt(i + 1) == quote) {
                i++;
                continue;
            }
            return i + 1;
        }
        return -1;
    }

    /** The end of the line comment starting at {@code start}. */
    private static int lineCommentEnd(String text, int start) {
        int end = text.indexOf('\n', start + 2);
        return end < 0 ? text.length() : end;
    }

    /** The end of the block comment starting at {@code start}. */
    private static int blockCommentEnd(String text, int start) {
        int end = text.indexOf("*/", start + 2);
        return end < 0 ? text.length() : end + 2;
    }

    private static boolean isWordStart(char c) {
        return Character.isLetter(c) || c == '_' || c == '$';
    }

    private static boolean isWordPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    /** A JSON value with every name in its strings and keys replaced (see {@link #renamed(String, Map)}). */
    @SuppressWarnings("unchecked")
    static Object renamedValue(Object value, Map<String, String> names) {
        if (value instanceof String s) {
            return renamed(s, names);
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : map.entrySet()) {
                out.put(renamed(String.valueOf(e.getKey()), names), renamedValue(e.getValue(), names));
            }
            return out;
        }
        if (value instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) {
                out.add(renamedValue(item, names));
            }
            return out;
        }
        return value;
    }

    /** A body the service wrote, its names replaced; a body that is not JSON, as text with its names replaced. */
    static String renamedBody(String body, Map<String, String> names) {
        Object parsed = parse(body);
        return parsed == null ? renamed(body, names) : InfinoApi.json(renamedValue(parsed, names));
    }

    /** {@code names}, each value as its key. */
    static Map<String, String> inverse(Map<String, String> names) {
        Map<String, String> out = new LinkedHashMap<>();
        names.forEach((k, v) -> out.put(v, k));
        return out;
    }

    /** The tables behind each name the call reads, each as its name: what the service's answer is named back by. */
    private static Map<String, String> fromTables(Reads reads) {
        Map<String, String> out = new LinkedHashMap<>();
        reads.tables().forEach((name, tables) -> tables.forEach(t -> out.put(t, name)));
        return out;
    }

    /** The first table behind each name: what a call naming one table is sent with. */
    private static Map<String, String> firstTables(Reads reads) {
        Map<String, String> out = new LinkedHashMap<>();
        reads.tables().forEach((name, tables) -> out.put(name, tables.get(0)));
        return out;
    }

    /** JSON text as a value (an object, an array, a scalar), or null when it is not JSON. */
    static Object parse(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, text)) {
            XContentParser.Token token = parser.nextToken();
            if (token == XContentParser.Token.START_OBJECT) {
                return parser.mapOrdered();
            }
            if (token == XContentParser.Token.START_ARRAY) {
                return parser.listOrderedMap();
            }
            return null;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> mapOf(Object value) {
        return value instanceof Map<?, ?> m ? (Map<String, Object>) m : new LinkedHashMap<>();
    }

    // --- a statement or search the service reranks or checks ------------------------------------

    /**
     * A statement or search with a {@code rerank} or a {@code validate}
     * check: under no rule, as it came; else the statement over the caller's
     * views, sent as SQL over the tables, so the service reads only what the
     * views give, and the check's absent terms counted again over the
     * caller's view.
     */
    static Answer checkedRows(Call call) {
        if (whole(call)) {
            return passThrough(call);
        }
        String op = call.op();
        Map<String, Object> body = call.body();
        boolean asSql = body.get("k1") == null
            && body.get("b") == null
            && body.get("filter") == null
            && body.get("query_text") == null
            && body.get("vector_text") == null
            && (!op.equals("hybrid_search") || InfinoApi.mode(body).equals("or"));
        if (!asSql) {
            throw InfinoAccess.refused(
                "[" + op + "] with the service's own search options reads the tables itself, and you read " + call.names()
                    + " under a document, field or masking rule or a filtering alias, or as several tables; search without them"
            );
        }
        Map<String, Object> sent = new LinkedHashMap<>();
        sent.put("query", overViews(InfinoApi.statement(op, body), call.reads()));
        if (body.get("rerank") != null) {
            sent.put("rerank", body.get("rerank"));
        }
        Map<String, Object> validate = mapOf(body.get("validate"));
        if (!validate.isEmpty()) {
            Map<String, Object> v = new LinkedHashMap<>(validate);
            if (v.get("table_name") instanceof String t) {
                v.put("table_name", firstTables(call.reads()).getOrDefault(t, t));
            }
            sent.put("validate", v);
        }
        HostedAnswer answer = InfinoNative.hostedCall("POST", "query_sql", null, InfinoApi.json(sent), InfinoApi.CALL_TIMEOUT_SECS);
        Map<String, String> back = fromTables(call.reads());
        if (answer.status() != RestStatus.OK.getStatus()) {
            return new Answer(answer.status(), renamedBody(answer.body(), back), JSON);
        }
        Object parsed = parse(answer.body());
        if (parsed instanceof Map<?, ?> envelope && !validate.isEmpty()) {
            Map<String, Object> out = new LinkedHashMap<>(mapOf(envelope));
            String name = InfinoApi.string(validate, "table_name", true);
            String field = InfinoApi.string(validate, "field_name", true);
            out.put("validation", recountAbsent(mapOf(out.get("validation")), name, field, call.reads()));
            return new Answer(answer.status(), InfinoApi.json(renamedValue(out, back)), JSON);
        }
        return new Answer(answer.status(), answer.body(), JSON);
    }

    /** {@code sql}, which names indices, as the statement over the caller's views of them: SQL over the tables. */
    static String overViews(String sql, Reads reads) {
        Map<String, Object> rewritten = InfinoNative.sqlRewrite(sql, InfinoSql.readsJson(reads));
        return String.valueOf(rewritten.get("sql"));
    }

    /**
     * {@code validation} with its {@code absent} terms (those of its anchors
     * the searched column holds nowhere) counted over the caller's view of
     * {@code name}, and its per-group facts, which the service counts over
     * the whole table, left out.
     */
    static Map<String, Object> recountAbsent(Map<String, Object> validation, String name, String field, Reads reads) {
        if (!reads.views().containsKey(name) || reads.unrestricted().contains(name)) {
            return validation;
        }
        Map<String, Object> out = new LinkedHashMap<>(validation);
        List<String> absent = new ArrayList<>();
        if (validation.get("anchors") instanceof List<?> anchors) {
            for (Object anchor : anchors) {
                String term = String.valueOf(anchor);
                if (count(reads, name, field, term) == 0) {
                    absent.add(term);
                }
            }
        }
        out.put("absent", absent);
        out.remove("groups");
        return out;
    }

    /** Rows of the caller's view of {@code name} whose {@code field} holds every token of {@code text}. */
    private static long count(Reads reads, String name, String field, String text) {
        String sql = "SELECT count(*) AS " + InfinoQueryTranslator.quoteIdent(ROWS) + " FROM token_match("
            + InfinoQueryTranslator.literal(name) + ", " + InfinoQueryTranslator.literal(field) + ", "
            + InfinoQueryTranslator.literal(searchable(text)) + ", 'and')";
        List<Map<String, Object>> rows = InfinoApi.rows(InfinoSql.read(sql, reads));
        return rows.isEmpty() || !(rows.get(0).get(ROWS) instanceof Number n) ? 0 : n.longValue();
    }

    /** Text as a full-text query reads it as words: its grammar characters as spaces, quotes dropped. */
    static String searchable(String text) {
        return text.replace("\"", "").replaceAll("[+\\-()~*:\\\\]", " ").trim();
    }

    // --- validate ------------------------------------------------------------------------------

    /** {@code validate} under a rule: the service's verdict, its absent terms counted again over the caller's view. */
    static Answer validate(Call call) {
        Map<String, String> toTable = firstTables(call.reads());
        Map<String, Object> body = new LinkedHashMap<>(call.body());
        renameRequest(body, toTable);
        HostedAnswer answer = InfinoNative.hostedCall("POST", "validate", null, InfinoApi.json(body), InfinoApi.CALL_TIMEOUT_SECS);
        Map<String, String> back = fromTables(call.reads());
        if (answer.status() != RestStatus.OK.getStatus()) {
            return new Answer(answer.status(), renamedBody(answer.body(), back), JSON);
        }
        String name = InfinoApi.string(call.body(), "table_name", true);
        String field = InfinoApi.string(call.body(), "field_name", true);
        Map<String, Object> verdict = recountAbsent(mapOf(parse(answer.body())), name, field, call.reads());
        return new Answer(answer.status(), InfinoApi.json(renamedValue(verdict, back)), JSON);
    }

    // --- table_card ----------------------------------------------------------------------------

    /**
     * A table's card under a rule: the service's card of the index's first
     * table, its columns those the caller may read, its counts, ranges,
     * common values and sample rows read again over the caller's view. With
     * {@code tables}, the cards of each, as the service renders them for a
     * prompt.
     */
    static Answer tableCard(Call call) {
        Map<String, String> query = call.request().query();
        String table = query.get("table");
        if (table != null && !table.isBlank()) {
            return card(call, table);
        }
        List<Object> cards = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        for (String name : call.names()) {
            Answer one = card(call, name);
            if (one.status() == RestStatus.NOT_FOUND.getStatus()) {
                missing.add(name);
                continue;
            }
            if (one.status() != RestStatus.OK.getStatus()) {
                return one;
            }
            cards.add(mapOf(parse(one.body())).get("card"));
        }
        // As the service renders the cards of several tables for a prompt,
        // each card held to the caller's rules; unranked, in the order named.
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("database", InfinoNative.hostedDatabase());
        out.put("tier", query.getOrDefault("tier", "lean"));
        out.put("cards", InfinoApi.json(cards));
        out.put("vocabulary", "");
        out.put("shown", call.names().stream().filter(n -> !missing.contains(n)).toList());
        out.put("listed", List.of());
        out.put("missing", missing);
        out.put("ranked", false);
        out.put("graded", false);
        return new Answer(RestStatus.OK.getStatus(), InfinoApi.json(out), JSON);
    }

    /** One index's card held to the caller's rules (see {@link #tableCard}). */
    private static Answer card(Call call, String name) {
        Reads reads = call.reads();
        Map<String, String> query = new LinkedHashMap<>(call.request().query());
        query.remove("tables");
        query.put("table", reads.tables().get(name).get(0));
        HostedAnswer answer = InfinoNative.hostedCall("GET", "table_card", query, null, InfinoApi.CALL_TIMEOUT_SECS);
        Map<String, String> back = fromTables(reads);
        if (answer.status() != RestStatus.OK.getStatus()) {
            return new Answer(answer.status(), renamedBody(answer.body(), back), JSON);
        }
        Map<String, Object> record = new LinkedHashMap<>(mapOf(renamedValue(parse(answer.body()), back)));
        Map<String, Object> card = new LinkedHashMap<>(mapOf(record.get("card")));
        record.put("card", rebuildCard(card, name, reads));
        // What the table is on storage, and value samples of its keys, are the whole table's.
        record.put("storage_bytes", 0);
        record.remove("logical_bytes");
        record.remove("sketches");
        return new Answer(RestStatus.OK.getStatus(), InfinoApi.json(record), JSON);
    }

    /** The columns of the caller's view of {@code name}, by name, each an Arrow type. */
    static Map<String, String> viewColumns(String name, Reads reads) {
        String sql = InfinoApi.statement("schema", Map.of("table_name", name));
        Map<String, String> out = new LinkedHashMap<>();
        for (Map<String, Object> field : InfinoApi.rowsOf(InfinoSql.read(sql, reads), true)) {
            String column = String.valueOf(field.get("name"));
            if (!column.equals(InfinoSql.ROW_TABLE)) {
                out.put(column, String.valueOf(field.get("type")));
            }
        }
        return out;
    }

    /**
     * {@code card}, a card of the service's for {@code name}'s table, held to
     * the caller's view: its columns those the view gives, each one's
     * counts, distinct values, range, longest text and common values, the
     * row count and the sample rows read again over the view; a value's
     * meaning, a column's kinds and prefixes, the joins and the graph, which
     * the service reads off every row, left out. A field the caller reads
     * only masked in the result has its values masked in the samples and no
     * statistics.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> rebuildCard(Map<String, Object> card, String name, Reads reads) {
        Map<String, String> visible = viewColumns(name, reads);
        Set<String> outputOnly = reads.onOutput().keySet();
        List<Map<String, Object>> columns = new ArrayList<>();
        if (card.get("schema") instanceof List<?> schema) {
            for (Object entry : schema) {
                Map<String, Object> column = new LinkedHashMap<>(mapOf(entry));
                if (visible.containsKey(String.valueOf(column.get("name")))) {
                    columns.add(column);
                }
            }
        }
        String from = " FROM " + InfinoQueryTranslator.quoteIdent(name);
        // Counts, distinct values, ranges and longest texts, in one read.
        List<String> select = new ArrayList<>();
        select.add("count(*) AS " + InfinoQueryTranslator.quoteIdent(ROWS));
        Map<String, String> stats = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            Map<String, Object> column = columns.get(i);
            String c = String.valueOf(column.get("name"));
            for (String data : List.of("values", "kinds", "top_prefixes")) {
                column.remove(data);
            }
            if (outputOnly.contains(c)) {
                for (String stat : List.of("count", "distinct", "min", "max", "max_chars", "top_values")) {
                    column.remove(stat);
                }
                continue;
            }
            String q = InfinoQueryTranslator.quoteIdent(c);
            if (column.containsKey("count")) {
                stats.put("c" + i, "count(" + q + ")");
            }
            if (column.containsKey("distinct")) {
                stats.put("d" + i, "count(DISTINCT " + q + ")");
            }
            if (column.containsKey("min")) {
                stats.put("lo" + i, "CAST(min(" + q + ") AS VARCHAR)");
            }
            if (column.containsKey("max")) {
                stats.put("hi" + i, "CAST(max(" + q + ") AS VARCHAR)");
            }
            if (column.containsKey("max_chars")) {
                stats.put("m" + i, "max(character_length(CAST(" + q + " AS VARCHAR)))");
            }
        }
        stats.forEach((alias, expr) -> select.add(expr + " AS " + InfinoQueryTranslator.quoteIdent(alias)));
        Map<String, Object> read = firstRow("SELECT " + String.join(", ", select) + from, reads);
        if (read == null) {
            // A statistic the engine does not compute over its column's type: each read alone, any it refuses left out.
            Map<String, Object> counted = firstRow("SELECT count(*) AS " + InfinoQueryTranslator.quoteIdent(ROWS) + from, reads);
            read = counted == null ? new HashMap<>() : new HashMap<>(counted);
            for (Map.Entry<String, String> e : stats.entrySet()) {
                Map<String, Object> one = firstRow("SELECT " + e.getValue() + " AS " + InfinoQueryTranslator.quoteIdent(e.getKey()) + from, reads);
                if (one != null) {
                    read.put(e.getKey(), one.get(e.getKey()));
                }
            }
        }
        card.put("rows", read.get(ROWS));
        for (int i = 0; i < columns.size(); i++) {
            Map<String, Object> column = columns.get(i);
            String c = String.valueOf(column.get("name"));
            if (outputOnly.contains(c)) {
                continue;
            }
            putStat(column, "count", read, "c" + i);
            putStat(column, "distinct", read, "d" + i);
            putStat(column, "min", read, "lo" + i);
            putStat(column, "max", read, "hi" + i);
            putStat(column, "max_chars", read, "m" + i);
            if (column.get("top_values") instanceof List<?> top && !top.isEmpty()) {
                column.put("top_values", topValues(name, c, top.size(), reads));
            }
        }
        card.put("schema", columns);
        card.put("table", name);
        for (String role : List.of("text_column", "kind_column")) {
            if (card.get(role) instanceof String column && !visible.containsKey(column)) {
                card.remove(role);
            }
        }
        card.remove("joins");
        card.remove("graph");
        int samples = card.get("sample_rows") instanceof List<?> rows && !rows.isEmpty() ? rows.size() : SAMPLE_ROWS;
        List<String> shown = columns.stream().map(c -> InfinoQueryTranslator.quoteIdent(String.valueOf(c.get("name")))).toList();
        card.put(
            "sample_rows",
            shown.isEmpty() ? List.of() : InfinoApi.rows(InfinoSql.read("SELECT " + String.join(", ", shown) + from + " LIMIT " + samples, reads))
        );
        return card;
    }

    private static void putStat(Map<String, Object> column, String stat, Map<String, Object> read, String alias) {
        if (column.containsKey(stat)) {
            if (read.containsKey(alias)) {
                column.put(stat, read.get(alias));
            } else {
                column.remove(stat);
            }
        }
    }

    /** The first row of a read over the caller's views, or null when the engine refuses it. */
    private static Map<String, Object> firstRow(String sql, Reads reads) {
        try {
            List<Map<String, Object>> rows = InfinoApi.rows(InfinoSql.read(sql, reads));
            return rows.isEmpty() ? new HashMap<>() : rows.get(0);
        } catch (OpenSearchSecurityException e) {
            throw e;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** The {@code k} commonest values of {@code column} in the caller's view of {@code name}, as text. */
    private static List<Object> topValues(String name, String column, int k, Reads reads) {
        String q = InfinoQueryTranslator.quoteIdent(column);
        String sql = "SELECT CAST(" + q + " AS VARCHAR) AS \"v\", count(*) AS \"n\" FROM " + InfinoQueryTranslator.quoteIdent(name)
            + " WHERE " + q + " IS NOT NULL GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT " + k;
        try {
            return InfinoApi.rows(InfinoSql.read(sql, reads)).stream().map(r -> r.get("v")).toList();
        } catch (OpenSearchSecurityException e) {
            throw e;
        } catch (RuntimeException e) {
            return List.of();
        }
    }

    // --- join_keys -----------------------------------------------------------------------------

    /**
     * The keys tables join on, under a rule: the service's joins among the
     * indices' first tables, kept where the caller may read the column on
     * both sides, each share counted again over the caller's views.
     */
    @SuppressWarnings("unchecked")
    static Answer joinKeys(Call call) {
        Reads reads = call.reads();
        Map<String, String> toTable = firstTables(reads);
        Map<String, Object> body = new LinkedHashMap<>(call.body());
        renameRequest(body, toTable);
        HostedAnswer answer = InfinoNative.hostedCall("POST", "join_keys", null, InfinoApi.json(body), InfinoApi.CALL_TIMEOUT_SECS);
        Map<String, String> back = fromTables(reads);
        if (answer.status() != RestStatus.OK.getStatus()) {
            return new Answer(answer.status(), renamedBody(answer.body(), back), JSON);
        }
        Map<String, Object> keys = new LinkedHashMap<>(mapOf(renamedValue(parse(answer.body()), back)));
        Map<String, Map<String, String>> columns = new HashMap<>();
        List<Object> joins = new ArrayList<>();
        if (keys.get("joins") instanceof List<?> found) {
            for (Object j : found) {
                Map<String, Object> join = new LinkedHashMap<>(mapOf(j));
                String fromName = String.valueOf(join.get("from_table"));
                String toName = String.valueOf(join.get("to_table"));
                String fromColumn = String.valueOf(join.get("from_column"));
                String toColumn = String.valueOf(join.get("to_column"));
                if (!reads.views().containsKey(fromName) || !reads.views().containsKey(toName)) {
                    continue;
                }
                Map<String, String> fromColumns = columns.computeIfAbsent(fromName, n -> viewColumns(n, reads));
                Map<String, String> toColumns = columns.computeIfAbsent(toName, n -> viewColumns(n, reads));
                if (!fromColumns.containsKey(fromColumn)
                    || !toColumns.containsKey(toColumn)
                    || reads.onOutput().containsKey(fromColumn)
                    || reads.onOutput().containsKey(toColumn)) {
                    continue;
                }
                String fromExpr = join.get("from_expression") instanceof String e ? e : InfinoQueryTranslator.quoteIdent(fromColumn);
                String toExpr = join.get("to_expression") instanceof String e ? e : InfinoQueryTranslator.quoteIdent(toColumn);
                Map<String, Object> shares = shares(fromName, fromExpr, toName, toExpr, reads);
                if (shares == null) {
                    continue;
                }
                long nf = number(shares.get("nf"));
                long nt = number(shares.get("nt"));
                long nb = number(shares.get("nb"));
                join.put("inclusion", nf == 0 ? 0.0 : (double) nb / nf);
                join.put("coverage", nt == 0 ? 0.0 : (double) nb / nt);
                join.put("verified", true);
                joins.add(join);
            }
        }
        keys.put("joins", joins);
        keys.put("counted", joins.size());
        return new Answer(RestStatus.OK.getStatus(), InfinoApi.json(keys), JSON);
    }

    /** The distinct values on each side of a join, and those on both, over the caller's views; null when the engine refuses it. */
    private static Map<String, Object> shares(String fromName, String fromExpr, String toName, String toExpr, Reads reads) {
        String sql = "WITH infino_f AS (SELECT DISTINCT " + fromExpr + " AS v FROM " + InfinoQueryTranslator.quoteIdent(fromName) + " WHERE "
            + fromExpr + " IS NOT NULL), infino_t AS (SELECT DISTINCT " + toExpr + " AS v FROM " + InfinoQueryTranslator.quoteIdent(toName)
            + " WHERE " + toExpr + " IS NOT NULL) SELECT (SELECT count(*) FROM infino_f) AS nf, (SELECT count(*) FROM infino_t) AS nt, "
            + "(SELECT count(*) FROM infino_f JOIN infino_t ON infino_f.v = infino_t.v) AS nb";
        return firstRow(sql, reads);
    }

    private static long number(Object value) {
        return value instanceof Number n ? n.longValue() : 0;
    }

    // --- find ----------------------------------------------------------------------------------

    /**
     * {@code find} under a rule: the rows of the caller's view whose text
     * column holds the literal's words (the engine's token match over the
     * view), cut into lines as the service's find cuts them: every line
     * holding the literal, placed by the projected columns, at most
     * {@link #FIND_MAX_LINES}, counted in all and per group. With a
     * {@code rerank}, the rows are ranked by the service's grader over the
     * statement over the views, and the lines follow their rows' rank.
     */
    static Answer find(Call call) {
        Map<String, Object> body = call.body();
        String name = InfinoApi.string(body, "table_name", true);
        String field = InfinoApi.string(body, "field_name", true);
        String literal = InfinoApi.string(body, "literal", true);
        if (literal.contains("\n") || searchable(literal).isEmpty()) {
            throw new IllegalArgumentException("[infino] [literal] is one line holding a letter or a digit");
        }
        boolean ignoreCase = Boolean.TRUE.equals(body.get("ignore_case"));
        List<String> projection = InfinoApi.strings(body, "projection", false);
        String groupBy = body.get("group_by") instanceof String g ? g : null;
        String lineBase = body.get("line_base") instanceof String b ? b : null;
        if (projection.contains(field) || field.equals(groupBy) || field.equals(lineBase)) {
            throw new IllegalArgumentException("[infino] [" + field + "] is the searched column: the line is returned already");
        }
        int limit = body.get("limit") instanceof Number n ? (int) Math.max(0, Math.min(n.longValue(), FIND_MAX_LINES)) : FIND_MAX_LINES;
        Set<String> read = new LinkedHashSet<>(projection);
        if (groupBy != null) {
            read.add(groupBy);
        }
        if (lineBase != null) {
            read.add(lineBase);
        }
        read.add(field);
        String sql = "SELECT " + String.join(", ", read.stream().map(InfinoQueryTranslator::quoteIdent).toList()) + " FROM token_match("
            + InfinoQueryTranslator.literal(name) + ", " + InfinoQueryTranslator.literal(field) + ", "
            + InfinoQueryTranslator.literal(searchable(literal)) + ", 'and')";
        List<Map<String, Object>> rows = InfinoApi.rows(InfinoSql.read(sql, call.reads()));
        Map<String, Object> rerank = mapOf(body.get("rerank"));
        List<Map<String, Object>> ranked = null;
        if (!rerank.isEmpty()) {
            Map<String, Object> sent = new LinkedHashMap<>();
            sent.put("query", overViews(sql, call.reads()));
            sent.put("rerank", rerank);
            HostedAnswer answer = InfinoNative.hostedCall("POST", "query_sql", null, InfinoApi.json(sent), InfinoApi.CALL_TIMEOUT_SECS);
            if (answer.status() != RestStatus.OK.getStatus()) {
                return new Answer(answer.status(), renamedBody(answer.body(), fromTables(call.reads())), JSON);
            }
            Object parsed = parse(answer.body());
            Object list = parsed instanceof Map<?, ?> m ? m.get("rows") : parsed;
            ranked = list instanceof List<?> l ? l.stream().map(InfinoApiContext::mapOf).toList() : List.of();
        }
        return new Answer(
            RestStatus.OK.getStatus(),
            InfinoApi.json(lines(rows, ranked, field, literal, ignoreCase, projection, groupBy, lineBase, limit)),
            JSON
        );
    }

    /** One line holding the literal: its row's placing values, its place, and its excerpt. */
    private record Match(List<Object> keys, int lineIndex, String excerpt, Object group, Long position, int rank) {}

    /**
     * The lines of {@code rows}' {@code field} holding {@code literal}, as
     * the service's find gives them (see {@link #find}). With {@code ranked},
     * the rows the grader ranked come first, in its order, and only theirs
     * are returned; the counts still cover every row.
     */
    static Map<String, Object> lines(
        List<Map<String, Object>> rows,
        List<Map<String, Object>> ranked,
        String field,
        String literal,
        boolean ignoreCase,
        List<String> projection,
        String groupBy,
        String lineBase,
        int limit
    ) {
        String needle = ignoreCase ? literal.toLowerCase(Locale.ROOT) : literal;
        Map<String, Integer> rankOf = new HashMap<>();
        if (ranked != null) {
            for (int i = 0; i < ranked.size(); i++) {
                rankOf.putIfAbsent(rowKey(ranked.get(i), projection, groupBy, lineBase, field), i);
            }
        }
        List<Match> found = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            if (!(row.get(field) instanceof String text)) {
                continue;
            }
            List<Object> keys = new ArrayList<>();
            for (String p : projection) {
                keys.add(row.get(p));
            }
            Object group = groupBy == null ? null : row.get(groupBy);
            Long base = null;
            if (lineBase != null) {
                if (!(row.get(lineBase) instanceof Number n) || n.doubleValue() != n.longValue()) {
                    throw new IllegalArgumentException("[infino] [" + lineBase + "] is not an integer column: it cannot place lines");
                }
                base = n.longValue();
            }
            int rank = rankOf.getOrDefault(rowKey(row, projection, groupBy, lineBase, field), Integer.MAX_VALUE);
            String[] split = text.split("\n", -1);
            for (int i = 0; i < split.length; i++) {
                String line = split[i].endsWith("\r") ? split[i].substring(0, split[i].length() - 1) : split[i];
                String hay = ignoreCase ? line.toLowerCase(Locale.ROOT) : line;
                int at = hay.indexOf(needle);
                if (at < 0) {
                    continue;
                }
                found.add(new Match(keys, i, excerpt(line, line.codePointCount(0, Math.min(at, line.length()))), group, base == null ? null : base + i, rank));
            }
        }
        int sourceSlot = -1;
        for (int i = 0; i < projection.size(); i++) {
            if (!ofTheWindow(projection.get(i), lineBase)) {
                sourceSlot = i;
                break;
            }
        }
        boolean fromGroup = groupBy != null && !ofTheWindow(groupBy, lineBase);
        final int slot = sourceSlot;
        Comparator<Match> order;
        if (lineBase != null) {
            order = (a, b) -> {
                Object x = sourceOf(a, slot, fromGroup);
                Object y = sourceOf(b, slot, fromGroup);
                int c = x != null && y != null ? compareValues(x, y) : 0;
                if (c != 0) {
                    return c;
                }
                c = Objects.compare(a.position(), b.position(), Comparator.nullsFirst(Comparator.naturalOrder()));
                if (c != 0) {
                    return c;
                }
                c = Integer.compare(b.lineIndex(), a.lineIndex());
                return c != 0 ? c : a.excerpt().compareTo(b.excerpt());
            };
        } else {
            order = (a, b) -> {
                int c = compareLists(a.keys(), b.keys());
                if (c != 0) {
                    return c;
                }
                c = Integer.compare(a.lineIndex(), b.lineIndex());
                return c != 0 ? c : a.excerpt().compareTo(b.excerpt());
            };
        }
        found.sort(order);
        if (lineBase != null) {
            Set<String> seen = new HashSet<>();
            found.removeIf(m -> !seen.add(String.valueOf(sourceOf(m, slot, fromGroup)) + '\u001f' + m.position()));
        }
        int total = found.size();
        Map<String, Object[]> counts = new TreeMap<>();
        if (groupBy != null) {
            for (Match m : found) {
                Object[] g = counts.computeIfAbsent(String.valueOf(m.group()), k -> new Object[] { m.group(), 0L });
                g[1] = (long) g[1] + 1;
            }
        }
        List<Object[]> groups = new ArrayList<>(counts.values());
        groups.sort((a, b) -> {
            int c = Long.compare((long) b[1], (long) a[1]);
            return c != 0 ? c : compareValues(a[0], b[0]);
        });
        int groupsTotal = groups.size();
        List<Map<String, Object>> groupsOut = new ArrayList<>();
        for (Object[] g : groups.subList(0, Math.min(groups.size(), FIND_MAX_GROUPS))) {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("value", g[0]);
            out.put("lines", g[1]);
            groupsOut.add(out);
        }
        List<Match> returned = found;
        if (ranked != null) {
            returned = new ArrayList<>(found.stream().filter(m -> m.rank() != Integer.MAX_VALUE).toList());
            returned.sort(Comparator.comparingInt(Match::rank));
        }
        List<Map<String, Object>> linesOut = new ArrayList<>();
        for (Match m : returned.subList(0, Math.min(returned.size(), Math.min(limit, FIND_MAX_LINES)))) {
            Map<String, Object> columns = new LinkedHashMap<>();
            for (int i = 0; i < projection.size(); i++) {
                columns.put(projection.get(i), m.keys().get(i));
            }
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("columns", columns);
            line.put("line_index", m.lineIndex());
            line.put("file_line", m.position());
            line.put("line", m.excerpt());
            linesOut.add(line);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("total", total);
        out.put("truncated", total > linesOut.size());
        out.put("lines", linesOut);
        out.put("groups_total", groupsTotal);
        out.put("groups", groupsOut);
        return out;
    }

    /** A row's identity among a find's rows: the values it is read by. */
    private static String rowKey(Map<String, Object> row, List<String> projection, String groupBy, String lineBase, String field) {
        StringBuilder key = new StringBuilder();
        for (String p : projection) {
            key.append(row.get(p)).append('\u001f');
        }
        key.append(groupBy == null ? "" : row.get(groupBy)).append('\u001f');
        key.append(lineBase == null ? "" : row.get(lineBase)).append('\u001f');
        return key.append(row.get(field)).toString();
    }

    /** The column names a chunk's window is read by (its line base, a span's start or end), not its source. */
    private static boolean ofTheWindow(String name, String lineBase) {
        if (name.equals(lineBase)) {
            return true;
        }
        String lowered = name.toLowerCase(Locale.ROOT);
        return lowered.contains("start") || lowered.contains("end");
    }

    private static Object sourceOf(Match m, int slot, boolean fromGroup) {
        if (slot >= 0 && slot < m.keys().size()) {
            return m.keys().get(slot);
        }
        return fromGroup ? m.group() : null;
    }

    /**
     * {@code line} cut to {@link #FIND_EXCERPT_CHARS} characters around
     * {@code at}, a character offset, each cut edge marked; a line that fits
     * comes back whole.
     */
    static String excerpt(String line, int at) {
        int[] chars = line.codePoints().toArray();
        if (chars.length <= FIND_EXCERPT_CHARS) {
            return line;
        }
        int start = Math.min(Math.max(0, at - FIND_EXCERPT_CHARS / 2), chars.length - FIND_EXCERPT_CHARS);
        int end = start + FIND_EXCERPT_CHARS;
        return (start > 0 ? TRUNCATION_MARK : "") + new String(chars, start, FIND_EXCERPT_CHARS) + (end < chars.length ? TRUNCATION_MARK : "");
    }

    private static int compareLists(List<Object> a, List<Object> b) {
        for (int i = 0; i < Math.min(a.size(), b.size()); i++) {
            int c = compareValues(a.get(i), b.get(i));
            if (c != 0) {
                return c;
            }
        }
        return 0;
    }

    /** Values ordered as the service's find orders them: numbers, then text, then booleans, then the rest, then null. */
    static int compareValues(Object a, Object b) {
        int byKind = Integer.compare(kind(a), kind(b));
        if (byKind != 0) {
            return byKind;
        }
        int within = 0;
        if (a instanceof Number x && b instanceof Number y) {
            try {
                within = new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString()));
            } catch (NumberFormatException e) {
                within = Double.compare(x.doubleValue(), y.doubleValue());
            }
        } else if (a instanceof String x && b instanceof String y) {
            within = x.compareTo(y);
        }
        return within != 0 ? within : String.valueOf(a).compareTo(String.valueOf(b));
    }

    private static int kind(Object v) {
        if (v instanceof Number) {
            return 0;
        }
        if (v instanceof String) {
            return 1;
        }
        if (v instanceof Boolean) {
            return 2;
        }
        return v == null ? 4 : 3;
    }
}
