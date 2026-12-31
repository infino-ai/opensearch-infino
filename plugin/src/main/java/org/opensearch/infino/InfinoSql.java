/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexAbstraction;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.infino.InfinoNative.Column;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * A caller's read-only SQL over Infino-backed indices, held to what the
 * security plugin lets the caller see.
 *
 * <p>A statement names indices (an index, an alias, a pattern in quotes),
 * never tables. The bridge names the expressions it reads
 * ({@link InfinoNative#sqlIndices}); the route sends them in the request, so
 * the security plugin authorizes the caller for each as for a search
 * ({@link InfinoSqlAction}); then each expression is replaced, in the parsed
 * statement, by a view: for each Infino-backed index it resolves to that the
 * caller may read, its table's columns as the caller sees them (a hidden
 * field gone, a masked one as its mask, the source left out under either
 * rule, since it holds every field as written) and the rows the document
 * rule and any filtering alias keep, the indices' rows one row set, column
 * for column ({@link #view}). The
 * engine reads only those views, so no statement reaches a table it does not
 * name as an index the caller may read: not the registry, not the security
 * plugin's own index, not another index's table.
 *
 * <p>A masked field is masked in SQL as the security plugin masks it where
 * SQL has the same function: a regular-expression mask as its replacements,
 * a named algorithm (MD5, the SHA-2 family) as that digest in hex, so the
 * statement filters, groups and joins on the mask. A mask SQL has no
 * function for (the security plugin's default, a BLAKE2b keyed with the
 * cluster's salt, or another named algorithm) is applied to the result by
 * the security plugin's own function, as a search's source is masked; the
 * field is then read only as a column of the result, and a statement using
 * it otherwise is refused (see the bridge's {@code output_columns}).
 *
 * <p>An engine search over an index reads it the same way: the search over
 * each table the index resolves to, its columns and rows as the view's (see
 * {@link #view}). A search naming a column hidden or masked for the caller
 * is refused, since it matches the stored values. A graph walk
 * ({@code graph_walk}, {@code graph_rank}) returns rows of the index it
 * names the same way, through that index's search view; it reads its edge
 * index and its seed index whole, so each must be one the caller reads
 * whole: one table, under no document, field or masking rule or filtering
 * alias.
 *
 * <p>An index in shard mode of several shards keeps a table per shard: its
 * view reads them as one row set, as an alias over several indices does, and
 * a ranked search over it gives the best rows of the shards' searches
 * together (the bridge merges them by score, to the search's own row count),
 * as a search over its shards does. The engine's own bookkeeping columns are
 * left out. A table is read as committed: a write is there once every copy
 * of its shard holds it, which may be before the shard's next refresh shows
 * it to a search.
 *
 * <p>The security plugin audits the statement as it audits any action it
 * authorizes: the caller and the indices. Its read history, which records
 * each document a search hands out, has no document to record for a row
 * of a SQL result in general (an aggregate, a join), so a statement over an
 * index it watches is audited as that action only.
 *
 * <p>Refused: a system index, an index Infino does not back, a statement
 * whose result passes {@link InfinoPlugin#SQL_MAX_RESULT_SIZE} as JSON (the
 * bridge stops building it there, before it reaches the node's heap).
 */
final class InfinoSql {

    /**
     * How a name in a statement resolves, as a search resolves its indices:
     * a pattern to the open indices it matches (not the hidden ones), an
     * alias to every index it points at, a data stream to its backing
     * indices, a name that is none of these refused.
     */
    static final IndicesOptions OPTIONS = IndicesOptions.strictExpandOpenAndForbidClosed();
    /** What a refusal calls the request. */
    private static final String WHAT = "a SQL read";
    /** What a refusal calls what reads the indices. */
    private static final String READER = "SQL";
    /** Joins the parts of the indices one name resolves to, row set after row set. */
    private static final String UNION = " UNION ALL ";
    /**
     * The table function a search view reads, with the table as its one
     * argument, where the bridge puts the statement's own search (the
     * bridge's {@code SEARCH_PLACEHOLDER}).
     */
    static final String SEARCH_PLACEHOLDER = "infino_search";
    /** The column an engine search ranks its rows by, beside the table's own. */
    private static final String SCORE = "score";
    /**
     * A row's name in the engine, which a graph's edges name it by (see
     * {@link InfinoPlugin#INFINO_EDGES}): the engine's id of the row, and the
     * table it is in. Neither is a field of a document.
     */
    static final String ROW_ID = "_id";
    static final String ROW_TABLE = "_table";
    /**
     * The keys of the bridge's answer: its columns (each a name and an Arrow
     * type), its rows, and the result columns it names to mask.
     */
    private static final String SCHEMA = "schema";
    private static final String NAME = "name";
    private static final String TYPE = "type";
    private static final String ROWS = "rows";
    private static final String MASKED = "masked";
    /** The Arrow type of a masked column in the answer: its mask is text, whatever the field's type. */
    private static final String TEXT_TYPE = "Utf8";
    /**
     * The columns a shard-mode index's engine stamps its rows with for its
     * own bookkeeping (the routing a row was written with, the write that
     * created it, a commit's newest operation, the index generation), and
     * the fields of a document the mapper ignored: no field of a document,
     * never read.
     */
    private static final Set<String> STAMPS = Set.of(
        InfinoQueryTranslator.ROUTING,
        InfinoQueryTranslator.SEQ,
        InfinoQueryTranslator.VER,
        InfinoQueryTranslator.OP,
        InfinoQueryTranslator.GEN,
        InfinoQueryTranslator.IGNORED
    );
    /** What separates the parts of a masked-field expression, as the security plugin splits it. */
    private static final String MASK_SEPARATOR = "::";
    /** What a regular expression in a masked-field expression is written between. */
    private static final String REGEX_DELIMITER = "/";
    /** The security plugin's name for its earlier default hash, which a node may set as the default. */
    private static final String LEGACY_DEFAULT_ALGORITHM = "BLAKE2B_LEGACY_DEFAULT";
    /** The digests SQL gives as the security plugin's named algorithms do, by the algorithm's name without its dashes. */
    private static final Map<String, String> DIGESTS = Map.of(
        "MD5",
        "md5",
        "SHA224",
        "sha224",
        "SHA256",
        "sha256",
        "SHA384",
        "sha384",
        "SHA512",
        "sha512"
    );

    /** The most bytes of JSON a result may hold ({@link InfinoPlugin#SQL_MAX_RESULT_SIZE}). */
    private static volatile long maxResultBytes = InfinoPlugin.SQL_MAX_RESULT_SIZE.get(Settings.EMPTY).getBytes();

    private InfinoSql() {}

    /** Bound the node's results from its settings; called once, when the plugin is constructed. */
    static void configure(Settings settings) {
        maxResultBytes = InfinoPlugin.SQL_MAX_RESULT_SIZE.get(settings).getBytes();
    }

    /** Run the request's statement as its caller may read it: the result as JSON. */
    static String run(InfinoSqlRequest request) {
        return read(request.query(), reads(InfinoNative.sqlIndices(request.query()), request.indices(), WHAT, READER, false));
    }

    /** Run {@code query}, a read-only statement, over {@code reads}: the result as JSON, masked as the reads say. */
    static String read(String query, Reads reads) {
        String answer = InfinoNative.sqlRead(query, readsJson(reads), reads.allTables());
        return reads.onOutput().isEmpty() ? answer : maskResult(answer, reads.onOutput());
    }

    /**
     * What a caller may read of each name in {@code named}: for each, the
     * view of the Infino-backed indices it resolves to among those the
     * security plugin authorized ({@code requested}, as the request named
     * them), and the view of an engine search over them (see {@link #view}).
     * {@code what} names the request in a refusal, {@code reader} what reads
     * the indices.
     *
     * <p>With {@code forwarded}, the views are for the hosted service to read
     * through on the caller's behalf, where the plugin does not see the
     * result to mask it: a field masked by a rule SQL has no function for is
     * left out of the view, as a hidden one is, rather than given as stored.
     */
    static Reads reads(List<String> named, String[] requested, String what, String reader, boolean forwarded) {
        ClusterState state = InfinoServices.clusterService().state();
        IndexNameExpressionResolver resolver = InfinoServices.indexNameExpressionResolver();
        // The indices the security plugin authorized, as concrete indices: the
        // statement reads no other, whatever a caller put in the request.
        Set<String> authorized = new LinkedHashSet<>();
        for (String expression : requested) {
            authorized.addAll(Arrays.asList(resolver.concreteIndexNames(state, OPTIONS, true, expression)));
        }
        long now = System.currentTimeMillis();
        Map<String, String> views = new LinkedHashMap<>();
        Map<String, String> searches = new LinkedHashMap<>();
        Map<String, Set<String>> unsearchable = new LinkedHashMap<>();
        Map<String, List<String>> tables = new LinkedHashMap<>();
        // The one table of each name the caller reads whole: what a graph walk
        // may take as its edges or seeds, since it reads them whole.
        Map<String, String> whole = new LinkedHashMap<>();
        // The names the caller reads under no rule at all, however many tables each is.
        Set<String> unrestricted = new LinkedHashSet<>();
        // The fields masked in the result, each with the security plugin's mask
        // (one rule per field, as the result does not say which index a value
        // came from), and those masked in SQL: one field is not masked both ways.
        Map<String, UnaryOperator<String>> onOutput = new LinkedHashMap<>();
        Map<String, String> outputRules = new LinkedHashMap<>();
        Set<String> inSql = new LinkedHashSet<>();
        for (String name : named) {
            List<Part> parts = new ArrayList<>();
            boolean readWhole = true;
            String[] concrete = resolver.concreteIndexNames(state, OPTIONS, true, name);
            for (String index : concrete) {
                if (!authorized.contains(index)) {
                    continue; // as a search over a pattern reads only the indices it may
                }
                IndexMetadata md = infinoIndex(state, name, index, reader);
                InfinoAccess access = InfinoAccess.reading(index, what);
                // An index in shard mode keeps its rows in a table per shard: each is a part.
                for (String table : InfinoPlugin.tables().allForRead(md)) {
                    Map<String, Column> columns = InfinoNative.columns(table);
                    if (columns.isEmpty()) {
                        throw new IllegalStateException("[infino] table " + table + " has not been declared");
                    }
                    // The rows a filtering alias the name reached the index through
                    // keep, read as a search through it reads them.
                    InfinoAccess read = access.filteredBy(InfinoAliasFilter.of(state, resolver, md, new String[] { name }, table, now));
                    Part part = part(table, columns, read, now, forwarded);
                    parts.add(part);
                    readWhole &= read.unrestricted();
                    for (Map.Entry<String, UnaryOperator<String>> e : part.onOutput().entrySet()) {
                        String rule = access.maskRuleOf().apply(e.getKey());
                        if (!rule.equals(outputRules.getOrDefault(e.getKey(), rule))) {
                            throw InfinoAccess.refused("[" + e.getKey() + "] is masked for you by different rules in the indices the statement reads");
                        }
                        outputRules.put(e.getKey(), rule);
                        onOutput.putIfAbsent(e.getKey(), e.getValue());
                    }
                    part.masked().stream().filter(c -> !part.onOutput().containsKey(c)).forEach(inSql::add);
                }
            }
            if (parts.isEmpty()) {
                throw InfinoAccess.refused("the " + (what.equals(WHAT) ? "statement" : "request") + " reads [" + name + "], and no index it names was authorized for the request");
            }
            parts = InfinoNative.present(parts, Part::table);
            views.put(name, view(parts, false));
            searches.put(name, view(parts, true));
            tables.put(name, parts.stream().map(Part::table).toList());
            if (readWhole && parts.size() == 1) {
                whole.put(name, parts.get(0).table());
            }
            if (readWhole) {
                unrestricted.add(name);
            }
            Set<String> closed = new LinkedHashSet<>();
            parts.forEach(p -> closed.addAll(p.unsearchable()));
            if (!closed.isEmpty()) {
                unsearchable.put(name, closed);
            }
        }
        for (String field : onOutput.keySet()) {
            if (inSql.contains(field)) {
                throw InfinoAccess.refused("[" + field + "] is masked for you by rules SQL reads two ways in the indices the statement reads");
            }
        }
        return new Reads(views, searches, unsearchable, onOutput, whole, tables, unrestricted);
    }

    /**
     * What a request may read, by the name it gives each index expression
     * ({@link #reads}): each name's view and search view, the columns a
     * search over it may not name, its tables, the one table of each name
     * the caller reads whole, the fields masked in the result, each with
     * its mask, and the names the caller reads under no rule (whatever
     * number of tables each is).
     */
    record Reads(
        Map<String, String> views,
        Map<String, String> searches,
        Map<String, Set<String>> unsearchable,
        Map<String, UnaryOperator<String>> onOutput,
        Map<String, String> whole,
        Map<String, List<String>> tables,
        Set<String> unrestricted
    ) {
        /** Every table the names read, for a read of them to run in their database. */
        List<String> allTables() {
            return tables.values().stream().flatMap(List::stream).toList();
        }
    }

    /**
     * The bridge's answer with each result column it names under
     * {@code masked} masked by its field's mask, as the security plugin masks
     * a search's source: each value as text through the mask, null left null,
     * the column typed as text.
     */
    @SuppressWarnings("unchecked")
    static String maskResult(String answer, Map<String, UnaryOperator<String>> masks) {
        Map<String, Object> result;
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, answer)) {
            result = parser.mapOrdered();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Object given = result.remove(MASKED);
        if (given instanceof Map<?, ?> columns && result.get(ROWS) instanceof List<?> rows) {
            if (result.get(SCHEMA) instanceof List<?> schema) {
                for (Object field : schema) {
                    Map<String, Object> f = (Map<String, Object>) field;
                    if (columns.containsKey(f.get(NAME))) {
                        f.put(TYPE, TEXT_TYPE);
                    }
                }
            }
            for (Object row : rows) {
                Map<String, Object> values = (Map<String, Object>) row;
                for (Map.Entry<?, ?> column : columns.entrySet()) {
                    UnaryOperator<String> mask = masks.get(String.valueOf(column.getValue()));
                    if (mask == null) {
                        throw InfinoAccess.refused("[" + column.getValue() + "] is read only as a masked column, and no mask was found for it");
                    }
                    String name = String.valueOf(column.getKey());
                    Object value = values.get(name);
                    if (value != null) {
                        values.put(name, mask.apply(String.valueOf(value)));
                    }
                }
            }
        }
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.map(result);
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * {@code index}, which {@code name} resolved to, when SQL reads it:
     * Infino-backed, and not a system index. A name starting with {@code .}
     * counts as one, except a data stream's backing index.
     */
    private static IndexMetadata infinoIndex(ClusterState state, String name, String index, String reader) {
        IndexMetadata md = state.metadata().index(index);
        if (md == null) {
            throw new IndexNotFoundException(index);
        }
        IndexAbstraction found = state.metadata().getIndicesLookup().get(index);
        boolean backing = found != null && found.getParentDataStream() != null;
        if (md.isSystem() || (index.startsWith(".") && !backing)) {
            throw InfinoAccess.refused("[" + index + "] is a system index, which " + reader + " does not read");
        }
        if (!md.getSettings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)) {
            throw new IllegalArgumentException("[infino] [" + index + "] (from [" + name + "]) is not backed by Infino; " + reader + " reads Infino-backed indices only");
        }
        return md;
    }

    /**
     * One index's part of a view: the expression each column the caller
     * reads is given by, by column name ({@code whole} when that is every
     * column as stored), and the rows it keeps (null for all); the masked
     * columns, those of them masked in the result rather than in SQL (given
     * as stored, with the mask), and the columns a search may not name (the
     * masked ones and the hidden ones).
     */
    record Part(
        String table,
        Map<String, String> columns,
        boolean whole,
        String where,
        Set<String> masked,
        Map<String, UnaryOperator<String>> onOutput,
        Set<String> unsearchable
    ) {
        Part(String table, Map<String, String> columns, boolean whole, String where) {
            this(table, columns, whole, where, Set.of(), Map.of(), Set.of());
        }
    }

    /**
     * The part of {@code table} the caller reads: every column when no field
     * or masking rule applies; else the visible ones, each masked one as its
     * mask (or as stored, to be masked in the result, where SQL has no
     * function for the mask), without the source; never the engine's
     * bookkeeping columns, nor the columns of the fields a {@code copy_to}
     * fills ({@link #copied}); the rows the document rule and any alias
     * filter keep ({@link InfinoAccess#documentsWhere}).
     */
    static Part part(String table, Map<String, Column> columns, InfinoAccess access, long nowMillis) {
        return part(table, columns, access, nowMillis, false);
    }

    /**
     * {@link #part}; with {@code forwarded}, a column whose mask SQL has no
     * function for is left out, as a hidden one is, since no one masks the
     * result (see {@link #reads}).
     */
    static Part part(String table, Map<String, Column> columns, InfinoAccess access, long nowMillis, boolean forwarded) {
        boolean restricted = access.restrictsFields() || access.masks();
        Set<String> copied = copied(table, columns);
        boolean whole = !restricted && Collections.disjoint(columns.keySet(), STAMPS) && copied.isEmpty();
        Map<String, Column> visible = restricted ? access.columns(columns) : columns;
        Map<String, String> projected = new LinkedHashMap<>();
        Set<String> masked = new LinkedHashSet<>();
        Map<String, UnaryOperator<String>> onOutput = new LinkedHashMap<>();
        Set<String> unsearchable = new LinkedHashSet<>();
        for (Column c : columns.values()) {
            if (!visible.containsKey(c.name())) {
                unsearchable.add(c.name());
            }
        }
        // The source holds every field as written, the hidden and masked ones
        // too: under either rule a search may not match on it, as it is not read.
        if (restricted && columns.containsKey(InfinoQueryTranslator.SOURCE)) {
            unsearchable.add(InfinoQueryTranslator.SOURCE);
        }
        for (Column c : visible.values()) {
            String quoted = InfinoQueryTranslator.quoteIdent(c.name());
            if (projected.containsKey(c.name())
                || STAMPS.contains(c.name())
                || copied.contains(c.name())
                || (restricted && c.name().equals(InfinoQueryTranslator.SOURCE))) {
                continue;
            }
            if (!c.masked()) {
                projected.put(c.name(), quoted);
                continue;
            }
            unsearchable.add(c.name());
            String rule = access.maskRuleOf() == null ? null : access.maskRuleOf().apply(c.name());
            if (rule == null) {
                throw InfinoAccess.refused("[" + c.name() + "] is masked for you by a rule SQL cannot read");
            }
            String expr = masked(quoted, rule, access.maskAlgorithm());
            if (expr != null) {
                masked.add(c.name());
                projected.put(c.name(), expr);
                continue;
            }
            if (forwarded) {
                continue; // no one masks what the service reads: left out, as a hidden field is
            }
            masked.add(c.name());
            onOutput.put(c.name(), c.mask());
            projected.put(c.name(), quoted);
        }
        String where = access.documentsWhere(columns, table, nowMillis);
        return new Part(table, projected, whole, where, masked, onOutput, unsearchable);
    }

    /**
     * The columns of {@code table} that hold the values a {@code copy_to}
     * fills a field with ({@link InfinoNative#copyTargets}), with their list
     * columns: values no document's source gives there, which stock reads
     * from no row's fields, so SQL reads none of them either.
     */
    static Set<String> copied(String table, Map<String, Column> columns) {
        Set<String> out = new LinkedHashSet<>();
        for (String field : InfinoNative.copyTargets(table)) {
            for (String name : List.of(field, field + InfinoQueryTranslator.LIST_SUFFIX)) {
                if (columns.containsKey(name)) {
                    out.add(name);
                }
            }
        }
        return out;
    }

    /**
     * The view the parts make: one part as it is; several as one row set, each
     * part giving every column any of them has, in one order, a column it
     * lacks as null. A column read as stored carries its table's Parquet
     * field id, and the engine refuses a union whose inputs' ids differ (as
     * two indices' tables do), so in a union each column is read through
     * {@code coalesce(.., NULL)}, which is the value without the id.
     *
     * <p>With {@code search}, the view of an engine search over the same
     * indices: each part reads {@link #SEARCH_PLACEHOLDER} over its table in
     * place of the table, which the bridge makes the statement's own search,
     * and gives the search's score beside its columns.
     *
     * <p>Every view also gives each row's name as the engine names it, which
     * is what a graph's edges name a row by: {@link #ROW_TABLE}, its table,
     * and {@link #ROW_ID}, its {@code _id} (which a table read whole gives
     * among its columns).
     */
    static String view(List<Part> parts, boolean search) {
        String score = InfinoQueryTranslator.quoteIdent(SCORE);
        if (parts.size() == 1) {
            Part p = parts.get(0);
            String list = p.whole()
                ? "*, " + aliased(named(p)).get(ROW_TABLE)
                : String.join(", ", aliased(named(p)).values()) + (search ? ", " + score : "");
            return select(p, list, search);
        }
        Set<String> names = new LinkedHashSet<>();
        for (Part p : parts) {
            names.addAll(named(p).keySet());
        }
        if (search) {
            names.add(SCORE);
        }
        List<String> selects = new ArrayList<>();
        for (Part p : parts) {
            Map<String, String> columns = named(p);
            List<String> list = new ArrayList<>(names.size());
            for (String name : names) {
                String expr = search && name.equals(SCORE) ? score : columns.get(name);
                String quoted = InfinoQueryTranslator.quoteIdent(name);
                list.add((expr == null ? "NULL" : "coalesce(" + expr + ", NULL)") + " AS " + quoted);
            }
            selects.add(select(p, String.join(", ", list), search));
        }
        return String.join(UNION, selects);
    }

    /** A part's columns, with its rows' engine names: {@link #ROW_ID} as stored, {@link #ROW_TABLE} as the part's table. */
    private static Map<String, String> named(Part p) {
        Map<String, String> out = new LinkedHashMap<>(p.columns());
        out.putIfAbsent(ROW_ID, InfinoQueryTranslator.quoteIdent(ROW_ID));
        out.put(ROW_TABLE, InfinoQueryTranslator.literal(p.table()));
        return out;
    }

    /** Each column's expression under the column's own name. */
    private static Map<String, String> aliased(Map<String, String> columns) {
        Map<String, String> out = new LinkedHashMap<>();
        columns.forEach((name, expr) -> {
            String quoted = InfinoQueryTranslator.quoteIdent(name);
            out.put(name, expr.equals(quoted) ? quoted : expr + " AS " + quoted);
        });
        return out;
    }

    private static String select(Part p, String list, boolean search) {
        String from = search
            ? SEARCH_PLACEHOLDER + "(" + InfinoQueryTranslator.literal(p.table()) + ")"
            : InfinoQueryTranslator.quoteIdent(p.table());
        return "SELECT " + list + " FROM " + from + (p.where() == null ? "" : " WHERE " + p.where());
    }

    /**
     * {@code column} masked as the security plugin masks it by {@code rule}
     * (its masked-field expression), in SQL: a regular-expression mask as its
     * replacements in order; a hash as the digest its algorithm names, or
     * {@code defaultAlgorithm} when it names none, in lower-case hex. Null
     * for a rule SQL has no equal for, which is masked in the result: the
     * default salted BLAKE2b, and an algorithm outside MD5 and the SHA-2
     * family. A rule the security plugin would not read is refused.
     */
    static String masked(String column, String rule, String defaultAlgorithm) {
        List<String> parts = Arrays.asList(rule.split(MASK_SEPARATOR, -1));
        String text = "CAST(" + column + " AS VARCHAR)";
        if (parts.size() >= 3 && parts.size() % 2 == 1) {
            String out = text;
            for (int i = 1; i < parts.size(); i += 2) {
                String regex = parts.get(i);
                if (regex.length() < 2 || !regex.startsWith(REGEX_DELIMITER) || !regex.endsWith(REGEX_DELIMITER)) {
                    throw InfinoAccess.refused("the masking rule [" + rule + "] is not one the security plugin reads");
                }
                String pattern = regex.substring(1, regex.length() - 1);
                out = "regexp_replace(" + out + ", " + InfinoQueryTranslator.literal(pattern) + ", " + InfinoQueryTranslator.literal(
                    replacement(parts.get(i + 1), rule)
                ) + ", 'g')";
            }
            return out;
        }
        if (parts.size() > 2) {
            throw InfinoAccess.refused("the masking rule [" + rule + "] is not one the security plugin reads");
        }
        String algorithm = parts.size() == 2 ? parts.get(1) : defaultAlgorithm;
        if (algorithm == null || algorithm.isEmpty() || algorithm.equalsIgnoreCase(LEGACY_DEFAULT_ALGORITHM)) {
            return null; // the default, a BLAKE2b keyed with the cluster's salt
        }
        String digest = DIGESTS.get(algorithm.replace("-", "").toUpperCase(Locale.ROOT));
        return digest == null ? null : "encode(digest(" + text + ", '" + digest + "'), 'hex')";
    }

    /**
     * A Java regular-expression replacement as the engine's regular
     * expressions take it: a group as {@code ${n}}, an escaped character as
     * itself ({@code $} doubled).
     */
    static String replacement(String java, String rule) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < java.length(); i++) {
            char c = java.charAt(i);
            if (c == '\\' && i + 1 < java.length()) {
                char next = java.charAt(++i);
                out.append(next == '$' ? "$$" : String.valueOf(next));
            } else if (c == '$') {
                int end = i + 1;
                if (end < java.length() && java.charAt(end) == '{') {
                    int close = java.indexOf('}', end);
                    if (close < 0) {
                        throw InfinoAccess.refused("the masking rule [" + rule + "] is not one the security plugin reads");
                    }
                    out.append(java, i, close + 1);
                    i = close;
                    continue;
                }
                while (end < java.length() && Character.isDigit(java.charAt(end))) {
                    end++;
                }
                if (end == i + 1) {
                    throw InfinoAccess.refused("the masking rule [" + rule + "] is not one the security plugin reads");
                }
                out.append("${").append(java, i + 1, end).append('}');
                i = end - 1;
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    /** What the statement may read, as the bridge takes it (its {@code Reads}). */
    static String readsJson(Reads reads) {
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject();
            b.field("relations", reads.views());
            b.field("searches", reads.searches());
            b.field("unsearchable", reads.unsearchable());
            b.field("output_only", reads.onOutput().keySet());
            b.field("whole", reads.whole());
            b.field("max_result_bytes", maxResultBytes);
            b.endObject();
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
