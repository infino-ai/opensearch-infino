/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.DefaultTypeMapper;
import com.sun.jna.Library;
import com.sun.jna.Native;
import com.sun.jna.Pointer;
import com.sun.jna.ToNativeContext;
import com.sun.jna.ToNativeConverter;
import com.sun.jna.TypeMapper;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.document.FloatPoint;
import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.opensearch.OpenSearchException;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.cache.Cache;
import org.opensearch.common.cache.CacheBuilder;
import org.opensearch.common.io.PathUtils;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.common.xcontent.support.XContentMapValues;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.mapper.NumberFieldMapper;
import org.opensearch.index.seqno.SequenceNumbers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Loads the Infino cdylib once per node and holds a single connection.
 *
 * <p>The connection goes to the hosted service when the node is configured
 * with an account (see {@link InfinoAccount}): every table operation then
 * forwards there through the engine's own hosted client, and the node holds
 * no table data. Without one it goes to the node's own URI. The node's own
 * settings decide at boot; the account route can change it for the node's
 * life, and a change reopens the connection.
 *
 * <p>The engine and the bridge are thread-safe, so nothing here serializes
 * callers: a batch append and the queries on the node run concurrently.
 * Column descriptions are cached per table and dropped whenever the table's
 * schema may have moved (a mapping applied, a batch appended, a drop).
 */
public final class InfinoNative {
    private static final Logger log = InfinoLog.getLogger(InfinoNative.class);
    /** The native bridge's file name, bundled in the plugin's zip and looked for on {@code java.library.path}. */
    static final String LIB_NAME = "libinfino_capi.so";
    /** The bridge -Dinfino.lib=/abs/path names (see scripts/run.sh), which wins over the bundled one; null when unset. */
    private static final String LIB_PROPERTY = System.getProperty("infino.lib");
    /** The plugin's own directory, where the zip unpacks its bundled bridges; null before the plugin is constructed. */
    private static volatile Path pluginDir;
    // Where the tables live when the cluster has no hosted account: the node's own
    // URI, -Dinfino.uri=file:///abs/path or s3://bucket/prefix for tables that
    // survive restart. The default is in-process and non-persistent.
    private static final String NODE_URI = System.getProperty("infino.uri", "memory://");
    /** The URIs of a catalog held in the node's memory, as the engine reads them: there is no storage to check. */
    private static final Set<String> MEMORY_URIS = Set.of("memory://", "memory:", "memory");
    /** The scheme of local storage; a URI with no scheme at all is a local path too. */
    private static final String FILE_SCHEME = "file://";
    /** What separates a URI's scheme from the rest. */
    private static final String SCHEME_END = "://";
    /**
     * How long the node's start waits for its storage check ({@link #checkStorage}),
     * the hosted open included: a storage that has not answered by then is reported
     * and the node keeps starting, rather than waiting out the client's own retries
     * and timeouts, which can run for minutes.
     */
    static final TimeValue STORAGE_CHECK_TIMEOUT = TimeValue.timeValueSeconds(30);
    /** What a user and password in a URI, or the key, are shown as in a message. */
    private static final String HIDDEN = "***";
    /** A user, and a password, between a URI's scheme and its host. */
    private static final Pattern URI_USER = Pattern.compile("://[^/@\\s]*@");
    /**
     * For tests only: the read staleness window the node's connections read
     * under, in milliseconds, in place of the engine's default (0 for that).
     * A wide window makes a read that should have read the table's latest
     * commit, and read the node's own connection instead, answer from the
     * commit before every time rather than now and then.
     */
    private static final long READ_STALENESS_MS = Long.getLong("infino.engine.read.staleness.ms", 0L);
    /** The Azure storage account an {@code az://} node URI's container lives in; the URI names only the container. */
    private static final String AZURE_ACCOUNT = System.getProperty("infino.azure.account", "");

    /**
     * What a connection is opened to: the URI, its bearer key (null for none:
     * the engine then reads {@code INFINO_API_KEY}), and how to name it in a
     * message, which never carries the key.
     */
    record Target(String uri, String apiKey, boolean hosted, String name) {
        /** The node's own URI, with no key. */
        static Target node() {
            return new Target(NODE_URI, null, false, NODE_URI);
        }

        /** A hosted account: the service's base URL, the database, and the key. */
        static Target hosted(String url, String database, String apiKey) {
            String base = InfinoAccount.baseUrl(url);
            return new Target(base + "/" + database, apiKey, true, base + " database " + database);
        }

        /** The hosted service this target's database is on: its URI without the database. Only for a hosted target. */
        String service() {
            return uri.substring(0, uri.lastIndexOf('/'));
        }
    }

    /**
     * A database an index's table may live in apart from the node's own
     * ({@link InfinoPlugin#INFINO_DATABASE}), as {@code infino.databases.<name>}
     * configures it. On the node's own storage, {@code uri} is the database's
     * storage, a catalog of its own; on the hosted service it is null, and the
     * database is the one of that name on the node's service, opened with
     * {@code apiKey} when the database has a key of its own (null for the
     * node's). {@code memoryBudgetBytes} is what its connection may hold at
     * once, as {@link InfinoPlugin#MEMORY_BUDGET} is the node's own (0 for no
     * bound).
     */
    record Database(String uri, String apiKey, long memoryBudgetBytes) {}

    /**
     * The status a read by id that fails is answered with: 503, as a stock
     * read that no copy of its shard could serve is, so the client may try
     * it again. Never the answer of a missing document.
     */
    private static final RestStatus READ_FAILED = RestStatus.SERVICE_UNAVAILABLE;
    /**
     * What the engine's error says when it refuses a statement past its
     * limit of AND / OR connectives ({@link #MAX_CONNECTIVES}): too large a
     * query, a caller's mistake, so a 400 rather than the engine's internal
     * error.
     */
    static final String CONNECTIVE_LIMIT = "AND/OR connectives";
    /** The most AND / OR connectives the engine takes in one statement. */
    static final int MAX_CONNECTIVES = 1024;

    private static volatile InfinoLib lib;
    /** Where the engine caches what it reads from the node's own storage (see {@link InfinoPlugin#CACHE_DIR}); null for none. */
    private static volatile String cacheDir;
    /** The most each table's disk cache keeps, in bytes (see {@link InfinoPlugin#CACHE_SIZE}); 0 for the engine's default. */
    private static volatile long cacheBudgetBytes;
    /** The node's connection memory budget (see {@link InfinoPlugin#MEMORY_BUDGET}), in bytes; 0 for no bound. */
    private static volatile long memoryBudgetBytes;
    /** The decoded columns the engine keeps across statements (see {@link InfinoPlugin#COLUMN_CACHE_SIZE}), in bytes; 0 for none. */
    private static volatile long columnCacheBytes;
    /**
     * Whether the bridge's decoded-column cache has been sized: once per process, as the library is loaded once into
     * it and keeps the cache for its life, though a test may load it again ({@link #useLib}).
     */
    private static boolean columnCacheSized;
    private static volatile Pointer conn;
    /** See {@link #opens()}; written under the class lock that opens a connection. */
    private static volatile long opens;
    /** The target {@link #conn} was opened to. */
    private static volatile Target opened;
    /** The target the node is configured for: its own URI until the settings or the account route say otherwise. */
    private static volatile Target wanted = Target.node();
    /** The databases configured on the node besides its own ({@link #databases(Map)}), by name. */
    private static volatile Map<String, Database> databases = Map.of();
    /**
     * Each database's connection, by name, opened when a table in it is first
     * used ({@link #databaseConn}); emptied when the node's own target moves,
     * since a database on the hosted service is one of the node's account.
     */
    private static final Map<String, Pointer> DATABASE_CONNS = new ConcurrentHashMap<>();
    /**
     * The database each table lives in, by table, as {@link #tableFor(String, Settings)}
     * read it from the settings of the newest index that named the table:
     * {@link #NODE_DATABASE} for the node's own. A table no index has named on
     * this node is the node's own: the registry's, the storage marker's.
     */
    private static final Map<String, Route> TABLE_DATABASES = new ConcurrentHashMap<>();

    /**
     * Where a table lives ({@link #TABLE_DATABASES}): its database, and the
     * index whose settings said so, by UUID and creation time.
     */
    private record Route(String database, String uuid, long created) {}
    /** {@link #TABLE_DATABASES}' name for the node's own database. */
    private static final String NODE_DATABASE = "";
    /**
     * Set once a table in a database apart from the node's is named: until then
     * every call goes through {@link #conn} without looking its tables up, so a
     * node that uses no other database pays nothing for them.
     */
    private static volatile boolean anyDatabase;
    /** How long a read on the hosted service may trail a write ({@link InfinoPlugin#PLATFORM_READ_WINDOW}), in nanoseconds. */
    private static volatile long readWindowNanos = InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY).nanos();
    /** When each table was last written on the hosted service ({@link System#nanoTime}), until a wait sees the window pass. */
    private static final Map<String, Long> WRITTEN = new ConcurrentHashMap<>();
    private static final Map<String, Map<String, Column>> COLUMNS = new ConcurrentHashMap<>();
    /** How many times any table's {@link #COLUMNS} were forgotten ({@link #forgetColumns}); it only grows. */
    private static final AtomicLong COLUMNS_FORGETS = new AtomicLong();
    /**
     * {@link #COLUMNS_FORGETS} at each table's last forget. A lookup that read
     * a table while its columns were forgotten does not keep what it read,
     * which may predate the change that forgot them: a lookup that read the
     * old mapping, then cached its columns after a new mapping was declared,
     * would hide the new mapping's keyword multi-fields until the next write.
     */
    private static final Map<String, Long> COLUMNS_FORGOTTEN = new ConcurrentHashMap<>();
    /**
     * {@link #COLUMNS_FORGOTTEN} of the last table dropped, which a dropped
     * table's entry leaves behind: a table with no entry counts as forgotten
     * then. A lookup that read a table before it was dropped and recreated so
     * does not keep the dropped table's columns, while a node that creates
     * and drops tables all day keeps one count, not one per table.
     */
    private static final AtomicLong DROPPED_FORGOTTEN = new AtomicLong();
    /**
     * Run inside a lookup's keep of its columns, once it has decided whether
     * to keep them and before the decision is seen; for tests, which pause a
     * lookup there. It runs holding the table's slot in {@link #COLUMNS}, so
     * it must not change {@link #COLUMNS} or wait for anything that does.
     */
    private static volatile Runnable columnsKept = () -> {};
    /**
     * What a table is left without by a declaration the account's row limit
     * refused: the whole table ({@code absent}), or the {@code fields} of its
     * mapping it has no column for yet. {@code kept} is what
     * {@link #keepMapping(String, String, boolean, List)} takes it for.
     */
    record Lacking(boolean absent, Set<String> fields, List<?> kept) {}

    /** A table read without what it lacks: the mapping its index has, as JSON and as read, and what it lacks of it. */
    private record ReadWithout(String mappingJson, Mapping whole, Lacking lacking) {}

    /**
     * The tables read without part of their mapping, or without existing
     * ({@link #readWithout}), until a declaration of theirs is not refused.
     */
    private static final Map<String, ReadWithout> READ_WITHOUT = new ConcurrentHashMap<>();
    /** The storage the tables of {@link #emptyConn} are kept in: this process's memory. */
    private static final String EMPTY_URI = "memory://";
    /** See {@link #emptyConn()}; null until a table is first read without existing. */
    private static volatile Pointer emptyConn;
    /** What each table's mapping declares, from the mapping it was last declared with. */
    private static final Map<String, Mapping> MAPPINGS = new ConcurrentHashMap<>();
    /**
     * Each table's text fields indexed with the engine's {@code pattern} or
     * {@code split_by_non_alpha} analyzer ({@link InfinoPatternAnalyzer}), as
     * its mapping lists them, each with its analyzer.
     */
    private static final Map<String, Map<String, InfinoPatternAnalyzer.Split>> PATTERNS = new ConcurrentHashMap<>();
    /** A mapping's key for a field's multi-fields. */
    private static final String MULTI_FIELDS = "fields";
    /** A text field's mapping parameter: the positions between two of a document's values. */
    private static final String POSITION_INCREMENT_GAP = "position_increment_gap";
    /** An object's mapping parameter: false when nothing at or under it is indexed. */
    private static final String ENABLED = "enabled";
    /** A field's mapping parameter naming the fields it copies its values to. */
    private static final String COPY_TO = "copy_to";

    /**
     * The field types no copy goes from or into ({@link Mapping#copyRefusal}):
     * those kept whole as one string, and vectors.
     */
    private static final Set<String> UNCOPIABLE_TYPES = Set.of(
        "geo_point",
        "xy_point",
        "geo_shape",
        "xy_shape",
        "join",
        "completion",
        "percolator",
        "knn_vector",
        "flat_object"
    );
    /** A mapping's keys for its fields, a field's type, an alias's target, a date's format, and a range field's locale and coerce. */
    private static final String PROPERTIES = "properties";
    private static final String TYPE = "type";
    /** The mapping key naming a text field's index analyzer. */
    private static final String ANALYZER = "analyzer";
    static final String ALIAS_TYPE = "alias";
    private static final String ALIAS_PATH = "path";
    private static final String FORMAT = "format";
    private static final String LOCALE = "locale";
    private static final String COERCE = "coerce";
    /** The mapping types of an object, which holds fields and has no value of its own. */
    private static final Set<String> OBJECT_TYPES = Set.of("object", "nested");
    /** The mapping types whose values are dates. */
    private static final Set<String> DATE_TYPES = Set.of("date", "date_nanos");
    /** The mapping types whose values a sort compares as 32-bit floats (stock's float comparator). */
    private static final Set<String> FLOAT_TYPES = Set.of("float", "half_float");
    /** The integral field types narrower than a long, whose sort stock compares as 32-bit ints. */
    private static final Set<String> INT_TYPES = Set.of("integer", "short", "byte");
    /** The type of a multi-field that holds its field's value whole, the exact form of a text field. */
    private static final String KEYWORD_TYPE = "keyword";
    /** The other type that holds a value whole: a wildcard field compares the value as a keyword one does. */
    private static final String WILDCARD_TYPE = "wildcard";
    /** A keyword or wildcard field's normalizer, applied to its values and to the terms a query compares them with. */
    private static final String NORMALIZER = "normalizer";
    private static final String USE_SIMILARITY = "use_similarity";
    /** A field's own similarity, which overrides the index's default. */
    private static final String SIMILARITY = "similarity";
    /** The similarity a field scores by unless it or its index names another. */
    static final String BM25 = "BM25";
    /** The count's key in {@link #valueCounts}'s rows, as the engine names it. */
    static final String VALUE_COUNT = "count(*)";
    /** How long a prefetched source waits for its fetch phase. */
    private static final TimeValue SOURCE_PREFETCH_TTL = TimeValue.timeValueSeconds(30);
    /** Bytes of prefetched sources held at once across requests. */
    private static final long SOURCE_PREFETCH_BYTES = 64L << 20;
    /**
     * Sources the query phase fetched for its page, read back by the fetch
     * phase one hit at a time: one statement per page instead of one per hit.
     * Keyed by table and id; a source does not change under an id except
     * through an update, which replays as its own write, so a stale entry
     * can only be served inside the TTL.
     */
    private static final Cache<String, String> SOURCES = CacheBuilder.<String, String>builder()
        .setExpireAfterWrite(SOURCE_PREFETCH_TTL)
        .setMaximumWeight(SOURCE_PREFETCH_BYTES)
        .weigher((key, value) -> key.length() + value.length())
        .build();

    /**
     * A field's mapping type where its column's own type does not carry it.
     * A {@code float}, {@code half_float} or {@code scaled_float} field's
     * column holds each value as the field keeps it, rounded to the field's
     * precision (a 32-bit float, a 16-bit float, or a multiple of
     * {@code 1 / scalingFactor}), so a query's number is read at that
     * precision, as stock's field mapper reads it: a term is the rounded
     * value, and a range's bounds are the kept values stock reads them as. An
     * {@code ip} field's column holds its addresses as written, so a CIDR
     * block in a term is the addresses it covers, not that text. A
     * {@code geo_point} or {@code xy_point} field's column holds a point's
     * text, whatever shape it was sent in.
     */
    public record FieldType(String type, double scalingFactor) {
        static final String FLOAT = "float";
        static final String HALF_FLOAT = "half_float";
        static final String SCALED_FLOAT = "scaled_float";
        static final String IP = "ip";
        private static final Set<String> POINTS = Set.of("geo_point", "xy_point");

        /** The field type a mapping's field declares, or null for one whose column carries its type. */
        static FieldType of(Map<?, ?> field) {
            Object type = field.get(TYPE);
            if (FLOAT.equals(type) || HALF_FLOAT.equals(type) || IP.equals(type) || type instanceof String s && POINTS.contains(s)) {
                return new FieldType((String) type, 0);
            }
            if (SCALED_FLOAT.equals(type)) {
                Object factor = field.get("scaling_factor");
                try {
                    double f = factor instanceof Number n ? n.doubleValue() : Double.parseDouble(String.valueOf(factor));
                    return Double.isFinite(f) && f > 0 ? new FieldType(SCALED_FLOAT, f) : null;
                } catch (NumberFormatException e) {
                    return null;
                }
            }
            return null;
        }

        boolean isIp() {
            return IP.equals(type);
        }

        boolean isPoint() {
            return POINTS.contains(type);
        }

        /** Whether the field's numbers are kept rounded to its precision. */
        boolean rounds() {
            return !isIp() && !isPoint();
        }

        /** {@code value} as the field's doc values give it: a scaled_float's multiplies by the inverse of its factor, as stock does. */
        double shown(Object value) {
            return SCALED_FLOAT.equals(type) ? Math.round(scaled(value)) * (1 / scalingFactor) : kept(value);
        }

        /** {@code value} as the field keeps it, the value a term on the field compares. */
        double kept(Object value) {
            return switch (type) {
                case FLOAT -> NumberFieldMapper.NumberType.FLOAT.parse(value, false).floatValue();
                case HALF_FLOAT -> HalfFloatPoint.sortableShortToHalfFloat(
                    HalfFloatPoint.halfFloatToSortableShort(NumberFieldMapper.NumberType.HALF_FLOAT.parse(value, false).floatValue())
                );
                case SCALED_FLOAT -> Math.round(scaled(value)) / scalingFactor;
                default -> throw new IllegalStateException(type);
            };
        }

        /**
         * The least kept value a range's lower bound {@code value} admits, as
         * stock reads the bound: {@code >=} it is the range's lower side.
         * Infinite when the bound admits every value (negative) or none
         * (positive).
         */
        double lower(Object value, boolean inclusive) {
            return switch (type) {
                case FLOAT -> {
                    float l = NumberFieldMapper.NumberType.FLOAT.parse(value, false).floatValue();
                    yield inclusive ? l : FloatPoint.nextUp(l);
                }
                case HALF_FLOAT -> {
                    float l = NumberFieldMapper.NumberType.HALF_FLOAT.parse(value, false).floatValue();
                    yield HalfFloatPoint.nextUp(inclusive ? HalfFloatPoint.nextDown(l) : l);
                }
                case SCALED_FLOAT -> {
                    // Stock rounds the bound to a multiple, then reads it as a long bound: past it starts one later.
                    long l = Math.round(scaled(value));
                    if (inclusive == false && l == Long.MAX_VALUE) {
                        yield Double.POSITIVE_INFINITY;
                    }
                    yield (inclusive ? l : l + 1) / scalingFactor;
                }
                default -> throw new IllegalStateException(type);
            };
        }

        /** The greatest kept value a range's upper bound {@code value} admits, as stock reads the bound: {@code <=} it is the range's upper side. */
        double upper(Object value, boolean inclusive) {
            return switch (type) {
                case FLOAT -> {
                    float u = NumberFieldMapper.NumberType.FLOAT.parse(value, false).floatValue();
                    yield inclusive ? u : FloatPoint.nextDown(u);
                }
                case HALF_FLOAT -> {
                    float u = NumberFieldMapper.NumberType.HALF_FLOAT.parse(value, false).floatValue();
                    yield HalfFloatPoint.nextDown(inclusive ? HalfFloatPoint.nextUp(u) : u);
                }
                case SCALED_FLOAT -> {
                    long u = Math.round(scaled(value));
                    if (inclusive == false && u == Long.MIN_VALUE) {
                        yield Double.NEGATIVE_INFINITY;
                    }
                    yield (inclusive ? u : u - 1) / scalingFactor;
                }
                default -> throw new IllegalStateException(type);
            };
        }

        /** A scaled_float's number in units of {@code 1 / scalingFactor}, as stock scales it. */
        private double scaled(Object value) {
            return NumberFieldMapper.NumberType.DOUBLE.parse(value, false).doubleValue() * scalingFactor;
        }
    }

    /** The engine's types for a column: read from its {@code table}, and from a {@code search} over it. */
    public record ReadAs(String table, String search) {
        static ReadAs of(Object json) {
            return json instanceof Map<?, ?> types ? new ReadAs((String) types.get("table"), (String) types.get("search")) : null;
        }

        /** Whether a statement reads the column as a timestamp in milliseconds, whichever way it reads the table. */
        boolean inMillis() {
            return isMillis(table) && isMillis(search);
        }

        private static boolean isMillis(String type) {
            return type != null && type.startsWith("Timestamp(ms");
        }
    }

    /**
     * One column of a table, as the bridge describes it. {@code mask} is the
     * security plugin's field masking for the request, when the field is
     * masked for the user: how a value of the column is hashed before it
     * leaves the node (null when it is not). {@code dateFormat} is the format
     * a date column's mapping declares (null for the default one). {@code elem}
     * is a list column's element type (null for any other column).
     * {@code similarity} is whether its mapping is a keyword field with
     * {@code use_similarity}, whose terms Lucene scores by BM25.
     * {@code otherSimilarity} is whether its field scores by a similarity
     * other than the default BM25: its mapping names one, or the index's
     * default is another. {@code ranged} is whether the table keeps a range
     * index on the column, which a numeric or date field mapped with
     * {@code "index": false} has none of. {@code fieldType} is its field's
     * mapping type when the column's own type does not carry it
     * ({@link FieldType}; null for any other field). {@code readAs} is the
     * types a statement reads it as; null for a column the table does not hold,
     * or one an attached table's view adds, whose type is not known here: a
     * union casts it, so every branch reads one type.
     */
    public record Column(
        String name,
        String type,
        boolean fts,
        boolean vector,
        UnaryOperator<String> mask,
        String dateFormat,
        String elem,
        boolean similarity,
        boolean otherSimilarity,
        boolean ranged,
        FieldType fieldType,
        ReadAs readAs
    ) {
        public Column(
            String name,
            String type,
            boolean fts,
            boolean vector,
            UnaryOperator<String> mask,
            String dateFormat,
            String elem,
            boolean similarity,
            boolean otherSimilarity
        ) {
            this(name, type, fts, vector, mask, dateFormat, elem, similarity, otherSimilarity, false, null, null);
        }

        public Column(
            String name,
            String type,
            boolean fts,
            boolean vector,
            UnaryOperator<String> mask,
            String dateFormat,
            String elem,
            boolean similarity
        ) {
            this(name, type, fts, vector, mask, dateFormat, elem, similarity, false);
        }

        public Column(String name, String type, boolean fts, boolean vector) {
            this(name, type, fts, vector, null, null, null, false);
        }

        public Column(String name, String type, boolean fts, boolean vector, UnaryOperator<String> mask, String dateFormat, String elem) {
            this(name, type, fts, vector, mask, dateFormat, elem, false);
        }

        /** A list column of {@code elem} values. */
        static Column list(String name, String elem) {
            return new Column(name, "list", false, false, null, null, elem);
        }

        /** This column as the request sees it, its values masked by {@code mask}. */
        Column masked(UnaryOperator<String> mask) {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, similarity, otherSimilarity, ranged, fieldType, readAs);
        }

        /** This column with the date format its mapping declares. */
        Column dated(String dateFormat) {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, similarity, otherSimilarity, ranged, fieldType, readAs);
        }

        /** This column with its field's mapping type ({@link FieldType}). */
        Column typed(FieldType fieldType) {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, similarity, otherSimilarity, ranged, fieldType, readAs);
        }

        /** This column as a keyword field with {@code use_similarity} maps it. */
        Column scoredBySimilarity() {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, true, otherSimilarity, ranged, fieldType, readAs);
        }

        /** This column as a field scored by a similarity other than the default BM25. */
        Column scoredByOtherSimilarity() {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, similarity, true, ranged, fieldType, readAs);
        }

        /** This column with a range index the table keeps on it. */
        Column rangeIndexed() {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, similarity, otherSimilarity, true, fieldType, readAs);
        }

        /** This column with the types a statement reads it as. */
        Column readAs(ReadAs readAs) {
            return new Column(name, type, fts, vector, mask, dateFormat, elem, similarity, otherSimilarity, ranged, fieldType, readAs);
        }

        /**
         * Whether Lucene scores a term on this field by BM25 rather than at a
         * constant: a boolean field, whose term query is a plain one, and a
         * keyword field with {@code use_similarity}, under the default BM25.
         * Under another similarity such a term keeps its boost as its score:
         * exactly stock's under {@code boolean}, which scores a matching term
         * its boost, and the table's score from before for the others, which
         * it does not compute.
         */
        boolean scoresTermsByBm25() {
            return (isBoolean() || similarity) && !otherSimilarity;
        }

        /**
         * This column read by its whole value, as a keyword multi-field of its
         * field reads it: no text index, so a term is the value, not one of its
         * words. Its {@code use_similarity} and similarity are its own
         * mapping's, not its field's: neither here.
         */
        Column exact() {
            return fts || similarity || otherSimilarity ? new Column(name, type, false, vector, mask, dateFormat, elem, false, false, ranged, fieldType, readAs) : this;
        }

        /** A list column as one of its values: the column typed as its element, for a literal or a comparison. */
        Column element() {
            return isList() ? new Column(name, elem, false, false, mask, dateFormat, null, similarity, otherSimilarity, ranged, fieldType, readAs) : this;
        }

        public boolean isList() {
            return "list".equals(type);
        }

        public boolean masked() {
            return mask != null;
        }

        public boolean isString() {
            return "str".equals(type);
        }

        public boolean isNumeric() {
            return "i64".equals(type) || "f64".equals(type);
        }

        public boolean isTimestamp() {
            return "ts".equals(type);
        }

        public boolean isBoolean() {
            return "bool".equals(type);
        }
    }

    /** One document the bridge refused, with the index it had in the batch. */
    public record Failure(int index, String reason) {}

    /** Outcome of a batch append. */
    public record BatchResult(int ok, List<Failure> failed) {}

    /**
     * The bridge answered with an error object. Carries the HTTP status a
     * hosted refusal came with (a key refused), so the
     * caller is answered with the same one and the service's own message;
     * anything else is an internal error. Says too whether the bridge marked
     * the error as the hosted service not answering ({@link #unavailable}).
     */
    public static final class InfinoException extends OpenSearchException {
        private final RestStatus status;
        private final boolean unavailable;
        private final boolean overBudget;
        private final boolean fenced;
        /** What the table is left without, when the account's row limit refused its declaration; null otherwise. */
        private final transient Lacking lacking;

        InfinoException(String message) {
            this(message, RestStatus.INTERNAL_SERVER_ERROR);
        }

        InfinoException(String message, RestStatus status) {
            this(message, status, false);
        }

        InfinoException(String message, RestStatus status, boolean unavailable) {
            this(message, status, unavailable, false);
        }

        InfinoException(String message, RestStatus status, boolean unavailable, boolean overBudget) {
            this(message, status, unavailable, overBudget, false);
        }

        private InfinoException(String message, RestStatus status, boolean unavailable, boolean overBudget, boolean fenced) {
            this(message, status, unavailable, overBudget, fenced, null);
        }

        private InfinoException(String message, RestStatus status, boolean unavailable, boolean overBudget, boolean fenced, Lacking lacking) {
            super(message);
            this.status = status;
            this.unavailable = unavailable;
            this.overBudget = overBudget;
            this.fenced = fenced;
            this.lacking = lacking;
        }

        /**
         * {@code message} with the status of the bridge's error object
         * {@code error}, else {@code fallback}, and its {@code unavailable},
         * {@code over_budget} and {@code fenced} marks. A fenced commit is
         * answered 503.
         */
        static InfinoException of(String message, Map<String, Object> error, RestStatus fallback) {
            boolean fenced = Boolean.TRUE.equals(error.get("fenced"));
            return new InfinoException(
                message,
                fenced ? RestStatus.SERVICE_UNAVAILABLE : statusOf(error, fallback),
                Boolean.TRUE.equals(error.get("unavailable")),
                Boolean.TRUE.equals(error.get("over_budget")),
                fenced
            );
        }

        /** A write the table refused because another node has taken over its writes ({@link InfinoFence}). */
        static InfinoException fenced(String message) {
            return new InfinoException(message, RestStatus.SERVICE_UNAVAILABLE, false, false, true);
        }

        /**
         * A declaration the hosted service refused because the account is full
         * ({@link InfinoNative#accountFull}). A write is answered with it, a 429
         * as any write to a full account is; a read goes on without what the
         * table lacks ({@link InfinoTables#forRead}).
         */
        static InfinoException atRowLimit(String message, Lacking lacking) {
            return new InfinoException(message, RestStatus.TOO_MANY_REQUESTS, false, false, false, lacking);
        }

        /** What the table is left without when this is the row limit's refusal of its declaration, else null. */
        Lacking lacking() {
            return lacking;
        }

        /**
         * Whether the engine refused the call for the node's memory budget: a
         * 429 that wrote nothing, and no sign of the hosted service's rate.
         */
        public boolean overBudget() {
            return overBudget;
        }

        /**
         * Whether the table refused the call because another node has taken
         * over its writes ({@link InfinoFence}): this node no longer writes
         * the table, and nothing of the call was committed. Not retried
         * here: every later try is refused the same way.
         */
        public boolean fenced() {
            return fenced;
        }

        /**
         * Whether the hosted service could not be reached or did not answer:
         * a transport failure, or a 502, 503 or 504 from it, whatever status
         * the error carries. A write that met it may have landed or not.
         */
        public boolean unavailable() {
            return unavailable;
        }

        /**
         * The status that tells a client to send the call again, or null
         * when this is no such error: 503 when the hosted service could not
         * be reached or did not answer ({@link #unavailable}), whatever
         * status it gave, and 429 when it turned the call away for the
         * account's request rate or because the account is full ({@link #accountFull}). A call turned away wrote nothing.
         */
        public RestStatus retryStatus() {
            if (unavailable) {
                return RestStatus.SERVICE_UNAVAILABLE;
            }
            return status == RestStatus.TOO_MANY_REQUESTS ? status : null;
        }

        @Override
        public RestStatus status() {
            return status;
        }
    }

    private InfinoNative() {}

    /**
     * Pass a set Azure account to the bridge; an unset one is not sent, so a bridge without the call still loads.
     * A set account on a bridge without the call fails with a message that says so.
     */
    static void nameAzureAccount(InfinoLib loaded, String account) {
        if (account == null || account.isBlank()) {
            return;
        }
        try {
            loaded.infino_set_azure_account(account.strip());
        } catch (UnsatisfiedLinkError e) {
            throw new IllegalStateException("[infino] -Dinfino.azure.account is set, but this bridge cannot open az:// containers", e);
        }
    }

    /**
     * Passes a string as a byte array, which JNA copies for the call alone. For
     * a string it allocates native memory, frees it on a cleaner thread later,
     * and lists it until then in a map every call shares.
     */
    private static TypeMapper stringsAsBytes() {
        DefaultTypeMapper mapper = new DefaultTypeMapper();
        mapper.addToNativeConverter(String.class, new ToNativeConverter() {
            @Override
            public Object toNative(Object value, ToNativeContext context) {
                return Native.toByteArray((String) value, StandardCharsets.UTF_8);
            }

            @Override
            public Class<?> nativeType() {
                return byte[].class;
            }
        });
        return mapper;
    }

    /** The bridge library, loaded once per node (tests wrap it with {@link #useLib}). */
    static InfinoLib lib() {
        InfinoLib loaded = lib;
        if (loaded == null) {
            synchronized (InfinoNative.class) {
                loaded = lib;
                if (loaded == null) {
                    // Strings go to the engine as UTF-8 whatever the node's locale: JNA's
                    // default is the platform encoding, which under LANG=C turns every
                    // non-ASCII character of a statement into '?'. The encoding is for
                    // arrays of strings, the mapper for a string alone.
                    Map<String, Object> options = Map.of(
                        Library.OPTION_STRING_ENCODING,
                        StandardCharsets.UTF_8.name(),
                        Library.OPTION_TYPE_MAPPER,
                        stringsAsBytes()
                    );
                    Bridge bridge = bridge(LIB_PROPERTY, pluginDir, System.getProperty("os.name"), System.getProperty("os.arch"));
                    log.info("[infino] loading the native bridge {} ({})", bridge.path(), bridge.source());
                    try {
                        loaded = Native.load(bridge.path(), InfinoLib.class, options);
                    } catch (UnsatisfiedLinkError e) {
                        UnsatisfiedLinkError named = new UnsatisfiedLinkError(
                            "the native bridge "
                                + bridge.path()
                                + " ("
                                + bridge.source()
                                + ") did not load: "
                                + e.getMessage()
                                + ". The release zip bundles the bridge for Linux on x86_64 and aarch64 with glibc 2.28 or later; "
                                + "elsewhere, build it (scripts/build.sh) and name it with -Dinfino.lib=/abs/path/"
                                + LIB_NAME
                        );
                        named.initCause(e);
                        throw named;
                    }
                    if (!columnCacheSized) {
                        sizeColumnCache(loaded, columnCacheBytes);
                        columnCacheSized = true;
                    }
                    if (READ_STALENESS_MS > 0) {
                        log.warn("[infino] connections read under a staleness window of {} ms, for tests", READ_STALENESS_MS);
                        loaded.infino_set_read_staleness_ms(READ_STALENESS_MS);
                    }
                    nameAzureAccount(loaded, AZURE_ACCOUNT);
                    // The bridge's own lines lead with the caller's request id, as the plugin's do.
                    loaded = InfinoBridgeRequest.tagging(
                        loaded,
                        Native.load(bridge.path(), InfinoBridgeRequest.TagLib.class, options),
                        InfinoRequestId::current
                    );
                    lib = loaded;
                }
            }
        }
        return loaded;
    }

    /**
     * For tests that stand a bridge of their own in for the library (null to
     * load the library again): the next call opens its connection through it.
     */
    static synchronized void useLib(InfinoLib bridge) {
        lib = bridge;
        conn = null;
        opened = null;
        DATABASE_CONNS.clear();
    }

    /**
     * Open the connection the node is configured for, if it is not the one
     * open. A connection in use is not closed when another replaces it: a
     * call in flight on another thread still holds it, and an account
     * changes a few times in a node's life at most.
     */
    public static void init() {
        // A node that does not see the cluster's storage answers from none of it.
        InfinoStorageIdentity.refuseIfUnshared();
        connect();
    }

    /** {@link #init}, on a node whether or not it sees the cluster's storage: the storage check and a switch of it open through this. */
    private static void connect() {
        Target target = wanted;
        if (conn != null && target.equals(opened)) {
            return;
        }
        synchronized (InfinoNative.class) {
            if (conn != null && target.equals(opened)) {
                return;
            }
            InfinoLib loaded = lib();
            loaded.infino_set_cache_budget_bytes(cacheBudgetBytes);
            loaded.infino_set_memory_budget_bytes(memoryBudgetBytes);
            Pointer p = loaded.infino_open_with(target.uri(), target.apiKey(), target.hosted() ? null : cacheDir);
            if (p == null) {
                throw openFailure(loaded, target);
            }
            if (conn != null) {
                log.info("[infino] tables are now served from {} (were from {})", target.name(), opened.name());
            } else {
                log.info("[infino] tables are served from {}", target.name());
            }
            boolean switched = conn != null;
            opens++;
            COLUMNS.clear();
            SOURCES.invalidateAll();
            InfinoRequestCache.changedAll();
            // A database on the hosted service is one of the node's account, so
            // each opens again, from the new target, when a table in it is next used.
            DATABASE_CONNS.clear();
            READ_WITHOUT.clear();
            emptyConn = null;
            conn = p;
            opened = target;
            if (switched) {
                InfinoRequestCache.clearShardCaches();
            }
        }
    }

    /**
     * How many connections the node has opened. A connection holds what
     * each table was declared with (how its fields keep their values, and
     * for an attached table that it is one and what it is read with), and a
     * new one holds none of it: whoever remembers that a table is declared
     * ({@link InfinoTables}) declares it again when this has moved.
     */
    static long opens() {
        return opens;
    }

    /** Why an open returned null, as the exception the caller gets. */
    private static InfinoException openFailure(InfinoLib loaded, Target target) {
        String why = take(loaded, loaded.infino_open_error());
        if (why == null) {
            return new InfinoException("cannot open " + target.name());
        }
        Map<String, Object> error = object(why);
        return new InfinoException("cannot open " + target.name() + ": " + error.get("error"), statusOf(error));
    }

    /**
     * Take {@code target} as what the node is configured for: from the node's
     * settings at boot, or from the account route for the node's life. A
     * connection already in use is reopened at once so the next call finds
     * the new one; a failure there is reported to the caller and the next
     * call retries.
     */
    static void configure(Target target) {
        if (target.equals(wanted)) {
            return;
        }
        wanted = target;
        InfinoStorageIdentity.storageChanged();
        if (conn != null) {
            connect();
        }
    }

    /** Take {@code bytes} as the node's connection memory budget (see {@link InfinoPlugin#MEMORY_BUDGET}), at boot, before the first open; 0 for no bound. */
    static void memoryBudgetBytes(long bytes) {
        memoryBudgetBytes = bytes;
    }

    /** Take {@code bytes} as the decoded columns the engine keeps (see {@link InfinoPlugin#COLUMN_CACHE_SIZE}), at boot, before the bridge is loaded; 0 for none. */
    static void columnCacheBytes(long bytes) {
        columnCacheBytes = bytes;
    }

    /** The decoded columns the bridge is sized to keep when it loads ({@link #columnCacheBytes(long)}), in bytes. */
    static long columnCacheBytes() {
        return columnCacheBytes;
    }

    /**
     * Size the engine's decoded-column cache to {@code bytes}, on a bridge just loaded. The engine builds it once, at
     * the first call that names a table, so a bridge that has already built it keeps another size than the node's
     * setting: that fails the node's start rather than serve with it.
     */
    static void sizeColumnCache(InfinoLib loaded, long bytes) {
        if (loaded.infino_set_decoded_column_cache_bytes(bytes) == 0) {
            throw new IllegalStateException(
                "[infino] the engine's decoded-column cache was built before the node sized it to "
                    + new ByteSizeValue(bytes)
                    + " (["
                    + InfinoPlugin.COLUMN_CACHE_SIZE_KEY
                    + "])"
            );
        }
    }

    /** Take {@code dir} as the plugin's own directory, at boot, before the bridge is loaded; null for none. */
    static void pluginDir(Path dir) {
        pluginDir = dir;
    }

    /** The bridge to load, and how it was chosen, for the node's log. */
    record Bridge(String path, String source) {}

    /**
     * The bridge to load: the one {@code -Dinfino.lib} names; else, on Linux,
     * the one the plugin's zip bundles for the machine's arch
     * ({@code native/linux-<arch>/libinfino_capi.so} in the plugin's directory),
     * when it is there; else the bare name, which resolves only on
     * {@code java.library.path}.
     */
    static Bridge bridge(String property, Path pluginDir, String osName, String osArch) {
        if (property != null && !property.isEmpty()) {
            return new Bridge(property, "-Dinfino.lib");
        }
        String arch = linuxArch(osName, osArch);
        if (pluginDir != null && arch != null) {
            Path bundled = pluginDir.resolve("native").resolve("linux-" + arch).resolve(LIB_NAME);
            if (Files.isRegularFile(bundled)) {
                return new Bridge(bundled.toString(), "bundled with the plugin for linux-" + arch);
            }
        }
        return new Bridge(
            LIB_NAME,
            "on java.library.path: -Dinfino.lib is unset and the plugin bundles no bridge for " + osName + " on " + osArch
        );
    }

    /** The arch a bundled bridge is named by, for a JVM's {@code os.name} and {@code os.arch}; null for none. */
    static String linuxArch(String osName, String osArch) {
        if (osName == null || osArch == null || !osName.toLowerCase(Locale.ROOT).startsWith("linux")) {
            return null;
        }
        return switch (osArch.toLowerCase(Locale.ROOT)) {
            case "amd64", "x86_64" -> "x86_64";
            case "aarch64", "arm64" -> "aarch64";
            default -> null;
        };
    }

    /** Take {@code dir} as the node's cache directory, at boot, before the first open; null for none. */
    static void cacheDir(String dir) {
        cacheDir = dir;
    }

    /** Take {@code bytes} as the most each table's disk cache keeps, at boot, before the first open; 0 for the engine's default. */
    static void cacheBudgetBytes(long bytes) {
        cacheBudgetBytes = bytes;
    }

    /** The target the node is configured for. */
    static Target target() {
        return wanted;
    }

    /** Take {@code configured} as the databases the node knows besides its own ({@link InfinoPlugin#DATABASE_URI}), by name, at boot. */
    static void databases(Map<String, Database> configured) {
        databases = Map.copyOf(configured);
    }

    /**
     * Why an index cannot keep its table in the database {@code name} on this
     * node, or null when it can: on the node's own storage, the database must
     * be configured with storage of its own; on the hosted service, it is the
     * database of that name on the node's service, must be configured on the
     * node ({@code infino.databases.<name>}), so an index reaches only the
     * databases the node's operator listed and not every one the node's key
     * reaches, and must not be the node's own database.
     */
    static String databaseRefusal(String name) {
        return databaseRefusal(name, wanted);
    }

    /** {@link #databaseRefusal(String)} on a node configured for {@code node}. */
    static String databaseRefusal(String name, Target node) {
        try {
            databaseTarget(name, node);
            return null;
        } catch (InfinoException e) {
            return e.getMessage();
        }
    }

    /** What a connection to the database {@code name} is opened to; throws when the node cannot open one ({@link #databaseRefusal}). */
    static Target databaseTarget(String name) {
        return databaseTarget(name, wanted);
    }

    private static Target databaseTarget(String name, Target node) {
        Database database = databases.get(name);
        if (node.hosted()) {
            if (database != null && database.uri() != null) {
                throw new InfinoException(
                    "[infino] database ["
                        + name
                        + "] is configured with storage of its own (["
                        + InfinoPlugin.DATABASE_URI.getConcreteSettingForNamespace(name).getKey()
                        + "]), but the node's tables are on the hosted service: a database is kept where the node keeps its own tables"
                );
            }
            if (database == null) {
                throw new InfinoException(
                    "[infino] database ["
                        + name
                        + "] is not configured on this node: add ["
                        + InfinoPlugin.DATABASE_API_KEY.getConcreteSettingForNamespace(name).getKey()
                        + "] to the keystore of every node, with a key of the database's own"
                );
            }
            String key = database.apiKey() != null ? database.apiKey() : node.apiKey();
            Target target = Target.hosted(node.service(), name, key);
            if (target.uri().equals(node.uri())) {
                throw new InfinoException("[infino] database [" + name + "] is the node's own database on the hosted service, so it keeps no table apart from the node's");
            }
            return target;
        }
        if (database == null || database.uri() == null) {
            throw new InfinoException(
                "[infino] database ["
                    + name
                    + "] is not configured on this node: set ["
                    + InfinoPlugin.DATABASE_URI.getConcreteSettingForNamespace(name).getKey()
                    + "] to its storage, the same on every node"
            );
        }
        return new Target(database.uri(), null, false, "database " + name + " (" + database.uri() + ")");
    }

    /**
     * Where the connection to the database {@code name} caches what it reads:
     * a directory of its own beside the node's, never the node's or another
     * database's, since two storages may hold files under the same paths and
     * a shared cache would answer one database's reads with the other's
     * blocks. Null when the node caches nothing.
     */
    static String databaseCacheDir(String name) {
        return cacheDir == null
            ? null
            : cacheDir + "-databases" + PathUtils.getDefaultFileSystem().getSeparator() + name;
    }

    /**
     * The connection to the database {@code name}, opened on first use with
     * its own memory budget and cache directory. Like the node's own, a
     * connection is never closed while the node runs: a call in flight may
     * hold it.
     */
    private static Pointer databaseConn(String name) {
        Pointer p = DATABASE_CONNS.get(name);
        if (p != null) {
            return p;
        }
        synchronized (InfinoNative.class) {
            p = DATABASE_CONNS.get(name);
            if (p != null) {
                return p;
            }
            Target target = databaseTarget(name);
            Database database = databases.get(name);
            InfinoLib loaded = lib();
            loaded.infino_set_cache_budget_bytes(cacheBudgetBytes);
            loaded.infino_set_memory_budget_bytes(database == null ? memoryBudgetBytes : database.memoryBudgetBytes());
            try {
                p = loaded.infino_open_with(target.uri(), target.apiKey(), target.hosted() ? null : databaseCacheDir(name));
            } finally {
                loaded.infino_set_memory_budget_bytes(memoryBudgetBytes);
            }
            if (p == null) {
                throw openFailure(loaded, target);
            }
            log.info("[infino] the tables of database [{}] are served from {}", name, target.name());
            DATABASE_CONNS.put(name, p);
            return p;
        }
    }

    /**
     * Note which database {@code table} lives in, from the settings of the
     * index it backs ({@link InfinoPlugin#INFINO_DATABASE}). Only the settings
     * of an index that exists say so: a create's request and templates
     * (which carry no UUID yet) may still be refused, and an index that was
     * not free to take its table ({@link InfinoPlugin#INFINO_TABLE_CLAIMED})
     * is never served from it. Nor do the settings of an index created
     * before the one the table was last noted for: only one live index at a
     * time is free to take a table's name, so that one was deleted, and its
     * settings (which a late shard delete reads) never move the table away
     * from the live index's database. When the table's name moves to another
     * database, what the node keeps of the table by name is forgotten.
     */
    private static void noteDatabase(String table, Settings indexSettings) {
        String uuid = indexSettings.get(IndexMetadata.SETTING_INDEX_UUID);
        if (uuid == null || !InfinoPlugin.INFINO_TABLE_CLAIMED.get(indexSettings)) {
            return;
        }
        String database = InfinoPlugin.INFINO_DATABASE.get(indexSettings);
        Route noted = new Route(database, uuid, indexSettings.getAsLong(IndexMetadata.SETTING_CREATION_DATE, -1L));
        if (noted.equals(TABLE_DATABASES.get(table)) && (database.isEmpty() || anyDatabase)) {
            return;
        }
        Route[] before = new Route[1];
        Route now = TABLE_DATABASES.compute(table, (t, held) -> {
            before[0] = held;
            return held != null && !held.uuid().equals(uuid) && noted.created() < held.created() ? held : noted;
        });
        if (now != noted) {
            return;
        }
        if (!database.isEmpty()) {
            anyDatabase = true;
        }
        if (before[0] != null && !before[0].database().equals(database)) {
            // Two databases may each hold a table of this name, and what is kept
            // here is kept by name: nothing read from the other database's table
            // may answer for this one.
            READ_WITHOUT.remove(table);
            forgetColumns(table);
            SOURCES.invalidateAll();
            WRITTEN.remove(table);
            InfinoRequestCache.changed(table);
        }
    }

    /** For tests: forget which database each table lives in, as a node that has named none apart from its own. */
    static void forgetDatabases() {
        TABLE_DATABASES.clear();
        anyDatabase = false;
    }

    /** The database {@code table} lives in, as {@link #noteDatabase} last noted it: {@link #NODE_DATABASE} for the node's own. */
    static String databaseOf(String table) {
        Route route = TABLE_DATABASES.get(table);
        return route == null ? NODE_DATABASE : route.database();
    }

    /**
     * The connection a read of {@code table} goes through: that of its
     * database ({@link #homeOf}), or for a table the account's row limit
     * keeps from being created, the one an empty table stands in for it on
     * ({@link #emptyConn}). After {@link #init}.
     */
    private static Pointer connFor(String table) {
        return absent(table) ? emptyConn() : homeOf(table);
    }

    /**
     * Whether {@code table} does not exist, and the account's row limit
     * refused to create it when this node last declared it: it has no rows,
     * and is read as an empty table of its index's mapping.
     */
    static boolean absent(String table) {
        ReadWithout without = READ_WITHOUT.get(table);
        return without != null && without.lacking().absent();
    }

    /**
     * The connection to this process's memory that holds an empty table for
     * each {@link #absent} one, declared from the same mapping, so every read
     * the plugin makes of a table answers as an empty index does. No write
     * goes through it ({@link #homeOf}). Opened on first use and kept, as a
     * database's is.
     */
    private static Pointer emptyConn() {
        Pointer p = emptyConn;
        if (p != null) {
            return p;
        }
        synchronized (InfinoNative.class) {
            if (emptyConn == null) {
                InfinoLib loaded = lib();
                p = loaded.infino_open_with(EMPTY_URI, null, null);
                if (p == null) {
                    throw openFailure(loaded, new Target(EMPTY_URI, null, false, EMPTY_URI));
                }
                emptyConn = p;
            }
            return emptyConn;
        }
    }

    /**
     * The connection every write to {@code table}, its declaration and its
     * drop go through: its database's, else the node's own. After {@link #init}.
     */
    private static Pointer homeOf(String table) {
        if (!anyDatabase) {
            return conn;
        }
        return connOf(databaseOf(table));
    }

    /** The connection of the database {@code database} ({@link #NODE_DATABASE} for the node's own). After {@link #init}. */
    private static Pointer connOf(String database) {
        return database.isEmpty() ? conn : databaseConn(database);
    }

    /**
     * The connection a statement goes through: that of the database the
     * tables it names live in ({@link #databaseOfAll}). The engine resolves a
     * statement's tables in the catalog of the connection that runs it, so a
     * statement runs in one database. After {@link #init}.
     */
    private static Pointer connForSql(String sql) {
        if (!anyDatabase && READ_WITHOUT.isEmpty()) {
            return conn;
        }
        return connForAll(statementTables(sql));
    }

    /**
     * The connection a statement over {@code tables} goes through. One that
     * reads an {@link #absent} table reads only such tables: a caller that
     * reads several leaves the absent ones out while another has rows to give
     * ({@link #present}).
     */
    private static Pointer connForAll(Collection<String> tables) {
        if (tables.stream().anyMatch(InfinoNative::absent)) {
            return emptyConn();
        }
        return anyDatabase ? connOf(databaseOfAll(tables)) : conn;
    }

    /**
     * {@link #connForAll}, for a caller's statement over the views of
     * {@code tables}: one that reads an {@link #absent} table beside another
     * is refused, as no one connection holds both.
     */
    private static Pointer connForViews(Collection<String> tables) {
        List<String> missing = tables.stream().filter(InfinoNative::absent).toList();
        if (!missing.isEmpty() && missing.size() < tables.size()) {
            throw new InfinoException(
                "[infino] a statement over several indices is not served while the account's row limit keeps the tables "
                    + missing
                    + " from being created; delete rows to free space, or read the indices apart",
                RestStatus.TOO_MANY_REQUESTS
            );
        }
        return connForAll(tables);
    }

    /**
     * Those of {@code items} a statement over all their tables reads: the ones
     * whose table exists, or every one when none does. An {@link #absent}
     * table adds no row to such a statement, and is on another connection than
     * the rest.
     */
    static <T> List<T> present(List<T> items, Function<T, String> tableOf) {
        List<T> out = items.stream().filter(item -> !absent(tableOf.apply(item))).toList();
        return out.isEmpty() ? items : out;
    }

    /** The names {@code sql} reads relations by, as the bridge parses it (see {@link InfinoLib#infino_sql_tables}). */
    static List<String> statementTables(String sql) {
        Object listed = object(takeOrThrow(lib().infino_sql_tables(sql))).get("tables");
        List<String> out = new ArrayList<>();
        if (listed instanceof List<?> names) {
            for (Object name : names) {
                out.add(String.valueOf(name));
            }
        }
        return out;
    }

    /**
     * The one database the tables among {@code names} live in: the node's own
     * when none of them is a table an index has named here (a name may be a
     * {@code WITH} name, or a table of the node's own such as the registry's).
     * Tables of two databases are refused (400): a statement runs in one.
     */
    static String databaseOfAll(Collection<String> names) {
        String found = null;
        String first = null;
        for (String name : names) {
            Route route = TABLE_DATABASES.get(name);
            if (route == null) {
                continue;
            }
            String database = route.database();
            if (found == null) {
                found = database;
                first = name;
            } else if (!found.equals(database)) {
                throw new InfinoException(
                    "[infino] one statement over tables ["
                        + first
                        + "] and ["
                        + name
                        + "] is not served: they are in different databases ("
                        + describeDatabase(found)
                        + " and "
                        + describeDatabase(database)
                        + "), and a statement reads one database; read the indices of each database apart",
                    RestStatus.BAD_REQUEST
                );
            }
        }
        return found == null ? NODE_DATABASE : found;
    }

    /** A database as a message names it. */
    private static String describeDatabase(String database) {
        return database.isEmpty() ? "the node's own" : "[" + database + "]";
    }

    /** Why the node's storage check failed, and whether the failure will not pass on its own. */
    record StorageFailure(String reason, boolean permanent) {}

    /**
     * Open the storage the node is configured for and check once that the
     * node can use it, as the node starts. Opening the node's own storage
     * reads nothing, so a store it cannot use would otherwise fail each table
     * operation on its own, the security plugin's index first, and the node
     * would never become ready with nothing in its log naming the cause.
     *
     * <p>Waits at most {@link #STORAGE_CHECK_TIMEOUT}. On a failure it logs one
     * ERROR naming the storage, the reason and what to check. It stops the node
     * (throws) only for a failure that will not pass on its own: the key was
     * refused, the storage refused the node's credentials or its user. On any
     * other failure (a timeout, a 5xx, a dropped connection) the node keeps
     * starting and each index tries the storage again when it is used. While
     * a hosted open that outlived the wait is still running, it holds the lock
     * {@link #init} opens under, so an index's {@code init()} waits for that
     * open to return (up to the client's read timeout) rather than trying
     * again at once. A node in memory has nothing to check.
     *
     * <p>The bridge library is loaded here, on the starting thread, before the
     * check: a library that cannot be loaded (a wrong {@code -Dinfino.lib})
     * stops the node with the loader's own error, as an {@link Error} raised
     * on the check's thread does.
     *
     * @return the ERROR it logged and the node did not stop for; null when the storage is usable
     */
    static String checkStorage() {
        return checkStorage(STORAGE_CHECK_TIMEOUT);
    }

    static String checkStorage(TimeValue timeout) {
        lib();
        Target target = wanted;
        if (inMemory(target)) {
            return null;
        }
        StorageFailure failure = within(timeout, () -> probeStorage(target));
        if (failure == null) {
            log.info("[infino] the storage at {} is usable", scrubbed(target, target.name()));
            return null;
        }
        String message = unusableStorage(target, failure);
        log.error(message);
        if (failure.permanent()) {
            throw new IllegalStateException(message);
        }
        return message;
    }

    /**
     * Run {@code check} on a thread of its own and wait at most {@code timeout}
     * for it: the hosted open and a store's own retries can take minutes, and
     * the node's start should not. A check still running is left to finish.
     * An {@link Error} the check raised (a library that does not link, say) is
     * thrown again here: no retry fixes it, so it stops the node.
     */
    private static StorageFailure within(TimeValue timeout, Callable<StorageFailure> check) {
        FutureTask<StorageFailure> task = new FutureTask<>(check);
        Thread thread = new Thread(task, "infino-storage-check");
        thread.setDaemon(true);
        thread.start();
        try {
            return task.get(timeout.millis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return new StorageFailure("it did not answer within " + timeout, false);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new StorageFailure("the check was interrupted", false);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Error error) {
                throw error;
            }
            return new StorageFailure(String.valueOf(e.getCause()), false);
        }
    }

    /**
     * Open {@code target} and, for the node's own storage, run the bridge's
     * check of it. For a hosted account the open is the check: it lists the
     * database's tables before it hands the connection back.
     */
    private static StorageFailure probeStorage(Target target) {
        try {
            connect();
        } catch (InfinoException e) {
            String opening = "cannot open " + target.name() + ": ";
            String why = e.getMessage().startsWith(opening) ? e.getMessage().substring(opening.length()) : e.getMessage();
            return new StorageFailure(why, refused(e.status()));
        }
        if (target.hosted()) {
            return null;
        }
        InfinoLib loaded = lib();
        return storageFailure(take(loaded, loaded.infino_check_storage(conn)));
    }

    /**
     * The failure in the bridge's answer to {@code infino_check_storage}: none
     * for "", the reason for {@code {"error", "permanent"}}. No answer at all
     * (the bridge failed) is a failure too, though not one that stops the node.
     */
    static StorageFailure storageFailure(String answer) {
        if (answer == null) {
            return new StorageFailure("the bridge returned no answer", false);
        }
        if (answer.isEmpty()) {
            return null;
        }
        Map<String, Object> error = object(answer);
        Object reason = error.get("error");
        return new StorageFailure(reason == null ? answer : reason.toString(), Boolean.TRUE.equals(error.get("permanent")));
    }

    /** Whether the service refused the key: it will not take it however often it is sent. */
    private static boolean refused(RestStatus status) {
        return status == RestStatus.UNAUTHORIZED || status == RestStatus.FORBIDDEN;
    }

    /**
     * The message the node logs when it cannot use its storage: the storage,
     * the reason, what to check for its kind, and whether the node stops.
     * Never shows a user or password in a URI, or the key.
     */
    static String unusableStorage(Target target, StorageFailure failure) {
        String then = failure.permanent()
            ? " The node stops: every Infino-backed index it serves, the security plugin's included, lives there."
            : " The node keeps starting, and each index tries the storage again when it is used,"
                + " after any open still in progress returns.";
        return scrubbed(
            target,
            "[infino] this node cannot use its storage at "
                + target.name()
                + ": "
                + failure.reason()
                + ". "
                + storageHint(target, failure)
                + then
        );
    }

    /** What to check for a storage of {@code target}'s kind that failed with {@code failure}. */
    static String storageHint(Target target, StorageFailure failure) {
        String uri = target.uri();
        if (target.hosted()) {
            if (failure.permanent()) {
                return "The service refused the key. A key belongs to one platform URL: check that "
                    + InfinoPlugin.PLATFORM_URL.getKey()
                    + " is the one the key was made on.";
            }
            return "Check that the node can reach the service.";
        }
        if (uri.startsWith("s3://")) {
            return "Check the node's AWS credentials and that they may list the bucket. On Docker on EC2 with an instance role, "
                + "set the instance metadata hop limit to 2: at 1 the container gets no credentials.";
        }
        if (local(uri)) {
            return "Check that the directory exists and that the user the node runs as may read and write it.";
        }
        return "Check the node's credentials for this storage and that they may list it.";
    }

    /** Whether {@code target} is a catalog in the node's own memory. */
    static boolean inMemory(Target target) {
        return !target.hosted() && MEMORY_URIS.contains(target.uri());
    }

    /** Whether {@code uri} names local storage: {@code file://}, or a path with no scheme. */
    private static boolean local(String uri) {
        return uri.startsWith(FILE_SCHEME) || (!uri.contains(SCHEME_END) && !MEMORY_URIS.contains(uri));
    }

    /** {@code text} without any user or password a URI in it carries, or {@code target}'s key. */
    static String scrubbed(Target target, String text) {
        String out = URI_USER.matcher(text).replaceAll(Matcher.quoteReplacement("://" + HIDDEN + "@"));
        String key = target.apiKey();
        return key == null || key.isEmpty() ? out : out.replace(key, HIDDEN);
    }

    /** Whether the tables are served from the hosted service rather than the node's own storage. */
    public static boolean hosted() {
        return wanted.hosted();
    }

    /** Take {@code window} as how long a hosted read may trail a write, at boot. */
    static void readWindow(TimeValue window) {
        readWindowNanos = window.nanos();
    }

    /** How long a hosted read may trail a write, in nanoseconds ({@link InfinoPlugin#PLATFORM_READ_WINDOW}). */
    static long readWindowNanos() {
        return readWindowNanos;
    }

    /**
     * Note a write to {@code name}. On the hosted service a read may be
     * answered from a snapshot taken before it, for up to the read window.
     * Over the node's own storage a refresh moves every node's view of the
     * table to its latest commit instead ({@link InfinoViewRefresh}).
     */
    private static void wrote(String name) {
        if (hosted() && readWindowNanos > 0) {
            wrote(name, System.nanoTime());
        }
    }

    /**
     * Note a write to {@code name} that completed at {@code at}. Of two
     * writes noted at once, the later stays, whichever is noted last, so a
     * wait never ends before the later one is visible.
     */
    static void wrote(String name, long at) {
        WRITTEN.merge(name, at, (a, b) -> b - a > 0 ? b : a);
    }

    /**
     * Wait until every read of {@code name} sees what this node has written
     * to it: until the read window has passed since its last write. Returns
     * at once when the window has passed, or the table is not hosted, or
     * this node has not written it. What a refresh waits on, so that a
     * search after it ({@code refresh=true}, {@code wait_for}) finds the
     * writes it covered. An interrupt does not cut the wait short, as the
     * writes would then be released unseen; it is kept for the caller.
     */
    public static void awaitVisible(String name) {
        Long at = WRITTEN.get(name);
        if (at == null) {
            return;
        }
        boolean interrupted = false;
        long left;
        while ((left = untilVisible(at, readWindowNanos, System.nanoTime())) > 0) {
            try {
                TimeUnit.NANOSECONDS.sleep(left);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        WRITTEN.remove(name, at);
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Move this node's view of each of {@code names} to the table's latest
     * commit: a read of each table's pointer, and of its new manifest when it
     * moved. A node reads another node's commit under the engine's staleness
     * bound, up to its window after the commit; a refresh asks every node
     * that answers searches of the tables for this ({@link InfinoViewRefresh}),
     * so the search after it finds the writes. The bridge reads the pointers
     * side by side: a refresh of every index costs about what a few pointer
     * reads do, not one read per table in turn. Nothing to do on the hosted
     * service, which {@link #awaitVisible} waits on instead. How many tables'
     * pointers could not be read, which leaves their views where they were.
     */
    static int refreshViews(Collection<String> names) {
        if (hosted() || names.isEmpty()) {
            return 0;
        }
        init();
        // Each database is a connection of its own; most nodes have one.
        Map<Pointer, List<String>> byConn = new LinkedHashMap<>();
        for (String name : names) {
            byConn.computeIfAbsent(connFor(name), c -> new ArrayList<>()).add(name);
        }
        int unread = 0;
        for (Map.Entry<Pointer, List<String>> conn : byConn.entrySet()) {
            String[] tables = conn.getValue().toArray(String[]::new);
            int failed = lib.infino_refresh_views(conn.getKey(), tables, tables.length);
            unread += failed < 0 ? tables.length : failed;
        }
        return unread;
    }

    /** Nanoseconds from {@code now} until a write at {@code writtenAt} is visible to every read; zero or less once it is. */
    static long untilVisible(long writtenAt, long window, long now) {
        return writtenAt + window - now;
    }

    /** The hosted database the node is on: its URI's last segment. */
    static String hostedDatabase() {
        String uri = wanted.uri() == null ? "" : wanted.uri().replaceAll("/+$", "");
        int query = uri.indexOf('?');
        if (query >= 0) {
            uri = uri.substring(0, query);
        }
        return uri.substring(uri.lastIndexOf('/') + 1);
    }

    /**
     * The hosted database a call of the API over tables in {@code database}
     * is answered by: the node's own ({@link #hostedDatabase()}) for
     * {@code ""}, else the database of that name on the node's service.
     */
    static String hostedDatabase(String database) {
        return database.isEmpty() ? hostedDatabase() : database;
    }

    /** How the tables are served, for a status report. */
    static String serving() {
        return wanted.name();
    }

    /**
     * Ask the hosted service at {@code baseUrl} for a trial account, with
     * {@code database} as its first database: the service's response. A
     * refusal is thrown with the service's status and message.
     */
    static Map<String, Object> trial(String baseUrl, String database) {
        InfinoLib loaded = lib();
        String out = take(loaded, loaded.infino_trial(baseUrl, database));
        if (out == null) {
            throw new InfinoException("the trial call returned nothing");
        }
        Map<String, Object> response = object(out);
        if (response.containsKey("error")) {
            throw new InfinoException(String.valueOf(response.get("error")), statusOf(response));
        }
        return response;
    }

    /** What the hosted service answered a call of its API: the HTTP status and the body as it wrote it. */
    record HostedAnswer(int status, String body) {}

    /**
     * Send one call of the hosted service's API to the hosted database the
     * tables it reads live in ({@code database}, {@code ""} for the node's
     * own; see {@link #hostedTarget}): {@code method} to
     * {@code /v1/<op>/<database>}, {@code query} as its query string (null
     * for none), {@code body} as its JSON body (null for none), waiting up to
     * {@code timeoutSecs}. Any answer the service gave comes back, a refusal
     * included; a call no answer came for throws 503. A node not on the
     * hosted service has no such API: 400.
     */
    static HostedAnswer hostedCall(String database, String method, String op, Map<String, String> query, String body, long timeoutSecs) {
        Target target = hostedTarget(wanted, database, op);
        InfinoLib loaded = lib();
        String params = null;
        if (query != null && !query.isEmpty()) {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.map(query);
                params = BytesReference.bytes(b).utf8ToString();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        String out = take(loaded, loaded.infino_hosted_call(target.uri(), target.apiKey(), method, op, params, body, timeoutSecs));
        if (out == null) {
            throw new InfinoException("the hosted call returned nothing");
        }
        Map<String, Object> answer = object(out);
        if (answer.containsKey("error")) {
            throw new InfinoException(String.valueOf(answer.get("error")), statusOf(answer));
        }
        return new HostedAnswer(((Number) answer.get("status")).intValue(), String.valueOf(answer.get("body")));
    }

    /**
     * Where a call of the hosted service's API over tables in
     * {@code database} goes, on a node configured for {@code node}: the
     * node's own database, with the node's key, for {@code ""}; else the
     * database of that name on the node's service, with the database's own
     * key when it has one ({@link #databaseTarget}), as every other call on
     * its tables goes. A node not on the hosted service has no such API: 400.
     */
    static Target hostedTarget(Target node, String database, String op) {
        if (!node.hosted()) {
            throw new InfinoException(
                "[infino] [" + op + "] is answered by Infino Cloud, and this node keeps its tables in storage of its own",
                RestStatus.BAD_REQUEST
            );
        }
        return database.isEmpty() ? node : databaseTarget(database, node);
    }

    /**
     * Open {@code database} on the hosted service with {@code apiKey} once and
     * close it again: a key the service refuses fails here, with its status.
     */
    static void probe(String baseUrl, String database, String apiKey) {
        InfinoLib loaded = lib();
        String uri = InfinoAccount.baseUrl(baseUrl) + "/" + database;
        Pointer p = loaded.infino_open_with(uri, apiKey, null);
        if (p == null) {
            throw openFailure(loaded, new Target(uri, apiKey, true, baseUrl + " database " + database));
        }
        loaded.infino_close(p);
    }

    /** The HTTP status an error object carries, else an internal error. */
    private static RestStatus statusOf(Map<String, Object> error) {
        return statusOf(error, RestStatus.INTERNAL_SERVER_ERROR);
    }

    /** The status an error object carries, else {@code fallback}. */
    private static RestStatus statusOf(Map<String, Object> error, RestStatus fallback) {
        Object status = error.get("status");
        RestStatus known = status instanceof Number n ? RestStatus.fromCode(n.intValue()) : null;
        return known == null ? fallback : known;
    }

    /**
     * The Infino table of an index: the one named by {@code index.infino.table}
     * when set, else the index name. Named by the index and not by its UUID,
     * so an index that comes back on a fresh node (see {@link InfinoRegistry})
     * finds the rows its predecessor wrote; an index deleted on purpose drops
     * its table, so a recreated one starts empty.
     */
    public static String tableFor(Index index, Settings indexSettings) {
        return tableFor(index.getName(), indexSettings);
    }

    /** The Infino table of an index of this name and these settings, as {@link #tableFor(Index, Settings)} names it. */
    public static String tableFor(String indexName, Settings indexSettings) {
        String table = InfinoPlugin.INFINO_TABLE.get(indexSettings);
        if (table.isEmpty()) {
            table = tableFor(indexName);
            // A shard's table adds to this name, so only an index served from one table can land on the registry's.
            if (InfinoTables.oneTable(indexSettings)) {
                table = unreserved(table);
            }
        }
        // Every call on the table goes through the connection of its database,
        // and every table the plugin uses for an index is named here first.
        noteDatabase(table, indexSettings);
        return table;
    }

    /**
     * The name an index of this name takes its tables' names from when none
     * is named explicitly: the stem of its shards' tables (see
     * {@link InfinoTables#tablesOf}), and the name of its one table unless
     * that is reserved ({@link #unreserved}).
     */
    public static String tableFor(String indexName) {
        // An index name may carry characters a table name may not (the security
        // plugin's and Dashboards' own indices start with a dot); each becomes '_'.
        // Index names are lower case already, as the engine's SQL layer folds them.
        StringBuilder table = new StringBuilder(TABLE_PREFIX);
        indexName.codePoints().map(c -> inTableName(c) ? c : '_').forEach(table::appendCodePoint);
        return table.toString();
    }

    /** Whether the engine takes {@code c} in a table name. */
    private static boolean inTableName(int c) {
        return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-';
    }

    /**
     * {@code table}, unless it is the registry's ({@link InfinoRegistry#TABLE}),
     * which the index named {@code index} would take: that index is served
     * from the same name with {@code -} after the prefix instead. OpenSearch
     * refuses an index name that starts with {@code -}, and every other
     * character a table name may not hold becomes {@code _}, so no other
     * index name maps to it, while every other index keeps its table.
     */
    static String unreserved(String table) {
        return InfinoRegistry.TABLE.equals(table) ? TABLE_PREFIX + RESERVED_ESCAPE + table.substring(TABLE_PREFIX.length()) : table;
    }

    /** What the table of an index whose name maps to a reserved table carries after the prefix: a character no index name starts with. */
    private static final String RESERVED_ESCAPE = "-";
    /** Every table behind an index starts with this, so the registry and the tables of other users of a database stay apart. */
    private static final String TABLE_PREFIX = "os_";

    /** Whether the table name came from {@code index.infino.table}, in which case deleting the index leaves it. */
    public static boolean tableIsExplicit(Settings indexSettings) {
        return !InfinoPlugin.INFINO_TABLE.get(indexSettings).isEmpty();
    }

    private static String take(Pointer p) {
        return take(lib, p);
    }

    private static String take(InfinoLib loaded, Pointer p) {
        if (p == null) {
            return null;
        }
        String s = p.getString(0, "UTF-8");
        loaded.infino_free_string(p);
        return s;
    }

    private static String takeOrThrow(Pointer p) {
        return takeOrThrow(p, RestStatus.INTERNAL_SERVER_ERROR);
    }

    /** The bridge's answer; an error object is thrown with its status, else {@code fallback}. */
    private static String takeOrThrow(Pointer p, RestStatus fallback) {
        String s = take(p);
        if (s == null) {
            throw new InfinoException("the bridge returned null", fallback);
        }
        if (s.startsWith("{\"error\"")) {
            Map<String, Object> error = object(s);
            Object message = error.get("error");
            throw InfinoException.of(message == null ? s : message.toString(), error, fallback);
        }
        return s;
    }

    // ---- JSON ----

    @SuppressWarnings("unchecked")
    static Map<String, Object> object(String json) {
        try (XContentParser parser = parser(json)) {
            return parser.map();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> rows(String json) {
        List<Object> list = array(json);
        List<Map<String, Object>> out = new ArrayList<>(list.size());
        for (Object o : list) {
            out.add((Map<String, Object>) o);
        }
        return out;
    }

    static List<Object> array(String json) {
        try (XContentParser parser = parser(json)) {
            return parser.list();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static XContentParser parser(String json) throws IOException {
        return JsonXContent.jsonXContent.createParser(
            NamedXContentRegistry.EMPTY,
            DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
            json
        );
    }

    // ---- schema ----

    /** Create the table from a mapping, or add the mapped fields it lacks, under the default BM25 similarity. */
    public static void ensureTable(String name, String mappingJson) {
        ensureTable(name, mappingJson, true);
    }

    /**
     * Create the table from a mapping, or add the mapped fields it lacks.
     * {@code defaultBm25} is whether the index's default similarity is the
     * default BM25 ({@link Mapping}).
     */
    public static void ensureTable(String name, String mappingJson, boolean defaultBm25) {
        ensureTable(name, mappingJson, defaultBm25, false);
    }

    /**
     * Why an index in {@code database} with this mapping cannot be attached
     * to table {@code name} ({@link InfinoPlugin#INFINO_ATTACHED}), or null
     * when it can: the table is missing, is one the plugin wrote, or
     * disagrees with the mapping. Asked when the index is created, so the
     * request is answered with the reason; nothing is declared and nothing
     * changes. Null too when the table could not be read at all, which says
     * nothing about it: the index's shard declares the table when it starts
     * and reports what it finds then.
     */
    public static String attachRefusal(String database, String name, String mappingJson) {
        init();
        try {
            Object refused = object(takeOrThrow(lib.infino_attach_check(connOf(database), name, mappingJson))).get("refused");
            return refused == null ? null : refused.toString();
        } catch (InfinoException e) {
            log.warn("[infino] table {} could not be read to check an attach to it: {}", name, e.getMessage());
            return null;
        }
    }

    /**
     * As {@link #ensureTable(String, String, boolean)}, or for an
     * {@code attached} index ({@link InfinoPlugin#INFINO_ATTACHED}) declare
     * the table it reads without creating or changing it: a missing table,
     * or a mapped field the table has no column for, is refused.
     *
     * <p>A table is not made from a mapping whose analyzers it cannot serve
     * ({@link InfinoTables#REFUSED_ANALYSIS}): an
     * {@link IllegalArgumentException} with the reason. A text field an
     * existing table indexes with {@code standard}, though the mapping lists
     * it for another engine analyzer, came from a release that did not read
     * its analyzer: the bridge names it as {@code kept}, and it is queried as
     * that release queried it, not as one of {@link #patternFields}.
     *
     * <p>A table the account's row limit keeps from being created, or from
     * gaining the columns it lacks, is refused with what it is left without
     * ({@link InfinoException#lacking}).
     */
    public static void ensureTable(String name, String mappingJson, boolean defaultBm25, boolean attached) {
        init();
        // A table already read without what the limit refuses it: refused again, nothing of it has changed.
        ReadWithout without = READ_WITHOUT.get(name);
        boolean again = without != null && without.mappingJson().equals(mappingJson);
        if (!again) {
            forgetColumns(name);
            InfinoRequestCache.changed(name);
        }
        Map<String, Object> declared;
        InfinoException limit = null;
        try {
            declared = object(
                takeOrThrow(attached ? lib.infino_attach_table(homeOf(name), name, mappingJson) : lib.infino_ensure_table(homeOf(name), name, mappingJson))
            );
            limit = atRowLimit(declared);
            if (limit == null) {
                READ_WITHOUT.remove(name);
            }
        } finally {
            if (limit == null) {
                InfinoRequestCache.changed(name);
                wrote(name);
            }
        }
        if (limit != null) {
            throw limit;
        }
        if (declared.get("refused") instanceof String why) {
            throw new IllegalArgumentException(why);
        }
        List<?> kept = declared.get("kept") instanceof List<?> fields ? fields : List.of();
        if (!kept.isEmpty()) {
            log.warn(
                "[infino] table {} was made by a release that indexed the fields {} with the standard analyzer, and keeps serving them so; reindex into a new index for the words their own analyzer makes",
                name,
                kept
            );
        }
        keepMapping(name, mappingJson, defaultBm25, kept);
    }

    /** The row limit's refusal in the bridge's answer to a declaration, or null when it says none. */
    private static InfinoException atRowLimit(Map<String, Object> declared) {
        if (!(declared.get("limit") instanceof String why)) {
            return null;
        }
        Set<String> fields = new HashSet<>();
        if (declared.get("lacks") instanceof List<?> lacks) {
            lacks.forEach(field -> fields.add(String.valueOf(field)));
        }
        List<?> kept = declared.get("kept") instanceof List<?> listed ? listed : List.of();
        return InfinoException.atRowLimit(why, new Lacking(Boolean.TRUE.equals(declared.get("absent")), Set.copyOf(fields), kept));
    }

    /**
     * Have reads of table {@code name} go on without what the account's row
     * limit just refused it, {@code lacking}: a table that does not exist is
     * read as an empty one of the mapping {@code mappingJson}
     * ({@link #emptyConn}), and a field the table has no column for as an
     * unmapped one, which no row has a value of. Neither hides a row: the
     * service was asked, and no document that holds the field, or is in the
     * table, was taken. Until a declaration of the table is not refused.
     */
    static void readWithout(String name, String mappingJson, boolean defaultBm25, Lacking lacking) {
        ReadWithout before = READ_WITHOUT.get(name);
        if (before != null && before.mappingJson().equals(mappingJson) && before.lacking().equals(lacking)) {
            return;
        }
        if (lacking.absent()) {
            Pointer empty = emptyConn();
            String declared = take(lib.infino_ensure_table(empty, name, mappingJson));
            if (declared == null || declared.startsWith("{\"error\"")) {
                // The empty table of an earlier index of this name, under another mapping.
                lib.infino_drop(empty, name);
                takeOrThrow(lib.infino_ensure_table(empty, name, mappingJson));
            }
        }
        READ_WITHOUT.put(name, new ReadWithout(mappingJson, Mapping.of(mappingJson, defaultBm25), lacking));
        keepMapping(name, lacking.absent() ? mappingJson : withoutFields(mappingJson, lacking.fields()), defaultBm25, lacking.kept());
        InfinoRequestCache.changed(name);
        log.warn(
            "[infino] the account's row limit keeps table {} from {}; searches answer without until rows are deleted",
            name,
            lacking.absent() ? "being created" : "gaining columns for " + lacking.fields()
        );
    }

    /** The mapping {@code mappingJson} without {@code fields}, by path, and without the aliases of any of them. */
    @SuppressWarnings("unchecked")
    static String withoutFields(String mappingJson, Set<String> fields) {
        Map<String, Object> mapping = object(mappingJson);
        if (mapping.get(PROPERTIES) instanceof Map<?, ?> properties) {
            removeFields((Map<String, Object>) properties, "", fields);
        }
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.map(mapping);
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static void removeFields(Map<String, Object> properties, String prefix, Set<String> fields) {
        properties.entrySet().removeIf(entry -> {
            String path = prefix + entry.getKey();
            if (!(entry.getValue() instanceof Map<?, ?> field)) {
                return false;
            }
            if (field.get(PROPERTIES) instanceof Map<?, ?> inner) {
                removeFields((Map<String, Object>) inner, path + ".", fields);
                return false;
            }
            return fields.contains(path) || ALIAS_TYPE.equals(field.get(TYPE)) && fields.contains(String.valueOf(field.get(ALIAS_PATH)));
        });
    }

    /**
     * The mapped type of {@code field} when {@code table} is read without its
     * column ({@link #readWithout}), directly, through a field alias, or as a
     * keyword multi-field of such a field; null when the table is not.
     */
    static String lackedType(String table, String field) {
        ReadWithout without = table == null || field == null ? null : READ_WITHOUT.get(table);
        if (without == null || maps(table, field) || !without.whole().paths().contains(field)) {
            return null;
        }
        if (without.whole().keywordFields().containsKey(field)) {
            return KEYWORD_TYPE;
        }
        return without.whole().types().get(without.whole().aliases().getOrDefault(field, field));
    }

    /**
     * The whole mapping of {@code table}'s index, the fields the table is read
     * without ({@link #readWithout}) included; null when none is kept. For what
     * is read from a document's source, which may hold any of them.
     */
    private static Mapping wholeMapping(String table) {
        ReadWithout without = READ_WITHOUT.get(table);
        return without == null ? MAPPINGS.get(table) : without.whole();
    }

    /** Whether {@code table}'s index maps {@code field}, whether or not the table has its column ({@link #wholeMapping}). */
    static boolean mapsInSource(String table, String field) {
        Mapping mapping = wholeMapping(table);
        return mapping == null || mapping.paths().contains(field);
    }

    /** {@link #keepMapping(String, String, boolean, List)}, with every field indexed as the mapping lists it. */
    static void keepMapping(String name, String mappingJson, boolean defaultBm25) {
        keepMapping(name, mappingJson, defaultBm25, List.of());
    }

    /**
     * Keep what {@code mappingJson} declares beyond the columns of table
     * {@code name} ({@link Mapping}), read under the index's default
     * similarity being the default BM25 when {@code defaultBm25}, and which
     * fields another analyzer than {@code standard} indexes: those it lists
     * but {@code kept}, which the table indexes with {@code standard}.
     */
    private static void keepMapping(String name, String mappingJson, boolean defaultBm25, List<?> kept) {
        MAPPINGS.put(name, Mapping.of(mappingJson, defaultBm25));
        Map<String, Object> declared = object(mappingJson);
        Map<String, InfinoPatternAnalyzer.Split> pattern = new HashMap<>();
        for (InfinoPatternAnalyzer.Split split : InfinoPatternAnalyzer.Split.values()) {
            if (declared.get(split.key) instanceof List<?> listed) {
                for (Object f : listed) {
                    if (!kept.contains(f)) {
                        pattern.put(String.valueOf(f), split);
                    }
                }
            }
        }
        PATTERNS.put(name, Map.copyOf(pattern));
        // A lookup while the table was declared cached its columns without what the mapping adds.
        forgetColumns(name);
    }

    /**
     * The index analyzer field {@code field} of {@code table} names in its
     * mapping; null when it names none, or no mapping has been declared yet.
     */
    static String analyzer(String table, String field) {
        Mapping mapping = table == null ? null : MAPPINGS.get(table);
        return mapping == null || field == null ? null : mapping.analyzers().get(field);
    }

    /**
     * The text fields of {@code table} indexed with the engine's {@code pattern}
     * or {@code split_by_non_alpha} analyzer ({@link InfinoPatternAnalyzer}),
     * each with its analyzer; empty for none.
     */
    static Map<String, InfinoPatternAnalyzer.Split> patternFields(String table) {
        return PATTERNS.getOrDefault(table, Map.of());
    }

    /**
     * The analyzer {@code field} of {@code table} is listed with among its
     * {@link #patternFields}, directly or through a field alias, which
     * OpenSearch analyzes as the field it names; null when it is not listed.
     */
    static InfinoPatternAnalyzer.Split patternField(String table, String field) {
        if (table == null || field == null) {
            return null;
        }
        Map<String, InfinoPatternAnalyzer.Split> fields = patternFields(table);
        InfinoPatternAnalyzer.Split split = fields.get(field);
        if (split != null) {
            return split;
        }
        Mapping mapping = MAPPINGS.get(table);
        return mapping != null && mapping.aliases().get(field) instanceof String target ? fields.get(target) : null;
    }

    /**
     * What a mapping declares beyond the columns: every field path, of any
     * type, a multi-field and an alias included, but not an object's or a
     * nested field's, which has no value of its own ({@link #maps}); each field
     * alias's dotted path to the path it points at, since an alias has no
     * column of its own and OpenSearch reads it as the field it names; each
     * keyword multi-field's dotted path to its field's, since the field's
     * column holds the value the multi-field indexes whole (a log mapping's
     * {@code request.raw} under the text field {@code request}, as a dynamic
     * mapping's {@code name.keyword}); each date field's declared format;
     * each {@code float} or {@code half_float} field ({@code floatFields});
     * each {@code integer}, {@code short} or {@code byte} field
     * ({@code intFields}); and each field whose type its column does not
     * carry ({@code fieldTypes}, {@link FieldType}).
     * A wildcard multi-field reads as a keyword one. {@code multiFields} are
     * every multi-field's path, and {@code normalized} the keyword and
     * wildcard fields with a normalizer, whose values the table keeps as
     * written: a query on either is refused ({@link #unservedField}).
     * {@code copies} are each field's {@code copy_to} paths by the field's
     * path, none under an object with {@code enabled: false}, which stock
     * never parses and so copies nothing from; and {@code types} each field's declared type by its path, which
     * {@link #copyRefusal} reads. {@code noValueGap} are the text fields
     * whose {@code position_increment_gap} is 0, where a phrase may run from
     * one of a document's values into the next. {@code sourceRules} is how
     * each typed field reads a value the fields option takes from the source,
     * and which values {@code docvalue_fields} shows
     * ({@link InfinoSourceRule}), by its path. {@code textFields} are each
     * text field's mapping by its path, which names its analyzers.
     * {@code analyzers} are the index analyzer each field names
     * ({@code analyzer}), by its path, for the fields that name one.
     */
    record Mapping(
        Set<String> paths,
        Map<String, String> aliases,
        Map<String, String> keywordFields,
        Map<String, String> dateFormats,
        Set<String> similarityFields,
        Set<String> otherSimilarityFields,
        Set<String> floatFields,
        Set<String> intFields,
        Map<String, FieldType> fieldTypes,
        Set<String> multiFields,
        Set<String> normalized,
        Map<String, InfinoRangeField.Declared> rangeFields,
        Map<String, List<String>> copies,
        Map<String, String> types,
        Set<String> noValueGap,
        Map<String, InfinoSourceRule> sourceRules,
        Map<String, Map<String, Object>> textFields,
        Map<String, String> analyzers,
        boolean defaultBm25
    ) {
        /** {@link #of(String, boolean)} under the default BM25 similarity. */
        static Mapping of(String mappingJson) {
            return of(mappingJson, true);
        }

        /**
         * The mapping {@code mappingJson} declares, its fields' similarity
         * read under an index whose default is the default BM25 when
         * {@code defaultBm25}: each field scoring by another similarity is in
         * {@code otherSimilarityFields}.
         */
        static Mapping of(String mappingJson, boolean defaultBm25) {
            return of(object(mappingJson), defaultBm25);
        }

        /** {@link #of(String, boolean)} over a mapping already read into maps. */
        @SuppressWarnings("unchecked")
        static Mapping of(Object mapping, boolean defaultBm25) {
            Mapping out = new Mapping(
                new HashSet<>(),
                new LinkedHashMap<>(),
                new LinkedHashMap<>(),
                new LinkedHashMap<>(),
                new HashSet<>(),
                new HashSet<>(),
                new HashSet<>(),
                new HashSet<>(),
                new LinkedHashMap<>(),
                new HashSet<>(),
                new HashSet<>(),
                new LinkedHashMap<>(),
                new LinkedHashMap<>(),
                new LinkedHashMap<>(),
                new HashSet<>(),
                new LinkedHashMap<>(),
                new LinkedHashMap<>(),
                new LinkedHashMap<>(),
                defaultBm25
            );
            Object root = mapping;
            // The mapping as the cluster keeps it sits under its type name.
            while (root instanceof Map<?, ?> m && !m.containsKey(PROPERTIES) && m.size() == 1) {
                root = m.values().iterator().next();
            }
            if (root instanceof Map<?, ?> m && m.get(PROPERTIES) instanceof Map<?, ?> properties) {
                out.walk((Map<String, Object>) properties, "", disabled(m));
            }
            return out;
        }

        /**
         * Walk the fields of {@code properties} under the dotted path
         * {@code prefix}; {@code disabled} when they sit under an object with
         * {@code enabled: false}, whose {@code copy_to} copies nothing.
         */
        @SuppressWarnings("unchecked")
        private void walk(Map<String, Object> properties, String prefix, boolean disabled) {
            for (Map.Entry<String, Object> entry : properties.entrySet()) {
                if (!(entry.getValue() instanceof Map<?, ?> field)) {
                    continue;
                }
                String path = prefix.isEmpty() ? entry.getKey() : prefix + "." + entry.getKey();
                // An object has no type, or the type object or nested; one with
                // enabled: false declares no fields under it either.
                if (field.get(TYPE) instanceof String type && !OBJECT_TYPES.contains(type)) {
                    paths.add(path);
                }
                if (ALIAS_TYPE.equals(field.get(TYPE)) && field.get(ALIAS_PATH) instanceof String target) {
                    aliases.put(path, target);
                }
                if (field.get(TYPE) instanceof String type) {
                    types.put(path, type);
                    sourceRules.put(path, InfinoSourceRule.of(field));
                }
                if (InfinoPatternAnalyzer.text(field.get(TYPE))) {
                    textFields.put(path, (Map<String, Object>) field);
                }
                if (field.get(ANALYZER) instanceof String analyzer) {
                    analyzers.put(path, analyzer);
                }
                if (field.get(POSITION_INCREMENT_GAP) != null && "0".equals(String.valueOf(field.get(POSITION_INCREMENT_GAP)))) {
                    noValueGap.add(path);
                }
                // Stock never parses what an object with enabled: false holds,
                // so a copy_to under one copies nothing.
                if (!disabled && field.get(COPY_TO) instanceof String target) {
                    copies.put(path, List.of(target));
                } else if (!disabled && field.get(COPY_TO) instanceof List<?> targets && !targets.isEmpty()) {
                    copies.put(path, targets.stream().map(String::valueOf).toList());
                }
                // An object field has no type.
                if (field.get(TYPE) instanceof String type && DATE_TYPES.contains(type) && field.get(FORMAT) instanceof String format) {
                    dateFormats.put(path, format);
                }
                if (field.get(TYPE) instanceof String type && FLOAT_TYPES.contains(type)) {
                    floatFields.add(path);
                }
                if (field.get(TYPE) instanceof String type && INT_TYPES.contains(type)) {
                    intFields.add(path);
                }
                FieldType fieldType = FieldType.of(field);
                if (fieldType != null) {
                    fieldTypes.put(path, fieldType);
                }
                if (field.get(TYPE) instanceof String type && InfinoRangeField.TYPES.contains(type)) {
                    rangeFields.put(
                        path,
                        new InfinoRangeField.Declared(
                            path,
                            type,
                            field.get(FORMAT) instanceof String format ? format : null,
                            field.get(LOCALE) instanceof String locale ? locale : null,
                            XContentMapValues.nodeBooleanValue(field.get(COERCE), COERCE, true)
                        )
                    );
                }
                if (scoresBySimilarity(field)) {
                    similarityFields.add(path);
                }
                if (scoresByOtherSimilarity(field)) {
                    otherSimilarityFields.add(path);
                }
                if (normalizes(field)) {
                    normalized.add(path);
                }
                if (field.get(MULTI_FIELDS) instanceof Map<?, ?> multi) {
                    for (Map.Entry<?, ?> sub : multi.entrySet()) {
                        String subPath = path + "." + sub.getKey();
                        paths.add(subPath);
                        multiFields.add(subPath);
                        if (sub.getValue() instanceof Map<?, ?> declared && declared.get(TYPE) instanceof String) {
                            sourceRules.put(subPath, InfinoSourceRule.of(declared));
                        }
                        if (sub.getValue() instanceof Map<?, ?> subField && normalizes(subField)) {
                            normalized.add(subPath);
                        } else if (sub.getValue() instanceof Map<?, ?> subField
                            && (KEYWORD_TYPE.equals(subField.get(TYPE)) || WILDCARD_TYPE.equals(subField.get(TYPE)))) {
                            keywordFields.put(subPath, path);
                            if (scoresBySimilarity(subField)) {
                                similarityFields.add(subPath);
                            }
                            if (scoresByOtherSimilarity(subField)) {
                                otherSimilarityFields.add(subPath);
                            }
                        }
                    }
                }
                if (field.get(PROPERTIES) instanceof Map<?, ?> inner) {
                    walk((Map<String, Object>) inner, path, disabled || disabled(field));
                }
            }
        }

        /** Whether object {@code field}'s mapping sets {@code enabled: false} (a boolean or its string). */
        private static boolean disabled(Map<?, ?> field) {
            return XContentMapValues.nodeBooleanValue(field.get(ENABLED), ENABLED, true) == false;
        }

        /**
         * Whether {@code field} scores by a similarity other than the default
         * BM25: the one its mapping names, or the index's default when it
         * names none. A named similarity is the default BM25 only by that
         * name; any other, a custom BM25 with its own parameters included,
         * scores otherwise.
         */
        private boolean scoresByOtherSimilarity(Map<?, ?> field) {
            Object named = field.get(SIMILARITY);
            return named == null ? !defaultBm25 : !BM25.equals(String.valueOf(named));
        }

        /**
         * The fields some field copies its values to ({@code copy_to}): their
         * columns hold the copied values beside any of their own.
         */
        Set<String> copyTargets() {
            Set<String> out = new HashSet<>();
            copies.values().forEach(out::addAll);
            return out;
        }

        /**
         * Why this mapping's {@code copy_to} cannot be served, or null when
         * it can: a copy from or into a field the table keeps whole as one
         * string ({@code geo_point}, {@code geo_shape} and the like), keeps
         * as two ends (a range), or keeps as a vector. Stock copies each
         * value the source gives into the target's own mapper, which such a
         * column cannot take value by value.
         */
        String copyRefusal() {
            return copyRefusal(copies, types);
        }

        /**
         * {@link #copyRefusal()} of the {@code copies} and {@code types} of
         * mappings read together: an index's mapping and an update to it.
         */
        static String copyRefusal(Map<String, List<String>> copies, Map<String, String> types) {
            for (Map.Entry<String, List<String>> e : copies.entrySet()) {
                String why = uncopiable(e.getKey(), types);
                for (int i = 0; why == null && i < e.getValue().size(); i++) {
                    why = uncopiable(e.getValue().get(i), types);
                }
                if (why != null) {
                    return "[infino] copy_to of field ["
                        + e.getKey()
                        + "] to "
                        + e.getValue()
                        + " is not served: "
                        + why;
                }
            }
            return null;
        }

        /**
         * Why {@code update}, a mapping update to this mapping, cannot be
         * served for a copy it drops, or null when it drops none that
         * matters: an update that declares a field again replaces its
         * {@code copy_to}, so one that leaves out a target the field copied
         * to stops the copy. Stock keeps the values it copied into the
         * target's index, as the table keeps them in the target's column, but
         * SQL reads no target only while the mapping names it one
         * ({@link #copyTargets}): once none does, SQL would read the column,
         * the copied values with the target's own, as the target's values.
         * So the update is refused only when the target loses its last
         * source; while another field still copies into it, it stays a target
         * and every read of it is as before, as on stock.
         */
        String droppedCopyRefusal(Mapping update) {
            for (Map.Entry<String, List<String>> e : copies.entrySet()) {
                if (!update.types().containsKey(e.getKey())) {
                    continue;
                }
                List<String> kept = update.copies().getOrDefault(e.getKey(), List.of());
                for (String target : e.getValue()) {
                    if (!kept.contains(target) && !copiedAfter(update, target)) {
                        return "[infino] a mapping update that drops ["
                            + target
                            + "] from the copy_to of field ["
                            + e.getKey()
                            + "], the last field that copies into it, is not served: the table keeps the values already copied in ["
                            + target
                            + "]'s column, which SQL would then read as the field's own values";
                    }
                }
            }
            return null;
        }

        /**
         * Whether some field still copies into {@code target} once
         * {@code update} is applied to this mapping: a field the update
         * declares, by the update's {@code copy_to}, any other by this one's.
         */
        private boolean copiedAfter(Mapping update, String target) {
            for (Map.Entry<String, List<String>> e : update.copies().entrySet()) {
                if (e.getValue().contains(target)) {
                    return true;
                }
            }
            for (Map.Entry<String, List<String>> e : copies.entrySet()) {
                if (!update.types().containsKey(e.getKey()) && e.getValue().contains(target)) {
                    return true;
                }
            }
            return false;
        }

        /** Why field {@code path}, of the type {@code types} gives it, can be no source or target of a copy, or null. */
        private static String uncopiable(String path, Map<String, String> types) {
            String type = types.get(path);
            if (type == null) {
                return null;
            }
            if (UNCOPIABLE_TYPES.contains(type) || InfinoRangeField.TYPES.contains(type)) {
                return "[" + path + "] is a field of type [" + type + "], which the table does not hold value by value";
            }
            return null;
        }

        /** Whether {@code field} is a keyword or wildcard field with a normalizer. */
        private static boolean normalizes(Map<?, ?> field) {
            Object type = field.get(TYPE);
            return (KEYWORD_TYPE.equals(type) || WILDCARD_TYPE.equals(type)) && field.get(NORMALIZER) != null;
        }

        /** Whether {@code field} is a keyword field with {@code use_similarity}, as the mapping keeps it (a boolean or its string). */
        private static boolean scoresBySimilarity(Map<?, ?> field) {
            return KEYWORD_TYPE.equals(field.get(TYPE)) && "true".equals(String.valueOf(field.get(USE_SIMILARITY)));
        }
    }

    /**
     * Whether {@code table}'s index maps {@code field} ({@link Mapping}). A
     * field it does not map has no value in any of its documents, as
     * OpenSearch reads an unmapped field; so is an object's or a nested
     * field's path, which OpenSearch has no field type for. True for a
     * table no mapping has declared yet, whose fields are unknown: a search
     * declares its table from the index's mapping before it is read
     * ({@link InfinoTables#ensure}). True, too, for no one table (null).
     */
    static boolean maps(String table, String field) {
        Mapping mapping = table == null ? null : MAPPINGS.get(table);
        return mapping == null || mapping.paths().contains(field);
    }

    /**
     * The range field {@code field} of {@code table} names, directly or
     * through a field alias ({@link InfinoRangeField}); null when its
     * mapping declares none there, or no mapping has been declared yet.
     */
    static InfinoRangeField.Declared rangeField(String table, String field) {
        Mapping mapping = table == null ? null : MAPPINGS.get(table);
        if (mapping == null || field == null) {
            return null;
        }
        InfinoRangeField.Declared declared = mapping.rangeFields().get(field);
        if (declared == null && mapping.aliases().get(field) instanceof String target) {
            declared = mapping.rangeFields().get(target);
        }
        return declared;
    }

    /**
     * Why a query on {@code field} of {@code table} cannot be answered from
     * its columns, or null when it can: a keyword or wildcard field with a
     * normalizer, whose column holds the values as written, not as the
     * normalizer leaves them, or a multi-field the table keeps no column of
     * (one of another type than keyword or wildcard, or under a field that
     * is not a string). Either, answered from the columns, would be a wrong
     * answer: unnormalized values, or none at all.
     */
    static String unservedField(String table, String field) {
        Mapping mapping = MAPPINGS.get(table);
        if (mapping == null || field == null) {
            return null;
        }
        if (mapping.normalized().contains(field)) {
            return "whose values its normalizer changes";
        }
        if (mapping.multiFields().contains(field) && !columns(table).containsKey(field)) {
            return "a multi-field the table keeps no column of";
        }
        if (rangeField(table, field) instanceof InfinoRangeField.Declared range) {
            return "a field of type [" + range.type() + "]";
        }
        return null;
    }

    /**
     * The fields of {@code table}'s mapping that some field copies its values
     * to ({@code copy_to}); empty for a table no mapping has declared yet.
     * Their columns hold values no document's source gives there.
     */
    static Set<String> copyTargets(String table) {
        Mapping mapping = MAPPINGS.get(table);
        return mapping == null ? Set.of() : mapping.copyTargets();
    }

    /**
     * Whether text field {@code field} of {@code table} keeps no gap between
     * a document's values ({@code position_increment_gap: 0}), so a phrase
     * may run from one value into the next, as the table's text index reads
     * them anyway.
     */
    static boolean noValueGap(String table, String field) {
        Mapping mapping = MAPPINGS.get(table);
        return mapping != null && mapping.noValueGap().contains(field);
    }

    /**
     * The index, search and quoted-search analyzers of text field
     * {@code field} of {@code table} under the index's {@code settings}
     * ({@link InfinoPatternAnalyzer#analyzers}). A text field the mapping
     * does not declare, such as one dynamic mapping added, names no analyzer
     * of its own, so it reads the index's {@code default} and
     * {@code default_search} analyzers, as stock does.
     */
    static String[] analyzers(String table, String field, Settings settings) {
        Mapping mapping = MAPPINGS.get(table);
        Map<String, Object> declared = mapping == null ? null : mapping.textFields().get(field);
        return InfinoPatternAnalyzer.analyzers(declared == null ? Map.of() : declared, settings);
    }

    /**
     * The paths each field of {@code table}'s mapping copies its values to
     * ({@code copy_to}), by the field's path; empty for a table no mapping
     * has declared yet.
     */
    static Map<String, List<String>> copies(String table) {
        Mapping mapping = MAPPINGS.get(table);
        return mapping == null ? Map.of() : mapping.copies();
    }

    /**
     * How each typed field of {@code table}'s mapping reads a value the
     * fields option takes from the source ({@link InfinoSourceRule}), by its
     * path; empty for a table no mapping has declared yet.
     */
    static Map<String, InfinoSourceRule> sourceRules(String table) {
        Mapping mapping = wholeMapping(table);
        return mapping == null ? Map.of() : mapping.sourceRules();
    }

    /**
     * The multi-fields of {@code table}'s mapping, each named by its path
     * ({@code title.raw}); empty for a table no mapping has declared yet.
     * Those the table keeps no column of are {@link #unservedField}s.
     */
    static Set<String> multiFields(String table) {
        Mapping mapping = MAPPINGS.get(table);
        return mapping == null ? Set.of() : mapping.multiFields();
    }

    /**
     * The fields of {@code table} its mapping declares {@code float} or
     * {@code half_float}, which a sort compares as 32-bit floats; empty for
     * a table no mapping has declared yet.
     */
    static Set<String> floatFields(String table) {
        Mapping mapping = MAPPINGS.get(table);
        return mapping == null ? Set.of() : mapping.floatFields();
    }

    /**
     * The fields of {@code table} its mapping declares {@code integer},
     * {@code short} or {@code byte}, which a sort compares as 32-bit ints;
     * empty for a table no mapping has declared yet.
     */
    static Set<String> intFields(String table) {
        Mapping mapping = MAPPINGS.get(table);
        return mapping == null ? Set.of() : mapping.intFields();
    }

    /** The columns {@link #columns} last read for {@code name}, without reading them; null when it has not. */
    static Map<String, Column> cachedColumns(String name) {
        return COLUMNS.get(name);
    }

    /**
     * Column name → description; empty if the table does not exist yet. A
     * field alias is a name of its target's column, as a keyword multi-field
     * is of its string field's, and a date column carries the format its
     * mapping declares.
     */
    public static Map<String, Column> columns(String name) {
        init();
        Map<String, Column> cached = COLUMNS.get(name);
        if (cached != null) {
            return cached;
        }
        long seen = COLUMNS_FORGETS.get();
        String json = take(lib.infino_columns(connFor(name), name));
        // A table that could not be read lists no columns here, as one that does not exist.
        if (json == null || json.isEmpty() || json.startsWith("{\"error\"")) {
            return Collections.emptyMap();
        }
        Mapping mapping = MAPPINGS.get(name);
        Map<String, Column> out = new LinkedHashMap<>();
        for (Map<String, Object> c : rows(json)) {
            String column = (String) c.get("name");
            Column described = new Column(
                column,
                (String) c.get("type"),
                Boolean.TRUE.equals(c.get("fts")),
                Boolean.TRUE.equals(c.get("vector")),
                null,
                null,
                (String) c.get("elem")
            ).readAs(ReadAs.of(c.get("read_as")));
            String key = InfinoQueryTranslator.keyOf(column);
            // A list column of a mapped field reads its dates as the field's do.
            String format = mapping == null ? null : mapping.dateFormats().get(InfinoQueryTranslator.fieldOf(column));
            if (Boolean.TRUE.equals(c.get("range"))) {
                described = described.rangeIndexed();
            }
            if (mapping != null && mapping.similarityFields().contains(key)) {
                described = described.scoredBySimilarity();
            }
            if (mapping != null && mapping.otherSimilarityFields().contains(InfinoQueryTranslator.fieldOf(column))) {
                described = described.scoredByOtherSimilarity();
            }
            FieldType fieldType = mapping == null ? null : mapping.fieldTypes().get(InfinoQueryTranslator.fieldOf(column));
            if (fieldType != null) {
                described = described.typed(fieldType);
            }
            Column kept = format == null ? described : described.dated(format);
            // A field named like a reserved column is looked up by its name, in place of the reserved column.
            if (key.equals(column)) {
                out.putIfAbsent(key, kept);
            } else {
                out.put(key, kept);
            }
        }
        for (Map.Entry<String, String> alias : (mapping == null ? Map.<String, String>of() : mapping.aliases()).entrySet()) {
            Column target = out.get(alias.getValue());
            if (target != null) {
                out.putIfAbsent(alias.getKey(), target);
            }
        }
        for (Map.Entry<String, String> sub : (mapping == null ? Map.<String, String>of() : mapping.keywordFields()).entrySet()) {
            Column field = out.get(sub.getValue());
            if (field != null && field.isString()) {
                // A keyword multi-field compares its text as written, whatever its field's type.
                Column exact = field.exact().typed(null);
                Column scored = mapping.similarityFields().contains(sub.getKey()) ? exact.scoredBySimilarity() : exact;
                if (mapping.otherSimilarityFields().contains(sub.getKey())) {
                    scored = scored.scoredByOtherSimilarity();
                }
                out.putIfAbsent(sub.getKey(), scored);
            }
        }
        Map<String, Column> view = new ColumnView(out);
        // Forgotten while this read the table: the view may be from before the change, so it is
        // not kept. The check and the keep are one step, as a forget's removal waits for it, so
        // no lookup ever finds a view a forget that is done has outdated.
        COLUMNS.compute(name, (key, kept) -> {
            Map<String, Column> keep = lastForgotten(name) > seen ? kept : view;
            columnsKept.run();
            return keep;
        });
        return view;
    }

    /**
     * A table's columns by key, read-only, with what searches ask of all of
     * them, found once when the table's columns are read: a table has hundreds
     * of columns, and a search over many tables would walk each one's again.
     */
    static final class ColumnView extends AbstractMap<String, Column> {
        private final Map<String, Column> all;
        private final List<Map.Entry<String, Column>> aliases;
        private final Set<String> names;
        private final Set<String> parents;

        ColumnView(Map<String, Column> columns) {
            this.all = Collections.unmodifiableMap(columns);
            this.aliases = List.copyOf(aliasesIn(all));
            this.names = Collections.unmodifiableSet(namesIn(all));
            this.parents = parentsIn(all);
        }

        @Override
        public Set<Map.Entry<String, Column>> entrySet() {
            return all.entrySet();
        }

        @Override
        public Column get(Object key) {
            return all.get(key);
        }

        @Override
        public boolean containsKey(Object key) {
            return all.containsKey(key);
        }

        @Override
        public int size() {
            return all.size();
        }
    }

    /** The entries of {@code cols} whose key names its column by an alias ({@link #isAlias}). */
    static List<Map.Entry<String, Column>> aliases(Map<String, Column> cols) {
        return cols instanceof ColumnView view ? view.aliases : aliasesIn(cols);
    }

    /** The names of {@code cols}, read-only. */
    static Set<String> names(Map<String, Column> cols) {
        return cols instanceof ColumnView view ? view.names : namesIn(cols);
    }

    private static Set<String> namesIn(Map<String, Column> cols) {
        Set<String> out = new HashSet<>();
        for (Column c : cols.values()) {
            out.add(c.name());
        }
        return out;
    }

    /** Whether a column of {@code cols} holds a field under the object {@code path}. */
    static boolean holdsUnder(Map<String, Column> cols, String path) {
        return (cols instanceof ColumnView view ? view.parents : parentsIn(cols)).contains(path);
    }

    /** Every path above a field some column of {@code cols} holds: {@code a} and {@code a.b} for {@code a.b.c}. */
    private static Set<String> parentsIn(Map<String, Column> cols) {
        Set<String> out = new HashSet<>();
        for (Column c : cols.values()) {
            String field = InfinoQueryTranslator.fieldOf(c.name());
            for (int dot = field.indexOf('.'); dot >= 0; dot = field.indexOf('.', dot + 1)) {
                out.add(field.substring(0, dot));
            }
        }
        return out;
    }

    private static List<Map.Entry<String, Column>> aliasesIn(Map<String, Column> cols) {
        List<Map.Entry<String, Column>> out = new ArrayList<>();
        for (Map.Entry<String, Column> e : cols.entrySet()) {
            if (isAlias(e.getKey(), e.getValue())) {
                out.add(Map.entry(e.getKey(), e.getValue()));
            }
        }
        return out;
    }

    /**
     * The names of table {@code name}'s columns, in the table's order, read
     * from the table now; empty when it does not exist. A read that fails for
     * any other reason throws, so the caller never takes it for a missing table.
     */
    static List<String> columnNames(String name) {
        init();
        String json = takeOrThrow(lib.infino_columns(connFor(name), name), RestStatus.SERVICE_UNAVAILABLE);
        if (json.isEmpty()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (Map<String, Object> c : rows(json)) {
            out.add((String) c.get("name"));
        }
        return out;
    }

    /** Whether {@code key} names {@code column} by an alias rather than by the column's own name. */
    static boolean isAlias(String key, Column column) {
        return !key.equals(InfinoQueryTranslator.keyOf(column.name()));
    }

    /**
     * Forget the columns {@link #columns} keeps of table {@code name}, so the
     * next lookup reads them from the table, and a lookup that was reading
     * them meanwhile does not keep what it read. A call that changes the
     * table's columns or mapping forgets them once the change is made.
     */
    public static void forgetColumns(String name) {
        COLUMNS_FORGOTTEN.merge(name, COLUMNS_FORGETS.incrementAndGet(), Math::max);
        COLUMNS.remove(name);
    }

    /** {@link #COLUMNS_FORGETS} at table {@code name}'s last forget, or at the last drop's for a table with none. */
    private static long lastForgotten(String name) {
        Long at = COLUMNS_FORGOTTEN.get(name);
        return at != null ? at : DROPPED_FORGOTTEN.get();
    }

    /** Run {@code hook} inside each lookup's keep of its columns ({@link #columnsKept}); for tests. */
    static void onColumnsKept(Runnable hook) {
        columnsKept = hook;
    }

    /**
     * The columns {@link #columns} keeps of table {@code name}, or null; for
     * tests. It only reads what is kept, so it never waits on a lookup that
     * is keeping its columns, as a lookup that finds none kept would.
     */
    static Map<String, Column> keptColumns(String name) {
        return COLUMNS.get(name);
    }

    /** For tests: keep {@code columns} as table {@code name}'s, as a lookup would. */
    static void keepColumnsForTest(String name, Map<String, Column> columns) {
        COLUMNS.put(name, columns);
    }

    /** Forget what {@link #keepMapping} kept of table {@code name}. */
    static void forgetMapping(String name) {
        MAPPINGS.remove(name);
    }

    /**
     * Drop table {@code name} of a deleted index whose table was in
     * {@code database}. When the name is now noted in another database (a
     * newer index of that name lives there), only the deleted index's table
     * is dropped, through its own database's connection: what the node keeps
     * by the name is the live table's, and stays.
     */
    public static int dropTable(String name, String database) {
        init();
        if (databaseOf(name).equals(database)) {
            return dropTable(name);
        }
        return lib.infino_drop(connOf(database), name);
    }

    public static int dropTable(String name) {
        init();
        forgetColumns(name);
        InfinoRequestCache.changed(name);
        boolean gone = false;
        try {
            int dropped = lib.infino_drop(homeOf(name), name);
            gone = dropped == 0;
            return dropped;
        } finally {
            WRITTEN.remove(name); // nothing of it is left to see
            InfinoReadWindow.dropped(name);
            forgetColumns(name);
            if (gone) {
                // Nothing of the table is kept past its drop: a node that creates and drops
                // indices all day would otherwise keep every mapping it ever declared. Only
                // once it is gone (dropped, or not found), as the bridge forgets it: a table
                // the drop failed on still exists, and is still written and read.
                InfinoRequestCache.dropped(name);
                if (absent(name)) {
                    // The empty table read in its place, needed for as long as it is read so.
                    lib.infino_drop(emptyConn(), name);
                }
                READ_WITHOUT.remove(name);
                forgetMapping(name);
                InfinoAggregationProcessor.forgetTable(name);
                // Its count is left behind for a lookup still reading it (DROPPED_FORGOTTEN).
                COLUMNS_FORGOTTEN.computeIfPresent(name, (key, at) -> {
                    DROPPED_FORGOTTEN.accumulateAndGet(at, Math::max);
                    return null;
                });
                InfinoWriter writer = InfinoServices.writer();
                if (writer != null) {
                    writer.forget(name);
                }
            } else {
                InfinoRequestCache.changed(name);
            }
        }
    }

    /** Whether a mapping is kept for {@code table} ({@link #keepMapping}); for tests. */
    static boolean keepsMapping(String table) {
        return MAPPINGS.containsKey(table);
    }

    /**
     * Whether this node declared {@code table} ({@link #ensureTable}) and has
     * not dropped it since: the declaration keeps the table's mapping, and
     * only the drop lets it go.
     */
    static boolean declaredHere(String table) {
        return keepsMapping(table);
    }

    /** A planner's answer that it knows no table of the name it quotes, qualified by catalog and schema or not. */
    private static final Pattern TABLE_NOT_FOUND = Pattern.compile("table '([^']+)' not found");

    /**
     * Whether {@code e} is the engine answering that table {@code name} does
     * not exist: "table 'datafusion.public.{@code name}' not found", as the
     * hosted service's planner words it, or the table's name unqualified.
     */
    static boolean tableNotFound(InfinoException e, String name) {
        String message = e.getMessage();
        if (message == null || name == null) {
            return false;
        }
        Matcher m = TABLE_NOT_FOUND.matcher(message);
        while (m.find()) {
            String named = m.group(1);
            String last = named.substring(named.lastIndexOf('.') + 1).replace("\"", "");
            if (last.equals(name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Compact the table; for an edge index's ({@link InfinoPlugin#INFINO_EDGES}),
     * also build the adjacency index the engine's graph walks read over its rows.
     */
    public static int optimize(String name, Settings indexSettings) {
        if (InfinoPlugin.INFINO_ATTACHED.get(indexSettings)) {
            // An attached index reads a table it does not own: compacting it is its owner's to do.
            return 0;
        }
        init();
        boolean edges = InfinoPlugin.INFINO_EDGES.get(indexSettings);
        InfinoRequestCache.changed(name);
        try {
            return edges ? lib.infino_optimize_edges(homeOf(name), name) : lib.infino_optimize(homeOf(name), name);
        } finally {
            InfinoRequestCache.changed(name);
        }
    }

    /** What {@link #optimize} returns when another node took over the table's writes ({@link InfinoFence}), and compacts it. */
    static final int OPTIMIZE_FENCED = -3;

    /**
     * Take over {@code table}'s writes as the writer of {@code epoch} under
     * {@code scope} ({@link InfinoFence}): the bridge commits no rows under
     * this writer's first sequence number, past every number of the writers
     * before it, and every later write of this node to the table carries the
     * next number. From that commit on the table refuses every commit of an
     * earlier writer, whatever it had in flight. Throws an
     * {@link InfinoException} that is {@link InfinoException#fenced} when a
     * writer of a later epoch took the table over: this node is not its
     * writer any more. A table the engine keeps no sequence for (in memory,
     * or hosted) is taken over with nothing written.
     */
    public static void takeOver(String table, String scope, long epoch) {
        init();
        takeOrThrow(lib.infino_take_over(homeOf(table), table, scope, epoch));
    }

    /**
     * Make sure this node still writes {@code table}: no later writer has
     * committed to it since this node took it over. Asked before writes this
     * node did not commit are answered (deletes of absent documents,
     * conflicts): a node that was paused, or cut off, answers them from what
     * it read of the table, which a later writer may have changed. Reads the
     * table's latest commit and writes nothing. Throws an
     * {@link InfinoException} that is {@link InfinoException#fenced} when
     * another node has taken the table over.
     */
    public static void checkWriter(String table) {
        init();
        takeOrThrow(lib.infino_check_writer(homeOf(table), table));
    }

    // ---- documents ----

    /**
     * The reason one document would be refused by the declared columns, or
     * null if it conforms. Throws {@link InfinoException} (503 unless the
     * error carries its own status) when the document could not be checked,
     * because the table could not be opened or the bridge failed while
     * checking it: that says nothing about the document, so the write may be
     * tried again, and an acknowledged document the commit checks is kept
     * for the next commit rather than dropped.
     */
    public static String checkDoc(String name, String source) {
        return checkDoc(name, source, List.of());
    }

    /**
     * {@link #checkDoc(String, String)} with the fields at {@code ignored}
     * left out of the document, as OpenSearch's mapper leaves out a field
     * with a malformed value it ignores.
     */
    public static String checkDoc(String name, String source, List<String> ignored) {
        return checkDoc(name, source, ignored, false);
    }

    /**
     * {@link #checkDoc(String, String, List)}, and also whether the document
     * alone needs more memory than the node's memory budget lets one write
     * hold ({@link InfinoPlugin#MEMORY_BUDGET}). Only for a client's write
     * before it is acknowledged: on the commit path a document OpenSearch
     * acknowledged is kept and tried again, never refused for the budget.
     */
    public static String checkDocFits(String name, String source, List<String> ignored) {
        return checkDoc(name, source, ignored, true);
    }

    private static String checkDoc(String name, String source, List<String> ignored, boolean fits) {
        init();
        String paths = ignored.isEmpty() ? null : InfinoIgnored.join(ignored);
        Pointer p = fits ? lib.infino_check_doc_fits(homeOf(name), name, source, paths) : lib.infino_check_doc(homeOf(name), name, source, paths);
        if (p == null) {
            throw new InfinoException("the bridge failed while checking the document", RestStatus.SERVICE_UNAVAILABLE);
        }
        String why = takeOrThrow(p, RestStatus.SERVICE_UNAVAILABLE);
        return why.isEmpty() ? null : why;
    }

    /**
     * The ids and sources of a batch as one UTF-8 buffer with the end offset
     * of each id and each source; with routing values, each row's follows its
     * source (empty for none) and {@code rtEnds} holds where it ends. With
     * ignored fields, the paths of each row's follow ({@link InfinoIgnored#join},
     * empty for none) and {@code igEnds} holds where they end; null when no
     * row has any.
     */
    private record Packed(byte[] buf, int[] idEnds, int[] srcEnds, int[] rtEnds, int[] igEnds) {
        static Packed of(List<String> osids, List<String> sources, List<List<String>> ignored) {
            return of(osids, sources, null, ignored);
        }

        static Packed of(List<String> osids, List<String> sources, List<String> routings, List<List<String>> ignored) {
            int n = osids.size();
            int[] idEnds = new int[n];
            int[] srcEnds = new int[n];
            int[] rtEnds = routings == null ? null : new int[n];
            boolean anyIgnored = ignored != null && ignored.stream().anyMatch(paths -> paths != null && paths.isEmpty() == false);
            int[] igEnds = anyIgnored ? new int[n] : null;
            byte[][] idBytes = new byte[n][];
            byte[][] srcBytes = new byte[n][];
            byte[][] rtBytes = new byte[n][];
            byte[][] igBytes = new byte[n][];
            int total = 0;
            for (int i = 0; i < n; i++) {
                idBytes[i] = osids.get(i).getBytes(StandardCharsets.UTF_8);
                srcBytes[i] = sources.get(i).getBytes(StandardCharsets.UTF_8);
                String routing = routings == null ? null : routings.get(i);
                rtBytes[i] = routing == null ? new byte[0] : routing.getBytes(StandardCharsets.UTF_8);
                List<String> paths = anyIgnored ? ignored.get(i) : null;
                igBytes[i] = paths == null || paths.isEmpty() ? new byte[0] : InfinoIgnored.join(paths).getBytes(StandardCharsets.UTF_8);
                total += idBytes[i].length;
                idEnds[i] = total;
                total += srcBytes[i].length;
                srcEnds[i] = total;
                if (rtEnds != null) {
                    total += rtBytes[i].length;
                    rtEnds[i] = total;
                }
                if (igEnds != null) {
                    total += igBytes[i].length;
                    igEnds[i] = total;
                }
            }
            byte[] buf = new byte[total];
            int at = 0;
            for (int i = 0; i < n; i++) {
                System.arraycopy(idBytes[i], 0, buf, at, idBytes[i].length);
                at += idBytes[i].length;
                System.arraycopy(srcBytes[i], 0, buf, at, srcBytes[i].length);
                at += srcBytes[i].length;
                if (rtEnds != null) {
                    System.arraycopy(rtBytes[i], 0, buf, at, rtBytes[i].length);
                    at += rtBytes[i].length;
                }
                if (igEnds != null) {
                    System.arraycopy(igBytes[i], 0, buf, at, igBytes[i].length);
                    at += igBytes[i].length;
                }
            }
            return new Packed(buf, idEnds, srcEnds, rtEnds, igEnds);
        }
    }

    /**
     * One refused document of a prepared batch: which batch, which document,
     * why, and whether the table refuses what it carries ({@code permanent}),
     * so every later try is refused the same way. One not permanent failed
     * for a reason of the moment and a later try may take it. {@code status}
     * is null for a refusal of the document; else the write did not reach
     * the document because the hosted service ended it, and the client sends
     * it again: 429 when the service turned a call away for the account's
     * request rate or because the account is full ({@link #accountFull}), so the document was not written, and 503 when it did not
     * answer a call, which may have written it. {@code staleSchema} marks a
     * 503 for a document the hosted service refused for a column its batch
     * was typed without: the service did not write it either, and a later
     * try types it afresh. {@code overBudget} marks a 429 for a document the
     * engine had no room for in the node's memory budget
     * ({@code infino.connection.memory_budget}): nothing of it was written,
     * the rest of the write went on, and a later try may pass.
     * {@code neverFits} marks one of those that asks more than the budget's
     * whole limit, so no try passes until the setting is raised.
     * {@code landed} marks a document whose row the bridge appended but
     * whose id's old rows it could not delete: its status ended nothing, and
     * a later try replaces the rows with one. A document the bridge refused
     * because its table's mapping does not hold one of its fields yet carries
     * no status and is found by its reason ({@link #notMappedYet}).
     */
    public record PreparedFailure(
        int batch,
        int index,
        String reason,
        boolean permanent,
        RestStatus status,
        boolean staleSchema,
        boolean overBudget,
        boolean neverFits,
        boolean landed
    ) {
        /** A failure whose row did not land ({@code landed} false). */
        public PreparedFailure(int batch, int index, String reason, boolean permanent, RestStatus status, boolean staleSchema, boolean overBudget, boolean neverFits) {
            this(batch, index, reason, permanent, status, staleSchema, overBudget, neverFits, false);
        }

        /** Whether the hosted service refused the write because the account is full ({@link InfinoNative#accountFull}). */
        boolean accountFull() {
            return InfinoNative.accountFull(reason);
        }
    }

    /**
     * What the bridge says of a call the hosted service refused because the
     * account holds as many rows or vectors as it may (the bridge's
     * {@code ACCOUNT_FULL}), ahead of the service's own reason, under status
     * 429. The call wrote nothing, a smaller one is refused the same way, and
     * the same call passes once space is freed; no delete is refused for it.
     */
    static final String ACCOUNT_FULL = "the account is at its storage limit and takes no more until space is freed";

    /** Whether the bridge's {@code message} says the account is full ({@link #ACCOUNT_FULL}). */
    static boolean accountFull(String message) {
        return message != null && message.contains(ACCOUNT_FULL);
    }

    /**
     * How the bridge starts the reason it refuses a document with when the
     * document gives a value to a field its table has no column for and the
     * table's mapping does not hold yet (the bridge's {@code NOT_MAPPED_YET}):
     * nothing of it was written, and it is written once the table is declared
     * from a mapping that holds the field.
     */
    static final String NOT_MAPPED_YET = "not mapped yet: ";

    /** Whether the bridge refused a document for {@code reason} as one whose field is not mapped yet ({@link #NOT_MAPPED_YET}). */
    static boolean notMappedYet(String reason) {
        return reason != null && reason.startsWith(NOT_MAPPED_YET);
    }

    /**
     * Outcome of appending prepared batches. {@code fenced} says another node
     * took the table's writes over partway: the documents not in
     * {@code failed} are stored, and the others were refused
     * ({@link InfinoFence}).
     */
    public record PreparedResult(int ok, List<PreparedFailure> failed, boolean fenced) {}

    /**
     * Parse and convert a batch ahead of its append, so the work overlaps the
     * append that is running. The handle must go to {@link #appendPrepared}
     * or {@link #freePrepared}. Throws {@link InfinoException} with the
     * bridge's reason when the batch could not be prepared (see
     * {@link #prepareFailure}).
     */
    public static Pointer prepare(String name, List<String> osids, List<String> sources) {
        return prepare(name, osids, sources, (List<List<String>>) null);
    }

    /**
     * {@link #prepare(String, List, List)} with the paths of each row's
     * fields that OpenSearch's mapper ignored (null, or an empty list, for
     * none): the row leaves them out and keeps them in the
     * {@link InfinoQueryTranslator#IGNORED} column.
     */
    public static Pointer prepare(String name, List<String> osids, List<String> sources, List<List<String>> ignored) {
        init();
        Packed p = Packed.of(osids, sources, ignored);
        return prepared(name, lib.infino_prepare_batch(homeOf(name), name, p.buf(), p.buf().length, p.idEnds(), p.srcEnds(), p.igEnds(), osids.size()));
    }

    /** The prepared handle, or the reason there is none thrown. */
    private static Pointer prepared(String name, Pointer handle) {
        if (handle == null) {
            throw prepareFailure(name);
        }
        return handle;
    }

    /**
     * Why a prepare returned null, as the exception the caller gets: the
     * bridge's reason, with the status it gives. A hosted service that could
     * not be reached or did not answer in time is a 503, which a client
     * retries; anything else is an internal error.
     */
    private static InfinoException prepareFailure(String name) {
        String why = take(lib.infino_prepare_error());
        if (why == null) {
            return new InfinoException("[infino] the bridge could not prepare the batch for " + name);
        }
        Map<String, Object> error = object(why);
        return InfinoException.of("[infino] the batch for " + name + " could not be prepared: " + error.get("error"), error, RestStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * {@link #prepare} with each row's routing value (null for none), stamp
     * and the operation that wrote it (each negative for none), by writer
     * {@code gen}, kept in the {@link InfinoQueryTranslator#ROUTING},
     * {@link InfinoQueryTranslator#SEQ}, {@link InfinoQueryTranslator#OP} and
     * {@link InfinoQueryTranslator#GEN} columns, and the paths of its
     * ignored fields as {@link #prepare(String, List, List, List)} keeps them.
     */
    public static Pointer prepare(
        String name,
        List<String> osids,
        List<String> sources,
        List<String> routings,
        long[] seqs,
        long[] ops,
        long gen,
        List<List<String>> ignored
    ) {
        init();
        Packed p = Packed.of(osids, sources, routings, ignored);
        return prepared(name, lib.infino_prepare_batch_meta(
            homeOf(name),
            name,
            p.buf(),
            p.buf().length,
            p.idEnds(),
            p.srcEnds(),
            p.rtEnds(),
            seqs,
            ops,
            gen,
            p.igEnds(),
            osids.size()
        ));
    }

    /**
     * The highest operation writer {@code gen} recorded on a row of table
     * {@code name}, or null when no row carries one of its operations; read
     * from the table's latest commit ({@link #latestRows}), since a replay
     * starts after it.
     */
    public static Long highestOp(String name, long gen) {
        if (!columns(name).containsKey(InfinoQueryTranslator.OP)) {
            return null;
        }
        String op = InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.OP);
        String sql = "SELECT max(" + op + ") AS highest FROM " + InfinoQueryTranslator.quoteIdent(name) + " WHERE "
            + InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.GEN) + " = " + gen;
        for (Map<String, Object> row : latestRows(sql)) {
            Object highest = row.get("highest");
            if (highest instanceof Number n) {
                return n.longValue();
            }
        }
        return null;
    }

    /**
     * Append prepared batches in one commit; the handles are released by the
     * call. The rows of {@code replaced} ids replace the table's rows under
     * those ids in the same mutation, so a failed write leaves the old rows.
     * {@code seqs} (null for none) is the sequence number of every document,
     * batch after batch in order, stored beside its row.
     */
    public static PreparedResult appendPrepared(String name, List<Pointer> prepared, Collection<String> replaced, long[] seqs) {
        return appendPrepared(name, prepared, replaced, seqs, null);
    }

    /**
     * {@link #appendPrepared(String, List, Collection, long[])}, each document
     * also stored at its version in {@code versions} (null for none; read only
     * with {@code seqs}), as proxy mode counts them
     * ({@link InfinoDocumentVersion}).
     */
    @SuppressWarnings("unchecked")
    public static PreparedResult appendPrepared(String name, List<Pointer> prepared, Collection<String> replaced, long[] seqs, long[] versions) {
        init();
        forgetColumns(name); // the batch may add paths to the schema
        String[] ids = replaced.toArray(new String[0]);
        int seqCount = seqs == null ? 0 : seqs.length;
        InfinoRequestCache.changed(name);
        Map<String, Object> out;
        try {
            out = object(
                takeOrThrow(lib.infino_append_prepared(homeOf(name), name, prepared.toArray(new Pointer[0]), prepared.size(), ids, ids.length, seqs, seqCount, versions, versions == null ? 0 : versions.length))
            );
        } finally {
            InfinoRequestCache.changed(name);
            forgetColumns(name); // and the paths it added, once they are there
            wrote(name);
        }
        List<PreparedFailure> failed = new ArrayList<>();
        for (Map<String, Object> f : (List<Map<String, Object>>) out.get("failed")) {
            failed.add(
                new PreparedFailure(
                    ((Number) f.get("b")).intValue(),
                    ((Number) f.get("i")).intValue(),
                    (String) f.get("reason"),
                    Boolean.TRUE.equals(f.get("permanent")),
                    f.get("status") instanceof Number n ? RestStatus.fromCode(n.intValue()) : null,
                    Boolean.TRUE.equals(f.get("stale_schema")),
                    Boolean.TRUE.equals(f.get("over_budget")),
                    Boolean.TRUE.equals(f.get("never_fits")),
                    Boolean.TRUE.equals(f.get("landed"))
                )
            );
        }
        return new PreparedResult(((Number) out.get("ok")).intValue(), failed, Boolean.TRUE.equals(out.get("fenced")));
    }

    public static void freePrepared(Pointer prepared) {
        if (prepared != null) {
            lib.infino_free_prepared(prepared);
        }
    }

    /**
     * The rows of a prepared batch the table refuses, each by its place in
     * the batch and why; empty for a null handle. The handle stays the
     * caller's.
     */
    public static List<Failure> preparedFailed(Pointer prepared) {
        if (prepared == null) {
            return List.of();
        }
        init();
        List<Failure> failed = new ArrayList<>();
        for (Map<String, Object> f : rows(takeOrThrow(lib.infino_prepared_failed(prepared)))) {
            failed.add(new Failure(((Number) f.get("i")).intValue(), (String) f.get("reason")));
        }
        return failed;
    }

    /**
     * Index many documents in one append (parallel arrays of length n). The
     * ids and sources cross to the bridge as one UTF-8 buffer with end
     * offsets, so the call marshals three arrays rather than one native
     * string per document.
     */
    @SuppressWarnings("unchecked")
    public static BatchResult indexBatch(String name, String[] osids, String[] sources, int n) {
        init();
        forgetColumns(name); // the batch may add paths to the schema
        Packed p = Packed.of(List.of(osids).subList(0, n), List.of(sources).subList(0, n), null);
        InfinoRequestCache.changed(name);
        Map<String, Object> out;
        try {
            out = object(takeOrThrow(lib.infino_index_batch_buf(homeOf(name), name, p.buf(), p.buf().length, p.idEnds(), p.srcEnds(), n)));
        } finally {
            InfinoRequestCache.changed(name);
            forgetColumns(name); // and the paths it added, once they are there
            wrote(name);
        }
        List<Failure> failed = new ArrayList<>();
        for (Map<String, Object> f : (List<Map<String, Object>>) out.get("failed")) {
            failed.add(new Failure(((Number) f.get("i")).intValue(), (String) f.get("reason")));
        }
        return new BatchResult(((Number) out.get("ok")).intValue(), failed);
    }

    /** What {@link #deleteOsids} returns for a delete the hosted service turned away for the account's request rate. */
    static final int DELETE_RATE_LIMITED = -3;
    /** What {@link #deleteOsids} returns for a delete the hosted service could not be reached for, or did not answer. */
    static final int DELETE_UNAVAILABLE = -4;
    /** What {@link #deleteOsids} returns for a delete the engine had no room for in the node's memory budget. */
    static final int DELETE_OVER_BUDGET = -5;
    /**
     * What {@link #deleteOsids} returns for a delete the table refused because another node took over its writes. It may
     * have removed some of the rows first; the 503 it is answered with has the client send it again to the new writer.
     */
    static final int DELETE_FENCED = -6;

    /**
     * Why a delete of {@code ids} ids from {@code table} failed with the code
     * {@code rc} from {@link #deleteOsids}: a 429 or a 503 the client sends
     * again when the hosted service turned it away or did not answer, a 429
     * when the engine had no room for it in the node's memory budget, a 503
     * when another node has taken over the table's writes, else an internal
     * error.
     */
    public static RuntimeException deleteFailed(String table, int ids, int rc) {
        String what = "[infino] delete of " + ids + " ids from " + table;
        return switch (rc) {
            case DELETE_RATE_LIMITED -> new InfinoException(
                what + " was turned away for the account's request rate; try again later",
                RestStatus.TOO_MANY_REQUESTS
            );
            case DELETE_OVER_BUDGET -> new InfinoException(
                what + " found no room in the node's memory budget (infino.connection.memory_budget); try again later",
                RestStatus.TOO_MANY_REQUESTS,
                false,
                true
            );
            case DELETE_UNAVAILABLE -> new InfinoException(
                what + ": the hosted service could not be reached or did not answer in time; try again later",
                RestStatus.SERVICE_UNAVAILABLE,
                true
            );
            case DELETE_FENCED -> InfinoException.fenced(what + " was refused: another node has taken over the table's writes");
            default -> new IllegalStateException(what + " returned " + rc);
        };
    }

    /**
     * Tombstone every row with one of these ids, in one mutation. 0 when it
     * did, else a negative code ({@link #deleteFailed} says what it means).
     */
    public static int deleteOsids(String name, String[] osids, int n) {
        init();
        InfinoRequestCache.changed(name);
        try {
            return lib.infino_delete_osids(homeOf(name), name, osids, n);
        } finally {
            InfinoRequestCache.changed(name);
            wrote(name);
        }
    }

    /**
     * The source of one id: the page prefetch when the query phase ran one,
     * else a lookup; null when the table holds no such id. A lookup that
     * fails throws ({@link #READ_FAILED}), so a failed read is never taken
     * for a missing document.
     */
    public static String getSource(String name, String osid) {
        init();
        String prefetched = SOURCES.get(name + "\u0000" + osid);
        if (prefetched != null) {
            return prefetched;
        }
        return getSourceFresh(name, osid);
    }

    /**
     * The source of one id from the table, never from the prefetch: for a
     * write that merges into it. Null when the table holds no such id; a
     * lookup that fails throws, so the write fails rather than creating or
     * overwriting the document.
     */
    public static String getSourceFresh(String name, String osid) {
        init();
        return sourceOf(takeOrThrow(lib.infino_get(connFor(name), name, osid), READ_FAILED));
    }

    /**
     * The source of a {@code get} answer, {@code {"source": ..}}; null when
     * the table holds no such id. The source sits under {@code source},
     * never at the top, so a document whose first field is {@code error}
     * cannot make the answer read as an error object.
     */
    static String sourceOf(String json) {
        Map<String, Object> answer = object(json);
        if (!answer.containsKey("source")) {
            throw new InfinoException("the bridge answered no source", RestStatus.INTERNAL_SERVER_ERROR);
        }
        Object source = answer.get("source");
        return source == null ? null : source.toString();
    }

    /**
     * {@link #getSourceFresh} as of the table's latest commit, as
     * {@link #latestRows} reads: for a write that merges into the document
     * when the last node to write the table may be another. A lookup that
     * fails throws rather than answering that the table holds no such id.
     */
    public static String getSourceLatest(String name, String osid) {
        init();
        Pointer p = lib.infino_get_latest(connFor(name), name, osid);
        if (p == null) {
            throw new InfinoException("reading " + osid + " from the latest commit of " + name + " failed", RestStatus.SERVICE_UNAVAILABLE);
        }
        return take(p);
    }

    /**
     * Keep the connection the latest reads ({@link #latestRows},
     * {@link #getSourceLatest}) of the tables in {@code database}
     * ({@link #databaseOf}; {@code ""} for the node's own) go through open
     * until {@link #releaseLatestOf}, for a reader that reads the latest
     * commit for each batch it writes. Each database's connection has a
     * latest connection of its own. It holds a handle to each table it has
     * read, each keeping that table's manifest in memory beside the one the
     * database's own connection holds, so it closes after each read no one
     * holds it for.
     */
    public static void holdLatestOf(String database) {
        init();
        lib.infino_hold_latest(connOf(database));
    }

    /** {@link #holdLatestOf} for the reads of {@code table}: through the connection of its database. */
    public static void holdLatest(String table) {
        init();
        lib.infino_hold_latest(homeOf(table));
    }

    /** Let go of a hold {@link #holdLatestOf} took for {@code database}. */
    public static void releaseLatestOf(String database) {
        init();
        lib.infino_release_latest(connOf(database));
    }

    /** Let go of a hold {@link #holdLatest(String)} took for {@code table}. */
    public static void releaseLatest(String table) {
        init();
        lib.infino_release_latest(homeOf(table));
    }

    /**
     * One document as the table holds it: its source, the sequence number it
     * was written under, the routing value it was written with (null for
     * none), which a get reports as {@code _routing}, and in proxy mode its
     * version ({@link InfinoDocumentVersion}).
     */
    public record Doc(String source, long seq, String routing, long version) {
        /** A document whose row holds no version: it reports {@link InfinoDocumentVersion#VERSION}. */
        public Doc(String source, long seq, String routing) {
            this(source, seq, routing, InfinoDocumentVersion.VERSION);
        }
    }

    /**
     * One id's document from the table, never from the prefetch; null when
     * the table holds no such id. A lookup that fails throws
     * ({@link #READ_FAILED}), so a failed read is never taken for a missing
     * document.
     */
    public static Doc getDoc(String name, String osid) {
        init();
        return docOf(takeOrThrow(lib.infino_get_doc(connFor(name), name, osid), READ_FAILED));
    }

    /**
     * The documents of these ids, by id, for a realtime get or multi-get: as
     * of the table's latest commit when {@code latest} ({@link #latestRows}),
     * for a node that may not have read the last commit another node made,
     * else through the node's own connection. One open of the table serves
     * every id. An id the table does not hold is absent; a lookup that fails
     * throws ({@link #READ_FAILED}) rather than answering that the table
     * holds no such id.
     */
    public static Map<String, Doc> docsOf(String name, Collection<String> osids, boolean latest) {
        if (osids.isEmpty()) {
            return new HashMap<>();
        }
        init();
        String[] ids = osids.toArray(new String[0]);
        Pointer p = latest ? lib.infino_get_docs_latest(connFor(name), name, ids, ids.length) : lib.infino_get_docs(connFor(name), name, ids, ids.length);
        return docsFrom(takeOrThrow(p, READ_FAILED));
    }

    /**
     * Close the connection the latest reads of the tables in {@code database}
     * go through, so the next opens it afresh without the table handles it held.
     */
    public static void forgetLatestOf(String database) {
        init();
        lib.infino_forget_latest(connOf(database));
    }

    /**
     * The document of a {@code get_doc} answer, {@code {"doc": {"source": .., "seq": n, "routing": ..}}};
     * null when the table holds no such id. The document sits under {@code doc},
     * never at the top, so no document can make the answer read as an error.
     */
    static Doc docOf(String json) {
        Map<String, Object> answer = object(json);
        if (!answer.containsKey("doc")) {
            throw new InfinoException("the bridge answered no document", RestStatus.INTERNAL_SERVER_ERROR);
        }
        return answer.get("doc") instanceof Map<?, ?> doc ? doc(doc) : null;
    }

    /**
     * The documents of a {@code get_docs} answer, {@code {"docs": {id: doc}}},
     * by id; an id the table does not hold is absent. The ids sit under
     * {@code docs}, never at the top, so an id such as {@code error} reads as
     * a document.
     */
    static Map<String, Doc> docsFrom(String json) {
        if (!(object(json).get("docs") instanceof Map<?, ?> byId)) {
            throw new InfinoException("the bridge answered no documents", RestStatus.INTERNAL_SERVER_ERROR);
        }
        Map<String, Doc> out = new HashMap<>();
        for (Map.Entry<?, ?> e : byId.entrySet()) {
            if (e.getValue() instanceof Map<?, ?> doc) {
                out.put(e.getKey().toString(), doc(doc));
            }
        }
        return out;
    }

    /** The document of one {@code {"source", "seq", "routing"}} answer. */
    private static Doc doc(Map<?, ?> doc) {
        Object source = doc.get("source");
        Object routing = doc.get("routing");
        return new Doc(source == null ? null : source.toString(), seq(doc.get("seq")), routing == null ? null : routing.toString(), version(doc.get("version")));
    }

    /**
     * The documents of these ids, by id, in one statement, narrowed by
     * {@code where} (null for none): an id the table does not hold, or the
     * predicate drops, is absent. The engine looks the {@code IN} list up
     * through the id column's term index, as {@link #prefetchSources} does.
     */
    public static Map<String, Doc> docs(String name, Collection<String> osids, String where) {
        return docs(name, osids, where, false);
    }

    /**
     * {@link #docs(String, Collection, String)}, as of the table's latest
     * commit when {@code latest} ({@link #latestRows}): for a node that may
     * not have read the last commit another node made.
     */
    public static Map<String, Doc> docs(String name, Collection<String> osids, String where, boolean latest) {
        Map<String, Doc> out = new HashMap<>();
        if (osids.isEmpty()) {
            return out;
        }
        String columns = InfinoQueryTranslator.OSID + ", " + InfinoQueryTranslator.SOURCE + ", " + InfinoQueryTranslator.SEQ;
        Map<String, Column> held = columns(name);
        if (held.containsKey(InfinoQueryTranslator.ROUTING)) {
            columns += ", " + InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.ROUTING);
        }
        if (held.containsKey(InfinoQueryTranslator.VER)) {
            columns += ", " + InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.VER);
        }
        String q = byIds(name, columns, osids, where);
        for (Map<String, Object> row : latest ? latestRows(q) : sqlRows(q)) {
            Object id = row.get(InfinoQueryTranslator.OSID);
            Object source = row.get(InfinoQueryTranslator.SOURCE);
            Object routing = row.get(InfinoQueryTranslator.ROUTING);
            if (id != null && source != null) {
                out.put(
                    id.toString(),
                    new Doc(
                        source.toString(),
                        seq(row.get(InfinoQueryTranslator.SEQ)),
                        routing == null ? null : routing.toString(),
                        version(row.get(InfinoQueryTranslator.VER))
                    )
                );
            }
        }
        return out;
    }

    /** Fewest ids one statement reads from a small table; for fewer, a lookup each costs less. */
    private static final int MIN_IDS_READ_TOGETHER = 10;

    /**
     * The sources of these ids, by id. An id the table does not hold is
     * absent; a read that fails throws, so a failed read is never taken for a
     * deleted document. One statement reads them from a table of few rows,
     * which the engine answers without planning; {@link #lookedUpSources}
     * reads them otherwise. An index numbers the rows it writes from zero, so
     * a high number tells of many rows, deleted ones included. Low ones do not
     * prove there are few, as an earlier index may have written the same table.
     */
    public static Map<String, String> sources(String name, Collection<String> osids) {
        String past = InfinoQueryTranslator.SEQ + " IS NULL OR " + InfinoQueryTranslator.SEQ + " >= " + InfinoAggregationProcessor.MAX_WALKED_ROWS;
        // SQL text cannot hold a NUL character.
        if (osids.size() < MIN_IDS_READ_TOGETHER || osids.stream().anyMatch(id -> id.indexOf('\0') >= 0) || mayMatch(name, past)) {
            return lookedUpSources(name, osids);
        }
        String columns = InfinoQueryTranslator.OSID + ", " + InfinoQueryTranslator.SOURCE;
        InfinoRow.Page read = sqlRowsWithin(
            // The engine answers without a plan only under a LIMIT, and an id a table holds twice gives two rows.
            byIds(name, columns, osids, null) + " LIMIT " + InfinoAggregationProcessor.MAX_WALKED_ROWS,
            Integer.MAX_VALUE
        );
        if (read == null || read.rows().size() == InfinoAggregationProcessor.MAX_WALKED_ROWS) {
            return lookedUpSources(name, osids); // Rows past the limit may be missing.
        }
        Map<String, String> out = new HashMap<>();
        for (Map<String, Object> row : read.rows()) {
            if (row.get(InfinoQueryTranslator.SOURCE) instanceof String source && !source.isEmpty()) {
                out.putIfAbsent((String) row.get(InfinoQueryTranslator.OSID), source);
            }
        }
        return out;
    }

    /**
     * {@link #sources}, each id looked up through the id column's index: a
     * page's worth costs what its ids do, whatever the table holds. On a
     * hosted account, where each lookup is a request the service counts
     * against the account's rate, the bridge reads the ids in one statement
     * for each few hundred of them instead, which the engine also answers from
     * the id column's index rather than by reading the column.
     */
    static Map<String, String> lookedUpSources(String name, Collection<String> osids) {
        Map<String, String> out = new HashMap<>();
        if (osids.isEmpty()) {
            return out;
        }
        // One call for the page: the bridge runs its lookups side by side.
        init();
        String json = takeOrThrow(lib.infino_get_many(connFor(name), name, osids.toArray(new String[0]), osids.size()));
        return sourcesOf(json);
    }

    /**
     * The sources of a {@code get_many} answer, {@code {"sources":{id: source}}}.
     * The ids sit under {@code sources}, never at the top, so an id such as
     * {@code error} cannot make the answer read as an error object.
     */
    static Map<String, String> sourcesOf(String json) {
        Object found = object(json).get("sources");
        if (!(found instanceof Map<?, ?> byId)) {
            throw new InfinoException("the bridge answered no sources", RestStatus.INTERNAL_SERVER_ERROR);
        }
        Map<String, String> out = new HashMap<>();
        for (Map.Entry<?, ?> entry : byId.entrySet()) {
            if (entry.getValue() instanceof String source && !source.isEmpty()) {
                out.put(entry.getKey().toString(), source);
            }
        }
        return out;
    }

    /** A sequence number as a row holds it: a row written without one reads as {@link InfinoDocumentVersion#UNTRACKED_SEQ_NO}. */
    static long seq(Object value) {
        return value instanceof Number n ? n.longValue() : InfinoDocumentVersion.UNTRACKED_SEQ_NO;
    }

    /** A version as a row holds it: a row written without one reads as {@link InfinoDocumentVersion#VERSION}. */
    static long version(Object value) {
        return value instanceof Number n ? n.longValue() : InfinoDocumentVersion.VERSION;
    }

    /**
     * The highest sequence number the table holds as of its latest commit
     * ({@link #latestRows}; see {@link #highestSeq}):
     * {@link SequenceNumbers#NO_OPS_PERFORMED} when it holds no row, so its
     * first write is given 0, as stock gives a new shard's first operation.
     */
    public static long maxSeq(String name) {
        String table = InfinoQueryTranslator.quoteIdent(name);
        String sql = "SELECT MAX(" + InfinoQueryTranslator.SEQ + ") AS " + InfinoQueryTranslator.SEQ + " FROM " + table;
        List<Map<String, Object>> rows = latestRows(sql);
        Object max = rows.isEmpty() ? null : rows.get(0).get(InfinoQueryTranslator.SEQ);
        return highestSeq(max, () -> !latestRows("SELECT " + InfinoQueryTranslator.OSID + " FROM " + table + " LIMIT 1").isEmpty());
    }

    /**
     * The highest sequence number of a table whose rows' highest stored one
     * is {@code max} (null when no row stores one): that number, else
     * {@link InfinoDocumentVersion#UNTRACKED_SEQ_NO} when the table holds rows
     * written without one (those report it, so the next write is given a
     * number past it), else {@link SequenceNumbers#NO_OPS_PERFORMED}.
     */
    static long highestSeq(Object max, BooleanSupplier holdsRows) {
        if (max instanceof Number n) {
            return n.longValue();
        }
        return holdsRows.getAsBoolean() ? InfinoDocumentVersion.UNTRACKED_SEQ_NO : SequenceNumbers.NO_OPS_PERFORMED;
    }

    /** Drop the prefetched sources of ids a write just changed, so a read after the write sees the table. */
    public static void forgetSources(String name, Collection<String> osids) {
        for (String id : osids) {
            SOURCES.invalidate(name + "\u0000" + id);
        }
    }

    // ---- queries ----

    /** {@link #init} for a read that a search may repeat or that may run long: refused once the search is cancelled. */
    private static void initSearch() {
        InfinoServices.refuseCancelled();
        init();
    }

    public static String sql(String q) {
        initSearch();
        String out;
        try {
            out = takeOrThrow(lib.infino_sql(connForSql(q), q));
        } catch (InfinoException e) {
            throw tooManyConnectives(e);
        }
        log.debug("[infino] sql: {} -> {} chars", q, out.length());
        return out;
    }

    private static final String QUERY_TOO_LARGE = "[infino] query too large for the table";

    /** Whether {@code e} is {@link #tooManyConnectives}'s refusal. */
    static boolean isTooManyConnectives(InfinoException e) {
        return e.getMessage() != null && e.getMessage().startsWith(QUERY_TOO_LARGE);
    }

    /**
     * {@code e} as a 400 naming the limit when the engine refused the
     * statement for its count of AND / OR connectives, which a query past
     * what the plugin can write short reaches (a few hundred pairs of text
     * matches under one should, say); {@code e} itself otherwise. Stock
     * limits each bool's clauses instead, so it may serve such a query.
     */
    static InfinoException tooManyConnectives(InfinoException e) {
        String message = e.getMessage();
        if (message == null || !message.contains(CONNECTIVE_LIMIT) || e.status() != RestStatus.INTERNAL_SERVER_ERROR) {
            return e;
        }
        return new InfinoException(
            QUERY_TOO_LARGE + ": written as SQL it has more than "
                + MAX_CONNECTIVES
                + " AND/OR connectives, the engine's limit per statement; use terms queries or fewer clauses",
            RestStatus.BAD_REQUEST
        );
    }

    /**
     * The indices a caller's read-only statement reads, each once, in the
     * order it names them (see {@link InfinoSql}); a statement the SQL route
     * does not serve throws with the status that says why.
     */
    static List<String> sqlIndices(String sql) {
        init();
        Object listed = object(takeOrThrow(lib.infino_sql_indices(sql))).get("indices");
        List<String> out = new ArrayList<>();
        if (listed instanceof List<?> names) {
            for (Object name : names) {
                out.add(String.valueOf(name));
            }
        }
        return out;
    }

    /**
     * A caller's read-only statement, each index it reads replaced by its
     * view in {@code views} (see {@link InfinoSql}): its schema and rows as
     * JSON, or a throw with the status that says why it was not run. It runs
     * in the database {@code tables}, those the views read, live in; tables of
     * two databases are refused ({@link #databaseOfAll}).
     */
    static String sqlRead(String sql, String views, Collection<String> tables) {
        init();
        Pointer through = connForViews(tables);
        return takeOrThrow(lib.infino_sql_read(through, sql, views));
    }

    /**
     * {@code sql}, a caller's read-only statement, with each index replaced by
     * its view in {@code views}, unrun: the statement over the tables and the
     * result columns to mask ({@code {"sql", "masked"}}), or a throw with the
     * status a read of it would have been refused with. Like a read, it is
     * of the one database {@code tables}, those the views read, live in.
     */
    static Map<String, Object> sqlRewrite(String sql, String views, Collection<String> tables) {
        init();
        // Rewritten against the catalog of the database the views' tables live in, as a read of it runs.
        Pointer through = connForViews(tables);
        return object(takeOrThrow(lib.infino_sql_rewrite(through, sql, views)));
    }

    /**
     * {@code sql}, a caller's read-only statement, with each index replaced by
     * its view in {@code views}, unrun: the statement over the tables and the
     * result columns to mask ({@code {"sql", "masked"}}), or a throw with the
     * status a read of it would have been refused with.
     */
    static Map<String, Object> sqlRewrite(String sql, String views) {
        init();
        return object(takeOrThrow(lib.infino_sql_rewrite(conn, sql, views)));
    }

    public static List<Map<String, Object>> sqlRows(String q) {
        return rows(sql(q));
    }

    /** The rows of {@code q}, or null when their values pass {@code maxBytes}, which are then never handed over. */
    static InfinoRow.Page sqlRowsWithin(String q, int maxBytes) {
        initSearch();
        long[] len = new long[1];
        Pointer p = lib.infino_sql_columns(connForSql(q), q, maxBytes, len);
        long bytes = p == null ? -1 : len[0];
        if (bytes < 0) {
            takeOrThrow(p);
            log.debug("[infino] sql: {} -> past {} bytes", q, maxBytes);
            return null;
        }
        byte[] columns;
        try {
            columns = p.getByteArray(0, Math.toIntExact(bytes));
        } finally {
            lib.infino_free_bytes(p, bytes);
        }
        log.debug("[infino] sql: {} -> {} bytes", q, bytes);
        return InfinoRow.of(columns);
    }

    /**
     * The rows of {@code q} as of each table's latest commit, for a read whose
     * answer decides what a write does: whether an id is already a row, so a
     * write replaces it rather than appending it again, or where a replay or
     * a new writer's numbering starts. {@link #sqlRows} reads under the
     * engine's staleness bound and, for up to its window after another node
     * commits, may answer from the commit before, which is what a shard
     * taking over from that node reads first. The engine's own update and
     * delete read the latest commit to find their rows but give a caller no
     * way to on a connection opened under the bound, so the bridge reads
     * these through a connection of its own that does.
     */
    static List<Map<String, Object>> latestRows(String q) {
        init();
        String out = takeOrThrow(lib.infino_sql_latest(connForSql(q), q));
        log.debug("[infino] latest sql: {} -> {} chars", q, out.length());
        return rows(out);
    }

    /**
     * The top {@code k} rows of a full-text query ({@code mode} "and" / "or")
     * by BM25, best first, each with its id, source and score: a page of hits
     * in one engine call, with no statement to plan.
     */
    public static List<Map<String, Object>> bm25Hits(String n, String c, String q, String mode, int k) {
        initSearch();
        String out = takeOrThrow(lib.infino_bm25(connFor(n), n, c, q, mode, k));
        log.debug("[infino] bm25: {} {} {} k={} -> {} chars", n, c, q, k, out.length());
        return rows(out);
    }

    /**
     * The first {@code k} rows of table {@code n} by {@code column},
     * descending when {@code desc}, rows sharing a value in row id order and
     * rows without one last, each with its id, row id, the column's value
     * and, when {@code withSource}, its source: a sorted page in one engine
     * call, read from the column's range index with no statement to plan,
     * its sources read by row id along with it. Null when the column has no
     * range index, for the caller to plan the statement.
     */
    public static List<Map<String, Object>> sortedRows(String n, String column, boolean desc, int k, boolean withSource) {
        initSearch();
        String out = takeOrThrow(lib.infino_sorted(connFor(n), n, column, desc ? 1 : 0, k, withSource ? 1 : 0)).trim();
        log.debug("[infino] sorted: {} {} {} k={} -> {} chars", n, column, desc ? "desc" : "asc", k, out.length());
        return out.equals("null") ? null : rows(out);
    }

    /** Count of rows matching a full-text query ({@code mode} "and" / "or"), without materializing them. */
    public static long count(String n, String c, String q, String mode) {
        initSearch();
        return Long.parseLong(takeOrThrow(lib.infino_count(connFor(n), n, c, q, mode)).trim());
    }

    /**
     * The rows each of {@code predicates} (SQL conditions over the table's
     * columns) holds, in order, as {@code COUNT(*) FILTER (WHERE p)} counts
     * each. The engine counts a range on a range-indexed column, or every row,
     * from its range index with no statement, and runs one aggregate otherwise.
     */
    public static long[] countWhere(String n, List<String> predicates) {
        initSearch();
        return longs(takeOrThrow(lib.infino_count_where(connFor(n), n, jsonArray(predicates))));
    }

    /**
     * The rows each interval of the date column {@code column} holds, in
     * order: {@code from[i]} (inclusive) to {@code until[i]} (exclusive), in
     * epoch milliseconds, each counted as {@link #countWhere} counts
     * {@code column >= from AND column < until}. A date histogram's buckets,
     * counted from the column's range index with no predicate written out
     * and parsed, which costs more than the count. Null when the engine
     * leaves them to {@link #countWhere}: the column is not a date in
     * milliseconds, or the table is attached.
     */
    public static long[] countIntervals(String n, String column, long[] from, long[] until) {
        initSearch();
        StringBuilder intervals = new StringBuilder("[");
        for (int i = 0; i < from.length; i++) {
            intervals.append(i == 0 ? "[" : ",[").append(from[i]).append(',').append(until[i]).append(']');
        }
        String out = takeOrThrow(lib.infino_count_intervals(connFor(n), n, column, intervals.append(']').toString())).trim();
        return "null".equals(out) ? null : longs(out);
    }

    /** {@code out}, a JSON array of whole numbers, as longs. */
    private static long[] longs(String out) {
        try (XContentParser parser = parser(out)) {
            List<Object> list = parser.list();
            long[] counts = new long[list.size()];
            for (int i = 0; i < counts.length; i++) {
                counts[i] = ((Number) list.get(i)).longValue();
            }
            return counts;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The rows {@code predicate} (SQL over the table's columns) holds, when
     * the engine counts them from a range index without reading a row: one
     * interval of one range-indexed column. Null otherwise (any other
     * predicate, or an attached table), as the engine's count of it would
     * read every row it holds.
     */
    public static Long countFromIndex(String n, String predicate) {
        initSearch();
        String out = takeOrThrow(lib.infino_count_from_index(connFor(n), n, predicate)).trim();
        return "null".equals(out) ? null : Long.parseLong(out);
    }

    /**
     * Whether some row of table {@code n} may hold {@code predicate} (SQL over
     * the table's columns), as the table's statistics tell it with no
     * statement: false when they prove that no row does, so a statement under
     * that WHERE would return no row. True otherwise, and for a predicate the
     * engine cannot read that way (one that does not parse over the table's
     * columns, or with a subquery) or an attached table.
     */
    public static boolean mayMatch(String n, String predicate) {
        initSearch();
        return Boolean.parseBoolean(takeOrThrow(lib.infino_may_match(connFor(n), n, predicate)).trim());
    }

    /** The bytes table {@code n}'s data takes on storage; null on a hosted connection, which has no storage of its own. */
    public static Long storageBytes(String n) {
        init();
        String out = takeOrThrow(lib.infino_storage_bytes(connFor(n), n)).trim();
        return "null".equals(out) ? null : Long.parseLong(out);
    }

    /** {@code values} as a JSON array of strings. */
    private static String jsonArray(List<String> values) {
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startArray();
            for (String v : values) {
                b.value(v);
            }
            b.endArray();
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * A column's rows counted per value, without a statement: one row per
     * value (under the column's name, null for the rows without one) with its
     * count under {@link #VALUE_COUNT}. The engine reads them from the table's
     * statistics when those count every row exactly, and runs the grouped
     * count otherwise. Null when there are more than {@code maxRows}, or
     * they hold more than the bridge carries across (32 MiB), as long values
     * may, and for a field named as the count.
     */
    public static List<Map<String, Object>> valueCounts(String n, String column, int maxRows) {
        if (VALUE_COUNT.equals(column)) {
            return null;
        }
        initSearch();
        String out = takeOrThrow(lib.infino_value_counts(connFor(n), n, column, maxRows)).trim();
        return out.equals("null") ? null : rows(out);
    }

    /**
     * A keyword column's {@code top} most frequent values over the whole
     * table, by count and then by value (its UTF-8 bytes), in one call:
     * {@code rows} (each value under the column's name, its count under
     * {@link #VALUE_COUNT}), {@code keyed_total} (rows with a value),
     * {@code nulls} (rows without one) and {@code groups} (how many values).
     * The engine counts a keyword column from its term index, so only
     * {@code top} rows cross however many values it has. Null, for the
     * caller's own statement to run, for a column without the keyword
     * analyzer (a table made before it, or a field that is not a keyword), or one
     * named as the count.
     */
    public static Map<String, Object> valueCountsTop(String n, String column, int top) {
        if (VALUE_COUNT.equals(column)) {
            return null;
        }
        initSearch();
        String out = takeOrThrow(lib.infino_value_counts_top(connFor(n), n, column, top)).trim();
        if (out.equals("null")) {
            return null;
        }
        try (XContentParser parser = parser(out)) {
            return parser.map();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Sources for one page of ids in one statement, kept for the fetch phase
     * that follows the query phase. The engine looks the {@code IN} list
     * up through the id column's term index; the SQL hit paths carry the
     * source in the hit statement instead and call {@link #keepSources}.
     * Used by the vector paths, whose entry points return ids and scores
     * only.
     */
    public static void prefetchSources(String name, List<String> osids) {
        if (osids.isEmpty()) {
            return;
        }
        keepSources(name, sqlRows(byIds(name, InfinoQueryTranslator.OSID + ", " + InfinoQueryTranslator.SOURCE, osids, null)));
    }

    /** The statement selecting {@code columns} of the rows under these ids, narrowed by {@code where} (null for none). */
    static String byIds(String name, String columns, Collection<String> osids, String where) {
        List<String> lits = new ArrayList<>(osids.size());
        for (String id : osids) {
            lits.add(InfinoQueryTranslator.literal(id));
        }
        return "SELECT " + columns + " FROM " + InfinoQueryTranslator.quoteIdent(name) + " WHERE " + InfinoQueryTranslator.OSID + " IN ("
            + String.join(", ", lits) + ")" + (where == null ? "" : " AND (" + where + ")");
    }

    /** Ids per statement of {@link #rowsOf}, which reads a few columns of the rows under a batch of ids. */
    private static final int PROBE_IDS_PER_STATEMENT = 1_000;

    /**
     * Which of these ids the table already holds. The bridge looks each id
     * up whole through the id column's index, as a get does
     * ({@link #stored}): no id is split into its terms, so a uuid does not
     * match every row sharing one of its groups.
     */
    public static Set<String> existingOsids(String name, Collection<String> osids) {
        return stored(name, osids, false).keySet();
    }

    /**
     * {@link #existingOsids} as of the table's latest commit
     * ({@link #latestRows}): for ids whose write replaces their row only if
     * the table holds one, when the last node to write the table may be
     * another.
     */
    public static Set<String> existingOsidsLatest(String name, Collection<String> osids) {
        return stored(name, osids, true).keySet();
    }

    /**
     * The sequence number of each of these ids the table holds, by id, the
     * same lookup as {@link #existingOsids}: an id the table does not hold is
     * absent.
     */
    public static Map<String, Long> storedSeqs(String name, Collection<String> osids) {
        Map<String, Long> out = new HashMap<>();
        stored(name, osids, false).forEach((id, s) -> out.put(id, s.seq()));
        return out;
    }

    /** The sequence number and version a row stores ({@link #stored}). */
    public record Stored(long seq, long version) {}

    /**
     * The sequence number and version of each of these ids the table holds,
     * by id: an id the table does not hold is absent. As of the table's latest
     * commit when {@code latest} ({@link #latestRows}). One call to the
     * bridge for the whole batch, which looks each id up through the id
     * column's index and reads only those two columns. A statement of a
     * thousand ids ({@code osid IN (..)}), as this read once was, plans the
     * list against every superfile of the table, and the memory that took
     * stayed with the node: a load of a few million documents with ids of
     * their own grew it until the node was killed for memory. A lookup that
     * fails throws, so a failed read is never taken for an id the table does
     * not hold.
     */
    public static Map<String, Stored> stored(String name, Collection<String> osids, boolean latest) {
        Map<String, Stored> found = new HashMap<>();
        if (osids.isEmpty()) {
            return found;
        }
        init();
        String[] ids = new HashSet<>(osids).toArray(new String[0]);
        String json = takeOrThrow(lib.infino_stored(connFor(name), name, ids, ids.length, latest ? 1 : 0));
        return storedFrom(json);
    }

    /**
     * The rows of a {@code stored} answer, {@code {"stored": {id: {"seq", "version"}}}}, by id.
     * The ids sit under {@code stored}, never at the top, so an id such as
     * {@code error} cannot make the answer read as an error object.
     */
    static Map<String, Stored> storedFrom(String json) {
        if (!(object(json).get("stored") instanceof Map<?, ?> byId)) {
            throw new InfinoException("the bridge answered no stored ids", RestStatus.INTERNAL_SERVER_ERROR);
        }
        Map<String, Stored> out = new HashMap<>();
        for (Map.Entry<?, ?> e : byId.entrySet()) {
            if (e.getValue() instanceof Map<?, ?> row) {
                out.put(e.getKey().toString(), new Stored(seq(row.get("seq")), version(row.get("version"))));
            }
        }
        return out;
    }

    /** The paths of the fields the mapper ignored in {@code id}'s document, as the table holds them ({@link InfinoIgnored}); none when it ignored none. */
    public static List<String> ignoredOf(String name, String id) {
        return ignoredOf(name, List.of(id)).getOrDefault(id, List.of());
    }

    /** {@link #ignoredOf(String, Collection, boolean)} through the node's own view of the table. */
    public static Map<String, List<String>> ignoredOf(String name, Collection<String> ids) {
        return ignoredOf(name, ids, false);
    }

    /**
     * {@link #ignoredOf(String, String)} for each of these ids that has any,
     * by id: looked up by whole id as {@link #existingOsids} finds ids, and
     * only over rows that hold the column; none when the
     * table holds no such column. As of the table's latest commit when
     * {@code latest} ({@link #latestRows}): for a node that may not have read
     * the last commit another node made.
     */
    public static Map<String, List<String>> ignoredOf(String name, Collection<String> ids, boolean latest) {
        if (ids.isEmpty() || InfinoQueryTranslator.ignoredColumn(columns(name)) == null) {
            return Map.of();
        }
        String held = InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.IGNORED) + " IS NOT NULL";
        Map<String, List<String>> out = new HashMap<>();
        rowsOf(name, ids, InfinoQueryTranslator.ignoredPaths(), held, latest).forEach((id, row) -> {
            List<String> paths = InfinoIgnored.split(row.get(InfinoQueryTranslator.IGNORED));
            if (!paths.isEmpty()) {
                out.put(id, paths);
            }
        });
        return out;
    }

    /**
     * The values of the columns {@code columns} names (each quoted) in the
     * rows of these ids, by id: what the table indexed for each, which a
     * document's source may no longer say (a field a {@code copy_to} fills
     * holds what the mapping copied when the document was written). None for
     * no ids or no columns.
     */
    public static Map<String, Map<String, Object>> valuesOf(String name, Collection<String> ids, Collection<String> columns) {
        if (ids.isEmpty() || columns.isEmpty()) {
            return Map.of();
        }
        List<String> quoted = columns.stream().map(InfinoQueryTranslator::quoteIdent).toList();
        return rowsOf(name, ids, String.join(", ", quoted), null, false);
    }

    /**
     * The rows of these ids that hold {@code held} (any row when null), each
     * with its id and {@code columns}, by id: looked up by whole id as
     * {@link #existingOsids} finds ids, one statement per thousand. As of the
     * table's latest commit when {@code latest} ({@link #latestRows}).
     */
    private static Map<String, Map<String, Object>> rowsOf(String name, Collection<String> ids, String columns, String held, boolean latest) {
        Set<String> wanted = new HashSet<>(ids);
        String selected = InfinoQueryTranslator.OSID + ", " + columns;
        List<String> all = new ArrayList<>(wanted);
        List<String> statements = new ArrayList<>();
        for (int from = 0; from < all.size(); from += PROBE_IDS_PER_STATEMENT) {
            statements.add(byIds(name, selected, all.subList(from, Math.min(all.size(), from + PROBE_IDS_PER_STATEMENT)), held));
        }
        Map<String, Map<String, Object>> out = new HashMap<>();
        for (String sql : statements) {
            for (Map<String, Object> row : latest ? latestRows(sql) : sqlRowsWithin(sql, Integer.MAX_VALUE).rows()) {
                Object id = row.get(InfinoQueryTranslator.OSID);
                if (id != null && wanted.contains(id.toString())) {
                    out.put(id.toString(), row);
                }
            }
        }
        return out;
    }

    /** Keep the sources of rows a hit statement returned (id and source columns), for the fetch phase. */
    public static void keepSources(String name, List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) {
            Object id = row.get(InfinoQueryTranslator.OSID);
            Object source = row.get(InfinoQueryTranslator.SOURCE);
            if (id != null && source != null) {
                SOURCES.put(name + "\u0000" + id, source.toString());
            }
        }
    }

    /** Osids of every row matching a full-text query (unranked), for query-scoped aggs. */
    public static List<String> tokenMatchOsids(String n, String c, String q) {
        initSearch();
        List<String> out = new ArrayList<>();
        for (Map<String, Object> row : rows(takeOrThrow(lib.infino_token_match(connFor(n), n, c, q)))) {
            out.add((String) row.get(InfinoQueryTranslator.OSID));
        }
        return out;
    }

    public static String knn(String n, String c, String v, int k) {
        initSearch();
        return takeOrThrow(lib.infino_knn(connFor(n), n, c, v, k));
    }

    public static String hybrid(String n, String tc, String tq, String vc, String v, int k) {
        initSearch();
        return takeOrThrow(lib.infino_hybrid(connFor(n), n, tc, tq, vc, v, k));
    }
}
