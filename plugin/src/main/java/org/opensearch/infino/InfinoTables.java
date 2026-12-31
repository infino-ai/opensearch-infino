/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.mapper.DataStreamFieldMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * The table behind each Infino-backed index, declared from the index
 * mapping and re-declared whenever the mapping moves (a field added), so
 * columns carry their mapped types. Fields the mapping does not name are
 * typed by the engine from the documents.
 *
 * <p>An index in proxy mode has one table whatever its shard count: nothing
 * is routed to a shard. An index in shard mode is written by each
 * primary's engine, and one table has one writer, so an index of several
 * shards keeps a table per shard; one of a single shard keeps proxy mode's
 * name for its one table.
 *
 * <p>A table backs one index. Two live indices can name the same table: an
 * index's name maps to its table with every character a table name may not
 * hold turned into {@code _} ({@code logs.app} and {@code logs_app} both
 * read {@code os_logs_app}), and {@code index.infino.table} names any table
 * at all. The one name the registry's table could be reached by, an index
 * named {@code index} served from one table, maps to {@code os_-index}
 * instead, which no other index name maps to. Of the live indices naming a table, the oldest is served from it
 * and every other one is refused, so an index never reads or writes rows
 * that belong to another, whatever the security plugin lets its user do
 * with the index itself. No index is served from the registry's table.
 *
 * <p>An index created while a live index the table could back already named
 * it is refused for its whole life ({@link InfinoPlugin#INFINO_TABLE_CLAIMED}),
 * and counts for nothing when the table's index is chosen. So deleting the
 * index a table backs hands its rows to none of the indices refused beside
 * it: the table is dropped as if no other index named it (or kept, when it
 * was named explicitly), and an index created after the delete may take it.
 */
public final class InfinoTables {

    private static final Logger log = InfinoLog.getLogger(InfinoTables.class);
    /** What a shard's table adds to the index's table name, before the shard's number. */
    private static final String SHARD_SUFFIX = "_shard";
    /** Where an index's settings name its default similarity. */
    private static final String DEFAULT_SIMILARITY_PREFIX = "index.similarity.default.";
    /** A similarity's setting naming its type. */
    private static final String SIMILARITY_TYPE = "type";
    /** Mapping keys and field types the shard-mode columns are declared with. */
    private static final String PROPERTIES = "properties";
    /** Where a table's mapping declares the columns its engine writes, which the bridge keeps apart from the fields. */
    private static final String ENGINE_COLUMNS = "_engine_columns";
    /**
     * Set on the mapping of a proxy index's table: every new field a document
     * brings is mapped before the document is written ({@link InfinoDynamicMapping}),
     * so the bridge refuses a document that still gives a value to a field the
     * table has no column for and the mapping would map, rather than let the
     * table type that field itself, which the mapping, once it holds the field,
     * could not be applied over (the bridge's {@code MAPPED_FIRST}).
     */
    static final String MAPPED_FIRST = "_mapped_first";
    /**
     * Why the table cannot serve the mapping's analyzers
     * ({@link InfinoAnalyzerActionFilter#analysisRefusal}), at the root of a
     * table mapping: the bridge makes no table from such a mapping, and each
     * write and search of the index fails with the reason. The requests that
     * make or change an index are judged before they run; this holds for
     * every other way an index gets its mapping and settings (a snapshot
     * restore). A table that exists was made from the mapping by a release
     * that indexed such a field with {@code standard}, and is served as it is.
     * A vector's dimension is not judged here: a table made with one the
     * engine does not index is refused by the engine, and an index that got
     * one later (before the requests adding it were judged) holds it as a
     * plain column, and must still open.
     */
    static final String REFUSED_ANALYSIS = "_refused_analysis";
    private static final String TYPE = "type";
    /**
     * The root settings of a mapping that say what it indexes of a document
     * ({@code dynamic: false}, {@code enabled: false}): the bridge keeps a
     * field they leave out of the index in the source only, with no column.
     */
    private static final List<String> INDEXING_SETTINGS = List.of("dynamic", "enabled");
    private static final String KEYWORD = "keyword";
    private static final String LONG = "long";
    /**
     * The type the bridge declares a column of the engine's row ids with, the
     * engine's {@code _id} type, which no field type of a mapping is (the
     * bridge's {@code ENGINE_ID_TYPE}).
     */
    private static final String ENGINE_ID = "infino_engine_id";
    /** An edge index's columns (see {@link InfinoPlugin#INFINO_EDGES}): each end of an edge as its row's table and {@code _id}. */
    private static final List<String> EDGE_TABLES = List.of("src_table", "dst_table");
    private static final List<String> EDGE_IDS = List.of("src_id", "dst_id");

    /** The index, mapping and settings version each table was last declared from, by table. */
    private final Map<String, Declared> declared = new ConcurrentHashMap<>();

    /**
     * Every table this node has been asked for ({@link #declare}): the tables
     * whose view a refresh moves here ({@link InfinoViewRefresh#here}). Noted
     * before the table is declared, which opens it, so a refresh that arrives
     * while the open runs moves the view the open may have read just before
     * the refreshed commit. Names only, a few bytes for each table the node
     * has served.
     */
    private final Set<String> used = ConcurrentHashMap.newKeySet();

    /**
     * The index a table was declared for, by its UUID (null in a test), and
     * the mapping and settings versions it was declared from.
     */
    private record Declared(String uuid, long version, long settingsVersion) {
        /**
         * Whether the table holds {@code md}'s mapping already: declared for
         * the same index from that mapping or a later one, under those
         * settings or later ones. A table is never declared from an older
         * mapping than the one it holds: a bulk that read the cluster state
         * before a newer mapping was applied would otherwise put the older
         * mapping's rules back over the newer one's while a bulk checked
         * against the newer one is written. The settings count too: they
         * say which fields the {@code pattern} analyzer indexes
         * ({@link InfinoPatternAnalyzer}), and an index's analysis can be
         * changed while it is closed, with no new mapping.
         */
        boolean covers(IndexMetadata md) {
            return md.getIndexUUID().equals(uuid) && version >= md.getMappingVersion() && settingsVersion >= md.getSettingsVersion();
        }
    }

    /**
     * The row limit's last refusal ({@code why}) of a declaration a read made
     * of a table, sent at {@code sent} ({@link System#nanoTime}) over the
     * {@code over}-th connection, and the index versions it was made from.
     */
    private record Refused(String uuid, long version, long settingsVersion, long sent, long over, InfinoNative.InfinoException why) {
        /**
         * Whether the refusal answers a read of {@code md} that asked at
         * {@code asked}: the call was sent after, so the read would be told no
         * later news by a call of its own. Reads that arrive while one asks
         * then share the next answer, rather than each calling in turn.
         */
        boolean answers(IndexMetadata md, long asked, long over) {
            return sent - asked >= 0
                && this.over == over
                && md.getIndexUUID().equals(uuid)
                && md.getMappingVersion() == version
                && md.getSettingsVersion() == settingsVersion;
        }
    }

    /** By table, until it is declared or gone; read and written under the table's lock ({@link #declaringLock}). */
    private final Map<String, Refused> refusedForReads = new ConcurrentHashMap<>();

    /** The connection {@link #declared} was filled over, as {@link InfinoNative#opens} counts them. */
    private volatile long declaredOver = -1;

    /** How many locks {@link #declaring} holds. */
    private static final int DECLARING_STRIPES = 64;

    /**
     * The locks a table is declared under, one picked by its name
     * ({@link #declaringLock}). A declaration can wait on the hosted service,
     * so it holds one of many locks and never one every table shares: a
     * service that does not answer holds back the declarations of the
     * tables of that lock alone, each until its own call gives up, and not
     * every shard starting on the node one after another. The locks are
     * fixed, not one kept per table, so a dropped table leaves none behind,
     * and a lock is never replaced while a declaration holds it, which
     * would let a second declaration of the same table run at once. A
     * declaration declares no other table while it holds its lock, so two
     * tables sharing a lock cannot wait on each other.
     */
    private final Object[] declaring = Stream.generate(Object::new).limit(DECLARING_STRIPES).toArray();

    /** The live Infino-backed indices naming each table, as one cluster metadata holds them. */
    private record Naming(Metadata metadata, Map<String, List<IndexMetadata>> byTable) {}

    /**
     * The naming of the metadata the node last applied, taken from a cluster
     * state listener ({@link #observe}): a table is declared on the applier
     * thread too (a shard starting), where the cluster state may not be read.
     */
    private volatile Naming naming;

    /** Note {@code table} as asked for on this node ({@link #used}). */
    void noteUsed(String table) {
        used.add(table);
    }

    /** Whether this node has been asked for {@code table} ({@link #used}), so may hold a view of it that a refresh moves. */
    boolean used(String table) {
        return used.contains(table);
    }

    /** The index's table, declared from its current mapping if it has not been. */
    public String ensure(IndexMetadata md) {
        return declare(InfinoNative.tableFor(md.getIndex(), md.getSettings()), md);
    }

    /** The table holding one shard's rows, declared from the index's current mapping if it has not been. */
    public String ensure(IndexMetadata md, int shard) {
        return declare(shardTable(InfinoNative.tableFor(md.getIndex(), md.getSettings()), shard, md.getSettings()), md);
    }

    /**
     * {@link #ensure(IndexMetadata)} for a read. The hosted service refuses
     * to create a table, or to add columns to one, for an account that stores
     * as many rows as it may; a read adds nothing, so it goes on without
     * them: a table that does not exist is read as an empty index, and a
     * field the table has no column for as one no document has a value of
     * ({@link InfinoNative#readWithout}). No row is missed so, since the
     * service refuses the rows that would need them too. Every other refusal
     * still fails the read: a key without the right to the call, say, tells
     * nothing of what the table holds. The table is not taken as declared:
     * each such read asks again, so the first one after another node creates
     * the table, or after rows are deleted, reads it whole.
     */
    public String forRead(IndexMetadata md) {
        return declareForRead(InfinoNative.tableFor(md.getIndex(), md.getSettings()), md);
    }

    /** {@link #forRead(IndexMetadata)} of the table holding one shard's rows. */
    public String forRead(IndexMetadata md, int shard) {
        return declareForRead(shardTable(InfinoNative.tableFor(md.getIndex(), md.getSettings()), shard, md.getSettings()), md);
    }

    /** Every table holding the index's rows, each as {@link #forRead(IndexMetadata, int)} gives it: one per shard in shard mode, else the one. */
    public List<String> allForRead(IndexMetadata md) {
        List<String> out = new ArrayList<>();
        for (String table : tablesOf(md)) {
            out.add(declareForRead(table, md));
        }
        return out;
    }

    /** Every table holding an index's rows: one per shard in shard mode, else the one. */
    static List<String> tablesOf(IndexMetadata md) {
        return tablesOf(md.getIndex().getName(), md.getSettings());
    }

    /** Every table that would hold the rows of an index of this name and these settings, as {@link #tablesOf(IndexMetadata)} names them. */
    static List<String> tablesOf(String name, Settings settings) {
        String table = InfinoNative.tableFor(name, settings);
        if (oneTable(settings)) {
            return List.of(table);
        }
        int shards = IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.get(settings);
        List<String> out = new ArrayList<>(shards);
        for (int shard = 0; shard < shards; shard++) {
            out.add(shardTable(table, shard, settings));
        }
        return out;
    }

    /** Whether the index may be served from its tables at all: it was not created beside a live index they could back. */
    static boolean free(IndexMetadata md) {
        return InfinoPlugin.INFINO_TABLE_CLAIMED.get(md.getSettings());
    }

    /** The Infino-backed indices of those given that name each table, by table. */
    static Map<String, List<IndexMetadata>> naming(Iterable<IndexMetadata> indices) {
        Map<String, List<IndexMetadata>> out = new HashMap<>();
        for (IndexMetadata md : indices) {
            if (!md.getSettings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)) {
                continue;
            }
            for (String table : tablesOf(md)) {
                out.computeIfAbsent(table, t -> new ArrayList<>(1)).add(md);
            }
        }
        return out;
    }

    /**
     * The index a table backs, of the live indices naming it: the oldest (by
     * creation, then by UUID, so every node picks the same one) of those not
     * created refused (see {@link #free}); null when none is.
     */
    static Index owner(List<IndexMetadata> naming) {
        IndexMetadata oldest = null;
        for (IndexMetadata md : naming) {
            if (!free(md)) {
                continue;
            }
            if (oldest == null) {
                oldest = md;
                continue;
            }
            int c = Long.compare(md.getCreationDate(), oldest.getCreationDate());
            if (c < 0 || (c == 0 && md.getIndexUUID().compareTo(oldest.getIndexUUID()) < 0)) {
                oldest = md;
            }
        }
        return oldest == null ? null : oldest.getIndex();
    }

    /**
     * Refuse an index of this name and these settings when one of its tables
     * would be the registry's, which only {@code index.infino.table} can name
     * (no index name maps to it), as a template may.
     */
    static void refuseRegistryTable(String name, Settings settings) {
        for (String table : tablesOf(name, settings)) {
            if (InfinoRegistry.TABLE.equals(table)) {
                throw registryTable(name, table);
            }
        }
    }

    private static IllegalArgumentException registryTable(String name, String table) {
        return new IllegalArgumentException(
            "[infino] index [" + name + "] would be served from table [" + table + "], which holds the registry of the cluster's indices"
        );
    }

    /**
     * Refuse to serve {@code md} from {@code table} when the table is not
     * its own: the registry's, one an older live index of {@code naming}
     * (see {@link #naming}) is served from, or one {@code md} was created
     * refused from (see {@link #free}).
     */
    static void claim(String table, IndexMetadata md, Map<String, List<IndexMetadata>> naming) {
        String name = md.getIndex().getName();
        if (InfinoRegistry.TABLE.equals(table)) {
            throw registryTable(name, table);
        }
        List<IndexMetadata> named = naming.getOrDefault(table, List.of());
        Index owner = owner(named);
        if (owner != null && !owner.equals(md.getIndex())) {
            String database = InfinoPlugin.INFINO_DATABASE.get(md.getSettings());
            boolean sameDatabase = named.stream()
                .anyMatch(o -> o.getIndex().equals(owner) && database.equals(InfinoPlugin.INFINO_DATABASE.get(o.getSettings())));
            // An index of another database is another tenant's, so its name is not told.
            throw new IllegalArgumentException(
                "[infino] index ["
                    + name
                    + "] would be served from table ["
                    + table
                    + "], which "
                    + (sameDatabase ? "backs index [" + owner.getName() + "]" : "backs an index of another database")
            );
        }
        if (!free(md)) {
            throw new IllegalArgumentException(
                "[infino] index [" + name + "] was created while table [" + table + "] backed another index, and is never served from it"
            );
        }
    }

    /**
     * Whether an index created now under {@code name} with {@code settings}
     * would be free to take its tables: no live index they could back names
     * any of them, as the metadata last applied holds them. The cluster
     * manager stamps the answer on the index as it creates it
     * ({@link InfinoPlugin#INFINO_TABLE_CLAIMED}).
     */
    boolean claimable(String name, Settings settings) {
        Naming known = naming;
        return claimable(tablesOf(name, settings), known == null ? Map.of() : known.byTable());
    }

    /** Whether no live index of {@code naming} that {@code tables} could back names any of them. */
    static boolean claimable(List<String> tables, Map<String, List<IndexMetadata>> naming) {
        for (String table : tables) {
            if (owner(naming.getOrDefault(table, List.of())) != null) {
                return false;
            }
        }
        return true;
    }

    /** Take the metadata the node applied; called from a cluster state listener, after the state is applied. */
    void observe(Metadata metadata) {
        namingOf(metadata);
    }

    /**
     * The settings of the index {@code table} backs, as the metadata the node
     * last applied holds them ({@link #observe}): what a query reads from
     * the index rather than the request, such as the fields a query naming
     * none searches ({@code index.query.default_field}). Empty, so every
     * setting at its default, when the node knows no such index.
     */
    Settings indexSettings(String table) {
        Naming known = naming;
        List<IndexMetadata> backing = known == null ? List.of() : known.byTable().getOrDefault(table, List.of());
        Index owner = owner(backing);
        for (IndexMetadata md : backing) {
            if (md.getIndex().equals(owner)) {
                return md.getSettings();
            }
        }
        return Settings.EMPTY;
    }

    /**
     * The name of the index {@code table} backs (see {@link #owner}), as the
     * metadata the node last applied names it; null when no live index is
     * served from it, or before the node has applied any.
     */
    String indexOf(String table) {
        Naming known = naming;
        if (known == null) {
            return null;
        }
        Index owner = owner(known.byTable().getOrDefault(table, List.of()));
        return owner == null ? null : owner.getName();
    }

    /** Whether every table of {@code md} is its own, as {@code metadata} names them (see {@link #claim}). */
    boolean owns(IndexMetadata md, Metadata metadata) {
        if (!free(md)) {
            return false;
        }
        Map<String, List<IndexMetadata>> byTable = namingOf(metadata);
        for (String table : tablesOf(md)) {
            if (InfinoRegistry.TABLE.equals(table) || !md.getIndex().equals(owner(byTable.getOrDefault(table, List.of())))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether deleting {@code gone}, whose table was in {@code database}
     * ({@link InfinoPlugin#INFINO_DATABASE}), must leave {@code table}: it is
     * the registry's, or a live index other than {@code gone} that the table
     * could back names it in the same database, as the metadata last applied
     * holds them (the delete runs on the applier, before the state without
     * {@code gone} is the node's). An index created refused beside
     * {@code gone} keeps nothing: the table's rows were never its own. Nor
     * does an index of another database: a table of the same name there is
     * another table.
     */
    boolean keptAfterDelete(String table, String database, Index gone) {
        if (InfinoRegistry.TABLE.equals(table)) {
            return true;
        }
        Naming known = naming;
        if (known == null) {
            return false;
        }
        for (IndexMetadata md : known.byTable().getOrDefault(table, List.of())) {
            if (!md.getIndex().equals(gone) && free(md) && database.equals(InfinoPlugin.INFINO_DATABASE.get(md.getSettings()))) {
                return true;
            }
        }
        return false;
    }

    private Map<String, List<IndexMetadata>> namingOf(Metadata metadata) {
        Naming known = naming;
        if (known != null && known.metadata() == metadata) {
            return known.byTable();
        }
        Map<String, List<IndexMetadata>> byTable = naming(metadata.indices().values());
        naming = new Naming(metadata, byTable);
        return byTable;
    }

    /** The table holding the document {@code id} (routed by {@code routing} when given), as its shard is chosen for a write. */
    public String ensureForDocument(IndexMetadata md, String id, String routing) {
        if (oneTable(md.getSettings())) {
            return ensure(md);
        }
        return ensure(md, OperationRouting.generateShardId(md, id, routing));
    }

    /** {@link #forRead(IndexMetadata)} of the table {@link #ensureForDocument} names. */
    public String documentForRead(IndexMetadata md, String id, String routing) {
        if (oneTable(md.getSettings())) {
            return forRead(md);
        }
        return forRead(md, OperationRouting.generateShardId(md, id, routing));
    }

    /** The name of one shard's table, from the index's table name and settings. */
    static String shardTable(String indexTable, int shard, Settings indexSettings) {
        return oneTable(indexSettings) ? indexTable : indexTable + SHARD_SUFFIX + shard;
    }

    /** Whether an index with these settings keeps its rows in one table: in proxy mode, or of a single shard. */
    static boolean oneTable(Settings indexSettings) {
        return !InfinoPlugin.inShardMode(indexSettings) || IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.get(indexSettings) == 1;
    }

    private String declareForRead(String table, IndexMetadata md) {
        try {
            return declare(table, md, true);
        } catch (InfinoNative.InfinoException e) {
            if (e.lacking() == null) {
                throw e;
            }
            return table;
        }
    }

    private String declare(String table, IndexMetadata md) {
        return declare(table, md, false);
    }

    /**
     * {@link #ensure} of {@code table}. A refusal for the account's row limit
     * is thrown with what the table lacks ({@link
     * InfinoNative.InfinoException#lacking}), once the table can be read
     * without it when the caller is {@code reading}.
     */
    private String declare(String table, IndexMetadata md, boolean reading) {
        long asked = System.nanoTime();
        noteUsed(table);
        Naming known = naming;
        claim(table, md, known == null ? Map.of() : known.byTable());
        long version = md.getMappingVersion();
        forgetOver(InfinoNative.opens());
        Declared last = declared.get(table);
        if (last != null && last.covers(md)) {
            return table;
        }
        synchronized (declaringLock(table)) {
            // Declaring opens the connection if none is open, which counts as one more.
            InfinoNative.init();
            long over = InfinoNative.opens();
            forgetOver(over);
            last = declared.get(table);
            if (last != null && last.covers(md)) {
                return table;
            }
            Refused refused = reading ? refusedForReads.get(table) : null;
            if (refused != null && refused.answers(md, asked, over)) {
                throw refused.why();
            }
            String mapping = tableMapping(md);
            boolean bm25 = defaultBm25(md.getSettings());
            long sent = System.nanoTime();
            try {
                InfinoNative.ensureTable(table, mapping, bm25, InfinoPlugin.INFINO_ATTACHED.get(md.getSettings()));
            } catch (InfinoNative.InfinoException e) {
                if (reading && e.lacking() != null) {
                    InfinoNative.readWithout(table, mapping, bm25, e.lacking());
                    refusedForReads.put(table, new Refused(md.getIndexUUID(), version, md.getSettingsVersion(), sent, over, e));
                }
                throw e;
            }
            refusedForReads.remove(table);
            noteDeclared(table, md.getIndexUUID(), version, md.getSettingsVersion(), over);
            log.info("[infino] table {} declared from mapping version {} of {}", table, version, md.getIndex().getName());
        }
        return table;
    }

    /**
     * Note the table as declared from mapping {@code version} over the
     * {@code over}-th connection, unless another has opened since: the
     * declaration is then not on the connection in use, and the table's
     * next use declares it again. Under the lock {@link #forgetOver} clears
     * under, so no declaration over an old connection is kept past a clear.
     */
    private synchronized void noteDeclared(String table, String uuid, long version, long settingsVersion, long over) {
        if (declaredOver == over && InfinoNative.opens() == over) {
            declared.put(table, new Declared(uuid, version, settingsVersion));
        }
    }

    /**
     * Whether the index's default similarity is the default BM25: it names
     * none, or names BM25 with no parameters of its own.
     */
    static boolean defaultBm25(Settings indexSettings) {
        Settings similarity = indexSettings.getByPrefix(DEFAULT_SIMILARITY_PREFIX);
        return similarity.isEmpty() || similarity.keySet().equals(Set.of(SIMILARITY_TYPE)) && InfinoNative.BM25.equals(similarity.get(SIMILARITY_TYPE));
    }

    /**
     * The mapping a table is declared from: the index's, and for an index in
     * shard mode the columns its engine writes beside the documents' fields
     * (a row's routing value, the operation that wrote it, and its
     * generation), declared so that every batch is converted against
     * declared columns rather than typed from its documents. They are
     * declared apart from the fields ({@link #ENGINE_COLUMNS}): a field of
     * the same name keeps a column of its own, as a field named like the
     * sequence number column every table has does. An edge index's table
     * declares its edge columns as the engine's graph walks read them,
     * whatever the mapping says of them: the tables as strings, the ids as
     * the engine's id type. The mapping's root {@code dynamic} and
     * {@code enabled} go along ({@link #INDEXING_SETTINGS}). A proxy index's
     * table is marked as one whose new fields are mapped first
     * ({@link #MAPPED_FIRST}). It says too which fields another analyzer than
     * {@code standard} indexes, and why a table is not made for it
     * ({@link #analysis}).
     */
    @SuppressWarnings("unchecked")
    static String tableMapping(IndexMetadata md) {
        MappingMetadata mapping = md.mapping();
        boolean stamped = InfinoPlugin.inShardMode(md.getSettings());
        boolean edges = InfinoPlugin.INFINO_EDGES.get(md.getSettings());
        if (!stamped && !edges) {
            Map<String, Object> table = new LinkedHashMap<>(mapping == null ? Map.of() : mapping.sourceAsMap());
            table.put(MAPPED_FIRST, true);
            analysis(table, md);
            return json(table);
        }
        Map<String, Object> source = mapping == null ? Map.of() : mapping.sourceAsMap();
        Map<String, Object> properties = new LinkedHashMap<>();
        Object declared = source.get(PROPERTIES);
        if (declared instanceof Map<?, ?> m) {
            properties.putAll((Map<String, Object>) m);
        }
        if (edges) {
            EDGE_TABLES.forEach(column -> properties.put(column, Map.of(TYPE, KEYWORD)));
            EDGE_IDS.forEach(column -> properties.put(column, Map.of(TYPE, ENGINE_ID)));
        }
        Map<String, Object> table = new LinkedHashMap<>();
        table.put(PROPERTIES, properties);
        for (String setting : INDEXING_SETTINGS) {
            Object value = source.get(setting);
            if (value != null) {
                table.put(setting, value);
            }
        }
        if (stamped) {
            Map<String, Object> engine = new LinkedHashMap<>();
            engine.put(InfinoQueryTranslator.ROUTING, Map.of(TYPE, KEYWORD));
            engine.put(InfinoQueryTranslator.OP, Map.of(TYPE, LONG));
            engine.put(InfinoQueryTranslator.GEN, Map.of(TYPE, LONG));
            table.put(ENGINE_COLUMNS, engine);
        }
        // A data stream's timestamp field, which the bridge requires of each document.
        Object stream = source.get(DataStreamFieldMapper.NAME);
        if (stream != null) {
            table.put(DataStreamFieldMapper.NAME, stream);
        }
        if (!stamped) {
            table.put(MAPPED_FIRST, true);
        }
        analysis(table, md);
        return json(table);
    }

    /**
     * Say, at the root of a table mapping, how its text fields are analyzed:
     * those the table indexes with the engine's {@code pattern} or
     * {@code split_by_non_alpha} analyzer ({@link InfinoPatternAnalyzer}),
     * under each one's key, and under {@link #REFUSED_ANALYSIS} why the table
     * cannot serve the mapping; none, no key.
     */
    @SuppressWarnings("unchecked")
    private static void analysis(Map<String, Object> table, IndexMetadata md) {
        Settings settings = md.getSettings();
        Object properties = table.get(PROPERTIES);
        for (InfinoPatternAnalyzer.Split split : InfinoPatternAnalyzer.Split.values()) {
            List<String> fields = InfinoPatternAnalyzer.fields(
                properties instanceof Map<?, ?> m ? (Map<String, Object>) m : null,
                settings,
                split
            );
            if (!fields.isEmpty()) {
                table.put(split.key, fields);
            }
        }
        String why = md.mapping() == null ? null : InfinoAnalyzerActionFilter.analysisRefusal(md.mapping().sourceAsMap(), settings);
        if (why != null) {
            table.put(REFUSED_ANALYSIS, why);
        }
    }

    private static String json(Map<String, Object> map) {
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.map(map);
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Forget every declaration made over a connection other than the
     * {@code opens}-th: the connection holds what a table was declared
     * with, an attached table's view among it, and a new one (another
     * account, new credentials) holds none, so each table is declared again
     * on its next use.
     */
    void forgetOver(long opens) {
        if (declaredOver == opens) {
            return;
        }
        synchronized (this) {
            if (declaredOver != opens) {
                declared.clear();
                declaredOver = opens;
            }
        }
    }

    /** The lock {@code table} is declared under ({@link #declaring}). */
    private Object declaringLock(String table) {
        return declaring[Math.floorMod(table.hashCode(), declaring.length)];
    }

    /** Note the table as declared from mapping {@code version}, as {@link #ensure} does once it has declared it; for tests. */
    void declaredForTest(String table, long version) {
        declared.put(table, new Declared(null, version, 0));
    }

    /** Whether the table is declared from mapping {@code version} over the current connection. */
    boolean declaredAt(String table, long version) {
        Declared last = declared.get(table);
        return last != null && last.version() == version;
    }

    /** The table is gone; a later index under the same name declares afresh. */
    public void forget(String table) {
        declared.remove(table);
        refusedForReads.remove(table);
        InfinoEngine.forgetMoved(table);
    }

    /** Whether anything is kept for {@code table}; for tests. */
    boolean keepsAnythingFor(String table) {
        return declared.containsKey(table) || refusedForReads.containsKey(table);
    }
}
