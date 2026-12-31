/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider;
import org.opensearch.common.lifecycle.LifecycleComponent;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.SecureSetting;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsFilter;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.common.settings.SecureString;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.env.Environment;
import org.opensearch.http.HttpTransportSettings;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.EngineFactory;
import org.opensearch.index.shard.IndexEventListener;
import org.opensearch.index.shard.IndexSettingProvider;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.monitor.jvm.JvmInfo;
import org.opensearch.monitor.os.OsProbe;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.ClusterPlugin;
import org.opensearch.plugins.EnginePlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.rest.RestController;
import org.opensearch.rest.RestHandler;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.fetch.FetchSubPhase;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QueryPhaseSearcher;
import org.opensearch.threadpool.ExecutorBuilder;
import org.opensearch.threadpool.FixedExecutorBuilder;
import org.opensearch.threadpool.ThreadPool;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Backs an index with an Infino table. Every index the cluster creates gets
 * {@code index.infino.enabled} unless its request or template sets it (node
 * setting {@code infino.index.default_enabled}, on by default).
 *
 * <p>A new Infino-backed index is in proxy mode unless its request, a
 * template or the node ({@link #INFINO_INDEX_MODE}) names shard mode; the
 * mode is fixed when the index is created (see {@link #INFINO_MODE}).
 *
 * <p>In shard mode ({@code index.infino.mode: shard}) an index is served
 * through its shards: OpenSearch's own write path through
 * {@link InfinoEngine}, over a Lucene index holding each document's
 * identity only, and each shard's query and fetch phases
 * answered from its table by the same planner
 * ({@link InfinoQueryPhaseSearcher}).
 *
 * <p>In proxy mode ({@code index.infino.mode: proxy}) bulk, search and get
 * are answered from the table at the action layer, before they are routed
 * to a shard, so no document is ever written to Lucene and the node holds
 * no index data of its own. The index itself exists in cluster state as a
 * name, a mapping (which declares the table's columns) and its settings;
 * its one shard stays empty.
 *
 * <p>The table is {@code index.infino.table} when set, else named after the
 * index. A table backs one live index (see {@link InfinoTables}). It is
 * dropped when the index is deleted unless it was named explicitly, so an
 * index recreated on a fresh cluster with the same setting reattaches to the
 * rows its predecessor wrote.
 */
public class InfinoPlugin extends Plugin implements ActionPlugin, SearchPlugin, EnginePlugin, ClusterPlugin {

    private static final Logger log = InfinoLog.getLogger(InfinoPlugin.class);

    public static final Setting<Boolean> INFINO_ENABLED = Setting.boolSetting("index.infino.enabled", false, Setting.Property.IndexScope);

    /** {@link #INFINO_MODE}: served before any shard, from the table; no Lucene. The mode a new index gets (see {@link #INFINO_INDEX_MODE}). */
    public static final String MODE_PROXY = "proxy";
    /** {@link #INFINO_MODE}: served through the shard's engine and query phase, over a Lucene skeleton. */
    public static final String MODE_SHARD = "shard";
    /**
     * The name shard mode had before it was called shard mode. Indices,
     * templates and registry rows written then carry it, and the mode is
     * final, so it is still read, as shard mode. It is also what a new index
     * given shard mode without asking for it is stamped with
     * ({@link #stampedMode}).
     */
    static final String MODE_SHARD_FORMER_NAME = "default";

    /**
     * Where an Infino-backed index is served. {@code shard} keeps
     * OpenSearch's own write path through {@link InfinoEngine}, whose Lucene
     * index holds each document's identity only, and answers the shard's
     * query phase from the table ({@link InfinoQueryPhaseSearcher}), a table
     * per shard; it needs {@link #SHARD_MODE_ENABLED} on the node.
     * {@code proxy} answers bulk, search and get before the request reaches a
     * shard, and nothing is written to Lucene.
     *
     * <p>Every Infino-backed index is created with its mode set (see
     * {@link #getAdditionalIndexSettingProviders}): a new one is in proxy mode
     * unless its request, a template or {@link #INFINO_INDEX_MODE} says
     * otherwise. The setting's own default, what an index without the
     * setting is read as, stays shard mode: before proxy mode became the
     * default for new indices, an index without a mode was in shard mode,
     * and the mode of an index must never change under it.
     */
    public static final Setting<String> INFINO_MODE = new Setting<>(
        "index.infino.mode",
        MODE_SHARD,
        mode -> parseMode("index.infino.mode", mode),
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * The mode an Infino-backed index is created in when neither its request
     * nor a template names one: proxy unless the node says shard. An index
     * attached to a table made outside the plugin is in proxy mode whatever
     * this says. The cluster manager's setting decides, and a node that
     * takes a bulk for a missing index cannot tell which mode it will get,
     * so set it the same on every node.
     */
    public static final Setting<String> INFINO_INDEX_MODE = new Setting<>(
        "infino.index.mode",
        MODE_PROXY,
        mode -> parseMode("infino.index.mode", mode),
        Setting.Property.NodeScope
    );

    /**
     * {@code mode} as a mode: {@link #MODE_PROXY} or {@link #MODE_SHARD},
     * with {@link #MODE_SHARD_FORMER_NAME} read as shard mode.
     */
    static String parseMode(String key, String mode) {
        if (MODE_PROXY.equals(mode) || MODE_SHARD.equals(mode)) {
            return mode;
        }
        if (MODE_SHARD_FORMER_NAME.equals(mode)) {
            return MODE_SHARD;
        }
        throw new IllegalArgumentException("[" + key + "] must be [" + MODE_PROXY + "] or [" + MODE_SHARD + "], got [" + mode + "]");
    }

    /** {@link #SHARD_MODE_ENABLED} under the name it had before shard mode was called shard mode, still read when the new name is not set. */
    static final Setting<Boolean> SHARD_MODE_ENABLED_FORMER_NAME = Setting.boolSetting(
        "infino.default_mode.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Deprecated
    );

    /**
     * Whether this node serves shard-mode indices. On by default, so an
     * index created in shard mode is served on every node. A node turns it
     * off where another search plugin needs the node's one query-phase
     * searcher (neural search's hybrid query, for one); it then serves proxy
     * mode only. Unset on a node with neural search installed, it is off
     * (see {@link #servesShardMode}). Read under its former name,
     * {@code infino.default_mode.enabled}, when unset.
     */
    public static final Setting<Boolean> SHARD_MODE_ENABLED = Setting.boolSetting(
        "infino.shard_mode.enabled",
        SHARD_MODE_ENABLED_FORMER_NAME,
        Setting.Property.NodeScope
    );

    /**
     * The OpenSearch bundle's neural search plugin, which registers a
     * query-phase searcher of its own (for its hybrid query). OpenSearch
     * starts a node with one at most.
     */
    static final String NEURAL_SEARCH_PLUGIN = "opensearch-neural-search";
    /** This plugin's name, as build.gradle gives it: the directory it installs into. */
    static final String PLUGIN_NAME = "infino-engine";

    /**
     * Set by the registry on an index it recreates on a fresh cluster (see
     * {@link InfinoRegistry}): the index's table already holds rows, which
     * a shard-mode index's new Lucene skeleton knows nothing of. Its
     * primary starts empty over them, so its skeleton is rebuilt, as any
     * such primary's is (see {@link InfinoEngine}).
     */
    public static final Setting<Boolean> INFINO_REBUILT = Setting.boolSetting(
        "index.infino.rebuilt",
        false,
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * Whether the index holds a graph's edges, for the engine's graph walks
     * over the SQL route ({@code graph_walk}, {@code graph_rank}): each
     * document is one edge, from the row {@code src_id} of the table
     * {@code src_table} to the row {@code dst_id} of the table
     * {@code dst_table}, each row named as the engine names it, by its table
     * and its {@code _id} (as a SQL read gives them). The index's table
     * declares those columns with the engine's types, and builds the
     * adjacency index the walks read each time it is compacted, so an edge
     * is walked from the compaction after its write.
     */
    public static final Setting<Boolean> INFINO_EDGES = Setting.boolSetting(
        "index.infino.edges",
        false,
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /** The table behind the index, when it is to be named explicitly (to reattach an index to its rows). */
    public static final Setting<String> INFINO_TABLE = Setting.simpleString(
        "index.infino.table",
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * The database the index's table lives in, apart from the node's own: one
     * of {@code infino.databases} on a node with its own storage, any name on
     * the hosted service. Each database is a catalog of its own, opened on a
     * connection of its own with its own storage (or hosted database), key,
     * cache directory and memory budget, so the index's rows are kept apart
     * from every other database's below the plugin, not only by the rules the
     * plugin applies to a request. Unset (the default): the node's own. Set it
     * from an index template per tenant's index pattern; it is fixed when the
     * index is created, and only a proxy-mode index takes one.
     */
    public static final Setting<String> INFINO_DATABASE = Setting.simpleString(
        "index.infino.database",
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /** What a setting of {@code infino.databases.<name>} begins with. */
    static final String DATABASES_PREFIX = "infino.databases.";

    /**
     * A database's storage on a node that keeps its tables on storage of its
     * own: a URI as {@code -Dinfino.uri} is ({@code file:///abs/path},
     * {@code s3://bucket/prefix}), other than the node's own, so the
     * database's files sit under their own permissions and keys. Not set for a
     * node on the hosted service, whose databases are the ones of that name on
     * its service. Set the same on every node.
     */
    public static final Setting.AffixSetting<String> DATABASE_URI = Setting.affixKeySetting(
        DATABASES_PREFIX,
        "uri",
        key -> Setting.simpleString(key, Setting.Property.NodeScope)
    );

    /**
     * A database's own key on the hosted service, from the keystore
     * ({@code opensearch-keystore add infino.databases.<name>.api_key}): the
     * database is opened with it rather than the node's key.
     */
    public static final Setting.AffixSetting<SecureString> DATABASE_API_KEY = Setting.affixKeySetting(
        DATABASES_PREFIX,
        "api_key",
        key -> SecureSetting.secureString(key, null)
    );

    /**
     * The native memory a database's connection may hold at once, out of the
     * node's {@link #MEMORY_BUDGET}: unset, an even share of it among the
     * node's own connection and each configured database's. The node's own
     * connection keeps what the databases leave, so the budgets together never
     * pass the node's, and a database that runs out is refused (429) without
     * taking memory from the others. While the node's budget bounds it, each
     * connection's budget, set or shared, is at least
     * {@link #MEMORY_BUDGET_MIN}, so {@code 0} is refused rather than taken
     * as no bound; budgets under it fail the node's start.
     */
    public static final Setting.AffixSetting<ByteSizeValue> DATABASE_MEMORY_BUDGET = Setting.affixKeySetting(
        DATABASES_PREFIX,
        "memory_budget",
        key -> Setting.byteSizeSetting(key, ByteSizeValue.ZERO, Setting.Property.NodeScope)
    );

    /** The service's rule for a database name, which a database's cache directory is named by too. */
    private static final Pattern DATABASE_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,127}");

    /**
     * Whether the index is attached to a table that existed before it,
     * named in {@link #INFINO_TABLE}: one made and filled outside the
     * plugin, which holds none of the columns the plugin writes beside a
     * document. Such a table is read as it is and never changed: nothing is
     * added to it when the index is created, a mapped field it has no column
     * for is refused, and so are every write to the index and every update
     * of its mapping ({@link InfinoAttachedMappingActionFilter}). An
     * attached index is served in proxy mode, and its table stays when the
     * index is deleted, as any named table does.
     */
    public static final Setting<Boolean> INFINO_ATTACHED = Setting.boolSetting(
        "index.infino.attached",
        false,
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * Whether the index was free to take its table when it was created: set
     * by the cluster at creation ({@link #getAdditionalIndexSettingProviders}),
     * false when a live index the table could back already named it. An
     * index created false is never served from the table, not even after
     * that index is deleted, so a younger index named onto a table never
     * inherits the rows of the one it was refused beside (see
     * {@link InfinoTables}). Private, so no request or template sets it; not
     * copied to a resized index, which is a new index. An index created
     * before the setting carries none and counts as free, as it always has.
     */
    public static final Setting<Boolean> INFINO_TABLE_CLAIMED = Setting.boolSetting(
        "index.infino.table_claimed",
        true,
        Setting.Property.IndexScope,
        Setting.Property.PrivateIndex,
        Setting.Property.Final,
        Setting.Property.NotCopyableOnResize
    );

    /**
     * How often an index's table is compacted. Every append commits as its
     * own superfile, so without this a steady stream of events leaves the
     * table as thousands of small files.
     */
    public static final Setting<TimeValue> OPTIMIZE_INTERVAL = Setting.timeSetting(
        "index.infino.optimize_interval",
        TimeValue.timeValueSeconds(60),
        TimeValue.timeValueSeconds(5),
        Setting.Property.IndexScope,
        Setting.Property.Dynamic
    );

    /**
     * Whether every index the cluster creates is Infino-backed unless its own
     * settings say otherwise: on by default, so the node keeps no index data
     * of its own, the indices other plugins create for themselves included.
     */
    public static final Setting<Boolean> INFINO_DEFAULT_ENABLED = Setting.boolSetting("infino.index.default_enabled", true, Setting.Property.NodeScope);

    /**
     * The hosted account the node's tables live on, in the node's own
     * settings (see {@link InfinoAccount}): the service URL and the database
     * in opensearch.yml, the key in the node's keystore. A node is configured
     * and started; nothing about the account lives in the cluster, so a node
     * with an empty data directory serves the account's tables as soon as it
     * is up. Empty when the node runs over its own storage.
     */
    public static final Setting<String> PLATFORM_URL = Setting.simpleString("infino.platform.url", Setting.Property.NodeScope);
    /** The account's database; the cluster's name, mapped to the service's rule, when unset. */
    public static final Setting<String> PLATFORM_DATABASE = Setting.simpleString("infino.platform.database", Setting.Property.NodeScope);
    /** The account's key, from the keystore ({@code opensearch-keystore add infino.platform.api_key}); {@code INFINO_API_KEY} in the environment is read when unset. */
    public static final Setting<SecureString> PLATFORM_API_KEY = SecureSetting.secureString("infino.platform.api_key", null);
    /** The hosted service a trial is asked from when the request names none. */
    public static final Setting<String> PLATFORM_DEFAULT_URL = Setting.simpleString(
        "infino.platform.default_url",
        InfinoAccount.DEFAULT_PLATFORM_URL,
        Setting.Property.NodeScope
    );

    /**
     * Where the engine keeps a local copy of what it reads from the node's own
     * storage, {@code infino-cache} under the node's first data path when
     * unset. Without one, a table opened after a restart reads its whole file
     * from storage on every query. Not used for a hosted account, which keeps
     * nothing on the node.
     */
    public static final Setting<String> CACHE_DIR = Setting.simpleString("infino.cache.dir", Setting.Property.NodeScope);

    /**
     * What the JVM holds beyond its heap, as {@link #MEMORY_BUDGET}'s default
     * counts it: direct buffers, class metadata, compiled code, thread stacks
     * and the collector's own structures. Direct buffers are counted by what
     * they use, not by their cap ({@code -XX:MaxDirectMemorySize}, half the
     * heap by OpenSearch's launcher), which they come nowhere near.
     */
    static final ByteSizeValue JVM_OVERHEAD = new ByteSizeValue(1, ByteSizeUnit.GB);

    /**
     * The share of the node's memory left for the files a search has open at
     * once, as a divisor: the engine sizes how many it opens together so
     * that their footers, indexes and reads take a quarter of the memory it
     * sees.
     */
    static final long ENGINE_METADATA_DIVISOR = 4;

    /**
     * The least {@link #MEMORY_BUDGET} may be set to, other than 0: within it
     * the engine still builds a full commit of 64 MB of text, which it charges
     * about six and a half times over, its row's copy of the source included.
     * The check before a write is acknowledged counts more generously, so
     * there a single document of text is taken up to about 57 MB.
     */
    static final ByteSizeValue MEMORY_BUDGET_MIN = new ByteSizeValue(512, ByteSizeUnit.MB);

    /** The least {@link #MEMORY_BUDGET}'s default is: room for two full commits at once. */
    static final ByteSizeValue MEMORY_BUDGET_FLOOR = new ByteSizeValue(1, ByteSizeUnit.GB);

    /** The key of {@link #MEMORY_BUDGET}. */
    static final String MEMORY_BUDGET_KEY = "infino.connection.memory_budget";

    /** The key of {@link #COLUMN_CACHE_SIZE}. */
    static final String COLUMN_CACHE_SIZE_KEY = "infino.column_cache.size";

    /** The share of the node's memory {@link #COLUMN_CACHE_SIZE} takes when unset, as a divisor. */
    static final long COLUMN_CACHE_DIVISOR = 16;

    /**
     * The decoded columns the engine keeps in native memory across searches,
     * for the whole node: the arrays a search decompresses and decodes from a
     * file's pages, which the next search over the same columns reads instead
     * of decoding them again. The least recently read leave first. Unset, it
     * is sized from the node ({@link #defaultColumnCache}); {@code 0} keeps
     * none. Its memory is resident and outside {@link #MEMORY_BUDGET}, so the
     * budget's default leaves it out.
     */
    public static final Setting<ByteSizeValue> COLUMN_CACHE_SIZE = new Setting<>(
        COLUMN_CACHE_SIZE_KEY,
        settings -> defaultColumnCache(
            OsProbe.getInstance().getTotalPhysicalMemorySize(),
            JvmInfo.jvmInfo().getMem().getHeapMax().getBytes()
        ).getStringRep(),
        InfinoPlugin::parseColumnCache,
        Setting.Property.NodeScope
    );

    /** {@code value} as {@link #COLUMN_CACHE_SIZE}: a size of 0 or more. */
    static ByteSizeValue parseColumnCache(String value) {
        ByteSizeValue size = ByteSizeValue.parseBytesSizeValue(value, COLUMN_CACHE_SIZE_KEY);
        if (size.getBytes() < 0) {
            throw new IllegalArgumentException("[" + COLUMN_CACHE_SIZE_KEY + "] is " + value + ": it must be 0, for none, or a size");
        }
        return size;
    }

    /**
     * What {@link #COLUMN_CACHE_SIZE} takes when unset, on a node that sees
     * {@code totalBytes} of memory and whose JVM may take {@code heapBytes}
     * of heap: 1/{@link #COLUMN_CACHE_DIVISOR} of the node's memory, but no
     * more than what the JVM and the files a search has open leave above
     * {@link #MEMORY_BUDGET_FLOOR}, so the memory budget's default is never
     * lowered to its floor by the cache. None on a node with no such room. In
     * whole megabytes, as the node logs it.
     */
    static ByteSizeValue defaultColumnCache(long totalBytes, long heapBytes) {
        long room = engineMemory(totalBytes, heapBytes) - MEMORY_BUDGET_FLOOR.getBytes();
        long bytes = Math.max(0, Math.min(totalBytes / COLUMN_CACHE_DIVISOR, room));
        return new ByteSizeValue(bytes / ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB);
    }

    /**
     * The node's memory the engine has for its budget and its decoded
     * columns: {@code totalBytes} less the JVM's (its heap and
     * {@link #JVM_OVERHEAD}) and the files a search has open
     * (1/{@link #ENGINE_METADATA_DIVISOR} of the node's).
     */
    private static long engineMemory(long totalBytes, long heapBytes) {
        long jvm = Math.max(0, heapBytes) + JVM_OVERHEAD.getBytes();
        return totalBytes - jvm - totalBytes / ENGINE_METADATA_DIVISOR;
    }

    /**
     * The engine's connection memory budget on this node: the native memory
     * its writes and searches may hold at once, outside the JVM heap, for
     * building a commit's rows, a SQL statement's sorts, joins and
     * aggregations, and a vector search. The engine refuses a call that would
     * take it past 90%, and the plugin answers that call with a 429 a client
     * sends again, where without a bound the node's memory grows until the
     * kernel kills it. Unset, it is sized from the node
     * ({@link #defaultMemoryBudget}); {@code 0} sets no bound;
     * any other value is at least {@link #MEMORY_BUDGET_MIN}.
     *
     * <p>The files a search has open, the files it maps from disk, memory it
     * has freed but not returned, and compaction past what it has room for (a
     * merge charges its files while there is room, then runs uncharged) are
     * not counted against it, so it does not bound the node's memory.
     */
    public static final Setting<ByteSizeValue> MEMORY_BUDGET = new Setting<>(
        MEMORY_BUDGET_KEY,
        settings -> defaultMemoryBudget(
            OsProbe.getInstance().getTotalPhysicalMemorySize(),
            JvmInfo.jvmInfo().getMem().getHeapMax().getBytes(),
            COLUMN_CACHE_SIZE.get(settings).getBytes()
        ).getStringRep(),
        InfinoPlugin::parseMemoryBudget,
        Setting.Property.NodeScope
    );

    /** {@code value} as {@link #MEMORY_BUDGET}: 0, or a size of at least {@link #MEMORY_BUDGET_MIN}. */
    static ByteSizeValue parseMemoryBudget(String value) {
        ByteSizeValue budget = ByteSizeValue.parseBytesSizeValue(value, MEMORY_BUDGET_KEY);
        if (budget.getBytes() != 0 && budget.getBytes() < MEMORY_BUDGET_MIN.getBytes()) {
            throw new IllegalArgumentException(
                "["
                    + MEMORY_BUDGET_KEY
                    + "] is "
                    + budget
                    + ": it must be 0, for no bound, or at least "
                    + MEMORY_BUDGET_MIN
                    + ", within which the engine still builds a full commit"
            );
        }
        return budget;
    }

    /**
     * What {@link #MEMORY_BUDGET} takes when unset, on a node that sees
     * {@code totalBytes} of memory (its container's limit where it has one,
     * else the machine's) and whose JVM may take {@code heapBytes} of heap.
     * From the node's memory it takes away the JVM's (its heap and
     * {@link #JVM_OVERHEAD}) and the files a search has open
     * (1/{@link #ENGINE_METADATA_DIVISOR} of the node's) and
     * {@code columnCacheBytes}, the decoded columns it keeps
     * ({@link #COLUMN_CACHE_SIZE}), and gives the budget the rest. What else
     * the engine holds outside the budget (a
     * compaction's merges, the batches a SQL statement streams between its
     * steps, files it maps from disk, memory it has freed but not yet
     * returned) is left no share of its own. At least
     * {@link #MEMORY_BUDGET_FLOOR}, which also stands where the node's memory
     * cannot be read (0 or less). In whole megabytes, so the size the node
     * logs can be set as it reads: the setting, as every size OpenSearch
     * reads, takes no fraction.
     */
    static ByteSizeValue defaultMemoryBudget(long totalBytes, long heapBytes, long columnCacheBytes) {
        long rest = engineMemory(totalBytes, heapBytes) - Math.max(0, columnCacheBytes);
        long bytes = Math.max(rest, MEMORY_BUDGET_FLOOR.getBytes());
        return new ByteSizeValue(bytes / ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB);
    }

    /**
     * The most the engine's disk cache in {@link #CACHE_DIR} keeps for each
     * index. {@code 0} lets each index's cache grow to 90% of the disk it is
     * on, so set it when the disk is shared with anything else. Not used for a
     * hosted account.
     */
    public static final Setting<ByteSizeValue> CACHE_SIZE = Setting.byteSizeSetting(
        "infino.cache.size",
        ByteSizeValue.ZERO,
        ByteSizeValue.ZERO,
        new ByteSizeValue(Long.MAX_VALUE),
        Setting.Property.NodeScope
    );

    /**
     * How long a read on the hosted service may be answered from a snapshot
     * taken before a write. A refresh waits this long after the last write it
     * covers before it returns, so the search after it sees the writes, as
     * {@code refresh=true} and {@code wait_for} promise. A get or multi-get
     * of a document written within it reads the write from memory, or waits
     * for the rest of it ({@link InfinoReadWindow}). Zero waits for nothing.
     * Not used over the node's own storage: there each node reads another
     * node's commit up to the engine's read staleness window (one second)
     * after it lands, and a refresh has every node that answers searches of
     * the table read its latest commit before it returns
     * ({@link InfinoViewRefresh}).
     */
    public static final Setting<TimeValue> PLATFORM_READ_WINDOW = Setting.timeSetting(
        "infino.platform.read_window",
        TimeValue.timeValueSeconds(1),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    /**
     * The most a SQL result may hold, as the JSON the route answers with (see
     * {@link InfinoSql}). The engine's memory budget bounds a statement while
     * it runs, not the answer handed to the node: a statement whose result
     * passes this is refused before the answer is built whole, so one
     * authorized read cannot fill the node's heap. The largest request body
     * the node takes over HTTP when unset.
     */
    public static final Setting<ByteSizeValue> SQL_MAX_RESULT_SIZE = Setting.byteSizeSetting(
        "infino.sql.max_result_size",
        HttpTransportSettings.SETTING_HTTP_MAX_CONTENT_LENGTH,
        Setting.Property.NodeScope
    );

    /** The directory {@link #CACHE_DIR} names under the node's data path by default. */
    static final String DEFAULT_CACHE_SUBDIR = "infino-cache";

    /** The security plugin's setting naming its own index, which a search, get or SQL read reads as empty (see {@link InfinoAccess#reading}). */
    static final String SECURITY_INDEX_SETTING = "plugins.security.config_index_name";

    private static final InfinoTables TABLES = new InfinoTables();
    private final InfinoOptimizer optimizer = new InfinoOptimizer(
        (run, interval) -> InfinoServices.threadPool().scheduleWithFixedDelay(run, interval, ThreadPool.Names.GENERIC)
    );
    private final boolean defaultEnabled;
    private final boolean shardModeEnabled;
    private final String newIndexMode;
    private final InfinoAccount account;

    public InfinoPlugin(Settings settings) {
        InfinoAccess.securityIndex(settings.get(SECURITY_INDEX_SETTING));
        this.defaultEnabled = INFINO_DEFAULT_ENABLED.get(settings);
        this.shardModeEnabled = servesShardMode(settings);
        this.newIndexMode = newIndexMode(settings);
        if (!shardModeEnabled && !SHARD_MODE_ENABLED.existsOrFallbackExists(settings)) {
            log.warn(
                "[infino] [{}] is installed and takes the node's query-phase searcher, so this node serves proxy mode only, "
                    + "not shard mode; remove it ({}) to serve shard-mode indices",
                NEURAL_SEARCH_PLUGIN,
                "bin/opensearch-plugin remove " + NEURAL_SEARCH_PLUGIN
            );
        }
        this.account = new InfinoAccount(PLATFORM_DEFAULT_URL.get(settings));
        InfinoNative.pluginDir(pluginDir(settings));
        InfinoNative.cacheDir(cacheDir(settings));
        InfinoNative.cacheBudgetBytes(CACHE_SIZE.get(settings).getBytes());
        ByteSizeValue columnCache = COLUMN_CACHE_SIZE.get(settings);
        if (columnCache.getBytes() == 0) {
            log.info("[infino] the engine keeps no decoded columns across searches ([{}] is 0)", COLUMN_CACHE_SIZE_KEY);
        } else if (COLUMN_CACHE_SIZE.exists(settings)) {
            log.info("[infino] the engine keeps up to {} of decoded columns across searches ([{}])", columnCache.getStringRep(), COLUMN_CACHE_SIZE_KEY);
        } else {
            log.info(
                "[infino] the engine keeps up to {} of decoded columns across searches ([{}] unset: a sixteenth of the node's {}, "
                    + "within what the JVM and the files a search has open leave above a {} memory budget)",
                columnCache.getStringRep(),
                COLUMN_CACHE_SIZE_KEY,
                new ByteSizeValue(OsProbe.getInstance().getTotalPhysicalMemorySize()),
                MEMORY_BUDGET_FLOOR
            );
        }
        InfinoNative.columnCacheBytes(columnCache.getBytes());
        ByteSizeValue memoryBudget = MEMORY_BUDGET.get(settings);
        if (memoryBudget.getBytes() == 0) {
            log.info("[infino] the engine measures its memory for writes and searches and refuses none ([{}] is 0)", MEMORY_BUDGET_KEY);
        } else if (MEMORY_BUDGET.exists(settings)) {
            log.info(
                "[infino] the engine's writes and searches hold at most {} at once ([{}])",
                memoryBudget.getStringRep(),
                MEMORY_BUDGET_KEY
            );
        } else {
            long heap = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
            log.info(
                "[infino] the engine's writes and searches hold at most {} at once ([{}] unset: the node's {} less a heap of {}, "
                    + "{} for the rest of the JVM, a quarter for the files a search has open and {} of decoded columns, and at least {})",
                memoryBudget.getStringRep(),
                MEMORY_BUDGET_KEY,
                new ByteSizeValue(OsProbe.getInstance().getTotalPhysicalMemorySize()),
                new ByteSizeValue(heap),
                JVM_OVERHEAD,
                columnCache.getStringRep(),
                MEMORY_BUDGET_FLOOR
            );
        }
        InfinoNative.memoryBudgetBytes(memoryBudget.getBytes());
        configureDatabases(settings, memoryBudget.getBytes());
        InfinoRequestCache.configure(settings);
        InfinoSql.configure(settings);
        InfinoNative.readWindow(PLATFORM_READ_WINDOW.get(settings));
        String url = PLATFORM_URL.get(settings);
        if (url.isEmpty()) {
            return;
        }
        // The keystore is open only while the plugins are constructed, so the
        // key is read here and kept by the node for its life.
        String key;
        try (SecureString secure = PLATFORM_API_KEY.get(settings)) {
            key = secure == null || secure.length() == 0 ? null : secure.toString();
        }
        String database = PLATFORM_DATABASE.get(settings);
        if (database.isEmpty()) {
            database = InfinoAccount.databaseNameFor(ClusterName.CLUSTER_NAME_SETTING.get(settings).value());
        }
        account.configuredAtBoot(url, database, key != null);
        InfinoNative.configure(InfinoNative.Target.hosted(url, database, key));
    }

    /**
     * The plugin's own directory, where its zip unpacks the bundled native
     * bridges: {@link #PLUGIN_NAME} under the node's plugins directory. Null
     * without a home, as on a node built for a unit test.
     */
    static Path pluginDir(Settings settings) {
        if (Environment.PATH_HOME_SETTING.get(settings).isEmpty()) {
            return null;
        }
        return new Environment(settings, null).pluginsDir().resolve(PLUGIN_NAME);
    }

    /**
     * The node's cache directory: {@link #CACHE_DIR} when set, else
     * {@link #DEFAULT_CACHE_SUBDIR} under the node's first data path, as the
     * node's environment resolves it (the home's {@code data} when none is
     * set). Null without a home, as on a node built for a unit test.
     */
    static String cacheDir(Settings settings) {
        String explicit = CACHE_DIR.get(settings);
        if (!explicit.isEmpty()) {
            return explicit;
        }
        if (Environment.PATH_HOME_SETTING.get(settings).isEmpty()) {
            return null;
        }
        return new Environment(settings, null).dataFiles()[0].resolve(DEFAULT_CACHE_SUBDIR).toString();
    }

    /**
     * Whether a node with these settings serves shard-mode indices:
     * {@link #SHARD_MODE_ENABLED} where the node sets it, else on unless
     * neural search is installed, which takes the node's one query-phase
     * searcher (the node then serves proxy mode only, over the same
     * storage). Set on beside neural search, the node cannot start: the two
     * searchers would refuse each other.
     */
    static boolean servesShardMode(Settings settings) {
        boolean neural = neuralSearchInstalled(settings);
        if (!SHARD_MODE_ENABLED.existsOrFallbackExists(settings)) {
            return !neural;
        }
        boolean on = SHARD_MODE_ENABLED.get(settings);
        if (on && neural) {
            throw new IllegalArgumentException(
                "[infino] ["
                    + SHARD_MODE_ENABLED.getKey()
                    + ": true] needs the node's query-phase searcher, which ["
                    + NEURAL_SEARCH_PLUGIN
                    + "] also registers: remove it (bin/opensearch-plugin remove "
                    + NEURAL_SEARCH_PLUGIN
                    + "), or set ["
                    + SHARD_MODE_ENABLED.getKey()
                    + ": false] to serve proxy mode only on this node"
            );
        }
        return on;
    }

    /**
     * The mode a node with these settings creates an Infino-backed index in
     * when its request and templates name none: {@link #INFINO_INDEX_MODE},
     * proxy unless the node says shard. A node asked for shard mode that does
     * not serve it (see {@link #servesShardMode}) cannot start: every index
     * it created would be one it cannot serve.
     */
    static String newIndexMode(Settings settings) {
        String mode = INFINO_INDEX_MODE.get(settings);
        if (MODE_SHARD.equals(mode) && !servesShardMode(settings)) {
            throw new IllegalArgumentException(
                "[infino] ["
                    + INFINO_INDEX_MODE.getKey()
                    + ": "
                    + MODE_SHARD
                    + "] creates indices in shard mode, which this node does not serve: set ["
                    + SHARD_MODE_ENABLED.getKey()
                    + ": true] and remove ["
                    + NEURAL_SEARCH_PLUGIN
                    + "] if it is installed, or leave ["
                    + INFINO_INDEX_MODE.getKey()
                    + "] unset to create them in proxy mode"
            );
        }
        return mode;
    }

    /**
     * The value a mode chosen for a new index is stamped as. Shard mode is
     * stamped under its former name, {@link #MODE_SHARD_FORMER_NAME}: a node
     * of an earlier release reads only that name, so during a rolling upgrade
     * it can still open the index. This release reads it as shard mode.
     */
    static String stampedMode(String mode) {
        return MODE_SHARD.equals(mode) ? MODE_SHARD_FORMER_NAME : mode;
    }

    /**
     * Whether neural search is installed on the node: its directory among the
     * node's plugins. False without a home, as on a node built for a unit test.
     */
    static boolean neuralSearchInstalled(Settings settings) {
        if (Environment.PATH_HOME_SETTING.get(settings).isEmpty()) {
            return false;
        }
        return Files.isDirectory(InfinoNodePaths.plugins(new Environment(settings, null)).resolve(NEURAL_SEARCH_PLUGIN));
    }

    /** The tables behind the node's Infino-backed indices. */
    static InfinoTables tables() {
        return TABLES;
    }

    /** Whether an index with these settings is Infino-backed and in proxy mode, served at the action layer. */
    static boolean inProxyMode(Settings indexSettings) {
        return indexSettings.getAsBoolean(INFINO_ENABLED.getKey(), false) && !MODE_SHARD.equals(INFINO_MODE.get(indexSettings));
    }

    /** Whether an index with these settings is Infino-backed and in shard mode, served through its engine. */
    static boolean inShardMode(Settings indexSettings) {
        return indexSettings.getAsBoolean(INFINO_ENABLED.getKey(), false) && MODE_SHARD.equals(INFINO_MODE.get(indexSettings));
    }

    @Override
    public Optional<EngineFactory> getEngineFactory(IndexSettings indexSettings) {
        if (!inShardMode(indexSettings.getSettings())) {
            return Optional.empty();
        }
        if (!shardModeEnabled) {
            // Without the engine the index would fall to the stock one and keep its data in Lucene.
            throw new IllegalArgumentException(
                "[infino] index "
                    + indexSettings.getIndex().getName()
                    + " is in shard mode, which needs ["
                    + SHARD_MODE_ENABLED.getKey()
                    + ": true] on the node and ["
                    + NEURAL_SEARCH_PLUGIN
                    + "] not installed"
            );
        }
        // The release's own subclass hooks the translog sync (see InfinoEngine#commitBeforeSync).
        return Optional.of(InfinoSyncedEngine::new);
    }

    @Override
    public Optional<QueryPhaseSearcher> getQueryPhaseSearcher() {
        return shardModeEnabled ? Optional.of(new InfinoQueryPhaseSearcher()) : Optional.empty();
    }

    @Override
    public List<FetchSubPhase> getFetchSubPhases(FetchPhaseConstructionContext context) {
        return shardModeEnabled ? List.of(new InfinoFetchSubPhase()) : List.of();
    }

    @Override
    public List<SearchExtSpec<?>> getSearchExts() {
        return List.of(new SearchExtSpec<>(InfinoQueryExt.NAME, InfinoQueryExt::new, InfinoQueryExt::fromXContent));
    }

    /** A shard's part of an aggregation the coordinating node answers, as it travels to that node (see {@link InfinoExactAggregation}). */
    @Override
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        return List.of(
            new NamedWriteableRegistry.Entry(InternalAggregation.class, InfinoExactAggregation.NAME, InfinoExactAggregation::new),
            new NamedWriteableRegistry.Entry(InternalAggregation.class, InfinoPercentileRanks.NAME, InfinoPercentileRanks::new)
        );
    }

    /** The node services arrive by injection (see {@link InfinoServices}). */
    @Override
    public Collection<Class<? extends LifecycleComponent>> getGuiceServiceClasses() {
        return List.of(InfinoServices.class);
    }

    @Override
    public List<ActionFilter> getActionFilters() {
        // The filters are asked for before the services are injected; they read them lazily.
        return List.of(
            new InfinoBulkActionFilter(InfinoServices::clusterService, TABLES, InfinoServices::writer),
            new InfinoUpdateActionFilter(InfinoServices::clusterService, TABLES, InfinoServices::writer),
            new InfinoRefreshActionFilter(InfinoServices::clusterService, InfinoServices::indexNameExpressionResolver, InfinoServices::writer),
            new InfinoSearchActionFilter(InfinoServices::clusterService, InfinoServices::indexNameExpressionResolver, InfinoServices::scriptService),
            new InfinoScrollActionFilter(InfinoServices::clusterService, InfinoServices::scriptService),
            new InfinoGetActionFilter(InfinoServices::clusterService, InfinoServices::indexNameExpressionResolver, TABLES),
            new InfinoMultiGetActionFilter(InfinoServices::clusterService, InfinoServices::indexNameExpressionResolver, TABLES),
            new InfinoStatsActionFilter(InfinoServices::clusterService, TABLES),
            new InfinoExplicitTableActionFilter(),
            new InfinoRestoreGateActionFilter(
                InfinoServices::clusterService,
                InfinoServices::indexNameExpressionResolver,
                () -> defaultEnabled
            ),
            new InfinoAttachedMappingActionFilter(InfinoServices::clusterService, InfinoServices::indexNameExpressionResolver),
            new InfinoSnapshotActionFilter(),
            new InfinoAnalyzerActionFilter(InfinoServices::clusterService, InfinoServices::indexNameExpressionResolver, () -> defaultEnabled)
        );
    }

    /**
     * Declare the table when the index's shard starts (the mapping is known by
     * then) and compact it on a schedule while the shard is started as a
     * primary; drop the table when the index is deleted, unless it was named
     * explicitly. Neither fires on restart or relocation (those close the
     * shard without deleting), so the table survives those.
     */
    @Override
    public void onIndexModule(IndexModule indexModule) {
        if (!indexModule.getSettings().getAsBoolean(INFINO_ENABLED.getKey(), false)) {
            return;
        }
        Index index = indexModule.getIndex();
        indexModule.addSettingsUpdateConsumer(OPTIMIZE_INTERVAL, interval -> optimizer.intervalChanged(index, interval));
        // Whether the shard request cache may keep a search is decided before it is consulted.
        indexModule.addSearchOperationListener(new SearchOperationListener() {
            @Override
            public void onPreQueryPhase(SearchContext searchContext) {
                InfinoQueryPhaseSearcher.beforeQueryPhase(searchContext);
            }
        });
        indexModule.addIndexEventListener(new IndexEventListener() {
            // Which copy of a shard this node holds, for the engine (see InfinoEngine#writesTable).
            @Override
            public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings) {
                if (indexShard.routingEntry() != null) {
                    InfinoEngine.copyOf(indexShard.shardId(), indexShard.routingEntry());
                }
            }

            @Override
            public void shardRoutingChanged(IndexShard indexShard, ShardRouting oldRouting, ShardRouting newRouting) {
                InfinoEngine.copyOf(indexShard.shardId(), newRouting);
                if (oldRouting != null && !oldRouting.primary() && newRouting.primary() && newRouting.started()) {
                    // A replica took over: it finishes a skeleton rebuild the old primary may have left.
                    adoptIfRebuilt(indexShard);
                }
            }

            @Override
            public void afterIndexShardClosed(ShardId shardId, IndexShard indexShard, Settings indexSettings) {
                InfinoEngine.forgetCopy(shardId);
            }

            @Override
            public void afterIndexShardStarted(IndexShard indexShard) {
                if (indexShard.routingEntry() == null || !indexShard.routingEntry().primary()) {
                    return;
                }
                try {
                    String table = TABLES.forRead(indexShard.indexSettings().getIndexMetadata(), indexShard.shardId().id());
                    scheduleOptimize(indexShard, table);
                } catch (Exception e) {
                    log.warn("[infino] table for {} could not be declared", indexShard.shardId().getIndexName(), e);
                }
                adoptIfRebuilt(indexShard);
            }

            @Override
            public void beforeIndexShardClosed(ShardId shardId, IndexShard indexShard, Settings indexSettings) {
                optimizer.stop(shardId);
            }

            @Override
            public void afterIndexShardDeleted(ShardId shardId, Settings indexSettings) {
                String table = InfinoTables.shardTable(InfinoNative.tableFor(shardId.getIndex(), indexSettings), shardId.id(), indexSettings);
                String database = INFINO_DATABASE.get(indexSettings);
                InfinoRegistry.forget(shardId.getIndexName());
                if (TABLES.keptAfterDelete(table, database, shardId.getIndex())) {
                    // Another live index is served from the table (or it is the
                    // registry's): the rows are not this index's to drop.
                    log.info("[infino] index {} deleted; its table {} backs another index and is kept", shardId.getIndexName(), table);
                    return;
                }
                // A newer index of the table's name in another database keeps what is declared of the name.
                if (InfinoNative.databaseOf(table).equals(database)) {
                    TABLES.forget(table);
                }
                if (InfinoNative.tableIsExplicit(indexSettings)) {
                    log.info("[infino] index {} deleted; its table {} was named explicitly and is kept", shardId.getIndexName(), table);
                    return;
                }
                try {
                    InfinoNative.dropTable(table, database);
                    log.info("[infino] dropped table {} after index delete", table);
                } catch (Throwable t) {
                    log.warn("[infino] dropTable failed for " + table, t);
                }
            }
        });
    }

    /**
     * Rebuild the skeleton of a shard-mode index's primary whose
     * rebuild is under way: one that started empty over a table holding rows
     * (an index the registry recreated, or a primary allocated empty), or
     * one that holds the lease of a rebuild a copy before it began (a
     * replica that took over, or a primary starting again from its store);
     * or walk the table again for one whose rebuild left rows out (see
     * {@link InfinoEngine#leavesRowsOut}); see {@link InfinoSkeletonAdopter}.
     */
    private static void adoptIfRebuilt(IndexShard shard) {
        Settings settings = shard.indexSettings().getSettings();
        if (!inShardMode(settings) || !(InfinoEngine.rebuilding(shard.shardId()) || InfinoEngine.leavesRowsOut(shard.shardId()))) {
            return;
        }
        try {
            InfinoSkeletonAdopter.start(shard, TABLES.forRead(shard.indexSettings().getIndexMetadata(), shard.shardId().id()));
        } catch (Exception e) {
            log.warn("[infino] the skeleton of {} could not be rebuilt", shard.shardId(), e);
        }
    }

    private void scheduleOptimize(IndexShard shard, String table) {
        if (InfinoServices.threadPool() == null) {
            return;
        }
        // A hosted table is compacted by the service's own optimizer; the node has no say.
        if (InfinoNative.hosted()) {
            return;
        }
        TimeValue interval = shard.indexSettings().getValue(OPTIMIZE_INTERVAL);
        Settings indexSettings = shard.indexSettings().getSettings();
        optimizer.start(shard.shardId(), () -> {
            try {
                long start = System.nanoTime();
                int rc = InfinoNative.optimize(table, indexSettings);
                logOptimized(table, rc, (System.nanoTime() - start) / 1_000_000L);
            } catch (Throwable t) {
                log.warn("[infino] scheduled optimize of {} failed", table, t);
            }
        }, interval);
    }

    /**
     * Log one scheduled optimize of {@code table}, which returned {@code rc}
     * after {@code millis}: a failure as a warning, a success at debug. The
     * pass runs every interval for every table, mostly finding nothing to
     * do, and the engine does not say whether it changed the table, so a
     * line per pass at info would fill a node's log. A node another took
     * the table's writes over from is refused the compaction
     * ({@link InfinoNative#OPTIMIZE_FENCED}): that is no failure, the
     * writer compacts the table, so it is logged at debug too.
     */
    static void logOptimized(String table, int rc, long millis) {
        if (rc == InfinoNative.OPTIMIZE_FENCED) {
            log.debug("[infino] optimize of {} skipped: another node writes the table and compacts it", table);
        } else if (rc != 0) {
            log.warn("[infino] optimize of {} returned {} after {} ms", table, rc, millis);
        } else {
            log.debug("[infino] optimized {} in {} ms", table, millis);
        }
    }

    /**
     * Refuse the settings an index is created with when they ask for an
     * attached index that cannot be served
     * ({@link InfinoExplicitTableActionFilter#attachRefusal}). These are
     * the index's templates' merged with the request's, so a template that
     * gives the mode or leaves out the table is seen here, which the create
     * request alone does not show: an attached index in shard mode would
     * be served by a shard's engine, which writes to its table.
     */
    static void checkAttach(Settings templateAndRequestSettings) {
        String table = INFINO_TABLE.get(templateAndRequestSettings);
        String refused = InfinoExplicitTableActionFilter.attachRefusal(templateAndRequestSettings, table.isEmpty() ? null : table);
        if (refused != null) {
            throw new IllegalArgumentException(refused);
        }
    }

    /**
     * Refuse (400) a new index whose table is to live in {@code database}
     * when it cannot: a name the service would not take, an index in shard
     * mode (whose shards keep each document's id in Lucene on the node, and
     * whose engine reads the node's own database), or a database this node,
     * the cluster manager, cannot open.
     */
    static void checkDatabase(String indexName, String database, Settings index) {
        String refused = databaseNameRefusal(database);
        if (refused == null && !MODE_PROXY.equals(INFINO_MODE.get(index))) {
            refused = "a database is served in proxy mode only, and the index is in shard mode";
        }
        if (refused == null) {
            refused = InfinoNative.databaseRefusal(database);
        }
        if (refused != null) {
            throw new IllegalArgumentException(
                "[infino] index [" + indexName + "] cannot keep its table in database [" + database + "]: " + refused
            );
        }
    }

    /** Why {@code name} is not a database's name, or null when it is one. */
    static String databaseNameRefusal(String name) {
        if (DATABASE_NAME.matcher(name).matches()) {
            return null;
        }
        return "a database name is 1 to 128 letters, digits, '_' and '-', starting with a letter or digit";
    }

    /**
     * Take the databases {@code infino.databases.<name>} configures as the
     * node's ({@link InfinoNative#databases}): each one's storage, key and
     * memory budget. The node's {@link #MEMORY_BUDGET}, {@code nodeBudget},
     * is shared out among them and the node's own connection
     * ({@link #sharedBudgets}). A setting the node cannot serve fails the
     * node's start, as a database misnamed or kept on the node's own storage
     * would otherwise be found only when an index first uses it.
     */
    static void configureDatabases(Settings settings, long nodeBudget) {
        Set<String> names = new TreeSet<>();
        names.addAll(DATABASE_URI.getNamespaces(settings));
        names.addAll(DATABASE_API_KEY.getNamespaces(settings));
        names.addAll(DATABASE_MEMORY_BUDGET.getNamespaces(settings));
        if (names.isEmpty()) {
            InfinoNative.databases(Map.of());
            return;
        }
        Map<String, String> uris = new TreeMap<>();
        Map<String, String> keys = new TreeMap<>();
        Map<String, Long> explicit = new TreeMap<>();
        // A database's cache directory is named by the database, and a file system may not tell case apart.
        Map<String, String> byFoldedName = new HashMap<>();
        for (String name : names) {
            String refused = databaseNameRefusal(name);
            if (refused != null) {
                throw new IllegalArgumentException("[infino] [" + DATABASES_PREFIX + name + "]: " + refused);
            }
            String folded = byFoldedName.putIfAbsent(name.toLowerCase(Locale.ROOT), name);
            if (folded != null) {
                throw new IllegalArgumentException(
                    "[infino] databases ["
                        + folded
                        + "] and ["
                        + name
                        + "] differ only in case: their cache directories would be one on a file system that does not tell case apart"
                );
            }
            String uri = DATABASE_URI.getConcreteSettingForNamespace(name).get(settings);
            if (!uri.isEmpty()) {
                if (uri.startsWith("http://") || uri.startsWith("https://")) {
                    throw new IllegalArgumentException(
                        "[infino] ["
                            + DATABASE_URI.getConcreteSettingForNamespace(name).getKey()
                            + "] names the hosted service: a database there is the one of its name on the node's account, so leave the URI unset"
                    );
                }
                if (overlaps(uri, InfinoNative.Target.node().uri())) {
                    throw new IllegalArgumentException(
                        "[infino] ["
                            + DATABASE_URI.getConcreteSettingForNamespace(name).getKey()
                            + "] is the node's own storage, or lies within it or around it: a database keeps its tables apart from the node's, "
                            + "on storage of its own"
                    );
                }
                for (Map.Entry<String, String> other : uris.entrySet()) {
                    if (overlaps(uri, other.getValue())) {
                        throw new IllegalArgumentException(
                            "[infino] databases ["
                                + other.getKey()
                                + "] and ["
                                + name
                                + "] share storage (or one lies within the other's): each database keeps its tables on storage of its own"
                        );
                    }
                }
                uris.put(name, uri);
            }
            try (SecureString secure = DATABASE_API_KEY.getConcreteSettingForNamespace(name).get(settings)) {
                if (secure != null && secure.length() > 0) {
                    keys.put(name, secure.toString());
                }
            }
            Setting<ByteSizeValue> budget = DATABASE_MEMORY_BUDGET.getConcreteSettingForNamespace(name);
            if (budget.exists(settings)) {
                explicit.put(name, budget.get(settings).getBytes());
            }
        }
        Map<String, Long> budgets = sharedBudgets(nodeBudget, uris.keySet(), explicit);
        Map<String, InfinoNative.Database> databases = new TreeMap<>();
        for (String name : names) {
            databases.put(name, new InfinoNative.Database(uris.get(name), keys.get(name), budgets.getOrDefault(name, nodeBudget)));
        }
        InfinoNative.databases(databases);
        InfinoNative.memoryBudgetBytes(budgets.get(""));
        log.info(
            "[infino] databases besides the node's own: {}; the node's own connection holds at most {} at once",
            names,
            new ByteSizeValue(budgets.get(""))
        );
    }

    /**
     * Whether storage URIs {@code a} and {@code b} are one, or one lies within
     * the other, compared as paths: {@code file:///data/x}, {@code file:///data/x/}
     * and {@code file:///data/./x} are one storage, and {@code file:///data/x/t}
     * lies within it.
     */
    static boolean overlaps(String a, String b) {
        String x = storagePath(a);
        String y = storagePath(b);
        return x.equals(y) || x.startsWith(y + "/") || y.startsWith(x + "/");
    }

    /** {@code uri} with its path normalized, runs of {@code /} made one and none at the end, its scheme in lower case. */
    private static String storagePath(String uri) {
        String out;
        try {
            URI parsed = new URI(uri).normalize();
            String scheme = parsed.getScheme() == null ? "" : parsed.getScheme().toLowerCase(Locale.ROOT) + "://";
            String authority = parsed.getRawAuthority() == null ? "" : parsed.getRawAuthority();
            String path = parsed.getRawPath() == null ? "" : parsed.getRawPath();
            out = scheme + authority + path;
        } catch (URISyntaxException e) {
            out = uri;
        }
        int scheme = out.indexOf("://");
        int from = scheme < 0 ? 0 : scheme + 3;
        out = out.substring(0, from) + out.substring(from).replaceAll("/{2,}", "/");
        while (out.length() > from && out.endsWith("/")) {
            out = out.substring(0, out.length() - 1);
        }
        return out;
    }

    /**
     * Each database's memory budget among {@code local} (those on storage of
     * the node's own, whose connections build rows on the node), and under
     * {@code ""} the node's own connection's: a database's explicit budget,
     * else an even share of {@code nodeBudget} among the node's connection and
     * each of {@code local}; the node's own keeps the rest. A {@code nodeBudget}
     * of 0 bounds nothing, so each database takes only its explicit budget.
     * Under a bound, each connection's budget is at least
     * {@link #MEMORY_BUDGET_MIN}, as the node's own setting is, so each still
     * builds a full commit: an explicit budget under it (0 included, which
     * would bound nothing while the node's budget does), an even share under
     * it, or explicit budgets that leave the node's own connection less, are
     * refused.
     */
    static Map<String, Long> sharedBudgets(long nodeBudget, Collection<String> local, Map<String, Long> explicit) {
        Map<String, Long> out = new TreeMap<>();
        if (nodeBudget == 0) {
            for (String name : local) {
                out.put(name, explicit.getOrDefault(name, 0L));
            }
            out.put("", 0L);
            return out;
        }
        long least = MEMORY_BUDGET_MIN.getBytes();
        long share = nodeBudget / (local.size() + 1);
        long given = 0;
        for (String name : local) {
            Long set = explicit.get(name);
            if (set != null && set < least) {
                throw new IllegalArgumentException(
                    "[infino] ["
                        + DATABASE_MEMORY_BUDGET.getConcreteSettingForNamespace(name).getKey()
                        + "] is "
                        + new ByteSizeValue(set)
                        + ": while ["
                        + MEMORY_BUDGET_KEY
                        + "] bounds the node, a database's budget is at least "
                        + MEMORY_BUDGET_MIN
                        + ", within which the engine still builds a full commit, or unset for an even share"
                );
            }
            if (set == null && share < least) {
                throw new IllegalArgumentException(
                    "[infino] an even share of ["
                        + MEMORY_BUDGET_KEY
                        + "] ("
                        + new ByteSizeValue(nodeBudget)
                        + ") among the node's own connection and "
                        + local.size()
                        + " databases is "
                        + new ByteSizeValue(share)
                        + ", under the "
                        + MEMORY_BUDGET_MIN
                        + " a connection takes at least: raise ["
                        + MEMORY_BUDGET_KEY
                        + "], or set ["
                        + DATABASES_PREFIX
                        + "<name>.memory_budget] for each database"
                );
            }
            long budget = set == null ? share : set;
            out.put(name, budget);
            given += budget;
        }
        if (nodeBudget - given < least) {
            throw new IllegalArgumentException(
                "[infino] the databases' memory budgets ("
                    + new ByteSizeValue(given)
                    + ") leave the node's own connection "
                    + new ByteSizeValue(Math.max(0, nodeBudget - given))
                    + " of ["
                    + MEMORY_BUDGET_KEY
                    + "] ("
                    + new ByteSizeValue(nodeBudget)
                    + "), under the "
                    + MEMORY_BUDGET_MIN
                    + " a connection takes at least"
            );
        }
        out.put("", nodeBudget - given);
        return out;
    }

    /**
     * Stamp {@code index.infino.enabled} on every index the cluster creates
     * unless the request or a template sets it (and {@link #INFINO_DEFAULT_ENABLED}
     * is on). A provider's settings sit below templates and requests, so an
     * index created with the setting false keeps it; without the switch the
     * node would hold the data of every index created without the setting,
     * which is the state the plugin exists to keep off the node.
     *
     * <p>An Infino-backed index created without a mode is stamped with the
     * node's {@link #INFINO_INDEX_MODE}: proxy mode unless the node says
     * shard, shard mode stamped under its former name ({@link #stampedMode}).
     * The provider runs on the cluster manager, so it is that node's setting
     * that counts; set it the same on every node. An index
     * attached to a table made outside the plugin is stamped proxy mode. The
     * mode is final, so the index keeps it on every node and across
     * upgrades, whatever a later release creates new indices in.
     *
     * <p>Every Infino-backed index is also stamped with whether it was free
     * to take its table ({@link #INFINO_TABLE_CLAIMED}), from the indices the
     * cluster manager last applied. The provider runs on the cluster manager
     * as it creates the index; a resized index is created without providers
     * and so carries none.
     */
    @Override
    public Collection<IndexSettingProvider> getAdditionalIndexSettingProviders() {
        return List.of(new IndexSettingProvider() {
            @Override
            public Settings getAdditionalIndexSettings(String indexName, boolean isDataStreamIndex, Settings templateAndRequestSettings) {
                checkAttach(templateAndRequestSettings);
                Settings.Builder out = Settings.builder();
                boolean enabled;
                if (templateAndRequestSettings.hasValue(INFINO_ENABLED.getKey())) {
                    enabled = templateAndRequestSettings.getAsBoolean(INFINO_ENABLED.getKey(), false);
                } else {
                    enabled = defaultEnabled;
                    if (enabled) {
                        out.put(INFINO_ENABLED.getKey(), true);
                    }
                }
                String database = INFINO_DATABASE.get(templateAndRequestSettings);
                if (enabled && !templateAndRequestSettings.hasValue(INFINO_MODE.getKey())) {
                    // An attached index has no shard writes to keep a Lucene skeleton of: it is served before any shard.
                    // An index in a database of its own is too: only proxy mode keeps nothing of it on the node.
                    boolean attached = templateAndRequestSettings.getAsBoolean(INFINO_ATTACHED.getKey(), false);
                    out.put(INFINO_MODE.getKey(), attached || !database.isEmpty() ? MODE_PROXY : stampedMode(newIndexMode));
                }
                if (!database.isEmpty() && !enabled) {
                    throw new IllegalArgumentException(
                        "[infino] index [" + indexName + "] names a database ([" + INFINO_DATABASE.getKey() + "]) but is not Infino-backed"
                    );
                }
                if (enabled) {
                    // The index's tables as it will hold them: the request and its templates over the defaults above.
                    Settings index = Settings.builder().put(out.build()).put(templateAndRequestSettings).build();
                    if (!database.isEmpty()) {
                        checkDatabase(indexName, database, index);
                    }
                    // Fails the create (400) rather than leaving an index whose shard never starts.
                    InfinoTables.refuseRegistryTable(indexName, index);
                    out.put(INFINO_TABLE_CLAIMED.getKey(), TABLES.claimable(indexName, index));
                }
                return out.build();
            }
        });
    }

    /**
     * The pool a proxy-mode table's appends run on, apart from the
     * {@code write} pool its bulks are staged on. An append to the hosted
     * service can wait for as long as a hosted request may last (up to ten
     * minutes); on the {@code write} pool, a few appends waiting that long
     * would hold every thread of it, and every write on the node, a stock
     * index's included, would wait behind them. Here they hold this pool's
     * threads only: further bulks are staged until their table's batch is
     * full and then refused with 429, and an append its full queue turns away
     * answers its bulks with 429 too.
     */
    public static final String APPEND_POOL = "infino_append";
    /** Appends that may wait for a thread of {@link #APPEND_POOL}; past this, the next is refused with 429. */
    private static final int APPEND_QUEUE = 1_000;

    /**
     * Where a search over several Infino-backed indices reads each index
     * beside the others ({@link InfinoSearch#eachIndex}). A read here waits on
     * one other task at most: an exact total it counts on the {@code generic}
     * pool ({@link InfinoServices#beside}). That pool grows with demand and no
     * thread of it waits on this pool, so the wait always ends. Keep that total
     * off this pool: a read waiting on a task queued behind other reads here
     * could wait forever.
     */
    public static final String SEARCH_POOL = "infino_search";
    /** Tasks that may wait for a thread of {@link #SEARCH_POOL}; past this, a search reads its indices on fewer threads. */
    private static final int SEARCH_QUEUE = 10_000;

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settings) {
        return List.of(appendPool(settings), searchPool(settings));
    }

    /**
     * {@link #SEARCH_POOL}: one thread per allocated processor, sized with its
     * own settings under {@code thread_pool.infino_search}. Its queue holds
     * the readers of every search the {@code search} pool can run at once.
     */
    static ExecutorBuilder<?> searchPool(Settings settings) {
        return new FixedExecutorBuilder(
            settings,
            SEARCH_POOL,
            OpenSearchExecutors.allocatedProcessors(settings),
            SEARCH_QUEUE,
            "thread_pool." + SEARCH_POOL
        );
    }

    /**
     * {@link #APPEND_POOL}: one thread per allocated processor, the {@code write}
     * pool's default size, sized with its own settings under
     * {@code thread_pool.infino_append}. A node that sets
     * {@code thread_pool.write.size} does not carry that over: set
     * {@code thread_pool.infino_append.size} as well.
     */
    static ExecutorBuilder<?> appendPool(Settings settings) {
        return new FixedExecutorBuilder(
            settings,
            APPEND_POOL,
            OpenSearchExecutors.allocatedProcessors(settings),
            APPEND_QUEUE,
            "thread_pool." + APPEND_POOL
        );
    }

    /** Tells the cluster's other nodes that this one fences its writes ({@link InfinoFence#NODE_ATTRIBUTE}). */
    @Override
    public Settings additionalSettings() {
        return Settings.builder().put("node.attr." + InfinoFence.NODE_ATTRIBUTE, InfinoFence.NODE_ATTRIBUTE_VALUE).build();
    }

    @Override
    public List<Setting<?>> getSettings() {
        return List.of(
            INFINO_DEFAULT_ENABLED,
            INFINO_ENABLED,
            INFINO_MODE,
            INFINO_INDEX_MODE,
            SHARD_MODE_ENABLED,
            SHARD_MODE_ENABLED_FORMER_NAME,
            INFINO_REBUILT,
            InfinoSkeletonAdopter.PAUSED,
            INFINO_EDGES,
            INFINO_TABLE,
            INFINO_DATABASE,
            DATABASE_URI,
            DATABASE_API_KEY,
            DATABASE_MEMORY_BUDGET,
            INFINO_ATTACHED,
            InfinoSearchWindow.FIELD,
            InfinoSearchWindow.MAX,
            InfinoSearchWindow.PHRASES,
            INFINO_TABLE_CLAIMED,
            OPTIMIZE_INTERVAL,
            PLATFORM_URL,
            PLATFORM_DATABASE,
            PLATFORM_API_KEY,
            PLATFORM_DEFAULT_URL,
            CACHE_DIR,
            MEMORY_BUDGET,
            COLUMN_CACHE_SIZE,
            CACHE_SIZE,
            PLATFORM_READ_WINDOW,
            SQL_MAX_RESULT_SIZE,
            InfinoStorageIdentity.CLUSTER_STORAGE_ID
        );
    }

    /** A shard of an Infino-backed index goes only to a node that sees the cluster's storage (see {@link InfinoStorageIdentity}). */
    @Override
    public Collection<AllocationDecider> createAllocationDeciders(Settings settings, ClusterSettings clusterSettings) {
        return List.of(new InfinoStorageDecider());
    }

    /** The plugin's own actions: a caller's SQL, and a call of the Infino API, over Infino-backed indices, each authorized as a read of them (see {@link InfinoSql}, {@link InfinoApi}). */
    @Override
    public List<ActionHandler<? extends ActionRequest, ? extends ActionResponse>> getActions() {
        return List.of(
            new ActionHandler<>(InfinoSqlAction.INSTANCE, TransportInfinoSqlAction.class),
            new ActionHandler<>(InfinoApiAction.INSTANCE, TransportInfinoApiAction.class)
        );
    }

    /**
     * The account route: what the cluster's tables are served from, and how
     * to accept or store a hosted account; and the SQL route.
     */
    @Override
    public List<RestHandler> getRestHandlers(
        Settings settings,
        RestController restController,
        ClusterSettings clusterSettings,
        IndexScopedSettings indexScopedSettings,
        SettingsFilter settingsFilter,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Supplier<DiscoveryNodes> nodesInCluster
    ) {
        // Registered cluster state is applied through the node's own REST API.
        InfinoClusterState.bind(restController);
        return List.of(new InfinoAccountRestHandler(account), new InfinoSqlRestHandler(), new InfinoApiRestHandler());
    }

    @Override
    public List<QuerySpec<?>> getQueries() {
        return List.of(
            new QuerySpec<>(InfinoKnnQueryBuilder.NAME, InfinoKnnQueryBuilder::new, InfinoKnnQueryBuilder::fromXContent),
            new QuerySpec<>(InfinoHybridQueryBuilder.NAME, InfinoHybridQueryBuilder::new, InfinoHybridQueryBuilder::fromXContent)
        );
    }
}
