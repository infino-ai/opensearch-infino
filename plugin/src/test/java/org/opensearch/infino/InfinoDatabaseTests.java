/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.rollover.RolloverRequest;
import org.opensearch.action.admin.indices.shrink.ResizeRequest;
import org.opensearch.action.admin.indices.shrink.ResizeType;
import org.opensearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.opensearch.action.admin.indices.template.put.PutIndexTemplateRequest;
import org.opensearch.cluster.metadata.ComponentTemplate;
import org.opensearch.cluster.metadata.ComposableIndexTemplate;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.Template;
import org.opensearch.common.UUIDs;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.shard.IndexSettingProvider;
import org.opensearch.infino.InfinoApi.Answer;
import org.opensearch.infino.InfinoSql.Reads;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.After;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.Matchers.containsString;

/**
 * Tables kept in databases apart from the node's own: the node's settings
 * for them, how the node's memory budget is shared among their connections,
 * what a new index naming one is refused for, which database a
 * statement runs in, and which database a call of the Infino API reads and
 * is sent to.
 */
public class InfinoDatabaseTests extends OpenSearchTestCase {

    private static final String DATABASE = "tenant_a";

    @After
    public void forgetTheDatabases() {
        InfinoNative.databases(Map.of());
        InfinoNative.forgetDatabases();
    }

    /** A node with each of {@code databases} configured on storage of its own. */
    private static Settings node(String... databases) {
        Settings.Builder b = Settings.builder();
        for (String database : databases) {
            b.put(InfinoPlugin.DATABASES_PREFIX + database + ".uri", "file:///tmp/infino-database-" + database);
        }
        return b.build();
    }

    /** What the plugin on a node with {@code node} stamps on an index created with {@code requested}, or the refusal it throws. */
    private static Settings stamped(Settings node, Settings requested) {
        IndexSettingProvider provider = new InfinoPlugin(node).getAdditionalIndexSettingProviders().iterator().next();
        return provider.getAdditionalIndexSettings("logs", false, requested);
    }

    private static Settings inDatabase(String database) {
        return Settings.builder().put(InfinoPlugin.INFINO_DATABASE.getKey(), database).build();
    }

    /** The settings of an Infino-backed proxy-mode index that exists, in {@code database} (null for the node's own). */
    private static Settings existing(String database, boolean claimed) {
        Settings.Builder b = Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
            .put(InfinoPlugin.INFINO_TABLE_CLAIMED.getKey(), claimed);
        if (database != null) {
            b.put(InfinoPlugin.INFINO_DATABASE.getKey(), database);
        }
        return b.build();
    }

    private static final long MB = 1L << 20;

    /** Unset, each database's connection and the node's own take an even share; the node's own keeps the remainder. */
    public void testTheNodesBudgetIsSharedNotMultiplied() {
        assertEquals(
            Map.of("a", 1000 * MB, "b", 1000 * MB, "", 1000 * MB),
            InfinoPlugin.sharedBudgets(3000 * MB, List.of("a", "b"), Map.of())
        );
        long node = 3000 * MB + 2;
        assertEquals(Map.of("a", 1000 * MB, "b", 1000 * MB, "", 1000 * MB + 2), InfinoPlugin.sharedBudgets(node, List.of("a", "b"), Map.of()));
    }

    /** An explicit budget is taken as given, and the node's own connection keeps what the databases leave. */
    public void testAnExplicitBudgetIsTakenAndTheNodesOwnKeepsTheRest() {
        assertEquals(
            Map.of("a", 600 * MB, "b", 1000 * MB, "", 1400 * MB),
            InfinoPlugin.sharedBudgets(3000 * MB, List.of("a", "b"), Map.of("a", 600 * MB))
        );
    }

    /** Budgets that leave the node's own connection nothing, or less than a connection takes at least, are refused. */
    public void testBudgetsThatLeaveTheNodeNoneAreRefused() {
        for (long given : List.of(1024 * MB, 768 * MB)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> InfinoPlugin.sharedBudgets(1024 * MB, List.of("a"), Map.of("a", given))
            );
            assertThat(e.getMessage(), containsString(InfinoPlugin.MEMORY_BUDGET_KEY));
        }
    }

    /**
     * While the node's budget bounds it, a database's explicit 0 is refused
     * rather than taken as no bound beside the node's, and so is any budget
     * under the least a connection takes.
     */
    public void testADatabaseBudgetUnderTheLeastIsRefused() {
        for (long given : List.of(0L, 100 * MB)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> InfinoPlugin.sharedBudgets(3000 * MB, List.of("a"), Map.of("a", given))
            );
            assertThat(e.getMessage(), containsString(InfinoPlugin.DATABASES_PREFIX + "a.memory_budget"));
        }
    }

    /** An even share under the least a connection takes fails the start: the 1 GB floor holds one database, not two. */
    public void testAnEvenShareUnderTheLeastIsRefused() {
        assertEquals(Map.of("a", 512 * MB, "", 512 * MB), InfinoPlugin.sharedBudgets(1024 * MB, List.of("a"), Map.of()));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoPlugin.sharedBudgets(1024 * MB, List.of("a", "b"), Map.of())
        );
        assertThat(e.getMessage(), containsString("even share"));
        // Budgets of their own lift it.
        assertEquals(
            Map.of("a", 512 * MB, "b", 512 * MB, "", 1024 * MB),
            InfinoPlugin.sharedBudgets(2048 * MB, List.of("a", "b"), Map.of("a", 512 * MB, "b", 512 * MB))
        );
    }

    /** A node budget of 0 bounds nothing: a database takes only a budget of its own. */
    public void testWithNoNodeBudgetADatabaseTakesOnlyItsOwn() {
        assertEquals(Map.of("a", 0L, "b", 50L, "", 0L), InfinoPlugin.sharedBudgets(0, List.of("a", "b"), Map.of("b", 50L)));
    }

    public void testADatabaseNameIsOneTheServiceTakes() {
        assertNull(InfinoPlugin.databaseNameRefusal(DATABASE));
        assertNull(InfinoPlugin.databaseNameRefusal("A-1"));
        for (String bad : List.of("", "_a", "-a", "a.b", "a/b", "a b", "x".repeat(129))) {
            assertNotNull(bad, InfinoPlugin.databaseNameRefusal(bad));
        }
    }

    /** A database on the node's own storage, or a URI of the hosted service, keeps nothing apart: the node does not start. */
    public void testADatabaseThatKeepsNothingApartFailsTheStart() {
        for (String uri : List.of(InfinoNative.Target.node().uri(), "https://service.invalid/a")) {
            Settings settings = Settings.builder().put(InfinoPlugin.DATABASES_PREFIX + "a.uri", uri).build();
            expectThrows(IllegalArgumentException.class, () -> new InfinoPlugin(settings));
        }
        expectThrows(IllegalArgumentException.class, () -> new InfinoPlugin(node("_a")));
    }

    /** Storage is compared as paths: the same one written another way, or one within or around another, is the same storage. */
    public void testStorageWithinOrAroundAnotherOverlapsIt() {
        assertTrue(InfinoPlugin.overlaps("file:///data/x", "file:///data/x/"));
        assertTrue(InfinoPlugin.overlaps("file:///data/x", "file:///data/./x//"));
        assertTrue(InfinoPlugin.overlaps("file:///data/x/tenant_a", "file:///data/x"));
        assertTrue(InfinoPlugin.overlaps("s3://bucket", "s3://bucket/tenant_a/"));
        assertTrue(InfinoPlugin.overlaps("S3://bucket/a", "s3://bucket/a"));
        assertFalse(InfinoPlugin.overlaps("file:///data/x", "file:///data/xy"));
        assertFalse(InfinoPlugin.overlaps("s3://bucket", "s3://bucket2"));
        assertFalse(InfinoPlugin.overlaps("s3://bucket/a", "gs://bucket/a"));
    }

    /** A database on the node's own storage, written another way or within it, keeps nothing apart either. */
    public void testADatabaseWithinTheNodesOwnStorageFailsTheStart() {
        String own = InfinoNative.Target.node().uri();
        for (String uri : List.of(own + "/", own + "/tenant_a")) {
            Settings settings = Settings.builder().put(InfinoPlugin.DATABASES_PREFIX + "a.uri", uri).build();
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new InfinoPlugin(settings));
            assertThat(e.getMessage(), containsString("the node's own storage"));
        }
    }

    /** Two databases on one storage, or one within the other's, would be one catalog under two names: the node does not start. */
    public void testTwoDatabasesOnOneStorageFailTheStart() {
        for (String other : List.of("file:///tmp/infino-shared-db/", "file:///tmp/infino-shared-db/b")) {
            Settings settings = Settings.builder()
                .put(InfinoPlugin.DATABASES_PREFIX + "a.uri", "file:///tmp/infino-shared-db")
                .put(InfinoPlugin.DATABASES_PREFIX + "b.uri", other)
                .build();
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new InfinoPlugin(settings));
            assertThat(e.getMessage(), containsString("share storage"));
        }
    }

    /** Two database names that differ only in case would share a cache directory where the file system folds case. */
    public void testDatabaseNamesDifferingOnlyInCaseFailTheStart() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new InfinoPlugin(node("tenant_a", "Tenant_A")));
        assertThat(e.getMessage(), containsString("differ only in case"));
    }

    /**
     * On the hosted service, a database is one the node is configured with
     * ({@code infino.databases.<name>}): any other name is refused, so an
     * index reaches only the databases the operator listed, not every one
     * the node's key reaches.
     */
    public void testOnTheHostedServiceOnlyAConfiguredDatabaseIsTaken() {
        InfinoNative.Target hosted = InfinoNative.Target.hosted("https://service.invalid", "node_db", "k");
        String refused = InfinoNative.databaseRefusal("someone_elses_db", hosted);
        assertNotNull(refused);
        assertThat(refused, containsString(InfinoPlugin.DATABASES_PREFIX + "someone_elses_db.api_key"));
        InfinoNative.databases(Map.of(DATABASE, new InfinoNative.Database(null, "tenant-key", 0)));
        assertNull(InfinoNative.databaseRefusal(DATABASE, hosted));
        assertNotNull(InfinoNative.databaseRefusal("someone_elses_db", hosted));
        // The node's own database is still refused, configured or not.
        InfinoNative.databases(Map.of("node_db", new InfinoNative.Database(null, "k2", 0)));
        assertNotNull(InfinoNative.databaseRefusal("node_db", hosted));
    }

    /** An index naming a configured database is created in proxy mode, even on a node that creates new indices in shard mode. */
    public void testAnIndexInADatabaseIsCreatedInProxyMode() {
        assumeFalse("the node's tables are on the hosted service", InfinoNative.hosted());
        Settings node = Settings.builder()
            .put(node(DATABASE))
            .put(InfinoPlugin.INFINO_INDEX_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            .build();
        assertEquals(InfinoPlugin.MODE_PROXY, stamped(node, inDatabase(DATABASE)).get(InfinoPlugin.INFINO_MODE.getKey()));
    }

    /** On the node's own storage, a database is one configured with storage of its own; any other is refused, naming the setting. */
    public void testAnIndexInADatabaseTheNodeDoesNotKnowIsRefused() {
        assumeFalse("the node's tables are on the hosted service", InfinoNative.hosted());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> stamped(node(DATABASE), inDatabase("tenant_b")));
        assertThat(e.getMessage(), containsString(InfinoPlugin.DATABASES_PREFIX + "tenant_b.uri"));
    }

    /** Shard mode keeps each document's id in Lucene on the node and reads the node's own database: an index in a database is refused it. */
    public void testAnIndexInADatabaseInShardModeIsRefused() {
        Settings requested = Settings.builder()
            .put(inDatabase(DATABASE))
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            .build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> stamped(node(DATABASE), requested));
        assertThat(e.getMessage(), containsString("proxy mode only"));
    }

    public void testAnIndexNotInfinoBackedNamingADatabaseIsRefused() {
        Settings requested = Settings.builder().put(inDatabase(DATABASE)).put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> stamped(node(DATABASE), requested));
        assertThat(e.getMessage(), containsString("not Infino-backed"));
    }

    /** Each character the engine takes in no table name becomes one '_', one outside the basic plane too. */
    public void testATableIsNamedAfterItsIndex() {
        assertEquals("os_web-logs_2024-01-01", InfinoNative.tableFor("web-logs_2024-01-01"));
        assertEquals("os__security_a_b_", InfinoNative.tableFor(".security+a\u00e9b\ud83d\ude00"));
    }

    /** A table is in the database its index names; a statement runs in the one database its tables are in. */
    public void testAStatementRunsInTheDatabaseOfItsTables() {
        String theirs = InfinoNative.tableFor("tenant-logs", existing(DATABASE, true));
        String own = InfinoNative.tableFor("own-logs", existing(null, true));
        assertEquals(DATABASE, InfinoNative.databaseOf(theirs));
        assertEquals("", InfinoNative.databaseOf(own));
        // A name no index has named here (a WITH name, the registry's table) is not a table that says where to run.
        assertEquals(DATABASE, InfinoNative.databaseOfAll(List.of("t", theirs)));
        assertEquals("", InfinoNative.databaseOfAll(List.of(own, "t")));
        assertEquals("", InfinoNative.databaseOfAll(List.of("t")));
    }

    /** One statement over tables of two databases is refused (400): it would have to read both, and runs in one. */
    public void testAStatementOverTwoDatabasesIsRefused() {
        String theirs = InfinoNative.tableFor("tenant-logs", existing(DATABASE, true));
        String own = InfinoNative.tableFor("own-logs", existing(null, true));
        InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, () -> InfinoNative.databaseOfAll(List.of(theirs, own)));
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertThat(e.getMessage(), containsString("different databases"));
    }

    /**
     * Only an index that exists, and was free to take its table, says where
     * the table is: a create's request (no UUID yet) may still be refused, and
     * an index refused its table is never served from it.
     */
    public void testOnlyAnIndexThatExistsAndHoldsItsTableSaysWhereItIs() {
        String requested = InfinoNative.tableFor("not-yet", inDatabase(DATABASE));
        assertEquals("", InfinoNative.databaseOf(requested));
        String refused = InfinoNative.tableFor("refused-beside", existing(DATABASE, false));
        assertEquals("", InfinoNative.databaseOf(refused));
    }

    /** When a table's name moves to another database, the columns kept of the table before are forgotten. */
    public void testATableMovingDatabaseForgetsWhatWasKeptOfIt() {
        String table = InfinoNative.tableFor("moving", existing(null, true));
        InfinoNative.keepColumnsForTest(table, Map.of());
        assertNotNull(InfinoNative.keptColumns(table));
        InfinoNative.tableFor("moving", existing(DATABASE, true));
        assertNull(InfinoNative.keptColumns(table));
    }

    /** An Infino-backed proxy-mode index created at {@code created}, in {@code database} (null for the node's own). */
    private static IndexMetadata index(String name, String uuid, long created, String database) {
        Settings.Builder b = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY);
        if (database != null) {
            b.put(InfinoPlugin.INFINO_DATABASE.getKey(), database);
        }
        return IndexMetadata.builder(name).settings(b).creationDate(created).build();
    }

    /** Naming a database chooses whose storage and memory an index's rows take: like naming a table, it asks for cluster management. */
    public void testNamingADatabaseAsksForClusterManagement() {
        String key = InfinoPlugin.INFINO_DATABASE.getKey();
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(new CreateIndexRequest("a").settings(Settings.builder().put(key, DATABASE))));
        // The cluster gives an index setting written without its prefix the prefix.
        assertTrue(
            InfinoExplicitTableActionFilter.picksStorage(new CreateIndexRequest("a").settings(Settings.builder().put("infino.database", DATABASE)))
        );
        // The node's own, named to override a template's database, chooses too.
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(new CreateIndexRequest("a").settings(Settings.builder().put(key, ""))));
        ResizeRequest resize = new ResizeRequest("target", "source");
        resize.getTargetIndexRequest().settings(Settings.builder().put(key, DATABASE));
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(resize));
        RolloverRequest rollover = new RolloverRequest("alias", null);
        rollover.getCreateIndexRequest().settings(Settings.builder().put(key, DATABASE));
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(rollover));
        Settings inDatabase = inDatabase(DATABASE);
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(new PutIndexTemplateRequest("t").patterns(List.of("logs-*")).settings(inDatabase)));
        PutComposableIndexTemplateAction.Request composable = new PutComposableIndexTemplateAction.Request("t");
        composable.indexTemplate(new ComposableIndexTemplate(List.of("logs-*"), new Template(inDatabase, null, null), null, null, null, null));
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(composable));
        PutComponentTemplateAction.Request component = new PutComponentTemplateAction.Request("c");
        component.componentTemplate(new ComponentTemplate(new Template(inDatabase, null, null), null, null));
        assertTrue(InfinoExplicitTableActionFilter.picksStorage(component));
        // A table names where the rows are as before; settings that name neither choose nothing.
        assertTrue(
            InfinoExplicitTableActionFilter.picksStorage(
                new CreateIndexRequest("a").settings(Settings.builder().put(InfinoPlugin.INFINO_TABLE.getKey(), "os_x"))
            )
        );
        assertFalse(
            InfinoExplicitTableActionFilter.picksStorage(
                new CreateIndexRequest("a").settings(Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true))
            )
        );
        assertFalse(InfinoExplicitTableActionFilter.picksStorage(new CreateIndexRequest("a")));
    }

    /**
     * A resize copies its source's settings to the target without the
     * checks a create runs on a database: an index in a database is not
     * resized, and no resize names one.
     */
    public void testAnIndexInADatabaseIsNotResized() {
        Metadata metadata = Metadata.builder()
            .put(index("tenant-logs", "u1", 1, DATABASE), false)
            .put(index("own-logs", "u2", 1, null), false)
            .build();
        String refused = InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("small", "tenant-logs"), null, metadata, null);
        assertNotNull(refused);
        assertThat(refused, containsString("tenant-logs"));
        assertNotNull(InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("small", "own-logs"), inDatabase(DATABASE), metadata, null));
        assertNull(InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("small", "missing"), null, metadata, null));
    }

    /**
     * A resize copies the source's Lucene files, which hold none of an
     * Infino-backed index's documents: such an index is not resized in
     * either mode, a Lucene index still is, and no resize makes its target
     * Infino-backed.
     */
    public void testAnInfinoBackedIndexIsNotResized() {
        Settings.Builder shard = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexMetadata.SETTING_INDEX_UUID, "u3")
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD);
        Settings.Builder lucene = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexMetadata.SETTING_INDEX_UUID, "u4")
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), false);
        Metadata metadata = Metadata.builder()
            .put(index("proxy-logs", "u2", 1, null), false)
            .put(IndexMetadata.builder("shard-logs").settings(shard).creationDate(1).build(), false)
            .put(IndexMetadata.builder("plain-logs").settings(lucene).creationDate(1).build(), false)
            .build();
        for (ResizeType type : ResizeType.values()) {
            for (String source : List.of("proxy-logs", "shard-logs")) {
                ResizeRequest resize = new ResizeRequest("target", source);
                resize.setResizeType(type);
                String refused = InfinoExplicitTableActionFilter.resizeRefusal(resize, null, metadata, null);
                assertNotNull(type + " of " + source, refused);
                assertThat(refused, containsString("[" + source + "]"));
                assertThat(refused, containsString("which a " + type.name().toLowerCase(Locale.ROOT) + " does not copy"));
            }
        }
        assertNull(InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("target", "plain-logs"), null, metadata, null));
        Settings infinoTarget = Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).build();
        assertNotNull(InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("target", "plain-logs"), infinoTarget, metadata, null));
    }

    /**
     * A source given as date math ({@code <logs-{now/d}>}) is judged as the
     * index it resolves to, as the resize resolves it: an Infino-backed or
     * database index is refused under either name.
     */
    public void testADateMathSourceIsResolvedBeforeItIsJudged() {
        IndexNameExpressionResolver names = new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY));
        String backed = names.resolveDateMathExpression("<proxy-logs-{now/d}>");
        String tenant = names.resolveDateMathExpression("<tenant-logs-{now/d}>");
        Metadata metadata = Metadata.builder()
            .put(index(backed, "u5", 1, null), false)
            .put(index(tenant, "u6", 1, DATABASE), false)
            .build();
        String refused = InfinoExplicitTableActionFilter.resizeRefusal(
            new ResizeRequest("target", "<proxy-logs-{now/d}>"),
            null,
            metadata,
            names
        );
        assertNotNull(refused);
        assertThat(refused, containsString("[" + backed + "]"));
        assertNotNull(
            InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("target", "<tenant-logs-{now/d}>"), null, metadata, names)
        );
        assertNull(
            "unresolved, the date-math name finds no index",
            InfinoExplicitTableActionFilter.resizeRefusal(new ResizeRequest("target", "<proxy-logs-{now/d}>"), null, metadata, null)
        );
    }

    /**
     * Index {@code logs} in a database is deleted and {@code logs} is
     * created again in the node's own. The deleted index's settings, read
     * again by its shard's late delete, do not move the live index's table
     * back to the database it left.
     */
    public void testADeletedIndexsSettingsDoNotMoveTheLiveIndexsTable() {
        IndexMetadata gone = index("logs", "uuid-old", 1, DATABASE);
        IndexMetadata live = index("logs", "uuid-new", 2, null);
        String table = InfinoNative.tableFor(gone.getIndex(), gone.getSettings());
        assertEquals(DATABASE, InfinoNative.databaseOf(table));
        InfinoTables tables = new InfinoTables();
        tables.observe(Metadata.builder().put(live, false).build());
        assertEquals("", InfinoNative.databaseOf(table));
        // The late delete of the old index's shard.
        assertEquals(table, InfinoNative.tableFor(gone.getIndex(), gone.getSettings()));
        assertEquals("", InfinoNative.databaseOf(table));
        // A newer index of the name moves it, as a table moving database does.
        IndexMetadata newer = index("logs", "uuid-newer", 3, DATABASE);
        InfinoNative.tableFor(newer.getIndex(), newer.getSettings());
        assertEquals(DATABASE, InfinoNative.databaseOf(table));
    }

    /**
     * A deleted index's table is kept only for a live index of the same
     * database: a table of the same name in another database is another
     * table, so the deleted tenant's rows are dropped.
     */
    public void testATableIsNotKeptForALiveIndexOfAnotherDatabase() {
        IndexMetadata gone = index("logs", "uuid-old", 1, DATABASE);
        IndexMetadata live = index("logs", "uuid-new", 2, null);
        InfinoTables tables = new InfinoTables();
        tables.observe(Metadata.builder().put(live, false).build());
        assertFalse(tables.keptAfterDelete("os_logs", DATABASE, gone.getIndex()));
        assertTrue(tables.keptAfterDelete("os_logs", "", gone.getIndex()));
    }

    /**
     * The late delete's drop of a deleted index's table goes through the
     * connection of the deleted index's database, not the live index's that
     * now holds the name.
     */
    public void testADeletedIndexsTableIsDroppedInItsOwnDatabase() {
        assumeFalse("the node's tables are on the hosted service", InfinoNative.hosted());
        String tenantUri = "file:///tmp/infino-database-" + DATABASE;
        InfinoNative.databases(Map.of(DATABASE, new InfinoNative.Database(tenantUri, null, 0)));
        Map<Pointer, String> opened = new ConcurrentHashMap<>();
        List<String> dropped = new CopyOnWriteArrayList<>();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            switch (m.getName()) {
                case "infino_open_with":
                    Pointer conn = new Memory(1);
                    opened.put(conn, (String) a[0]);
                    return conn;
                case "infino_drop":
                    dropped.add(opened.get((Pointer) a[0]) + " " + a[1]);
                    return 0;
                default:
                    if (m.getReturnType() == int.class) {
                        return 0;
                    }
                    return m.getReturnType() == long.class ? (Object) 0L : null;
            }
        }));
        try {
            IndexMetadata gone = index("logs", "uuid-old", 1, DATABASE);
            IndexMetadata live = index("logs", "uuid-new", 2, null);
            String table = InfinoNative.tableFor(gone.getIndex(), gone.getSettings());
            InfinoNative.tableFor(live.getIndex(), live.getSettings());
            InfinoNative.dropTable(table, DATABASE);
            assertEquals(List.of(tenantUri + " " + table), dropped);
            // The name stays with the live index's database.
            assertEquals("", InfinoNative.databaseOf(table));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** Refused a table another database's index holds, an index is not told that index's name. */
    public void testAClaimRefusedAcrossDatabasesNamesNoOtherTenantsIndex() {
        IndexMetadata theirs = index("logs", "u1", 1, DATABASE);
        IndexMetadata mine = index("other", "u2", 2, null);
        IndexMetadata sameDatabase = index("again", "u3", 3, DATABASE);
        Map<String, List<IndexMetadata>> naming = InfinoTables.naming(List.of(theirs));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoTables.claim("os_logs", mine, naming));
        assertThat(e.getMessage(), containsString("an index of another database"));
        assertFalse(e.getMessage(), e.getMessage().contains("[logs]"));
        e = expectThrows(IllegalArgumentException.class, () -> InfinoTables.claim("os_logs", sameDatabase, naming));
        assertThat(e.getMessage(), containsString("backs index [logs]"));
    }

    /**
     * A call of the Infino API the plugin answers over an index in a
     * database of its own reads it through that database's connection: the
     * read, the columns {@code schema} marks full-text, and the statement a
     * call sends the service over the caller's views.
     */
    @SuppressWarnings("unchecked")
    public void testAnApiReadOfAnIndexInADatabaseGoesThroughItsConnection() {
        assumeFalse("the node's tables are on the hosted service", InfinoNative.hosted());
        String tenantUri = "file:///tmp/infino-database-" + DATABASE;
        InfinoNative.databases(Map.of(DATABASE, new InfinoNative.Database(tenantUri, null, 0)));
        List<String> calls = new CopyOnWriteArrayList<>();
        InfinoNative.useLib(bridge(calls, Map.of(
            "infino_sql_read", "{\"schema\":[{\"name\":\"msg\",\"type\":\"Utf8\"}],\"rows\":[{\"count\":2}]}",
            "infino_columns", "[{\"name\":\"msg\",\"type\":\"Utf8\",\"fts\":true}]",
            "infino_sql_rewrite", "{\"sql\":\"SELECT 1\",\"masked\":{}}"
        )));
        try {
            String theirs = InfinoNative.tableFor("api-" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT), existing(DATABASE, true));
            Reads reads = wholeReads(Map.of("logs", theirs));
            assertEquals(DATABASE, InfinoApi.database("count", reads, false));

            String count = InfinoApi.local("count", body("table_name", "logs", "field_name", "msg", "query", "x", "mode", "Or"), reads, List.of("logs"));
            assertEquals("{\"count\":2}", count);
            assertEquals(List.of("infino_sql_read " + tenantUri), calls);

            calls.clear();
            List<Object> described = (List<Object>) InfinoApiContext.parse(InfinoApi.local("schema", body("table_name", "logs"), reads, List.of("logs")));
            assertEquals(List.of(Map.of("name", "msg", "type", "utf8", "nullable", true, "full_text", true)), described);
            assertEquals(Set.of("infino_sql_read " + tenantUri, "infino_columns " + tenantUri), Set.copyOf(calls));

            calls.clear();
            assertEquals("SELECT 1", InfinoApiContext.overViews("SELECT * FROM logs", reads));
            assertEquals(List.of("infino_sql_rewrite " + tenantUri), calls);
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A call the service answers over an index in a database of its own goes
     * to that database on the node's service, with the database's key; over
     * an index of the node's own, to the node's database with its key.
     */
    public void testAForwardedCallGoesToTheDatabaseOfItsIndexWithItsKey() {
        assumeFalse("the node's tables are on the hosted service", InfinoNative.hosted());
        InfinoNative.databases(Map.of(DATABASE, new InfinoNative.Database(null, "tenant-key", 0)));
        List<String> calls = new CopyOnWriteArrayList<>();
        Map<String, String> sent = new ConcurrentHashMap<>();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            if (m.getName().equals("infino_hosted_call")) {
                calls.add(a[0] + " " + a[1] + " " + a[3]);
                sent.put("body", String.valueOf(a[5]));
                return cString(InfinoApi.json(Map.of("status", 200, "body", String.valueOf(a[5]))));
            }
            return m.getReturnType() == int.class ? (Object) 0 : m.getReturnType() == long.class ? (Object) 0L : null;
        }));
        InfinoNative.configure(InfinoNative.Target.hosted("https://service.invalid", "node_db", "node-key"));
        try {
            String theirs = InfinoNative.tableFor("cite-" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT), existing(DATABASE, true));
            String own = InfinoNative.tableFor("cite-" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT), existing(null, true));

            Answer answer = cite(wholeReads(Map.of("logs", theirs)));
            assertEquals(List.of("https://service.invalid/" + DATABASE + " tenant-key cite"), calls);
            // Sent by its table, answered by its index.
            assertThat(sent.get("body"), containsString(theirs));
            assertThat(answer.body(), containsString("logs"));
            assertFalse(answer.body(), answer.body().contains(theirs));
            assertEquals(DATABASE, InfinoNative.hostedDatabase(DATABASE));

            calls.clear();
            cite(wholeReads(Map.of("logs", own)));
            assertEquals(List.of("https://service.invalid/node_db node-key cite"), calls);
            assertEquals("node_db", InfinoNative.hostedDatabase(""));
        } finally {
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
        }
    }

    /** A node whose tables are on storage of its own sends no call to the service, for an index of any database (400). */
    public void testANodeOnItsOwnStorageSendsNoDatabasesCallToTheService() {
        InfinoNative.databases(Map.of(DATABASE, new InfinoNative.Database("file:///tmp/infino-database-" + DATABASE, null, 0)));
        InfinoNative.InfinoException e = expectThrows(
            InfinoNative.InfinoException.class,
            () -> InfinoNative.hostedTarget(InfinoNative.Target.node(), DATABASE, "cite")
        );
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertThat(e.getMessage(), containsString("answered by Infino Cloud"));
    }

    /**
     * A call of the Infino API over indices of two databases is refused
     * (400), as one statement over them is: it reads one database, and the
     * service answers within one. A call over every index the caller reads
     * says so.
     */
    public void testAnApiCallOverTwoDatabasesIsRefused() {
        String theirs = InfinoNative.tableFor("span-theirs", existing(DATABASE, true));
        String own = InfinoNative.tableFor("span-mine", existing(null, true));
        Map<String, String> both = new LinkedHashMap<>();
        both.put("theirs", theirs);
        both.put("mine", own);
        Reads reads = wholeReads(both);
        for (String op : List.of("query_sql", "join_keys", "find")) {
            InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, () -> InfinoApi.database(op, reads, false));
            assertEquals(RestStatus.BAD_REQUEST, e.status());
            assertThat(e.getMessage(), containsString("different databases"));
            assertThat(e.getMessage(), containsString("[theirs] in database [" + DATABASE + "] and [mine] in the node's own database"));
        }
        InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, () -> InfinoApi.database("sub_agent", reads, true));
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertThat(e.getMessage(), containsString("reads every index you may read"));
        // Indices of one database are read there; of none apart, in the node's own.
        assertEquals(DATABASE, InfinoApi.database("find", wholeReads(Map.of("theirs", theirs)), false));
        assertEquals("", InfinoApi.database("find", wholeReads(Map.of("mine", own)), false));
    }

    /** {@code cite} over {@code reads}' one name, sent through the service as it came. */
    private static Answer cite(Reads reads) {
        String name = reads.tables().keySet().iterator().next();
        String body = "{\"table_name\":\"" + name + "\"}";
        InfinoApiRequest request = new InfinoApiRequest("cite", "POST", Map.of(), body, new String[] { name });
        String database = InfinoApi.database("cite", reads, false);
        return InfinoApiContext.answer(new InfinoApiContext.Call(request, InfinoApi.object(body), reads, List.of(name), database));
    }

    /** What a caller reads of each name, each one table under no rule. */
    private static Reads wholeReads(Map<String, String> tables) {
        Map<String, String> views = new LinkedHashMap<>();
        Map<String, List<String>> listed = new LinkedHashMap<>();
        tables.forEach((name, table) -> {
            views.put(name, "SELECT * FROM \"" + table + "\"");
            listed.put(name, List.of(table));
        });
        return new Reads(views, views, Map.of(), Map.of(), tables, listed, tables.keySet());
    }

    /**
     * A bridge that opens a connection for each URI, notes each call in
     * {@code answers} as its name and the URI of the connection it went
     * through, and answers it as {@code answers} says.
     */
    private static InfinoLib bridge(List<String> calls, Map<String, String> answers) {
        Map<Pointer, String> opened = new ConcurrentHashMap<>();
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            if (m.getName().equals("infino_open_with")) {
                Pointer conn = new Memory(1);
                opened.put(conn, (String) a[0]);
                return conn;
            }
            if (answers.containsKey(m.getName())) {
                calls.add(m.getName() + " " + opened.get((Pointer) a[0]));
                return cString(answers.get(m.getName()));
            }
            return m.getReturnType() == int.class ? (Object) 0 : m.getReturnType() == long.class ? (Object) 0L : null;
        });
    }

    /** {@code s} as the bridge returns a string: NUL-terminated UTF-8. */
    private static Pointer cString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory out = new Memory(bytes.length + 1L);
        out.write(0, bytes, 0, bytes.length);
        out.setByte(bytes.length, (byte) 0);
        return out;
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
