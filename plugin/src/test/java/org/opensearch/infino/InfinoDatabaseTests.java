/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.UUIDs;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.shard.IndexSettingProvider;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.After;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * Tables kept in databases apart from the node's own: the node's settings
 * for them, how the node's memory budget is shared among their connections,
 * what a new index naming one is refused for, and which database a
 * statement runs in.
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

    /** Unset, each database's connection and the node's own take an even share; the node's own keeps the remainder. */
    public void testTheNodesBudgetIsSharedNotMultiplied() {
        assertEquals(Map.of("a", 300L, "b", 300L, "", 300L), InfinoPlugin.sharedBudgets(900, List.of("a", "b"), Map.of()));
        assertEquals(Map.of("a", 333L, "b", 333L, "", 334L), InfinoPlugin.sharedBudgets(1000, List.of("a", "b"), Map.of()));
    }

    /** An explicit budget is taken as given, and the node's own connection keeps what the databases leave. */
    public void testAnExplicitBudgetIsTakenAndTheNodesOwnKeepsTheRest() {
        assertEquals(Map.of("a", 100L, "b", 300L, "", 500L), InfinoPlugin.sharedBudgets(900, List.of("a", "b"), Map.of("a", 100L)));
    }

    /** Budgets that leave the node's own connection nothing are refused, rather than passing the node's budget together. */
    public void testBudgetsThatLeaveTheNodeNoneAreRefused() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoPlugin.sharedBudgets(900, List.of("a"), Map.of("a", 900L))
        );
        assertThat(e.getMessage(), containsString(InfinoPlugin.MEMORY_BUDGET_KEY));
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
}
