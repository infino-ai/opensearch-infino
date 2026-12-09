/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.shard.IndexSettingProvider;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

/** Whether a node serves shard-mode indices, beside neural search or not, and which mode an index is in. */
public class InfinoShardModeTests extends OpenSearchTestCase {

    /** A node home, with neural search installed in its plugins when {@code neural}. */
    private Path home(boolean neural) throws IOException {
        Path home = createTempDir();
        Files.createDirectories(home.resolve("plugins"));
        if (neural) {
            Files.createDirectories(home.resolve("plugins").resolve(InfinoPlugin.NEURAL_SEARCH_PLUGIN));
        }
        return home;
    }

    private static Settings settings(Path home, Boolean shardMode) {
        Settings.Builder b = Settings.builder().put("path.home", home.toString());
        if (shardMode != null) {
            b.put(InfinoPlugin.SHARD_MODE_ENABLED.getKey(), shardMode);
        }
        return b.build();
    }

    public void testWithoutNeuralSearchTheNodeServesShardMode() throws IOException {
        Path home = home(false);
        assertFalse(InfinoPlugin.neuralSearchInstalled(settings(home, null)));
        assertTrue(InfinoPlugin.servesShardMode(settings(home, null)));
        assertFalse(InfinoPlugin.servesShardMode(settings(home, false)));
    }

    /** The standard OpenSearch bundle ships neural search: the node starts, in proxy mode. */
    public void testBesideNeuralSearchAnUnsetNodeServesProxyMode() throws IOException {
        Path home = home(true);
        assertTrue(InfinoPlugin.neuralSearchInstalled(settings(home, null)));
        assertFalse(InfinoPlugin.servesShardMode(settings(home, null)));
        assertFalse(InfinoPlugin.servesShardMode(settings(home, false)));
    }

    /** Asked for shard mode beside neural search, the node refuses to start, naming the way out. */
    public void testShardModeAskedForBesideNeuralSearchIsRefused() throws IOException {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoPlugin.servesShardMode(settings(home(true), true))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("bin/opensearch-plugin remove " + InfinoPlugin.NEURAL_SEARCH_PLUGIN));
        assertTrue(e.getMessage(), e.getMessage().contains(InfinoPlugin.SHARD_MODE_ENABLED.getKey() + ": false"));
    }

    /** A node configured before shard mode was called shard mode keeps its choice: the former setting name is still read. */
    public void testTheFormerNameOfTheNodeSettingIsStillRead() throws IOException {
        Path home = home(false);
        Settings off = Settings.builder()
            .put("path.home", home.toString())
            .put(InfinoPlugin.SHARD_MODE_ENABLED_FORMER_NAME.getKey(), false)
            .build();
        assertFalse(InfinoPlugin.servesShardMode(off));
        // Beside neural search, the former name set on is refused as the new one is.
        Settings onBesideNeural = Settings.builder()
            .put("path.home", home(true).toString())
            .put(InfinoPlugin.SHARD_MODE_ENABLED_FORMER_NAME.getKey(), true)
            .build();
        expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.servesShardMode(onBesideNeural));
        // The new name wins where both are set.
        Settings both = Settings.builder()
            .put("path.home", home.toString())
            .put(InfinoPlugin.SHARD_MODE_ENABLED_FORMER_NAME.getKey(), false)
            .put(InfinoPlugin.SHARD_MODE_ENABLED.getKey(), true)
            .build();
        assertTrue(InfinoPlugin.servesShardMode(both));
        assertSettingDeprecationsAndWarnings(new Setting<?>[] { InfinoPlugin.SHARD_MODE_ENABLED_FORMER_NAME });
    }

    private static Settings index(String mode) {
        Settings.Builder b = Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true);
        if (mode != null) {
            b.put(InfinoPlugin.INFINO_MODE.getKey(), mode);
        }
        return b.build();
    }

    /** An index created as {@code shard} is in shard mode, and one created as {@code proxy} in proxy mode. */
    public void testAnIndexIsInTheModeItNames() {
        assertTrue(InfinoPlugin.inShardMode(index(InfinoPlugin.MODE_SHARD)));
        assertFalse(InfinoPlugin.inProxyMode(index(InfinoPlugin.MODE_SHARD)));
        assertTrue(InfinoPlugin.inProxyMode(index(InfinoPlugin.MODE_PROXY)));
        assertFalse(InfinoPlugin.inShardMode(index(InfinoPlugin.MODE_PROXY)));
    }

    /**
     * {@code default}, shard mode's former name, is what every index created
     * in shard mode before the rename holds, and the mode is final: it is
     * still shard mode.
     */
    public void testTheFormerNameOfShardModeIsShardMode() {
        assertEquals(InfinoPlugin.MODE_SHARD, InfinoPlugin.INFINO_MODE.get(index("default")));
        assertTrue(InfinoPlugin.inShardMode(index("default")));
        assertFalse(InfinoPlugin.inProxyMode(index("default")));
    }

    /** An Infino-backed index whose settings name no mode was created in shard mode, and is read so. */
    public void testAnIndexThatNamesNoModeIsInShardMode() {
        assertTrue(InfinoPlugin.inShardMode(index(null)));
        assertFalse(InfinoPlugin.inProxyMode(index(null)));
    }

    public void testAnUnknownModeIsRefused() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.INFINO_MODE.get(index("cloud")));
        assertTrue(e.getMessage(), e.getMessage().contains("must be [proxy] or [shard]"));
    }

    /** What the plugin stamps on an index created with {@code requested} as its request's and templates' settings, on a node with {@code node}. */
    private static Settings stamped(Settings node, Settings requested) {
        IndexSettingProvider provider = new InfinoPlugin(node).getAdditionalIndexSettingProviders().iterator().next();
        return provider.getAdditionalIndexSettings("logs", false, requested);
    }

    /** The index as created: the request and its templates over what the plugin stamps. */
    private static Settings created(Settings node, Settings requested) {
        return Settings.builder().put(stamped(node, requested)).put(requested).build();
    }

    /** A new index that names no mode is created in proxy mode, and keeps it: the mode is stamped on it. */
    public void testANewIndexThatNamesNoModeIsInProxyMode() {
        Settings stamped = stamped(Settings.EMPTY, Settings.EMPTY);
        assertEquals(InfinoPlugin.MODE_PROXY, stamped.get(InfinoPlugin.INFINO_MODE.getKey()));
        assertTrue(InfinoPlugin.inProxyMode(created(Settings.EMPTY, Settings.EMPTY)));
        assertTrue(InfinoPlugin.inProxyMode(created(Settings.EMPTY, Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).build())));
    }

    /** An index created as {@code shard}, or as {@code default}, its former name, is in shard mode: the plugin stamps no mode over it. */
    public void testANewIndexThatAsksForShardModeIsInShardMode() {
        for (String asked : List.of(InfinoPlugin.MODE_SHARD, "default")) {
            Settings requested = Settings.builder().put(InfinoPlugin.INFINO_MODE.getKey(), asked).build();
            assertNull(stamped(Settings.EMPTY, requested).get(InfinoPlugin.INFINO_MODE.getKey()));
            assertTrue(asked, InfinoPlugin.inShardMode(created(Settings.EMPTY, requested)));
        }
    }

    /** A node may still create its new indices in shard mode, with {@code infino.index.mode: shard}. */
    public void testANodeAskedForShardModeCreatesNewIndicesInShardMode() {
        Settings node = Settings.builder().put(InfinoPlugin.INFINO_INDEX_MODE.getKey(), InfinoPlugin.MODE_SHARD).build();
        // Stamped under shard mode's former name, which a node of an earlier release reads too.
        assertEquals(InfinoPlugin.MODE_SHARD_FORMER_NAME, stamped(node, Settings.EMPTY).get(InfinoPlugin.INFINO_MODE.getKey()));
        assertTrue(InfinoPlugin.inShardMode(created(node, Settings.EMPTY)));
        // An index's own setting still wins.
        Settings proxy = Settings.builder().put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY).build();
        assertTrue(InfinoPlugin.inProxyMode(created(node, proxy)));
    }

    /** A node asked to create shard-mode indices that does not serve shard mode refuses to start, naming the ways out. */
    public void testANodeAskedForShardModeThatDoesNotServeItIsRefused() throws IOException {
        Settings off = Settings.builder()
            .put(InfinoPlugin.INFINO_INDEX_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            .put(InfinoPlugin.SHARD_MODE_ENABLED.getKey(), false)
            .build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.newIndexMode(off));
        assertTrue(e.getMessage(), e.getMessage().contains(InfinoPlugin.SHARD_MODE_ENABLED.getKey() + ": true"));
        Settings besideNeural = Settings.builder()
            .put("path.home", home(true).toString())
            .put(InfinoPlugin.INFINO_INDEX_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            .build();
        expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.newIndexMode(besideNeural));
        // Beside neural search a node that sets nothing starts, creating proxy-mode indices as every node now does.
        Settings neuralUnset = Settings.builder().put("path.home", home(true).toString()).build();
        assertEquals(InfinoPlugin.MODE_PROXY, InfinoPlugin.newIndexMode(neuralUnset));
    }

    /**
     * An index created before proxy mode became the default for new indices
     * is in shard mode after the upgrade. Such an index holds the mode it was
     * stamped with, {@code default} (shard mode's former name); one created
     * before indices were stamped names none and was read as shard mode then
     * too. Neither is created again, so the new default never reaches them.
     */
    public void testAnIndexCreatedBeforeProxyBecameTheDefaultStaysInShardMode() {
        Settings stampedThen = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.V_3_0_0)
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), "default")
            .build();
        assertTrue(InfinoPlugin.inShardMode(stampedThen));
        assertFalse(InfinoPlugin.inProxyMode(stampedThen));
        Settings unstamped = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.V_3_0_0)
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .build();
        assertTrue(InfinoPlugin.inShardMode(unstamped));
        assertFalse(InfinoPlugin.inProxyMode(unstamped));
    }

    public void testWithoutAHomeNothingIsInstalled() {
        assertFalse(InfinoPlugin.neuralSearchInstalled(Settings.EMPTY));
        assertTrue(InfinoPlugin.servesShardMode(Settings.EMPTY));
    }

    /** A cluster holding one index per entry of {@code indices}, each with those settings. */
    private static Metadata cluster(Settings... indices) {
        Metadata.Builder b = Metadata.builder();
        for (int i = 0; i < indices.length; i++) {
            Settings settings = Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(IndexMetadata.SETTING_INDEX_UUID, UUID.randomUUID().toString())
                .put(indices[i])
                .build();
            b.put(IndexMetadata.builder("logs-" + i).settings(settings).build(), false);
        }
        return b.build();
    }

    /**
     * After an upgrade, a cluster holding shard-mode indices from before proxy
     * mode became the default keeps creating shard-mode indices, so a new
     * daily index or a rollover's backing index never lands in proxy mode
     * beside them, where every search over both would be refused.
     */
    public void testAClusterWithShardModeIndicesFromBeforeKeepsCreatingShardModeIndices() {
        for (Settings old : List.of(index("default"), index(null))) {
            Metadata upgraded = cluster(index(InfinoPlugin.MODE_PROXY), old);
            assertEquals(InfinoPlugin.MODE_SHARD, InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, true, upgraded));
            // A node that names the mode gets it, and one that does not serve shard mode stays in proxy mode.
            assertEquals(InfinoPlugin.MODE_PROXY, InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, true, true, upgraded));
            assertEquals(InfinoPlugin.MODE_PROXY, InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, false, upgraded));
        }
    }

    /** A new cluster, or one whose shard-mode indices this release created, gets proxy mode for indices that name none. */
    public void testANewClusterCreatesProxyModeIndices() {
        Settings plain = Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build();
        for (Metadata fresh : List.of(
            Metadata.EMPTY_METADATA,
            cluster(index(InfinoPlugin.MODE_PROXY)),
            cluster(index(InfinoPlugin.MODE_SHARD), plain)
        )) {
            assertEquals(InfinoPlugin.MODE_PROXY, InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, true, fresh));
        }
        assertEquals(InfinoPlugin.MODE_PROXY, InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, true, null));
    }

    /**
     * The rule holds after retention deletes every index from before the
     * upgrade: each index it gives shard mode is stamped so that it counts,
     * so the next daily index is in shard mode too, never proxy mode beside
     * shard-mode ones under the same pattern.
     */
    public void testAnUpgradedClusterKeepsShardModeAfterItsOldIndicesAreDeleted() {
        Metadata upgraded = cluster(index(InfinoPlugin.MODE_SHARD_FORMER_NAME), index(InfinoPlugin.MODE_PROXY));
        String firstNew = InfinoPlugin.stampedMode(InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, true, upgraded));
        // The indices from before the upgrade are deleted; the new one and the proxy one remain.
        Metadata afterRetention = cluster(index(firstNew), index(InfinoPlugin.MODE_PROXY));
        String next = InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, true, afterRetention);
        assertEquals(InfinoPlugin.MODE_SHARD, next);
        // And each later one keeps the rule on in turn.
        Metadata later = cluster(index(InfinoPlugin.stampedMode(next)));
        assertEquals(InfinoPlugin.MODE_SHARD, InfinoPlugin.modeForNewIndex(InfinoPlugin.MODE_PROXY, false, true, later));
    }

    /**
     * Shard mode is stamped under its former name, the only shard-mode name a
     * node of an earlier release reads: during a rolling upgrade such a node
     * still opens every index this release creates in a mode it chose.
     * Proxy mode keeps its name, which every release reads.
     */
    public void testAChosenModeIsStampedUnderANameEarlierReleasesRead() {
        assertEquals(InfinoPlugin.MODE_SHARD_FORMER_NAME, InfinoPlugin.stampedMode(InfinoPlugin.MODE_SHARD));
        assertEquals(InfinoPlugin.MODE_PROXY, InfinoPlugin.stampedMode(InfinoPlugin.MODE_PROXY));
        List<String> earlierReleaseReads = List.of(InfinoPlugin.MODE_PROXY, InfinoPlugin.MODE_SHARD_FORMER_NAME);
        for (String mode : List.of(InfinoPlugin.MODE_SHARD, InfinoPlugin.MODE_PROXY)) {
            String stamped = InfinoPlugin.stampedMode(mode);
            assertTrue(stamped, earlierReleaseReads.contains(stamped));
            // This release reads it back as the mode chosen.
            assertEquals(mode, InfinoPlugin.INFINO_MODE.get(index(stamped)));
        }
    }

    /** An index created with shard mode by name does not count, so asking for one shard-mode index never turns a cluster's new indices to shard mode. */
    public void testAnIndexThatAskedForShardModeByNameDoesNotKeepTheRuleOn() {
        assertFalse(InfinoPlugin.shardModeByDefault(index(InfinoPlugin.MODE_SHARD)));
        assertTrue(InfinoPlugin.shardModeByDefault(index(InfinoPlugin.MODE_SHARD_FORMER_NAME)));
        assertTrue(InfinoPlugin.shardModeByDefault(index(null)));
        assertFalse(InfinoPlugin.shardModeByDefault(index(InfinoPlugin.MODE_PROXY)));
    }
}
