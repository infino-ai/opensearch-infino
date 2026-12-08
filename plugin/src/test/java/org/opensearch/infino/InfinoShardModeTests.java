/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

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

    public void testWithoutAHomeNothingIsInstalled() {
        assertFalse(InfinoPlugin.neuralSearchInstalled(Settings.EMPTY));
        assertTrue(InfinoPlugin.servesShardMode(Settings.EMPTY));
    }
}
