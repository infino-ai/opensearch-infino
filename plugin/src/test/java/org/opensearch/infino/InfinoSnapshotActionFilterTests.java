/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchStatusException;
import org.opensearch.Version;
import org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;

/** Which snapshots and restores of Infino-backed indices are refused, and how. */
public class InfinoSnapshotActionFilterTests extends OpenSearchTestCase {

    private static final String PROXY = "px";
    private static final String DEFAULT = "def";
    private static final String PLAIN = "luc";
    private static final String ALIAS = "logs";

    private static IndexMetadata index(String name, Settings infino) {
        return IndexMetadata.builder(name)
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT).put(infino))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }

    private static ClusterState state() {
        IndexMetadata proxy = index(
            PROXY,
            Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY).build()
        );
        IndexMetadata def = IndexMetadata.builder(index(DEFAULT, Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).build()))
            .putAlias(AliasMetadata.builder(ALIAS))
            .build();
        IndexMetadata plain = index(PLAIN, Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build());
        return ClusterState.builder(ClusterName.DEFAULT).metadata(Metadata.builder().put(proxy, false).put(def, false).put(plain, false)).build();
    }

    private static OpenSearchStatusException refusal(String... indices) {
        IndexNameExpressionResolver resolver = new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY));
        return InfinoSnapshotActionFilter.snapshotRefusal(state(), resolver, new CreateSnapshotRequest("repo", "snap").indices(indices));
    }

    /** A snapshot of every index (no indices, {@code _all} or {@code *}) holds the Infino-backed ones, in both modes, and is refused. */
    public void testASnapshotOfEveryIndexIsRefused() {
        for (String[] all : new String[][] { {}, { "_all" }, { "*" } }) {
            OpenSearchStatusException refused = refusal(all);
            assertNotNull(refused);
            assertEquals(RestStatus.BAD_REQUEST, refused.status());
            assertTrue(refused.getMessage(), refused.getMessage().contains(PROXY));
            assertTrue(refused.getMessage(), refused.getMessage().contains(DEFAULT));
            assertFalse(refused.getMessage(), refused.getMessage().contains(PLAIN));
            assertTrue(refused.getMessage(), refused.getMessage().contains("not supported yet"));
        }
    }

    /** Named, through an alias or a wildcard, an Infino-backed index is refused; one left out by an exclusion is not. */
    public void testTheIndicesAreResolvedAsTheSnapshotResolvesThem() {
        assertNotNull(refusal(PROXY));
        assertNotNull(refusal(ALIAS));
        assertNotNull(refusal("d*"));
        assertNull(refusal(PLAIN));
        assertNull(refusal("*", "-" + PROXY, "-" + DEFAULT));
        assertNull(refusal("lu*"));
        // A wildcard reaches aliases too: logs points at the default-mode index.
        assertNotNull(refusal("lo*"));
        OpenSearchStatusException refused = refusal("*", "-" + PROXY);
        assertNotNull(refused);
        assertTrue(refused.getMessage(), refused.getMessage().contains("[" + DEFAULT + "]"));
    }

    /** A snapshot of a name that does not resolve goes on, for the stock action to report. */
    public void testAMissingIndexIsLeftToTheStockAction() {
        assertNull(refusal("missing"));
    }

    /** A refusal names at most {@link InfinoSnapshotActionFilter#NAMED_IN_REFUSAL} indices and counts the rest. */
    public void testARefusalOfManyIndicesCountsThoseItDoesNotName() {
        List<String> many = new ArrayList<>();
        for (int i = 0; i < InfinoSnapshotActionFilter.NAMED_IN_REFUSAL + 3; i++) {
            many.add("i" + i);
        }
        String message = InfinoSnapshotActionFilter.refusal("snapshot", many).getMessage();
        assertTrue(message, message.contains(" and 3 more"));
        assertFalse(message, message.contains("i" + InfinoSnapshotActionFilter.NAMED_IN_REFUSAL + ","));
    }

    /** The indices of a snapshot a restore selects: every one by default, by name or wildcard, minus exclusions, a data stream with its backing indices. */
    public void testTheIndicesARestoreSelects() {
        List<String> held = List.of("a", "b", "logs-1", ".ds-events-000001");
        assertEquals(held, InfinoSnapshotActionFilter.selected(held, new String[0]));
        assertEquals(held, InfinoSnapshotActionFilter.selected(held, null));
        assertEquals(held, InfinoSnapshotActionFilter.selected(held, new String[] { "_all" }));
        assertEquals(List.of("a"), InfinoSnapshotActionFilter.selected(held, new String[] { "a" }));
        assertEquals(List.of("logs-1"), InfinoSnapshotActionFilter.selected(held, new String[] { "logs-*" }));
        assertEquals(List.of("b", "logs-1", ".ds-events-000001"), InfinoSnapshotActionFilter.selected(held, new String[] { "*", "-a" }));
        assertEquals(List.of("a", "b", ".ds-events-000001"), InfinoSnapshotActionFilter.selected(held, new String[] { "-logs-*" }));
        assertEquals(List.of(".ds-events-000001"), InfinoSnapshotActionFilter.selected(held, new String[] { "events" }));
        assertEquals(List.of(), InfinoSnapshotActionFilter.selected(held, new String[] { "none" }));
    }

    /** A restore that selects an index snapshotted Infino-backed is refused, naming it; one that leaves every such index out goes on. */
    public void testARestoreOfAnInfinoBackedIndexIsRefused() throws Exception {
        List<String> held = List.of(PROXY, DEFAULT, PLAIN);
        InfinoSnapshotActionFilter.SnapshotSettings snapshotted = name -> PLAIN.equals(name)
            ? Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build()
            : Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).build();
        OpenSearchStatusException refused = InfinoSnapshotActionFilter.restoreRefusal(held, new String[0], snapshotted);
        assertNotNull(refused);
        assertEquals(RestStatus.BAD_REQUEST, refused.status());
        assertTrue(refused.getMessage(), refused.getMessage().contains("[" + PROXY + ", " + DEFAULT + "]"));
        assertNotNull(InfinoSnapshotActionFilter.restoreRefusal(held, new String[] { PROXY }, snapshotted));
        assertNull(InfinoSnapshotActionFilter.restoreRefusal(held, new String[] { PLAIN }, snapshotted));
        assertNull(InfinoSnapshotActionFilter.restoreRefusal(held, new String[] { "*", "-" + PROXY, "-" + DEFAULT }, snapshotted));
    }

    /** Both modes are Infino-backed; an index with the plugin turned off is not. */
    public void testInfinoBackedIsEitherMode() {
        assertTrue(InfinoSnapshotActionFilter.infinoBacked(Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).build()));
        assertFalse(InfinoSnapshotActionFilter.infinoBacked(Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build()));
        assertFalse(InfinoSnapshotActionFilter.infinoBacked(Settings.EMPTY));
    }
}
