/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchStatusException;
import org.opensearch.Version;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest;
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotAction;
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.repositories.IndexId;
import org.opensearch.repositories.IndexMetaDataGenerations;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.RepositoryData;
import org.opensearch.repositories.RepositoryException;
import org.opensearch.repositories.RepositoryMissingException;
import org.opensearch.repositories.ShardGenerations;
import org.opensearch.snapshots.SnapshotId;
import org.opensearch.snapshots.SnapshotState;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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

    /**
     * Excluding only the indices a refusal names would be refused again for
     * the rest, so a refusal that counts some says to leave all of them out
     * and how to list them; one that names all of them shows the exclusion
     * that makes the snapshot pass.
     */
    public void testARefusalOfManyIndicesSaysHowToLeaveAllOfThemOut() {
        List<String> many = new ArrayList<>();
        for (int i = 0; i < InfinoSnapshotActionFilter.NAMED_IN_REFUSAL + 3; i++) {
            many.add("i" + i);
        }
        String message = InfinoSnapshotActionFilter.refusal("snapshot", many).getMessage();
        assertTrue(message, message.contains("leave all " + many.size() + " out of the snapshot"));
        assertTrue(message, message.contains("GET _all/_settings/" + InfinoPlugin.INFINO_ENABLED.getKey()));
        String few = InfinoSnapshotActionFilter.refusal("snapshot", List.of("logs-a", "logs-b")).getMessage();
        assertTrue(few, few.contains("\"indices\": \"*,-logs-a,-logs-b\""));
        assertFalse(few, few.contains("leave all"));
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

    private static final String REPO = "repo";
    private static final String SNAP = "snap";

    /** A restore sent through the filter, and what it did: the calls to the stock action, and the failure the client got. */
    private static final class Restore {
        final AtomicInteger proceeded = new AtomicInteger();
        final AtomicReference<Exception> failed = new AtomicReference<>();
        final AtomicInteger answers = new AtomicInteger();

        /** Send a restore of every index of {@link #SNAP} through the filter; {@code proceed} is what the stock action does. */
        Restore run(RepositoriesService repositories, Runnable proceed) throws Exception {
            RestoreSnapshotRequest restore = new RestoreSnapshotRequest(REPO, SNAP);
            ActionListener<RestoreSnapshotResponse> listener = new ActionListener<>() {
                @Override
                public void onResponse(RestoreSnapshotResponse response) {
                    answers.incrementAndGet();
                }

                @Override
                public void onFailure(Exception e) {
                    answers.incrementAndGet();
                    failed.set(e);
                }
            };
            ActionFilterChain<ActionRequest, RestoreSnapshotResponse> chain = (task, action, request, l) -> {
                proceeded.incrementAndGet();
                proceed.run();
            };
            InfinoSnapshotActionFilter.applyRestore(repositories, mock(Task.class), RestoreSnapshotAction.NAME, restore, restore, listener, chain);
            assertBusy(() -> assertTrue("the restore was answered or sent on", answers.get() > 0 || proceeded.get() > 0));
            return this;
        }
    }

    /** A repository holding {@link #SNAP}, with {@code indices} and whether each was Infino-backed when snapshotted. */
    private static RepositoriesService repositoryHolding(Map<String, Boolean> indices) throws Exception {
        SnapshotId snapshot = new SnapshotId(SNAP, "uuid");
        Map<IndexId, List<SnapshotId>> held = new LinkedHashMap<>();
        for (String name : indices.keySet()) {
            held.put(new IndexId(name, name + "-uuid"), List.of(snapshot));
        }
        RepositoryData data = new RepositoryData(
            1,
            Map.of(snapshot.getUUID(), snapshot),
            Map.of(snapshot.getUUID(), SnapshotState.SUCCESS),
            Map.of(snapshot.getUUID(), Version.CURRENT),
            held,
            ShardGenerations.EMPTY,
            IndexMetaDataGenerations.EMPTY
        );
        Repository repository = mock(Repository.class);
        for (IndexId id : held.keySet()) {
            when(repository.getSnapshotIndexMetaData(data, snapshot, id)).thenReturn(
                index(id.getName(), Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), indices.get(id.getName())).build())
            );
        }
        doAnswer(call -> {
            ActionListener<RepositoryData> l = call.getArgument(0);
            l.onResponse(data);
            return null;
        }).when(repository).getRepositoryData(any());
        RepositoriesService repositories = mock(RepositoriesService.class);
        when(repositories.repository(eq(REPO))).thenReturn(repository);
        return repositories;
    }

    /** A restore through the filter of a snapshot holding an Infino-backed index is refused with a 400, and never reaches the stock action. */
    public void testARestoreThroughTheFilterOfAnInfinoBackedIndexIsRefused() throws Exception {
        Restore r = new Restore().run(repositoryHolding(Map.of(PROXY, true, PLAIN, false)), () -> {});
        assertEquals(0, r.proceeded.get());
        assertTrue(String.valueOf(r.failed.get()), r.failed.get() instanceof OpenSearchStatusException);
        assertEquals(RestStatus.BAD_REQUEST, ((OpenSearchStatusException) r.failed.get()).status());
        // One that holds none goes on.
        assertEquals(1, new Restore().run(repositoryHolding(Map.of(PLAIN, false)), () -> {}).proceeded.get());
    }

    /**
     * A restore whose repository cannot be read is refused with a 503, so
     * the client tries again, rather than sent on: the stock restore could
     * read the repository a moment later and bring an Infino-backed index
     * back empty. One from a repository that does not exist goes on, and the
     * stock action reports it.
     */
    public void testARestoreWhoseRepositoryCannotBeReadIsRefusedUnlessItIsMissing() throws Exception {
        Repository repository = mock(Repository.class);
        doAnswer(call -> {
            ActionListener<RepositoryData> l = call.getArgument(0);
            l.onFailure(new RepositoryException(REPO, "a blob could not be read"));
            return null;
        }).when(repository).getRepositoryData(any());
        RepositoriesService unreadable = mock(RepositoriesService.class);
        when(unreadable.repository(eq(REPO))).thenReturn(repository);
        Restore r = new Restore().run(unreadable, () -> {});
        assertEquals(0, r.proceeded.get());
        assertTrue(String.valueOf(r.failed.get()), r.failed.get() instanceof OpenSearchStatusException);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ((OpenSearchStatusException) r.failed.get()).status());

        RepositoriesService missing = mock(RepositoriesService.class);
        when(missing.repository(eq(REPO))).thenThrow(new RepositoryMissingException(REPO));
        assertEquals(1, new Restore().run(missing, () -> {}).proceeded.get());
    }

    /** A restore sent on whose sending throws reaches the stock action once, and the client gets the failure. */
    public void testARestoreIsSentOnOnceWhenSendingItOnThrows() throws Exception {
        RuntimeException thrown = new IllegalStateException("the chain threw");
        Restore r = new Restore().run(repositoryHolding(Map.of(PLAIN, false)), () -> { throw thrown; });
        assertEquals("sent on once", 1, r.proceeded.get());
        assertSame(thrown, r.failed.get());
        assertEquals(1, r.answers.get());
    }
}
