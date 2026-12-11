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
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.DataStream;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.IndexUtils;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.repositories.IndexId;
import org.opensearch.repositories.IndexMetaDataGenerations;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.RepositoryData;
import org.opensearch.repositories.RepositoryException;
import org.opensearch.repositories.RepositoryMissingException;
import org.opensearch.repositories.ShardGenerations;
import org.opensearch.snapshots.SnapshotId;
import org.opensearch.snapshots.SnapshotInfo;
import org.opensearch.snapshots.SnapshotState;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
    private static final String SHARD = "sh";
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
        IndexMetadata shard = IndexMetadata.builder(
            index(
                SHARD,
                Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD).build()
            )
        )
            .putAlias(AliasMetadata.builder(ALIAS))
            .build();
        IndexMetadata plain = index(PLAIN, Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build());
        return ClusterState.builder(ClusterName.DEFAULT).metadata(Metadata.builder().put(proxy, false).put(shard, false).put(plain, false)).build();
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
            assertTrue(refused.getMessage(), refused.getMessage().contains(SHARD));
            assertFalse(refused.getMessage(), refused.getMessage().contains(PLAIN));
            assertTrue(refused.getMessage(), refused.getMessage().contains("not supported yet"));
        }
    }

    /** Named, through an alias or a wildcard, an Infino-backed index is refused; one left out by an exclusion is not. */
    public void testTheIndicesAreResolvedAsTheSnapshotResolvesThem() {
        assertNotNull(refusal(PROXY));
        assertNotNull(refusal(ALIAS));
        assertNotNull(refusal("s*"));
        assertNull(refusal(PLAIN));
        assertNull(refusal("*", "-" + PROXY, "-" + SHARD));
        assertNull(refusal("lu*"));
        // A wildcard reaches aliases too: logs points at the shard-mode index.
        assertNotNull(refusal("lo*"));
        OpenSearchStatusException refused = refusal("*", "-" + PROXY);
        assertNotNull(refused);
        assertTrue(refused.getMessage(), refused.getMessage().contains("[" + SHARD + "]"));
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

    /** The indices of the snapshot the restore tests select from: three plain ones, two data streams' backing indices, and {@code x}. */
    private static final List<String> SNAPSHOT_INDICES = List.of("logs-1", "logs-2", "app", ".ds-logs-000001", ".ds-metrics-000002", "x");

    /** The data streams of that snapshot, with their backing indices. */
    private static final Map<String, DataStream> SNAPSHOT_DATA_STREAMS = Map.of(
        "logs",
        new DataStream("logs", new DataStream.TimestampField("@timestamp"), List.of(new Index(".ds-logs-000001", "logs-uuid"))),
        "metrics",
        new DataStream("metrics", new DataStream.TimestampField("@timestamp"), List.of(new Index(".ds-metrics-000002", "metrics-uuid")), 2)
    );

    /** What {@link InfinoSnapshotActionFilter#selected} reads a data stream's backing indices from. */
    private static List<String> backing(List<String> streams) {
        List<String> out = new ArrayList<>();
        for (String stream : streams) {
            for (Index index : SNAPSHOT_DATA_STREAMS.get(stream).getIndices()) {
                out.add(index.getName());
            }
        }
        return out;
    }

    /** The indices of the test snapshot ({@code withDataStreams} or not) that {@code patterns} select, as a set. */
    private static Set<String> selected(boolean withDataStreams, IndicesOptions options, String... patterns) throws Exception {
        List<String> streams = withDataStreams ? new ArrayList<>(SNAPSHOT_DATA_STREAMS.keySet()) : List.of();
        return new HashSet<>(
            InfinoSnapshotActionFilter.selected(SNAPSHOT_INDICES, streams, InfinoSnapshotActionFilterTests::backing, patterns, options)
        );
    }

    /**
     * The indices the stock restore of OpenSearch 3.9 brings back, written
     * out as {@code RestoreService.restoreSnapshot} selects them, to check
     * the filter against.
     */
    private static Set<String> stock(boolean withDataStreams, IndicesOptions options, String... patterns) {
        List<String> streams = withDataStreams ? new ArrayList<>(SNAPSHOT_DATA_STREAMS.keySet()) : List.of();
        List<String> requestIndices = new ArrayList<>(Arrays.asList(patterns));
        List<String> requestedDataStreams = IndexUtils.filterIndices(
            streams,
            requestIndices.toArray(new String[0]),
            IndicesOptions.fromOptions(true, true, true, true)
        );
        Map<String, DataStream> dataStreams = new HashMap<>();
        for (String requested : requestedDataStreams) {
            dataStreams.put(requested, SNAPSHOT_DATA_STREAMS.get(requested));
        }
        requestIndices.removeAll(dataStreams.keySet());
        for (DataStream ds : dataStreams.values()) {
            for (Index index : ds.getIndices()) {
                requestIndices.add(index.getName());
            }
        }
        return new HashSet<>(IndexUtils.filterIndices(SNAPSHOT_INDICES, requestIndices.toArray(new String[0]), options));
    }

    /** The indices a restore selects: every one by default, by name, {@code +} or wildcard, minus exclusions, a data stream as its backing indices. */
    public void testTheIndicesARestoreSelects() throws Exception {
        IndicesOptions strict = IndicesOptions.strictExpandOpen();
        Set<String> all = new HashSet<>(SNAPSHOT_INDICES);
        assertEquals(all, selected(false, strict));
        assertEquals(all, selected(false, strict, "_all"));
        assertEquals(all, selected(true, strict, "*"));
        // With data streams in the snapshot and no patterns, the stock restore selects every data stream and then only
        // their backing indices; the filter selects the same.
        assertEquals(Set.of(".ds-logs-000001", ".ds-metrics-000002"), selected(true, strict));
        assertEquals(Set.of("app"), selected(false, strict, "app"));
        assertEquals(Set.of("app"), selected(false, strict, "+app"));
        assertEquals(Set.of("logs-1", "logs-2"), selected(false, strict, "+logs*"));
        assertEquals(Set.of("app", "x", ".ds-logs-000001", ".ds-metrics-000002"), selected(false, strict, "-logs*"));
        assertEquals(Set.of("app", "x", ".ds-logs-000001", ".ds-metrics-000002"), selected(false, strict, "*", "-logs*"));
        assertEquals(Set.of(".ds-logs-000001"), selected(true, strict, "logs"));
        assertEquals(Set.of(), selected(true, IndicesOptions.lenientExpandOpen(), "none"));
        expectThrows(IndexNotFoundException.class, () -> selected(true, strict, "none"));
    }

    /** Pattern pieces the restore selection is checked with, alone and in pairs and threes. */
    private static final String[] PATTERN_PIECES = {
        "app", "+app", "-app", "x", "+x", "-x", "logs-1", "-logs-1", "logs*", "+logs*", "-logs*", "*", "-*", "_all",
        ".ds-*", "-.ds-*", "logs", "-logs", "metrics", "+metrics", "none", "none*", "" };

    /**
     * The filter selects the very indices the stock restore brings back,
     * over many pattern lists, with and without data streams in the
     * snapshot, strict and lenient: an index the restore brings back is
     * always checked. Where the stock restore fails on a pattern, so does
     * the selection.
     */
    public void testTheIndicesARestoreSelectsAreTheStockRestores() throws Exception {
        List<String[]> lists = new ArrayList<>();
        lists.add(new String[0]);
        for (String a : PATTERN_PIECES) {
            lists.add(new String[] { a });
            for (String b : PATTERN_PIECES) {
                lists.add(new String[] { a, b });
            }
        }
        lists.add(new String[] { "*", "-logs*", "+app" });
        lists.add(new String[] { "-x", "logs", "-.ds-logs-000001" });
        lists.add(new String[] { "+app", "logs", "-metrics" });
        int compared = 0;
        for (String[] patterns : lists) {
            for (boolean withDataStreams : new boolean[] { false, true }) {
                for (IndicesOptions options : List.of(IndicesOptions.strictExpandOpen(), IndicesOptions.lenientExpandOpen())) {
                    String what = Arrays.toString(patterns) + " data streams=" + withDataStreams + " " + options;
                    Set<String> expected;
                    try {
                        expected = stock(withDataStreams, options, patterns);
                    } catch (IndexNotFoundException e) {
                        expectThrows(IndexNotFoundException.class, what, () -> selected(withDataStreams, options, patterns));
                        continue;
                    }
                    assertEquals(what, expected, selected(withDataStreams, options, patterns));
                    compared++;
                }
            }
        }
        assertTrue("compared " + compared, compared > lists.size());
    }

    /** A restore that selects an index snapshotted Infino-backed is refused, naming it; one that selects none goes on. */
    public void testARestoreOfAnInfinoBackedIndexIsRefused() throws Exception {
        InfinoSnapshotActionFilter.SnapshotSettings snapshotted = name -> PLAIN.equals(name)
            ? Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false).build()
            : Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true).build();
        OpenSearchStatusException refused = InfinoSnapshotActionFilter.restoreRefusal(List.of(PROXY, SHARD, PLAIN), snapshotted);
        assertNotNull(refused);
        assertEquals(RestStatus.BAD_REQUEST, refused.status());
        assertTrue(refused.getMessage(), refused.getMessage().contains("[" + PROXY + ", " + SHARD + "]"));
        assertNotNull(InfinoSnapshotActionFilter.restoreRefusal(List.of(PROXY), snapshotted));
        assertNull(InfinoSnapshotActionFilter.restoreRefusal(List.of(PLAIN), snapshotted));
        assertNull(InfinoSnapshotActionFilter.restoreRefusal(List.of(), snapshotted));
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

        /** Send a restore of the {@code indices} of {@link #SNAP} (none: every one) through the filter; {@code proceed} is what the stock action does. */
        Restore run(RepositoriesService repositories, Runnable proceed, String... indices) throws Exception {
            RestoreSnapshotRequest restore = new RestoreSnapshotRequest(REPO, SNAP).indices(indices);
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
        return repositoryHolding(indices, Map.of());
    }

    /**
     * A repository holding {@link #SNAP}, with {@code indices} and whether
     * each was Infino-backed when snapshotted, and the {@code dataStreams}
     * the snapshot holds, read from its global metadata.
     */
    private static RepositoriesService repositoryHolding(Map<String, Boolean> indices, Map<String, DataStream> dataStreams)
        throws Exception {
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
        when(repository.getSnapshotInfo(snapshot)).thenReturn(
            new SnapshotInfo(snapshot, new ArrayList<>(indices.keySet()), new ArrayList<>(dataStreams.keySet()), SnapshotState.SUCCESS)
        );
        Metadata global = mock(Metadata.class);
        when(global.dataStreams()).thenReturn(dataStreams);
        when(repository.getSnapshotGlobalMetadata(snapshot)).thenReturn(global);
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
     * A restore naming an Infino-backed index with a leading {@code +},
     * which the stock restore strips, is refused too, and so is one whose
     * exclusions leave it in.
     */
    public void testARestoreThroughTheFilterOfAnIndexNamedWithAPlusIsRefused() throws Exception {
        Restore r = new Restore().run(repositoryHolding(Map.of(PROXY, true, PLAIN, false)), () -> {}, "+" + PROXY);
        assertEquals(0, r.proceeded.get());
        assertTrue(String.valueOf(r.failed.get()), r.failed.get() instanceof OpenSearchStatusException);
        assertEquals(RestStatus.BAD_REQUEST, ((OpenSearchStatusException) r.failed.get()).status());
        assertEquals(0, new Restore().run(repositoryHolding(Map.of(PROXY, true, PLAIN, false)), () -> {}, "-" + PLAIN).proceeded.get());
        assertEquals(1, new Restore().run(repositoryHolding(Map.of(PROXY, true, PLAIN, false)), () -> {}, "+" + PLAIN).proceeded.get());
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

    /**
     * A restore naming a data stream whose backing index was Infino-backed
     * is refused: the filter reads the stream's backing indices from the
     * snapshot's global metadata and checks them. The plain index named
     * beside it keeps the selection from falling back to every index.
     */
    public void testARestoreThroughTheFilterOfADataStreamWithAnInfinoBackedIndexIsRefused() throws Exception {
        String backing = ".ds-logs-000001";
        Map<String, DataStream> streams = Map.of(
            "logs",
            new DataStream("logs", new DataStream.TimestampField("@timestamp"), List.of(new Index(backing, "logs-uuid")))
        );
        Restore r = new Restore().run(repositoryHolding(Map.of(backing, true, PLAIN, false), streams), () -> {}, "logs", PLAIN);
        assertEquals(0, r.proceeded.get());
        assertTrue(String.valueOf(r.failed.get()), r.failed.get() instanceof OpenSearchStatusException);
        assertEquals(RestStatus.BAD_REQUEST, ((OpenSearchStatusException) r.failed.get()).status());
        assertTrue(r.failed.get().getMessage(), r.failed.get().getMessage().contains(backing));
    }

    /**
     * A restore of a name the snapshot does not hold is sent on once, for
     * the stock restore to answer 404, not refused with the 503 that asks
     * the client to try again.
     */
    public void testARestoreThroughTheFilterOfAMissingIndexIsSentOnOnce() throws Exception {
        Restore r = new Restore().run(repositoryHolding(Map.of(PROXY, true, PLAIN, false)), () -> {}, "missing");
        assertEquals("sent on once", 1, r.proceeded.get());
        assertNull(String.valueOf(r.failed.get()), r.failed.get());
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
