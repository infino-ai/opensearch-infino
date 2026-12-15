/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.ExceptionsHelper;
import org.opensearch.Version;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * How a proxy bulk sends again the items the bridge refused for a field
 * their table's mapping does not hold yet ({@link InfinoDynamicMapping.NotMappedYet}).
 */
public class InfinoNotMappedYetTests extends OpenSearchTestCase {

    private static final String INDEX = "logs";
    private static final ShardId SHARD = new ShardId(INDEX, "uuid", 0);
    /** The tries {@link InfinoBulkActionFilter#write} is given here, as a bulk is served. */
    private static final int TRIES = 3;
    /** How long a test waits for a step that should take moments. */
    private static final long WAIT_SECONDS = 10;
    /** The mapping version the index's cluster state holds while a bulk waits for a newer one. */
    private static final long HELD_VERSION = 1;
    /** How long a bulk waits for a mapping no node applies, before it goes on. */
    private static final long SHORT_WAIT_MILLIS = 100;
    /** The document an update made on a refused try, which the next try maps. */
    private static final String MADE = "{\"n\":1,\"note\":\"wool\"}";

    /** One call of the fake writer: the ids it was given, in order, and the documents it was handed by slot. */
    private record Call(List<String> ids, Map<Integer, String> made) {}

    /**
     * A writer that refuses, on each try, the items whose ids {@code refusing}
     * gives for that try (an update with the document it made), and writes
     * every other item; it records each call.
     */
    private static InfinoBulkActionFilter.Attempt writer(List<Set<String>> refusing, List<Call> calls) {
        return (bulk, concrete, answered, made, listener) -> {
            int at = calls.size();
            List<String> ids = new ArrayList<>();
            BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
            for (int slot = 0; slot < items.length; slot++) {
                DocWriteRequest<?> item = bulk.requests().get(slot);
                ids.add(item.id());
                assertEquals(INDEX, concrete.get(slot));
                if (at < refusing.size() && refusing.get(at).contains(item.id())) {
                    String document = item instanceof UpdateRequest ? MADE : null;
                    InfinoDynamicMapping.NotMappedYet refused = new InfinoDynamicMapping.NotMappedYet(
                        InfinoNative.NOT_MAPPED_YET + "field [note] is not in the mapping its table was declared from",
                        document
                    );
                    items[slot] = new BulkItemResponse(slot, item.opType(), new BulkItemResponse.Failure(INDEX, item.id(), refused, refused.status()));
                } else {
                    items[slot] = new BulkItemResponse(slot, item.opType(), new IndexResponse(SHARD, item.id(), at, 1, 1, true));
                }
            }
            calls.add(new Call(ids, Map.copyOf(made)));
            listener.onResponse(new BulkResponse(items, 0));
        };
    }

    private static BulkRequest bulk() {
        return new BulkRequest().add(new IndexRequest(INDEX).id("a").source(Map.of("n", 1)))
            .add(new UpdateRequest(INDEX, "b").doc(Map.of("note", "wool")))
            .add(new IndexRequest(INDEX).id("c").source(Map.of("n", 2)))
            .add(new IndexRequest(INDEX).id("d").source(Map.of("note", "silk")))
            .add(new DeleteRequest(INDEX, "e"));
    }

    private static BulkResponse serve(BulkRequest bulk, InfinoBulkActionFilter.Attempt attempt) {
        List<String> concrete = new ArrayList<>();
        for (int i = 0; i < bulk.requests().size(); i++) {
            concrete.add(INDEX);
        }
        AtomicReference<BulkResponse> answer = new AtomicReference<>();
        InfinoBulkActionFilter.write(
            bulk,
            concrete,
            new BulkItemResponse[bulk.requests().size()],
            Map.of(),
            TRIES,
            false,
            System.nanoTime(),
            attempt,
            ActionListener.wrap(answer::set, e -> { throw new AssertionError(e); })
        );
        assertNotNull("the bulk is answered", answer.get());
        return answer.get();
    }

    /**
     * Refused once, the items go again as a bulk of their own, in the bulk's
     * order; the document an update made is handed by its slot in that
     * smaller bulk; and each answer lands in its item's slot of the bulk.
     */
    public void testItemsRefusedOnceGoAgainInOrderAndAnswerInTheirSlots() {
        List<Call> calls = new ArrayList<>();
        BulkResponse response = serve(bulk(), writer(List.of(Set.of("b", "d")), calls));
        assertEquals(2, calls.size());
        assertEquals(List.of("a", "b", "c", "d", "e"), calls.get(0).ids());
        assertEquals(Map.of(), calls.get(0).made());
        assertEquals(List.of("b", "d"), calls.get(1).ids());
        // b sits at slot 0 of the retried bulk, not at its slot 1 of the whole.
        assertEquals(Map.of(0, MADE), calls.get(1).made());
        BulkItemResponse[] items = response.getItems();
        assertEquals(5, items.length);
        for (int slot = 0; slot < items.length; slot++) {
            assertFalse(items[slot].getFailureMessage(), items[slot].isFailed());
            assertEquals(slot, items[slot].getItemId());
            assertEquals(bulk().requests().get(slot).id(), items[slot].getId());
        }
        // The retried items carry the second try's answer, the others the first's.
        assertEquals(1, items[1].getResponse().getSeqNo());
        assertEquals(1, items[3].getResponse().getSeqNo());
        assertEquals(0, items[0].getResponse().getSeqNo());
    }

    /**
     * Refused on every try, an item is answered with the refusal, a 429
     * the client sends again, after exactly the tries allowed, and the items
     * written on the way keep their answers.
     */
    public void testAnItemRefusedOnEveryTryIsAnswered429() {
        List<Call> calls = new ArrayList<>();
        List<Set<String>> always = List.of(Set.of("b", "d"), Set.of("b", "d"), Set.of("b", "d"), Set.of("b", "d"));
        BulkResponse response = serve(bulk(), writer(always, calls));
        assertEquals(TRIES, calls.size());
        assertEquals(List.of("b", "d"), calls.get(TRIES - 1).ids());
        BulkItemResponse[] items = response.getItems();
        for (int slot : new int[] { 1, 3 }) {
            assertTrue(items[slot].isFailed());
            assertEquals(slot, items[slot].getItemId());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, items[slot].status());
            Throwable cause = ExceptionsHelper.unwrapCause(items[slot].getFailure().getCause());
            assertTrue(cause.toString(), cause instanceof InfinoDynamicMapping.NotMappedYet);
            assertTrue(InfinoNative.notMappedYet(cause.getMessage().substring("[infino] ".length())));
        }
        for (int slot : new int[] { 0, 2, 4 }) {
            assertFalse(items[slot].isFailed());
        }
    }

    /**
     * A writer that maps as the bridge and the mapper do: an update whose
     * field the mapping does not hold yet is refused with the document it
     * made, and the later items of its id are held back, refused with no
     * document; the next try maps the fields of the documents it is handed.
     * Every other item is written. It records each call.
     */
    private static InfinoBulkActionFilter.Attempt mapping(Set<String> mapped, List<Call> calls) {
        return (bulk, concrete, answered, made, listener) -> {
            for (String document : made.values()) {
                mapped.add(document);
            }
            int at = calls.size();
            List<String> ids = new ArrayList<>();
            Set<String> heldBack = new HashSet<>();
            BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
            for (int slot = 0; slot < items.length; slot++) {
                DocWriteRequest<?> item = bulk.requests().get(slot);
                ids.add(item.id());
                String field = item instanceof UpdateRequest update ? update.doc().sourceAsMap().keySet().iterator().next() : null;
                InfinoDynamicMapping.NotMappedYet refused = null;
                if (heldBack.contains(item.id())) {
                    refused = new InfinoDynamicMapping.NotMappedYet(InfinoWriter.heldBack(item.id()), null);
                } else if (field != null && mapped.contains(field) == false) {
                    refused = new InfinoDynamicMapping.NotMappedYet(
                        InfinoNative.NOT_MAPPED_YET + "field [" + field + "] is not in the mapping its table was declared from",
                        field
                    );
                    heldBack.add(item.id());
                }
                items[slot] = refused == null
                    ? new BulkItemResponse(slot, item.opType(), new IndexResponse(SHARD, item.id(), at, 1, 1, true))
                    : new BulkItemResponse(slot, item.opType(), new BulkItemResponse.Failure(INDEX, item.id(), refused, refused.status()));
            }
            calls.add(new Call(ids, Map.copyOf(made)));
            listener.onResponse(new BulkResponse(items, 0));
        };
    }

    /**
     * Updates of one id that each add a field all land, in the bulk's order,
     * though the later ones wait behind the first: each try maps one
     * update's field and writes it, and such a try does not count against
     * the tries. Before, the third update ran out of tries and was answered
     * 429, while without the wait all three were mapped on the second try.
     */
    public void testAChainOfUpdatesOfOneIdThatEachAddAFieldAllLand() {
        BulkRequest chain = new BulkRequest().add(new UpdateRequest(INDEX, "x").doc(Map.of("a", "wool")))
            .add(new UpdateRequest(INDEX, "x").doc(Map.of("b", "silk")))
            .add(new UpdateRequest(INDEX, "x").doc(Map.of("c", "linen")))
            .add(new IndexRequest(INDEX).id("y").source(Map.of("n", 1)));
        List<Call> calls = new ArrayList<>();
        BulkResponse response = serve(chain, mapping(new HashSet<>(), calls));
        for (BulkItemResponse item : response.getItems()) {
            assertFalse(item.getFailureMessage(), item.isFailed());
        }
        assertEquals(List.of("x", "x", "x", "y"), calls.get(0).ids());
        assertEquals(List.of("x", "x", "x"), calls.get(1).ids());
        assertEquals(Map.of(0, "a"), calls.get(1).made());
        assertEquals(List.of("x", "x"), calls.get(2).ids());
        assertEquals(Map.of(0, "b"), calls.get(2).made());
        assertEquals(List.of("x"), calls.get(3).ids());
        assertEquals(Map.of(0, "c"), calls.get(3).made());
        assertEquals(4, calls.size());
        // Each update carries the answer of the try that wrote it: in the bulk's order.
        BulkItemResponse[] items = response.getItems();
        assertEquals(1, items[0].getResponse().getSeqNo());
        assertEquals(2, items[1].getResponse().getSeqNo());
        assertEquals(3, items[2].getResponse().getSeqNo());
        assertEquals(0, items[3].getResponse().getSeqNo());
    }

    /**
     * A chain whose fields are never mapped still ends: a try that writes
     * none of the items sent again counts, and past the tries each is
     * answered 429.
     */
    public void testAChainThatNeverLandsEndsAfterTheTries() {
        BulkRequest chain = new BulkRequest().add(new UpdateRequest(INDEX, "x").doc(Map.of("a", "wool")))
            .add(new UpdateRequest(INDEX, "x").doc(Map.of("b", "silk")));
        List<Call> calls = new ArrayList<>();
        // The fields handed back are dropped, so no try maps any of them.
        InfinoBulkActionFilter.Attempt never = mapping(new HashSet<>(), calls);
        BulkResponse response = serve(chain, (bulk, concrete, answered, made, listener) -> never.write(bulk, concrete, answered, Map.of(), listener));
        assertEquals(TRIES, calls.size());
        for (BulkItemResponse item : response.getItems()) {
            assertEquals(RestStatus.TOO_MANY_REQUESTS, item.status());
        }
    }

    private static IndexMetadata index(long mappingVersion) {
        return IndexMetadata.builder(INDEX)
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, "uuid"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .mappingVersion(mappingVersion)
            .build();
    }

    private static void holding(ClusterService clusters, IndexMetadata md) {
        ClusterState state = clusters.state();
        ClusterServiceUtils.setState(clusters, ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(md, true)));
    }

    /**
     * A bulk waiting for this node to apply a newer mapping goes on under the
     * mapping it holds once the bulk's deadline passes, whether the deadline
     * passed before the wait began or during it: the documents are handed on,
     * not the whole bulk failed. Once the node applies the mapping before
     * the deadline, the bulk goes on to its next step.
     */
    public void testAWaitForAMappingGoesOnUnderTheMappingHeldPastTheDeadline() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        ClusterService clusters = ClusterServiceUtils.createClusterService(threadPool);
        try {
            InfinoServices.bind(clusters, threadPool);
            IndexMetadata held = index(HELD_VERSION);
            holding(clusters, held);
            Map<String, IndexMetadata> infino = Map.of(INDEX, held);
            long[] deadlines = { System.nanoTime() - 1, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHORT_WAIT_MILLIS) };
            for (long deadline : deadlines) {
                CompletableFuture<Map<String, IndexMetadata>> handed = new CompletableFuture<>();
                InfinoDynamicMapping.awaitMappings(
                    new HashMap<>(Map.of(INDEX, HELD_VERSION + 1)),
                    deadline,
                    clusters,
                    infino,
                    ActionListener.wrap(handed::complete, handed::completeExceptionally),
                    () -> handed.completeExceptionally(new AssertionError("went on as if the mapping were applied"))
                );
                Map<String, IndexMetadata> mapped = handed.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(HELD_VERSION, mapped.get(INDEX).getMappingVersion());
            }

            CompletableFuture<Boolean> next = new CompletableFuture<>();
            InfinoDynamicMapping.awaitMappings(
                new HashMap<>(Map.of(INDEX, HELD_VERSION + 1)),
                System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS),
                clusters,
                infino,
                ActionListener.wrap(m -> next.completeExceptionally(new AssertionError("went on before the mapping")), next::completeExceptionally),
                () -> next.complete(true)
            );
            assertFalse("the mapping is not applied yet", next.isDone());
            holding(clusters, index(HELD_VERSION + 1));
            assertTrue(next.get(WAIT_SECONDS, TimeUnit.SECONDS));
        } finally {
            InfinoServices.bind(null, null);
            clusters.close();
            terminate(threadPool);
        }
    }

    /** A later write held back behind a refused one is read as the same refusal, so it goes again with it. */
    public void testAHeldBackWriteIsReadAsNotMappedYet() {
        assertTrue(InfinoNative.notMappedYet(InfinoWriter.heldBack("x")));
        assertFalse(InfinoNative.notMappedYet("field [x] is mapped as long"));
        assertFalse(InfinoNative.notMappedYet(null));
    }
}
