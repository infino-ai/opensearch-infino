/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.ExceptionsHelper;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

    /** A later write held back behind a refused one is read as the same refusal, so it goes again with it. */
    public void testAHeldBackWriteIsReadAsNotMappedYet() {
        assertTrue(InfinoNative.notMappedYet(InfinoWriter.heldBack("x")));
        assertFalse(InfinoNative.notMappedYet("field [x] is mapped as long"));
        assertFalse(InfinoNative.notMappedYet(null));
    }
}
