/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.UnavailableShardsException;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.bulk.BulkItemRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.AutoCreateIndex;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateObserver;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.MetadataIndexTemplateService;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaType;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.indices.IndexClosedException;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.DocumentMissingException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.get.GetResult;
import org.opensearch.index.mapper.MapperParsingException;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.infino.InfinoWriter.Outcome;
import org.opensearch.infino.InfinoWriter.Waiter;
import org.opensearch.infino.InfinoWriter.Write;
import org.opensearch.ingest.IngestService;
import org.opensearch.node.NodeClosedException;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Serves {@code _bulk} (and so single index, delete and update requests,
 * which OpenSearch runs as one-item bulks) for Infino-backed indices from
 * their tables, before the request is routed to any shard. Nothing reaches
 * Lucene: the index exists in cluster state as a name, a mapping and its
 * settings, and every row lives in the table.
 *
 * <p>An index a write names before it exists is created first, as a stock
 * bulk would create it and under the cluster's rule for that, so the write
 * lands in the table the new index is backed by rather than in the shard
 * the stock path would have created it for. A bulk over several
 * Infino-backed indices is served per index, the items answered in the
 * bulk's own order.
 *
 * <p>The documents go through their ingest pipelines first (the one the
 * request names, the index's default and final pipelines), here on the node
 * as the stock bulk runs them before any shard; a document a pipeline fails
 * or drops is answered as stock answers it and not written.
 *
 * <p>An update is merged here into the document it targets, or its script
 * run against it ({@link InfinoScriptedUpdate}). The writes then
 * go to the table's {@link InfinoWriter}, which batches them across requests
 * and answers the bulk once they are committed; a document the declared
 * columns cannot hold comes back from that append as its own item with the
 * reason, as a mapping parse failure would be.
 *
 * <p>An update to an index in shard mode is merged on the node that holds
 * its shard's primary, the one copy whose pending writes and table reads are
 * as new as the sequence numbers the shard hands out, and goes on to the
 * shard as a write of the whole document conditioned on the sequence number
 * it was merged against ({@link #toShards}).
 *
 * <p>Each Infino-backed index's table is written by one node, the one
 * holding its primary shard; a write that arrives elsewhere is sent there
 * ({@link #dispatch}). A bulk mixing Infino-backed and other indices sends
 * the others' items to the stock bulk, and answers every item in its slot.
 */
public class InfinoBulkActionFilter extends InfinoActionFilter {

    private static final Logger log = InfinoLog.getLogger(InfinoBulkActionFilter.class);
    /**
     * The header of a bulk sent to the node that writes its tables. Only a
     * node sets it: it is no REST header, so no client request carries it.
     */
    static final String FORWARDED = "_infino_forwarded";
    /**
     * The header of a forwarded bulk sent on once more, because the node it
     * reached no longer wrote its tables by that node's newer cluster state;
     * the node it reaches next never sends it on again (see {@link #dispatch}).
     */
    static final String FORWARDED_AGAIN = "_infino_forwarded_again";
    /** How many times a bulk may be sent on to the node that writes its tables. */
    private static final int MAX_FORWARDS = 2;
    /** The destination of the items a bulk writes to indices Infino does not back: the stock bulk on this node. */
    private static final String STOCK = "";
    /** The id stock answers a dropped document under when the request gave it none. */
    private static final String DROPPED_GENERATED_ID = "auto-generated";
    /** The primary term stock answers a dropped document with: it was never written. */
    private static final long DROPPED_PRIMARY_TERM = 0L;
    /** How long an update whose primary is not yet ready to take its writes waits before it is sent on again. */
    private static final TimeValue MERGE_WAIT = TimeValue.timeValueMillis(100);
    /**
     * How many tries of a proxy bulk may end with none of the items sent
     * written while the bridge refuses them for a field their table's mapping
     * does not hold yet ({@link InfinoDynamicMapping.NotMappedYet}); past that,
     * such an item is answered with that refusal, a 429 the client sends
     * again. A try that writes some of the items an earlier try refused does
     * not count ({@link #write}).
     */
    private static final int NOT_MAPPED_TRIES = 3;

    private final Supplier<ClusterService> clusterService;
    private final InfinoTables tables;
    private final Supplier<InfinoWriter> writer;

    public InfinoBulkActionFilter(Supplier<ClusterService> clusterService, InfinoTables tables, Supplier<InfinoWriter> writer) {
        this.clusterService = clusterService;
        this.tables = tables;
        this.writer = writer;
    }

    @Override
    public int order() {
        // After the security plugin's checks, which run first.
        return Integer.MAX_VALUE;
    }

    @Override
    protected <Request extends ActionRequest, Response extends ActionResponse> void filter(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        if (!BulkAction.NAME.equals(action) || !(request instanceof BulkRequest bulk)) {
            chain.proceed(task, action, request, listener);
            return;
        }
        ClusterService clusters = clusterService.get();
        InfinoWriter writes = writer.get();
        if (clusters == null || writes == null) {
            chain.proceed(task, action, request, listener);
            return;
        }
        @SuppressWarnings("unchecked")
        ActionListener<BulkResponse> cast = (ActionListener<BulkResponse>) listener;
        route(bulk, clusters, writes, tables, cast, () -> toShards(task, action, request, listener, chain, bulk, clusters, cast));
    }

    /**
     * A bulk no item of which this node serves from a table, on to the shards:
     * as it came, unless it carries updates to shard-mode indices. The stock
     * update reads the current document from Lucene, which keeps no source in
     * shard mode, so those updates are merged on the node holding their
     * shard's primary ({@link #toPrimaries}) and their responses turned back into
     * the ones the client's bulk expects.
     */
    private <Request extends ActionRequest, Response extends ActionResponse> void toShards(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain,
        BulkRequest bulk,
        ClusterService clusters,
        ActionListener<BulkResponse> cast
    ) {
        ShardId[] merged;
        try {
            merged = mergedShards(clusters.state(), bulk, concreteIndices(clusters.state(), bulk));
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        if (merged == null) {
            chain.proceed(task, action, request, listener);
            return;
        }
        // The chain goes on once per filter call: the first part of the bulk sent to the
        // shards takes it, and any later one (a retried merge) runs as a bulk of its own.
        AtomicBoolean proceeded = new AtomicBoolean();
        BiConsumer<BulkRequest, ActionListener<BulkResponse>> proceed = (part, answer) -> {
            if (proceeded.compareAndSet(false, true)) {
                @SuppressWarnings("unchecked")
                Request next = (Request) part;
                @SuppressWarnings("unchecked")
                ActionListener<Response> typed = (ActionListener<Response>) answer;
                chain.proceed(task, action, next, typed);
            } else {
                InfinoClient.bulk(part, answer);
            }
        };
        Map<UpdateRequest, Integer> retriesLeft = Collections.synchronizedMap(new IdentityHashMap<>());
        long start = System.nanoTime();
        long deadline = start + bulk.timeout().nanos();
        // A merge reads the document, and one that changes nothing is answered without a
        // write, so the caller's right to the items is checked first; the shard would only
        // check it for the write a merge ends in. So the security plugin judges and audits
        // such an update twice: here as the update it came as, and at the shard as the
        // whole-document write it ends in. Neither can stand in for the other: the shard
        // never sees the update, and nothing here sees the write.
        Map<ShardId, Exception> refusals = new HashMap<>();
        InfinoItemPermissions.writes(itemsByShard(bulk, merged), refusals::put, listener::onFailure, () -> {
            if (refusals.isEmpty()) {
                toPrimaries(bulk, clusters, proceed, deadline, retriesLeft, cast);
                return;
            }
            List<String> concrete = concreteIndices(clusters.state(), bulk);
            BulkItemResponse[] items = new BulkItemResponse[merged.length];
            List<Integer> allowed = new ArrayList<>();
            for (int slot = 0; slot < merged.length; slot++) {
                Exception refusal = merged[slot] == null ? null : refusals.get(merged[slot]);
                if (refusal == null) {
                    allowed.add(slot);
                } else {
                    items[slot] = failure(slot, bulk.requests().get(slot), merged[slot].getIndexName(), refusal);
                }
            }
            if (allowed.isEmpty()) {
                finish(items, start, cast);
                return;
            }
            ActionListener<BulkResponse> rest = slotted(bulk, concrete, allowed, items, new AtomicInteger(1), start, cast);
            toPrimaries(partOf(bulk, allowed), clusters, proceed, deadline, retriesLeft, rest);
        });
    }

    /**
     * For each item of a bulk over shard-mode indices, the shard its update
     * is merged on when the item is one an update's merge must be ordered
     * with: an item with an id, in a shard-mode index, whose shard takes
     * at least one update of this bulk. Null at every other slot, and null
     * in place of the whole when the bulk carries no such update (it goes to
     * the shards as it came). Every item of such a shard goes where its
     * updates merge, as the stock bulk would send it to that shard's primary
     * anyway, so an update and the writes around it to one id keep the
     * bulk's order.
     */
    static ShardId[] mergedShards(ClusterState state, BulkRequest bulk, List<String> concrete) {
        List<DocWriteRequest<?>> items = bulk.requests();
        ShardId[] shards = new ShardId[items.size()];
        Set<ShardId> updated = new HashSet<>();
        for (int slot = 0; slot < items.size(); slot++) {
            DocWriteRequest<?> item = items.get(slot);
            IndexMetadata md = concrete.get(slot) == null ? null : state.metadata().index(concrete.get(slot));
            if (md == null || item.id() == null || !InfinoPlugin.inShardMode(md.getSettings())) {
                continue;
            }
            shards[slot] = new ShardId(md.getIndex(), OperationRouting.generateShardId(md, item.id(), item.routing()));
            if (item instanceof UpdateRequest) {
                updated.add(shards[slot]);
            }
        }
        if (updated.isEmpty()) {
            return null;
        }
        for (int slot = 0; slot < shards.length; slot++) {
            if (shards[slot] != null && !updated.contains(shards[slot])) {
                shards[slot] = null;
            }
        }
        return shards;
    }

    /**
     * Send each item of a bulk over shard-mode indices where its update is
     * merged ({@link #mergedShards}), and answer the bulk with every item in
     * its own slot once all are. The items of a shard whose primary is on
     * another node go there as one bulk per node, marked forwarded, and that
     * node merges them without sending them on unless the primary has moved
     * on by its newer cluster state ({@link #forward}, as {@link #dispatch}
     * sends proxy-mode writes); the items of a shard with no active primary
     * wait for one, up to the bulk's timeout. Every other item, and every
     * item of a shard whose primary is here, is merged and written here
     * ({@link #mergeOnPrimary}), with no hop of its own. {@code proceed}
     * sends a bulk of whole-document writes to the shards, and
     * {@code deadline} (by {@link System#nanoTime}) is when an item still
     * waiting for its primary is answered unavailable; a part sent to
     * another node carries the time left as its timeout.
     * {@code retriesLeft} holds how many more times each update that has
     * conflicted may run ({@link #retries}).
     */
    private void toPrimaries(
        BulkRequest bulk,
        ClusterService clusters,
        BiConsumer<BulkRequest, ActionListener<BulkResponse>> proceed,
        long deadline,
        Map<UpdateRequest, Integer> retriesLeft,
        ActionListener<BulkResponse> listener
    ) {
        ClusterState state = clusters.state();
        List<String> concrete;
        ShardId[] merged;
        try {
            concrete = concreteIndices(state, bulk);
            merged = mergedShards(state, bulk, concrete);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        if (merged == null) {
            proceed.accept(bulk, listener);
            return;
        }
        int forwards = forwards();
        String local = state.nodes().getLocalNodeId();
        Destination here = new Destination(local, null, false);
        long start = System.nanoTime();
        BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
        Map<ShardId, Destination> byShard = new HashMap<>();
        Map<Destination, List<Integer>> slotsByDestination = new LinkedHashMap<>();
        boolean anyAnswered = false;
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            ShardId shard = merged[slot];
            Destination destination = shard == null ? here : byShard.computeIfAbsent(shard, s -> shardDestination(state, s, local, forwards));
            if (destination.moved()) {
                items[slot] = failure(slot, bulk.requests().get(slot), concrete.get(slot), movedOn(shard));
                anyAnswered = true;
                continue;
            }
            slotsByDestination.computeIfAbsent(destination, k -> new ArrayList<>()).add(slot);
        }
        if (!anyAnswered && slotsByDestination.size() == 1 && slotsByDestination.containsKey(here)) {
            mergeOnPrimary(bulk, clusters, proceed, deadline, retriesLeft, listener);
            return;
        }
        if (slotsByDestination.isEmpty()) {
            finish(items, start, listener);
            return;
        }
        AtomicInteger pending = new AtomicInteger(slotsByDestination.size());
        for (Map.Entry<Destination, List<Integer>> group : slotsByDestination.entrySet()) {
            List<Integer> slots = group.getValue();
            BulkRequest part = partOf(bulk, slots);
            ActionListener<BulkResponse> partListener = slotted(bulk, concrete, slots, items, pending, start, listener);
            Destination destination = group.getKey();
            if (destination.waitingFor() != null) {
                awaitWriter(
                    destination.waitingFor(),
                    timeLeft(deadline),
                    part.timeout(),
                    clusters,
                    partListener,
                    () -> toPrimaries(part, clusters, proceed, deadline, retriesLeft, partListener)
                );
            } else if (destination.equals(here)) {
                mergeOnPrimary(part, clusters, proceed, deadline, retriesLeft, partListener);
            } else {
                BulkRequest sent;
                try {
                    sent = withRetriesLeft(part, retriesLeft).timeout(timeLeft(deadline));
                } catch (IOException e) {
                    partListener.onFailure(e);
                    continue;
                }
                forward(state.nodes().get(destination.node()), sent, partListener);
            }
        }
    }

    /**
     * Merge and write, on the write pool, a bulk whose updates merge on this
     * node ({@link #mergeRound}); a write pool whose queue is full refuses
     * the bulk with 429, as a stock bulk's is.
     */
    private void mergeOnPrimary(
        BulkRequest bulk,
        ClusterService clusters,
        BiConsumer<BulkRequest, ActionListener<BulkResponse>> proceed,
        long deadline,
        Map<UpdateRequest, Integer> retriesLeft,
        ActionListener<BulkResponse> listener
    ) {
        InfinoServices.fork(ThreadPool.Names.WRITE, listener::onFailure, () -> mergeRound(bulk, clusters, proceed, deadline, retriesLeft, listener));
    }

    /**
     * One round of a bulk whose updates merge on this node: each update to
     * a shard-mode index is merged into its document ({@link #mergedWrite})
     * and the round's writes go to the shards together through
     * {@code proceed}, the bulk's other items as they came. An item waits for
     * the next round ({@link #afterRound}) when an earlier item of this round
     * writes its id and either is an update: the merge reads the document
     * before the round writes anything, so it would miss that write. So does
     * an update whose merge conflicts with a write the shard took first,
     * while it may run again ({@link #retries}), and one whose shard this
     * node does not hold as a primary ready to merge
     * ({@link InfinoEngine#mergesHere}) or whose table does not yet hold the
     * write the shard has of its document ({@link NotYetMergeable}), which
     * is sent on again shortly; the items after either to the same id wait
     * with it. A round's writes the shards refuse as a whole are answered
     * with that failure, and the items left for the next round go on.
     */
    private void mergeRound(
        BulkRequest bulk,
        ClusterService clusters,
        BiConsumer<BulkRequest, ActionListener<BulkResponse>> proceed,
        long deadline,
        Map<UpdateRequest, Integer> retriesLeft,
        ActionListener<BulkResponse> listener
    ) {
        long start = System.nanoTime();
        ClusterState state = clusters.state();
        List<String> concrete = concreteIndices(state, bulk);
        List<DocWriteRequest<?>> requests = bulk.requests();
        BulkItemResponse[] items = new BulkItemResponse[requests.size()];
        List<Integer> later = new ArrayList<>();
        Map<Integer, ShardId> notHere = new HashMap<>();
        Set<String> waiting = new HashSet<>();
        // Each id this round writes, and whether an update writes it.
        Map<String, Boolean> written = new HashMap<>();
        BulkRequest writes = like(bulk);
        List<Integer> writeSlots = new ArrayList<>();
        Set<Integer> mergedSlots = new HashSet<>();
        for (int slot = 0; slot < requests.size(); slot++) {
            DocWriteRequest<?> item = requests.get(slot);
            String index = concrete.get(slot);
            IndexMetadata md = index == null ? null : state.metadata().index(index);
            boolean merges = item instanceof UpdateRequest && md != null && item.id() != null && InfinoPlugin.inShardMode(md.getSettings());
            String key = item.id() == null ? null : index + "\0" + item.id();
            if (key != null) {
                Boolean updated = written.get(key);
                if (waiting.contains(key) || (updated != null && (merges || updated))) {
                    waiting.add(key);
                    later.add(slot);
                    continue;
                }
            }
            if (!merges) {
                if (key != null) {
                    written.putIfAbsent(key, false);
                }
                writes.add(item);
                writeSlots.add(slot);
                continue;
            }
            UpdateRequest update = (UpdateRequest) item;
            try {
                String table = tables.ensureForDocument(md, update.id(), update.routing());
                if (!InfinoEngine.mergesHere(table)) {
                    notHere.put(slot, new ShardId(md.getIndex(), OperationRouting.generateShardId(md, update.id(), update.routing())));
                    waiting.add(key);
                    later.add(slot);
                    continue;
                }
                Merged merged = mergedWrite(md, table, update);
                if (merged.noop() != null) {
                    // The script wrote nothing: answered now, as stock answers a no-op.
                    items[slot] = new BulkItemResponse(slot, DocWriteRequest.OpType.UPDATE, merged.noop());
                    continue;
                }
                writes.add(merged.write());
                writeSlots.add(slot);
                mergedSlots.add(slot);
                written.put(key, true);
            } catch (NotYetMergeable e) {
                notHere.put(slot, e.shard);
                waiting.add(key);
                later.add(slot);
            } catch (Exception e) {
                BulkItemResponse answer = unmerged(slot, update, index, e, retriesLeft);
                if (answer == null) {
                    waiting.add(key);
                    later.add(slot);
                } else {
                    items[slot] = answer;
                }
            }
        }
        if (writes.requests().isEmpty()) {
            afterRound(bulk, concrete, items, later, notHere, clusters, proceed, deadline, retriesLeft, start, listener);
            return;
        }
        proceed.accept(writes, new ActionListener<>() {
            @Override
            public void onResponse(BulkResponse response) {
                try {
                    BulkItemResponse[] got = response.getItems();
                    for (int i = 0; i < got.length; i++) {
                        int slot = writeSlots.get(i);
                        if (!mergedSlots.contains(slot)) {
                            items[slot] = reslot(got[i], slot);
                        } else if (got[i].isFailed() && retries((UpdateRequest) requests.get(slot), got[i].getFailure().getCause(), retriesLeft)) {
                            later.add(slot);
                        } else {
                            items[slot] = asUpdate(got[i], slot, (UpdateRequest) requests.get(slot), writes.requests().get(i));
                        }
                    }
                    afterRound(bulk, concrete, items, later, notHere, clusters, proceed, deadline, retriesLeft, start, listener);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    for (int slot : writeSlots) {
                        items[slot] = failure(slot, requests.get(slot), concrete.get(slot), e);
                    }
                    afterRound(bulk, concrete, items, later, notHere, clusters, proceed, deadline, retriesLeft, start, listener);
                } catch (Exception inner) {
                    inner.addSuppressed(e);
                    listener.onFailure(inner);
                }
            }
        });
    }

    /**
     * After a round ({@link #mergeRound}), answer the bulk, or send on the items
     * left for the next round, in the bulk's order, as a bulk of their own
     * whose answers fill their slots. While an update waits for its primary
     * to take its writes ({@code notHere}, by slot) the next round starts
     * after {@link #MERGE_WAIT}, and past {@code deadline} such an update is
     * answered with its primary unavailable, as a stock bulk answers a write
     * whose primary is not active in time; so is every item left after it
     * to the same id, which may not be written ahead of it. With no thread
     * pool to wait on, that answer comes at once.
     */
    private void afterRound(
        BulkRequest bulk,
        List<String> concrete,
        BulkItemResponse[] items,
        List<Integer> later,
        Map<Integer, ShardId> notHere,
        ClusterService clusters,
        BiConsumer<BulkRequest, ActionListener<BulkResponse>> proceed,
        long deadline,
        Map<UpdateRequest, Integer> retriesLeft,
        long start,
        ActionListener<BulkResponse> listener
    ) {
        boolean wait = !notHere.isEmpty();
        ThreadPool pools = InfinoServices.threadPool();
        if (wait && (pools == null || System.nanoTime() - deadline > 0)) {
            Map<String, ShardId> unready = new HashMap<>();
            for (Map.Entry<Integer, ShardId> e : notHere.entrySet()) {
                unready.put(concrete.get(e.getKey()) + "\0" + bulk.requests().get(e.getKey()).id(), e.getValue());
            }
            for (Iterator<Integer> it = later.iterator(); it.hasNext();) {
                int slot = it.next();
                DocWriteRequest<?> item = bulk.requests().get(slot);
                ShardId shard = item.id() == null ? null : unready.get(concrete.get(slot) + "\0" + item.id());
                if (shard != null) {
                    UnavailableShardsException unavailable = new UnavailableShardsException(shard, "the primary is not ready to take writes Timeout: [{}]", bulk.timeout());
                    items[slot] = failure(slot, item, concrete.get(slot), unavailable);
                    it.remove();
                }
            }
            wait = false;
        }
        if (later.isEmpty()) {
            finish(items, start, listener);
            return;
        }
        Collections.sort(later);
        BulkRequest rest = partOf(bulk, later);
        ActionListener<BulkResponse> restListener = slotted(bulk, concrete, later, items, new AtomicInteger(1), start, listener);
        if (!wait) {
            toPrimaries(rest, clusters, proceed, deadline, retriesLeft, restListener);
            return;
        }
        pools.schedule(() -> {
            try {
                toPrimaries(rest, clusters, proceed, deadline, retriesLeft, restListener);
            } catch (Exception e) {
                restListener.onFailure(e);
            }
        }, MERGE_WAIT, ThreadPool.Names.GENERIC);
    }

    /**
     * What an update merged on its primary became: the write that goes to
     * the shard, or, when its script writes nothing ({@code ctx.op} is
     * {@code noop}), the answer to give instead.
     */
    private record Merged(DocWriteRequest<?> write, UpdateResponse noop) {}

    /**
     * {@code update} as a write of the whole document, merged on the primary
     * that writes {@code table}. The document's sequence number is read
     * first, checked against the update's own condition when it has one,
     * then the source to merge into ({@link InfinoEngine#sourceForMerge}),
     * which is at least as new; the write is conditioned on that number, so
     * the shard refuses it with a conflict when another write took the
     * document in between, and a document that did not exist is created,
     * refused when another write has created it since. A document the
     * shard holds but whose source neither its pending writes nor the table
     * gives is a conflict when its sequence number has moved since (a write
     * deleted it meanwhile), and otherwise not yet mergeable
     * ({@link NotYetMergeable}): the table does not yet hold the write the
     * shard counts. An update with a script runs it against that source
     * ({@link InfinoScriptedUpdate}): the document it makes is written as a
     * merged one is, a delete it asks for is conditioned on the same number,
     * and a no-op writes nothing.
     */
    private static Merged mergedWrite(IndexMetadata md, String table, UpdateRequest update) {
        ShardId shardId = new ShardId(md.getIndex(), OperationRouting.generateShardId(md, update.id(), update.routing()));
        IndexShard shard = InfinoServices.indicesService().indexServiceSafe(md.getIndex()).getShard(shardId.id());
        GetResult got = shard.getService().getForUpdate(update.id(), update.ifSeqNo(), update.ifPrimaryTerm());
        String base = InfinoEngine.sourceForMerge(table, update.id(), got.isExists());
        if (got.isExists() && (base == null || base.isEmpty())) {
            GetResult now = shard.getService().getForUpdate(update.id(), SequenceNumbers.UNASSIGNED_SEQ_NO, SequenceNumbers.UNASSIGNED_PRIMARY_TERM);
            if (now.isExists() && now.getSeqNo() == got.getSeqNo() && now.getPrimaryTerm() == got.getPrimaryTerm()) {
                throw new NotYetMergeable(shardId);
            }
            throw new VersionConflictEngineException(shardId, update.id(), "[infino] the document changed while the update was merged into it");
        }
        String merged;
        if (update.script() == null) {
            merged = merge(base, update);
        } else {
            InfinoScriptedUpdate.Change change = InfinoScriptedUpdate.run(shardId, update, base, got.getSeqNo(), got.getPrimaryTerm(), got.getVersion());
            switch (change.op()) {
                case NOOP:
                    return new Merged(null, change.noop());
                case DELETE:
                    DeleteRequest delete = new DeleteRequest(md.getIndex().getName()).id(update.id()).routing(update.routing());
                    delete.setIfSeqNo(got.getSeqNo()).setIfPrimaryTerm(got.getPrimaryTerm());
                    return new Merged(delete, null);
                default:
                    merged = change.document();
            }
        }
        if (merged == null) {
            throw new DocumentMissingException(shardId, update.id());
        }
        IndexRequest write = new IndexRequest(md.getIndex().getName()).id(update.id()).routing(update.routing()).source(merged, MediaTypeRegistry.JSON);
        if (got.isExists()) {
            write.setIfSeqNo(got.getSeqNo()).setIfPrimaryTerm(got.getPrimaryTerm());
        } else {
            write.create(true);
        }
        return new Merged(write, null);
    }

    /**
     * The answer to an update whose merge failed with {@code e} before any
     * write was made of it, or null when it runs again ({@link #retries}).
     * A read of the document that failed is answered with its own status
     * (503, which the client may retry), never taken for a missing
     * document: nothing is written for it, neither the partial document
     * as an upsert nor the upsert body.
     */
    static BulkItemResponse unmerged(int slot, UpdateRequest update, String index, Exception e, Map<UpdateRequest, Integer> retriesLeft) {
        return retries(update, e, retriesLeft) ? null : failure(slot, update, index, e);
    }

    /**
     * Whether an update that failed with {@code e} runs again, as the stock
     * update does: on a version conflict, while its {@code retry_on_conflict}
     * allows. How many more times each update may run is kept in
     * {@code retriesLeft}, which this takes one from, and the client's
     * request is left as it came. An update the client conditioned on a
     * sequence number never runs again (the stock request refuses that
     * condition with {@code retry_on_conflict}).
     */
    private static boolean retries(UpdateRequest update, Throwable e, Map<UpdateRequest, Integer> retriesLeft) {
        if (update.ifSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO || !(ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException)) {
            return false;
        }
        int left = retriesLeft.getOrDefault(update, update.retryOnConflict());
        if (left <= 0) {
            return false;
        }
        retriesLeft.put(update, left - 1);
        return true;
    }

    /**
     * {@code part} as it goes to another node: each update that has run
     * before ({@code retriesLeft}) is copied with {@code retry_on_conflict}
     * set to what it has left, so the node that merges it runs it no more
     * often than here, and the client's request is left as it came.
     */
    private static BulkRequest withRetriesLeft(BulkRequest part, Map<UpdateRequest, Integer> retriesLeft) throws IOException {
        BulkRequest sent = null;
        List<DocWriteRequest<?>> requests = part.requests();
        for (int i = 0; i < requests.size(); i++) {
            UpdateRequest update = requests.get(i) instanceof UpdateRequest u ? u : null;
            Integer left = update == null ? null : retriesLeft.get(update);
            if (left != null && sent == null) {
                sent = like(part);
                for (int j = 0; j < i; j++) {
                    sent.add(requests.get(j));
                }
            }
            if (left != null) {
                try (BytesStreamOutput out = new BytesStreamOutput()) {
                    update.writeTo(out);
                    try (StreamInput in = out.bytes().streamInput()) {
                        sent.add(new UpdateRequest(in).retryOnConflict(left));
                    }
                }
            } else if (sent != null) {
                sent.add(requests.get(i));
            }
        }
        return sent == null ? part : sent;
    }

    /**
     * An update whose document the shard holds while the table does not yet
     * hold the write it counts (as when this node's view of the table has
     * not caught up with its latest commit): it waits and runs again, as an update whose
     * primary is not ready to merge does.
     */
    private static final class NotYetMergeable extends RuntimeException {
        final ShardId shard;

        NotYetMergeable(ShardId shard) {
            super("[infino] the table of " + shard + " does not yet hold the document's latest write", null, false, false);
            this.shard = shard;
        }
    }

    /** The time left until {@code deadline}, by {@link System#nanoTime}; zero once it has passed. */
    private static TimeValue timeLeft(long deadline) {
        return TimeValue.timeValueNanos(Math.max(0L, deadline - System.nanoTime()));
    }

    /** An empty bulk with {@code bulk}'s refresh policy, timeout and active-shard count, for a part of it. */
    private static BulkRequest like(BulkRequest bulk) {
        return new BulkRequest().setRefreshPolicy(bulk.getRefreshPolicy()).timeout(bulk.timeout()).waitForActiveShards(bulk.waitForActiveShards());
    }

    /** The items of {@code bulk} at {@code slots}, in that order, as a bulk of their own ({@link #like}). */
    private static BulkRequest partOf(BulkRequest bulk, List<Integer> slots) {
        BulkRequest part = like(bulk);
        for (int slot : slots) {
            part.add(bulk.requests().get(slot));
        }
        return part;
    }

    /**
     * Serve a bulk from the tables when its items write to Infino-backed
     * indices, as the stock bulk would serve it from the shards: its ingest
     * pipelines run first, then the indices its documents name that do not
     * exist are created, so a document a pipeline sends to another index is
     * served there and the index it named is not created for it. When no
     * item writes to an Infino-backed index, {@code stock} runs instead and
     * the bulk goes on as it came.
     */
    static void route(BulkRequest bulk, ClusterService clusters, InfinoWriter writes, InfinoTables tables, ActionListener<BulkResponse> listener, Runnable stock) {
        // As the bulk arrives: a bulk that names an attached index runs no pipeline and creates no index.
        Exception refused = attachedRefusal(clusters.state(), concreteIndices(clusters.state(), bulk));
        if (refused != null) {
            listener.onFailure(refused);
            return;
        }
        if (forwards() > 0) {
            // Its pipelines ran on the node it arrived at, which marked each document
            // resolved; they never run again here, whatever the documents carry.
            createAndServe(bulk, clusters, new BulkItemResponse[bulk.requests().size()], writes, tables, listener, stock);
            return;
        }
        if (!resolvePipelines(bulk, clusters.state())) {
            createAndServe(bulk, clusters, new BulkItemResponse[bulk.requests().size()], writes, tables, listener, stock);
            return;
        }
        // A node without the ingest role cannot run the pipelines. The stock bulk sends the
        // whole bulk on to an ingest node before it creates any index, and this filter runs
        // again there and judges the bulk by that node's view of the cluster.
        if (!clusters.localNode().isIngestNode()) {
            stock.run();
            return;
        }
        // A bulk bound for no table goes on as it came, its pipelines run by the stock bulk. Not while
        // the cluster holds an attached index: a pipeline may send a document to it from an index
        // served by its shards, and the stock bulk would write it to that index's own shard. The
        // pipelines run here instead, and the bulk is judged again by where its documents then stand.
        if (!infinoBound(clusters, bulk) && !anyAttached(clusters.state())) {
            stock.run();
            return;
        }
        ingest(
            bulk,
            clusters,
            ActionListener.wrap(
                answered -> createAndServe(
                    bulk,
                    clusters,
                    answered,
                    writes,
                    tables,
                    listener,
                    // Its pipelines sent every document elsewhere: the stock bulk takes
                    // them as they now stand, past their pipelines.
                    () -> dispatch(bulk, concreteIndices(clusters.state(), bulk), Map.of(), answered, writes, tables, clusters, listener)
                ),
                listener::onFailure
            )
        );
    }

    /**
     * Create the indices the bulk's items name that do not exist, then serve
     * it from the tables with {@code answered} (the items its pipelines
     * answered), or run {@code instead} when none of its indices is
     * Infino-backed ({@link #serveCreated}).
     */
    private static void createAndServe(
        BulkRequest bulk,
        ClusterService clusters,
        BulkItemResponse[] answered,
        InfinoWriter writes,
        InfinoTables tables,
        ActionListener<BulkResponse> listener,
        Runnable instead
    ) {
        List<String> missing = missingIndices(clusters, bulk, answered);
        Served served = (concrete, infino) -> InfinoItemPermissions.writes(
            itemsByIndex(bulk, concrete, infino, answered),
            (shard, refusal) -> refuseItemsOf(shard.getIndexName(), refusal, bulk, concrete, answered),
            listener::onFailure,
            () -> {
                refuseRestricted(infino.keySet(), bulk, concrete, answered);
                dispatch(bulk, concrete, infino, answered, writes, tables, clusters, listener);
            }
        );
        Runnable serve = () -> serveCreated(bulk, clusters, missing, answered, served, instead, listener::onFailure);
        if (missing.isEmpty()) {
            try {
                serve.run();
            } catch (Exception e) {
                listener.onFailure(e);
            }
            return;
        }
        // The creations answer on a cluster-state or transport thread: the bulk goes on on the write
        // pool, as the stock bulk does once its indices are created, and a failure of its own answers it.
        createMissing(missing, bulk, answered, () -> InfinoServices.fork(ThreadPool.Names.WRITE, listener::onFailure, serve));
    }

    /**
     * The items of {@code bulk} not yet {@code answered} that write to an index
     * of {@code infino}, by the one shard of that index, as
     * {@link InfinoItemPermissions#writes} takes them.
     */
    private static Map<ShardId, List<BulkItemRequest>> itemsByIndex(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered
    ) {
        ShardId[] shards = new ShardId[answered.length];
        for (int slot = 0; slot < shards.length; slot++) {
            IndexMetadata md = answered[slot] == null ? infino.get(concrete.get(slot)) : null;
            shards[slot] = md == null ? null : new ShardId(md.getIndex(), 0);
        }
        return itemsByShard(bulk, shards);
    }

    /**
     * Refuse the items not yet {@code answered} that write to an index the
     * security plugin restricts for this user by document, field or mask: a
     * write reads the document it replaces or merges into and puts fields the
     * rule hides, so under a rule it is refused rather than served outside
     * the rule. The bulk's other items go on.
     */
    private static void refuseRestricted(Collection<String> infino, BulkRequest bulk, List<String> concrete, BulkItemResponse[] answered) {
        for (String name : infino) {
            Exception refusal;
            try {
                refusal = InfinoAccess.rules(name, "write").unrestricted()
                    ? null
                    : InfinoAccess.refused("a write to " + name + " under a document, field or masking rule is not served");
            } catch (OpenSearchSecurityException e) {
                // Rules that cannot be read refuse the index's items as well.
                refusal = e;
            }
            if (refusal != null) {
                refuseItemsOf(name, refusal, bulk, concrete, answered);
            }
        }
    }

    /** Answer each item not yet {@code answered} that writes to {@code index}, under whatever name it gives it, with {@code cause}. */
    private static void refuseItemsOf(String index, Exception cause, BulkRequest bulk, List<String> concrete, BulkItemResponse[] answered) {
        for (int slot = 0; slot < answered.length; slot++) {
            if (answered[slot] == null && index.equals(concrete.get(slot))) {
                answered[slot] = failure(slot, bulk.requests().get(slot), index, cause);
            }
        }
    }

    /** The items of {@code bulk} by their shard in {@code shards}, which holds one per slot, or null for an item left out. */
    private static Map<ShardId, List<BulkItemRequest>> itemsByShard(BulkRequest bulk, ShardId[] shards) {
        Map<ShardId, List<BulkItemRequest>> items = new LinkedHashMap<>();
        for (int slot = 0; slot < shards.length; slot++) {
            if (shards[slot] != null) {
                items.computeIfAbsent(shards[slot], k -> new ArrayList<>()).add(new BulkItemRequest(slot, bulk.requests().get(slot)));
            }
        }
        return items;
    }

    /** How {@link #serveCreated} hands a bulk on to its indices ({@link #dispatch} but in a unit test). */
    @FunctionalInterface
    interface Served {
        void to(List<String> concrete, Map<String, IndexMetadata> infino);
    }

    /**
     * Serve a bulk once the indices just {@code created} for it are in this
     * node's cluster state: from the tables ({@code served}) when any of its
     * indices is Infino-backed, else through {@code instead}, the stock bulk
     * as the bulk came.
     *
     * <p>The stock bulk never runs while the bulk depends on an index this
     * node has not applied, or once any item is {@code answered}. An index
     * created in proxy mode keeps nothing in its shard that a read finds, so
     * a document the stock bulk wrote there would be acknowledged and lost.
     * Two cases reach here without the index: its creation failed (a cluster
     * manager timeout, say), which answered its items with that failure, as
     * the stock bulk answers them; or the creation succeeded, or another
     * writer created it first, and this node has not applied it yet. Then
     * the bulk waits for this node to apply it, up to the bulk's timeout, and
     * past it answers those items unavailable (503), which a client retries.
     * Whether the index would be in proxy mode is not guessed: every index
     * the bulk created is waited for. A bulk with any item answered goes on
     * past the stock bulk ({@link #dispatch}, which keeps each answer and
     * sends the rest to the stock bulk as a bulk of their own), since the
     * stock bulk, given the bulk as it came, would write those items too.
     */
    static void serveCreated(
        BulkRequest bulk,
        ClusterService clusters,
        List<String> created,
        BulkItemResponse[] answered,
        Served served,
        Runnable instead,
        Consumer<Exception> onFailure
    ) {
        ClusterState state = clusters.state();
        IndexNameExpressionResolver resolver = InfinoServices.indexNameExpressionResolver();
        List<String> waiting = notApplied(state, resolver, created, bulk, answered);
        if (!waiting.isEmpty()) {
            Runnable again = () -> InfinoServices.fork(
                ThreadPool.Names.WRITE,
                onFailure,
                () -> serveCreated(bulk, clusters, created, answered, served, instead, onFailure)
            );
            awaitCreated(state, waiting, resolver, bulk, answered, clusters, onFailure, again);
            return;
        }
        List<String> concrete = concreteIndices(state, bulk);
        Map<String, IndexMetadata> infino = infinoIndices(clusters, concrete);
        if (infino.isEmpty() && noneAnswered(answered)) {
            instead.run();
        } else {
            served.to(concrete, infino);
        }
    }

    /** Whether no slot of {@code answered} holds an answer. */
    private static boolean noneAnswered(BulkItemResponse[] answered) {
        for (BulkItemResponse item : answered) {
            if (item != null) {
                return false;
            }
        }
        return true;
    }

    /**
     * The names of {@code created} that an item of {@code bulk} not yet
     * {@code answered} writes to and that {@code state} does not hold, as an
     * index, alias or data stream. A date math name is looked up as the index
     * it resolves to; one whose date math does not parse is left to the stock
     * bulk, which reports it.
     */
    static List<String> notApplied(
        ClusterState state,
        IndexNameExpressionResolver resolver,
        List<String> created,
        BulkRequest bulk,
        BulkItemResponse[] answered
    ) {
        Set<String> written = new HashSet<>();
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            String name = bulk.requests().get(slot).index();
            if (answered[slot] == null && name != null) {
                written.add(name);
            }
        }
        List<String> out = new ArrayList<>();
        for (String name : created) {
            if (!written.contains(name)) {
                continue;
            }
            String index;
            try {
                index = resolver == null ? name : resolver.resolveDateMathExpression(name);
            } catch (RuntimeException e) {
                continue;
            }
            if (!state.metadata().getIndicesLookup().containsKey(index)) {
                out.add(name);
            }
        }
        return out;
    }

    /**
     * Wait up to the bulk's timeout for a cluster state newer than
     * {@code seen} that holds each of {@code names} ({@link #notApplied}),
     * then run {@code again}; past it, answer the items that write to those
     * still missing as unavailable ({@link #notAppliedYet}) and run
     * {@code again}.
     */
    private static void awaitCreated(
        ClusterState seen,
        List<String> names,
        IndexNameExpressionResolver resolver,
        BulkRequest bulk,
        BulkItemResponse[] answered,
        ClusterService clusters,
        Consumer<Exception> onFailure,
        Runnable again
    ) {
        TimeValue timeout = bulk.timeout();
        // Observed from the state the names were missing from, so one applied since is seen at once.
        awaitState(seen, clusters, timeout, state -> notApplied(state, resolver, names, bulk, answered).isEmpty(), again, () -> {
            for (String name : notApplied(clusters.state(), resolver, names, bulk, answered)) {
                failItemsOf(name, notAppliedYet(name, timeout), bulk, answered);
            }
            again.run();
        }, onFailure);
    }

    /**
     * Wait up to {@code timeout} for a cluster state newer than {@code seen}
     * that {@code ready} accepts, then run {@code next}. Past the timeout, or
     * with none to wait, run {@code timedOut}; when the node closes, fail
     * with {@code onFailure}.
     */
    private static void awaitState(
        ClusterState seen,
        ClusterService clusters,
        TimeValue timeout,
        Predicate<ClusterState> ready,
        Runnable next,
        Runnable timedOut,
        Consumer<Exception> onFailure
    ) {
        if (timeout.nanos() <= 0) {
            timedOut.run();
            return;
        }
        ClusterStateObserver observer = new ClusterStateObserver(seen, clusters, timeout, log, InfinoServices.threadContext());
        observer.waitForNextChange(new ClusterStateObserver.Listener() {
            @Override
            public void onNewClusterState(ClusterState state) {
                next.run();
            }

            @Override
            public void onClusterServiceClose() {
                onFailure.accept(new NodeClosedException(clusters.localNode()));
            }

            @Override
            public void onTimeout(TimeValue waited) {
                timedOut.run();
            }
        }, ready);
    }

    /**
     * What an item is answered with when the index it writes to was created
     * but this node did not apply it within the bulk's timeout: unavailable,
     * which a client sends again, rather than written where no read finds it.
     */
    static OpenSearchStatusException notAppliedYet(String index, TimeValue timeout) {
        return new OpenSearchStatusException(
            "[infino] index [{}] was created, but this node did not apply it within the bulk's timeout [{}]; retry the request",
            RestStatus.SERVICE_UNAVAILABLE,
            index,
            timeout
        );
    }

    /**
     * Send each item where it is written, and answer the bulk with every
     * item in its own slot once all are. An Infino-backed index is written
     * by one node, the one holding its primary shard, as a stock index is:
     * a table's sequence numbers and its id lookups are then one node's, so
     * two nodes never give two writes the same number, and never both append
     * an id neither found. Items for an index this node writes are served
     * here; the others go to their node as one bulk per node, past their
     * pipelines, and that node serves them without sending them on. Items
     * for an index Infino does not back (a mixed bulk, or a document a
     * pipeline sent elsewhere) go to the stock bulk on this node, past their
     * pipelines too.
     *
     * <p>A bulk forwarded here is checked against this node's own cluster
     * state, which may be newer than the sender's: the items of an index
     * whose primary has moved on are sent on once more, to the node holding
     * it now, and a bulk sent on that way that still misses the writer is
     * answered with the primary unavailable for those items rather than
     * written here, so a moving shard sends a bulk on at most twice and two
     * nodes never write one table. While an index has no active primary its
     * items wait for one, up to the bulk's timeout, as the stock bulk's do.
     *
     * <p>Each destination is a part of the bulk answered on its own: a part
     * that fails, or whose index gets no primary in time, answers each of its
     * items with the failure, as the stock bulk answers the items of a shard
     * that failed, and the other parts keep their results.
     */
    static void dispatch(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        InfinoWriter writes,
        InfinoTables tables,
        ClusterService clusters,
        ActionListener<BulkResponse> listener
    ) {
        dispatch(bulk, concrete, infino, answered, writes, tables, clusters, System.nanoTime() + bulk.timeout().nanos(), listener);
    }

    /**
     * {@link #dispatch(BulkRequest, List, Map, BulkItemResponse[], InfinoWriter, InfinoTables, ClusterService, ActionListener)},
     * every wait of the bulk together ending at {@code deadline}: one sent
     * again after a wait waits only for what is left of its timeout.
     */
    private static void dispatch(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        InfinoWriter writes,
        InfinoTables tables,
        ClusterService clusters,
        long deadline,
        ActionListener<BulkResponse> listener
    ) {
        int forwards = forwards();
        ClusterState state = clusters.state();
        // Again where every bulk is served from, past its pipelines: one of them may have sent a
        // document on to an attached index that the bulk did not name when it arrived.
        Exception refused = attachedRefusal(state, concrete);
        if (refused != null) {
            listener.onFailure(refused);
            return;
        }
        // As the stock bulk: no write while the cluster refuses writes (no cluster
        // manager), and none to a closed index or one whose writes are blocked. A node
        // cut off from the cluster holds the block, so it writes nothing until it is
        // back; a block that may lift is waited out for the bulk's timeout.
        ClusterBlockException blocked = state.blocks().globalBlockedException(ClusterBlockLevel.WRITE);
        if (blocked != null) {
            if (blocked.retryable() && timeLeft(deadline).nanos() > 0) {
                awaitUnblocked(
                    state,
                    blocked,
                    timeLeft(deadline),
                    clusters,
                    listener,
                    () -> dispatch(bulk, concrete, infino, answered, writes, tables, clusters, deadline, listener)
                );
            } else {
                listener.onFailure(blocked);
            }
            return;
        }
        String local = state.nodes().getLocalNodeId();
        long start = System.nanoTime();
        BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
        // Where each index's items go, and each destination's slots. An item its
        // pipeline answered keeps that answer and goes nowhere; so does one this node
        // answers now because its primary moved on after the bulk was sent on twice.
        Map<String, Destination> byIndex = new HashMap<>();
        Map<Destination, List<Integer>> slotsByDestination = new LinkedHashMap<>();
        boolean anyAnswered = false;
        Set<String> aliasRequired = aliasRequired(bulk, answered);
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            if (answered[slot] != null) {
                items[slot] = answered[slot];
                anyAnswered = true;
                continue;
            }
            String index = concrete.get(slot);
            IndexNotFoundException noAlias = notAnAlias(bulk.requests().get(slot), state.metadata());
            if (noAlias == null) {
                noAlias = notCreated(bulk.requests().get(slot), aliasRequired, state.metadata(), InfinoServices.indexNameExpressionResolver());
            }
            if (noAlias != null) {
                items[slot] = failure(slot, bulk.requests().get(slot), bulk.requests().get(slot).index(), noAlias);
                anyAnswered = true;
                continue;
            }
            Exception unwritable = unwritable(state, infino.get(index));
            if (unwritable != null) {
                items[slot] = failure(slot, bulk.requests().get(slot), index, unwritable);
                anyAnswered = true;
                continue;
            }
            Destination destination = byIndex.computeIfAbsent(index, name -> destination(state, infino.get(name), local, forwards));
            if (destination.moved()) {
                items[slot] = failure(slot, bulk.requests().get(slot), index, movedOn(infino.get(index).getIndex()));
                anyAnswered = true;
                continue;
            }
            slotsByDestination.computeIfAbsent(destination, k -> new ArrayList<>()).add(slot);
        }
        Destination here = new Destination(local, null, false);
        if (!anyAnswered && slotsByDestination.size() == 1 && slotsByDestination.containsKey(here)) {
            serve(bulk, concrete, infino, answered, writes, tables, deadline, listener);
            return;
        }
        if (slotsByDestination.isEmpty()) {
            finish(items, start, listener);
            return;
        }
        AtomicInteger pending = new AtomicInteger(slotsByDestination.size());
        for (Map.Entry<Destination, List<Integer>> group : slotsByDestination.entrySet()) {
            List<Integer> slots = group.getValue();
            BulkRequest part = partOf(bulk, slots);
            List<String> partConcrete = new ArrayList<>(slots.size());
            Map<String, IndexMetadata> partInfino = new LinkedHashMap<>();
            for (int slot : slots) {
                partConcrete.add(concrete.get(slot));
                IndexMetadata md = infino.get(concrete.get(slot));
                if (md != null) {
                    partInfino.put(concrete.get(slot), md);
                }
            }
            ActionListener<BulkResponse> partListener = slotted(bulk, concrete, slots, items, pending, start, listener);
            Destination destination = group.getKey();
            if (destination.waitingFor() != null) {
                // Its index has no active primary: once one is, the part goes where it is.
                awaitWriter(
                    destination.waitingFor(),
                    timeLeft(deadline),
                    part.timeout(),
                    clusters,
                    partListener,
                    () -> dispatch(part, partConcrete, partInfino, new BulkItemResponse[slots.size()], writes, tables, clusters, deadline, partListener)
                );
            } else if (STOCK.equals(destination.node())) {
                InfinoClient.bulk(part, partListener);
            } else if (destination.equals(here)) {
                serve(part, partConcrete, partInfino, new BulkItemResponse[slots.size()], writes, tables, deadline, partListener);
            } else {
                // The write lands on another node, which this node's request cache
                // does not hear from: its responses over these tables move away here
                // before the write, and once it is answered nothing read from them is
                // kept until this node's reads are sure to see it. The tables are only
                // named here, not declared: declaring may wait on the hosted service, on
                // the thread that delivered the bulk, and the node writing them declares them.
                Map<String, IndexMetadata> written = new LinkedHashMap<>();
                try {
                    for (IndexMetadata md : partInfino.values()) {
                        written.put(InfinoNative.tableFor(md.getIndex(), md.getSettings()), md);
                    }
                } catch (Exception e) {
                    partListener.onFailure(e);
                    continue;
                }
                written.keySet().forEach(InfinoRequestCache::changed);
                Runnable settle = () -> written.forEach((t, md) -> InfinoRequestCache.writtenElsewhere(t, InfinoRequestCache.lifetime(List.of(md))));
                // What is left of the bulk's timeout, so it waits there no longer than it would have here.
                part.timeout(timeLeft(deadline));
                forward(state.nodes().get(destination.node()), part, ActionListener.wrap(response -> {
                    settle.run();
                    partListener.onResponse(response);
                }, e -> {
                    settle.run();
                    partListener.onFailure(e);
                }));
            }
        }
    }

    /**
     * A routed write's response as the update it was in the client's bulk,
     * {@code request}: with the document {@code written} wrote under
     * {@code get} when the update asks for its source, as stock answers
     * ({@link InfinoScriptedUpdate#writtenGetResult}).
     */
    private static BulkItemResponse asUpdate(BulkItemResponse r, int slot, UpdateRequest request, DocWriteRequest<?> written) {
        if (r.isFailed()) {
            return new BulkItemResponse(slot, DocWriteRequest.OpType.UPDATE, r.getFailure());
        }
        DocWriteResponse w = r.getResponse();
        UpdateResponse update = new UpdateResponse(w.getShardInfo(), w.getShardId(), w.getId(), w.getSeqNo(), w.getPrimaryTerm(), w.getVersion(), w.getResult());
        update.setForcedRefresh(w.forcedRefresh());
        String document = written instanceof IndexRequest index ? sourceAsJson(index.source(), index.getContentType()) : null;
        update.setGetResult(InfinoScriptedUpdate.writtenGetResult(request, w.getIndex(), w.getSeqNo(), w.getPrimaryTerm(), w.getVersion(), document));
        return new BulkItemResponse(slot, DocWriteRequest.OpType.UPDATE, update);
    }

    /**
     * Why an item of {@code md} (null for an index Infino does not back,
     * which the stock bulk checks) cannot be written, as the stock bulk
     * answers it: a closed index is {@code index_closed_exception}, and an
     * index whose writes are blocked answers its block; null when it can.
     */
    static Exception unwritable(ClusterState state, IndexMetadata md) {
        if (md == null) {
            return null;
        }
        if (md.getState() == IndexMetadata.State.CLOSE) {
            return new IndexClosedException(md.getIndex());
        }
        return state.blocks().indexBlockedException(ClusterBlockLevel.WRITE, md.getIndex().getName());
    }

    /**
     * Where a bulk's items for one shard go: {@code node}, the one holding
     * its primary ({@link #STOCK} for an index Infino does not back); or,
     * while it has no active primary, {@code waitingFor} it; or nowhere when
     * it has {@code moved} on from this node after the bulk was sent on as
     * often as it may be.
     */
    private record Destination(String node, ShardId waitingFor, boolean moved) {}

    /** Where the items for {@code md} (null for an index Infino does not back) go from this node, the bulk sent on {@code forwards} times so far. */
    private static Destination destination(ClusterState state, IndexMetadata md, String local, int forwards) {
        if (md == null) {
            return new Destination(STOCK, null, false);
        }
        return shardDestination(state, new ShardId(md.getIndex(), 0), local, forwards);
    }

    /** Where the items for {@code shard} go from this node, the bulk sent on {@code forwards} times so far. */
    private static Destination shardDestination(ClusterState state, ShardId shard, String local, int forwards) {
        String node = writerNode(state, shard);
        if (node == null) {
            return new Destination(null, shard, false);
        }
        return new Destination(node, null, forwards == MAX_FORWARDS && !node.equals(local));
    }

    /** What an item of {@code index} is answered with when its primary moved on while the bulk was sent on to it twice: a client retries it. */
    private static UnavailableShardsException movedOn(Index index) {
        return movedOn(new ShardId(index, 0));
    }

    /** What an item of {@code shard} is answered with when its primary moved on while the bulk was sent on to it twice: a client retries it. */
    private static UnavailableShardsException movedOn(ShardId shard) {
        return new UnavailableShardsException(shard, "the primary moved to another node while the bulk was sent on to this one");
    }

    /** How many times the bulk this thread serves was sent on to the node that writes its tables: 0 when it arrived here from its client. */
    private static int forwards() {
        ThreadContext context = InfinoServices.threadContext();
        if (context == null || context.getHeader(FORWARDED) == null) {
            return 0;
        }
        return context.getHeader(FORWARDED_AGAIN) == null ? 1 : MAX_FORWARDS;
    }

    /**
     * The listener of one part of a bulk, whose items sit at {@code slots}
     * of the whole: it puts the part's answers in those slots, or when the
     * part fails answers each of its items with the failure, as the stock
     * bulk answers the items of a shard that failed. The bulk is answered
     * once every part is.
     */
    private static ActionListener<BulkResponse> slotted(
        BulkRequest bulk,
        List<String> concrete,
        List<Integer> slots,
        BulkItemResponse[] items,
        AtomicInteger pending,
        long start,
        ActionListener<BulkResponse> listener
    ) {
        return ActionListener.wrap(response -> {
            for (int i = 0; i < slots.size(); i++) {
                items[slots.get(i)] = reslot(response.getItems()[i], slots.get(i));
            }
            if (pending.decrementAndGet() == 0) {
                finish(items, start, listener);
            }
        }, e -> {
            log.debug("[infino] {} items of a bulk failed", slots.size(), e);
            for (int slot : slots) {
                items[slot] = failure(slot, bulk.requests().get(slot), concrete.get(slot), e);
            }
            if (pending.decrementAndGet() == 0) {
                finish(items, start, listener);
            }
        });
    }

    /**
     * The node that writes {@code index}'s table: the one holding its active
     * primary shard; null while it has none.
     */
    static String writerNode(ClusterState state, Index index) {
        return writerNode(state, new ShardId(index, 0));
    }

    /** The node holding {@code shard}'s active primary; null while it has none. */
    static String writerNode(ClusterState state, ShardId shard) {
        ShardRouting primary = primary(state, shard);
        return primary == null ? null : primary.currentNodeId();
    }

    /**
     * Which copy writes {@code index}'s table: its active primary's
     * allocation; null while it has none. It changes whenever the primary
     * moves or another copy takes over, which a writer that hands out
     * sequence numbers needs to know (see {@link InfinoWriter}).
     */
    static String writerAllocation(ClusterState state, Index index) {
        ShardRouting primary = primary(state, new ShardId(index, 0));
        return primary == null || primary.allocationId() == null ? null : primary.allocationId().getId();
    }

    /** {@code shard}'s active primary; null while it has none. */
    private static ShardRouting primary(ClusterState state, ShardId shard) {
        IndexRoutingTable routing = state.routingTable().index(shard.getIndex());
        if (routing == null || routing.shard(shard.id()) == null) {
            return null;
        }
        ShardRouting primary = routing.shard(shard.id()).primaryShard();
        return primary != null && primary.active() ? primary : null;
    }

    /**
     * Wait up to {@code timeout} for the cluster to take writes again (a
     * cluster manager elected), then {@code retry}; past it, answer with
     * the block, as the stock bulk does. The wait starts from {@code seen},
     * the state the block was read from: a block that lifted since is
     * retried at once, not after the next change or the timeout.
     */
    static void awaitUnblocked(
        ClusterState seen,
        ClusterBlockException blocked,
        TimeValue timeout,
        ClusterService clusters,
        ActionListener<BulkResponse> listener,
        Runnable retry
    ) {
        awaitState(
            seen,
            clusters,
            timeout,
            state -> state.blocks().globalBlockedException(ClusterBlockLevel.WRITE) == null,
            retry,
            () -> listener.onFailure(blocked),
            listener::onFailure
        );
    }

    /**
     * Wait for what is {@code left} of the bulk's {@code timeout} for
     * {@code shard} to have an active primary, then {@code retry}; past it,
     * answer that it has none, as the stock bulk does.
     */
    private static void awaitWriter(
        ShardId shard,
        TimeValue left,
        TimeValue timeout,
        ClusterService clusters,
        ActionListener<BulkResponse> listener,
        Runnable retry
    ) {
        awaitState(
            clusters.state(),
            clusters,
            left,
            state -> writerNode(state, shard) != null,
            retry,
            () -> listener.onFailure(new UnavailableShardsException(shard, "primary shard is not active Timeout: [{}]", timeout)),
            listener::onFailure
        );
    }

    /**
     * Send {@code part} to {@code node}, which writes its tables, as a bulk
     * marked forwarded (forwarded again when it arrived here forwarded), so
     * it serves it there. It goes as the caller: the node authorizes it
     * again, and the answer comes back in the caller's context.
     */
    private static void forward(DiscoveryNode node, BulkRequest part, ActionListener<BulkResponse> listener) {
        TransportService transport = InfinoServices.transportService();
        ThreadContext context = InfinoServices.threadContext();
        if (transport == null || context == null || node == null) {
            listener.onFailure(new IllegalStateException("[infino] the node that writes the table cannot be reached"));
            return;
        }
        InfinoForwarding.send(
            transport,
            context,
            node,
            BulkAction.NAME,
            part,
            BulkResponse::new,
            FORWARDED,
            FORWARDED_AGAIN,
            listener
        );
    }

    /**
     * Whether any item may write to an index served here, from its table, as
     * the bulk stands: one in proxy mode, or one that does not exist yet and
     * that the cluster may create in proxy mode ({@link #mayCreateInProxyMode}).
     * An index in shard mode is written by its shards, and its bulk goes on
     * as it came.
     */
    static boolean infinoBound(ClusterService clusters, BulkRequest bulk) {
        ClusterState state = clusters.state();
        IndexNameExpressionResolver resolver = InfinoServices.indexNameExpressionResolver();
        // By the index each names, as concreteIndices gives it: a template matches the
        // resolved name, as index creation resolves date math before it looks one up.
        Set<String> missing = new HashSet<>();
        for (String name : missingIndices(clusters, bulk)) {
            missing.add(dateMathResolved(resolver, name));
        }
        for (String name : concreteIndices(state, bulk)) {
            IndexMetadata md = name == null ? null : state.metadata().index(name);
            boolean served = md != null
                ? InfinoPlugin.inProxyMode(md.getSettings())
                : missing.contains(name) && mayCreateInProxyMode(state.metadata(), clusters.getSettings(), name);
            if (served) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether an index the cluster created under {@code name} now may be in
     * proxy mode: Infino-backed (the plugin stamps every new index unless the
     * node turns that off), and not given shard mode by a template, the
     * template found as index creation finds it: a composable one when one
     * matches, else the legacy ones. When no template names a mode, the
     * cluster manager gives it its own {@code infino.index.mode} (see
     * {@link InfinoPlugin#getAdditionalIndexSettingProviders}), which this
     * node cannot see: a node whose own setting says shard would send the
     * bulk on to the stock path, the cluster manager could create the index
     * in proxy mode, and the documents would go to the proxy-mode index's
     * Lucene shard, where no search finds them. So such an index counts as
     * proxy mode here: the bulk creates it first and then goes where the
     * index's real mode sends it ({@code createAndServe}).
     */
    static boolean mayCreateInProxyMode(Metadata metadata, Settings node, String name) {
        String composable = MetadataIndexTemplateService.findV2Template(metadata, name, false);
        Settings fromTemplates = composable != null
            ? MetadataIndexTemplateService.resolveSettings(metadata, composable)
            : MetadataIndexTemplateService.resolveSettings(MetadataIndexTemplateService.findV1Templates(metadata, name, null));
        if (!fromTemplates.getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), InfinoPlugin.INFINO_DEFAULT_ENABLED.get(node))) {
            return false;
        }
        return !fromTemplates.hasValue(InfinoPlugin.INFINO_MODE.getKey())
            || InfinoPlugin.MODE_PROXY.equals(InfinoPlugin.INFINO_MODE.get(fromTemplates));
    }

    /**
     * Resolve onto each document the pipelines that apply to it (the one the
     * request names, its index's default and final pipelines), as the stock
     * bulk resolves them; whether any document has one to run.
     */
    static boolean resolvePipelines(BulkRequest bulk, ClusterState state) {
        IngestService ingest = InfinoServices.ingestService();
        if (ingest == null) {
            return false;
        }
        boolean any = false;
        for (DocWriteRequest<?> item : bulk.requests()) {
            IndexRequest doc = indexWriteRequest(item);
            if (doc != null) {
                any |= ingest.resolvePipelines(item, doc, state.metadata());
            }
        }
        return any;
    }

    /**
     * Run the resolved pipelines over the bulk's documents on the write
     * pool, as the stock bulk runs them before any shard: each document is
     * rewritten in place, and the answer stock gives an item a pipeline failed
     * or dropped is handed back under the item's slot (null for the rest).
     */
    static void ingest(BulkRequest bulk, ClusterService clusters, ActionListener<BulkItemResponse[]> then) {
        if (!clusters.localNode().isIngestNode()) {
            then.onFailure(new IllegalArgumentException("[infino] the bulk's documents go through an ingest pipeline, and this node has no ingest role"));
            return;
        }
        int n = bulk.requests().size();
        // Pipelines may answer items from several threads; the first answer for a slot stands, as in stock.
        AtomicReferenceArray<BulkItemResponse> answered = new AtomicReferenceArray<>(n);
        InfinoIngest.executeBulkRequest(
            InfinoServices.ingestService(),
            bulk,
            (slot, e) -> answered.compareAndSet(slot, null, pipelineFailure(bulk.requests().get(slot), slot, e)),
            (thread, e) -> {
                if (e != null) {
                    then.onFailure(e);
                    return;
                }
                BulkItemResponse[] out = new BulkItemResponse[n];
                for (int i = 0; i < n; i++) {
                    out[i] = answered.get(i);
                }
                then.onResponse(out);
            },
            slot -> answered.compareAndSet(slot, null, dropped(bulk.requests().get(slot), slot)),
            ThreadPool.Names.WRITE
        );
    }

    /**
     * The document an item writes, which its pipelines run over: an index
     * request's own, an update's upsert (its partial document when that is
     * the upsert); null for a delete. The stock bulk's rule.
     */
    static IndexRequest indexWriteRequest(DocWriteRequest<?> item) {
        if (item instanceof IndexRequest index) {
            return index;
        }
        if (item instanceof UpdateRequest update) {
            return update.docAsUpsert() ? update.doc() : update.upsertRequest();
        }
        return null;
    }

    /** The answer stock gives an item whose pipeline failed. */
    private static BulkItemResponse pipelineFailure(DocWriteRequest<?> item, int slot, Exception e) {
        IndexRequest doc = indexWriteRequest(item);
        return new BulkItemResponse(slot, doc.opType(), new BulkItemResponse.Failure(doc.index(), doc.id(), e));
    }

    /** The answer stock gives an item whose pipeline dropped its document: a no-op, under a placeholder id when it had none. */
    private static BulkItemResponse dropped(DocWriteRequest<?> item, int slot) {
        IndexRequest doc = indexWriteRequest(item);
        String id = doc.id() == null ? DROPPED_GENERATED_ID : doc.id();
        ShardId shard = new ShardId(doc.index(), IndexMetadata.INDEX_UUID_NA_VALUE, 0);
        return new BulkItemResponse(
            slot,
            doc.opType(),
            new UpdateResponse(shard, id, SequenceNumbers.UNASSIGNED_SEQ_NO, DROPPED_PRIMARY_TERM, doc.version(), DocWriteResponse.Result.NOOP)
        );
    }

    /**
     * The concrete index each item writes to, by slot: the name it gives,
     * its date math resolved ({@link #dateMathResolved}), or for an alias or
     * a data stream its write index, as the stock path resolves it. A name
     * that resolves to no single write index keeps its name, so the stock
     * path reports it; so does a write stock refuses on a data stream (any
     * op but {@code create}, or a custom routing).
     */
    static List<String> concreteIndices(ClusterState state, BulkRequest bulk) {
        IndexNameExpressionResolver resolver = InfinoServices.indexNameExpressionResolver();
        List<String> out = new ArrayList<>(bulk.requests().size());
        for (DocWriteRequest<?> item : bulk.requests()) {
            // As the stock bulk: date math first, then the alias or data stream it names.
            String name = dateMathResolved(resolver, item.index());
            boolean appendToStream = item.opType() == DocWriteRequest.OpType.CREATE
                && item.routing() == null
                && state.metadata().dataStreams().containsKey(name);
            if (resolver != null && name != null && (state.metadata().hasAlias(name) || appendToStream)) {
                try {
                    name = resolver.concreteWriteIndex(state, item).getName();
                } catch (Exception e) {
                    log.debug("[infino] alias {} resolves to no write index: {}", name, e.getMessage());
                }
            }
            out.add(name);
        }
        return out;
    }

    /**
     * {@code name} with its date math resolved (as {@code <logs-{now/d}>}
     * names {@code logs-2026.12.10}), as the stock bulk resolves it before it
     * looks up the index, alias or data stream; a name without date math is
     * itself. Left as it came when there is no {@code resolver} or its date
     * math does not parse, which the stock bulk reports.
     */
    static String dateMathResolved(IndexNameExpressionResolver resolver, String name) {
        if (resolver == null || name == null) {
            return name;
        }
        try {
            return resolver.resolveDateMathExpression(name);
        } catch (RuntimeException e) {
            return name;
        }
    }

    /**
     * The first index a bulk's items write to that is attached to a table
     * made outside the plugin ({@link InfinoPlugin#INFINO_ATTACHED}), which
     * it reads and never writes; null when none is. Every write to an
     * index comes as a bulk (a single index, update or delete, and each
     * batch of a write by query, among them), so a bulk refused here is
     * every write refused. {@code concrete} is the index of each item as it
     * now stands: read before the bulk's pipelines run it is what the bulk
     * named, and after them what they sent each document to.
     */
    static String attachedTarget(ClusterState state, List<String> concrete) {
        for (String name : concrete) {
            IndexMetadata md = name == null ? null : state.metadata().index(name);
            if (md != null && InfinoPlugin.INFINO_ENABLED.get(md.getSettings()) && InfinoPlugin.INFINO_ATTACHED.get(md.getSettings())) {
                return name;
            }
        }
        return null;
    }

    /** Whether the cluster holds an index attached to a table made outside the plugin ({@link InfinoPlugin#INFINO_ATTACHED}). */
    static boolean anyAttached(ClusterState state) {
        for (IndexMetadata md : state.metadata()) {
            if (InfinoPlugin.INFINO_ENABLED.get(md.getSettings()) && InfinoPlugin.INFINO_ATTACHED.get(md.getSettings())) {
                return true;
            }
        }
        return false;
    }

    /** The failure a bulk is answered with when one of {@code concrete} is attached ({@link #attachedTarget}); null when none is. */
    static OpenSearchStatusException attachedRefusal(ClusterState state, List<String> concrete) {
        String attached = attachedTarget(state, concrete);
        if (attached == null) {
            return null;
        }
        return new OpenSearchStatusException(
            "[infino] index [{}] is attached to a table it reads and never writes ([{}]); no document is indexed, updated or deleted through it",
            RestStatus.FORBIDDEN,
            attached,
            InfinoPlugin.INFINO_ATTACHED.getKey()
        );
    }

    /**
     * The indices the bulk's items name that do not exist and the cluster
     * would create for a stock bulk, in order; empty when none. When the
     * cluster's rule forbids creating one, nothing is listed: the stock path
     * reports the missing index. Neither is one an item requires be an alias
     * ({@link #aliasRequired}): the cluster creates no index for it, and the
     * item fails. Nor is one only a delete names, unless with an external
     * version: a delete of a document in a missing index finds none.
     */
    static List<String> missingIndices(ClusterService clusters, BulkRequest bulk) {
        return missingIndices(clusters, bulk, null);
    }

    /**
     * {@link #missingIndices(ClusterService, BulkRequest)} over the items its
     * pipelines left: an item they failed or dropped ({@code answered} holds
     * its answer under its slot; null when none is answered) is out of the
     * bulk the stock bulk creates indices for.
     */
    static List<String> missingIndices(ClusterService clusters, BulkRequest bulk, BulkItemResponse[] answered) {
        return missingIndices(clusters.state(), InfinoServices.autoCreateIndex(), bulk, answered);
    }

    /** {@link #missingIndices(ClusterService, BulkRequest, BulkItemResponse[])} against {@code state} under {@code rule}. */
    static List<String> missingIndices(ClusterState state, AutoCreateIndex rule, BulkRequest bulk, BulkItemResponse[] answered) {
        Set<String> aliasRequired = aliasRequired(bulk, answered);
        Set<String> missing = new LinkedHashSet<>();
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            if (answered != null && answered[slot] != null) {
                continue;
            }
            DocWriteRequest<?> item = bulk.requests().get(slot);
            String name = item.index();
            // As the stock bulk: a delete creates no index, unless it carries an external version.
            if (name == null
                || (item.opType() == DocWriteRequest.OpType.DELETE
                    && item.versionType() != VersionType.EXTERNAL
                    && item.versionType() != VersionType.EXTERNAL_GTE)
                || state.metadata().getIndicesLookup().containsKey(name)
                || missing.contains(name)
                || aliasRequired.contains(name)) {
                continue;
            }
            try {
                if (rule != null && rule.shouldAutoCreate(name, state)) {
                    missing.add(name);
                }
            } catch (IndexNotFoundException e) {
                // The rule forbids creating it; the stock path answers the item.
            }
        }
        return new ArrayList<>(missing);
    }

    /**
     * The names a bulk's items write to with {@code require_alias} set, which
     * the stock bulk never creates an index for: one such item keeps the name
     * from being created for every item that names it.
     */
    static Set<String> aliasRequired(BulkRequest bulk) {
        return aliasRequired(bulk, null);
    }

    /**
     * {@link #aliasRequired(BulkRequest)} over the items its pipelines left:
     * an item they failed or dropped ({@code answered} holds its answer under
     * its slot; null when none is answered) is out of the bulk the stock bulk
     * goes on with, so its flag keeps no name from being created.
     */
    static Set<String> aliasRequired(BulkRequest bulk, BulkItemResponse[] answered) {
        Set<String> names = new HashSet<>();
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            DocWriteRequest<?> item = bulk.requests().get(slot);
            if ((answered == null || answered[slot] == null) && item.isRequireAlias() && item.index() != null) {
                names.add(item.index());
            }
        }
        return names;
    }

    /**
     * Why an item that requires its index be an alias fails, as the stock
     * bulk fails it, when the name it writes to is no alias; null when it
     * passes or requires nothing.
     */
    static IndexNotFoundException notAnAlias(DocWriteRequest<?> item, Metadata metadata) {
        if (!item.isRequireAlias() || metadata.hasAlias(item.index())) {
            return null;
        }
        return new IndexNotFoundException(
            "[" + DocWriteRequest.REQUIRE_ALIAS + "] request flag is [true] and [" + item.index() + "] is not an alias",
            item.index()
        );
    }

    /**
     * Why an item fails, as the stock bulk fails it, when no index or alias
     * has the name it writes to and another item of the bulk requires that
     * name be an alias ({@link #aliasRequired}): the name is not created, so
     * the item finds no index. A date math name is looked up, and reported,
     * as the index {@code resolver} resolves it to, as the stock bulk writes
     * it. Null when the name exists, no item requires it be an alias, or its
     * date math does not parse (the stock bulk reports that). Failing it here
     * keeps it out of the part sent on to the stock bulk, which would create
     * the index for it.
     */
    static IndexNotFoundException notCreated(
        DocWriteRequest<?> item,
        Set<String> aliasRequired,
        Metadata metadata,
        IndexNameExpressionResolver resolver
    ) {
        String name = item.index();
        if (name == null || !aliasRequired.contains(name)) {
            return null;
        }
        String index;
        try {
            index = resolver == null ? name : resolver.resolveDateMathExpression(name);
        } catch (RuntimeException e) {
            return null;
        }
        return metadata.getIndicesLookup().containsKey(index) ? null : new IndexNotFoundException(index);
    }

    /**
     * Create the indices named, all at once, as the stock bulk creates them
     * ({@link InfinoClient#autoCreate}: a data stream where a data-stream
     * template matches), then run {@code then} once every creation is
     * answered. A name that cannot be created fails the bulk's items that
     * write to it, each in its own slot of {@code answered}, and the others go
     * on, as the stock bulk answers them.
     */
    static void createMissing(List<String> names, BulkRequest bulk, BulkItemResponse[] answered, Runnable then) {
        createMissing(names, bulk, answered, then, InfinoClient::autoCreate);
    }

    /** How {@link #createMissing} creates one index: {@link InfinoClient#autoCreate} but in a unit test. */
    interface Creator {
        void create(String index, TimeValue timeout, ActionListener<Void> listener);
    }

    /** {@link #createMissing(List, BulkRequest, BulkItemResponse[], Runnable)} through {@code creator}. */
    static void createMissing(List<String> names, BulkRequest bulk, BulkItemResponse[] answered, Runnable then, Creator creator) {
        if (names.isEmpty()) {
            then.run();
            return;
        }
        // Each name fails only its own slots, and the last creation answered (whichever thread
        // delivers it) sees every slot the others failed before it counted down.
        AtomicInteger left = new AtomicInteger(names.size());
        for (String name : names) {
            AtomicBoolean done = new AtomicBoolean();
            creator.create(name, bulk.timeout(), new ActionListener<>() {
                @Override
                public void onResponse(Void created) {
                    answer(null);
                }

                @Override
                public void onFailure(Exception e) {
                    answer(e);
                }

                private void answer(Exception failure) {
                    if (!done.compareAndSet(false, true)) {
                        return;
                    }
                    if (failure != null) {
                        failItemsOf(name, failure, bulk, answered);
                    }
                    if (left.decrementAndGet() == 0) {
                        then.run();
                    }
                }
            });
        }
    }

    /** Answer each item of {@code bulk} not yet answered that writes to {@code index} with {@code cause}. */
    static void failItemsOf(String index, Exception cause, BulkRequest bulk, BulkItemResponse[] answered) {
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            DocWriteRequest<?> item = bulk.requests().get(slot);
            if (answered[slot] == null && index.equals(item.index())) {
                answered[slot] = failure(slot, item, index, cause);
            }
        }
    }

    /**
     * The Infino-backed indices a bulk's items write to (the concrete names
     * {@link #concreteIndices} gave, one per slot), by name; empty when none
     * is.
     */
    static Map<String, IndexMetadata> infinoIndices(ClusterService clusters, List<String> concrete) {
        Map<String, IndexMetadata> infino = new LinkedHashMap<>();
        for (String name : concrete) {
            IndexMetadata md = name == null ? null : clusters.state().metadata().index(name);
            // An index in shard mode takes its writes through its shard's engine, as any index does.
            if (md != null && InfinoPlugin.inProxyMode(md.getSettings())) {
                infino.put(name, md);
            }
        }
        return infino;
    }

    /**
     * Serve a bulk over Infino-backed indices: stage the items of each index
     * and hand them to its table's writer. With several indices, each index's
     * items go to their own waiter and the bulk is answered when every waiter
     * has, each item in the bulk's own slot; an index whose write fails
     * answers its own items with the failure, and the others keep their
     * results. An item {@code answered} holds an answer for (one its ingest
     * pipeline failed or dropped) is given that answer and not written. The
     * items are parsed, conformed and converted on the write pool, never on
     * the thread that delivered the bulk; a write pool whose queue is full
     * refuses the bulk with 429, as a stock bulk's is. The fields the
     * documents add to the mapping are mapped before that, as a shard maps
     * them ({@link InfinoDynamicMapping}). An item the bridge refused because
     * its table's mapping did not hold one of its fields yet
     * ({@link InfinoDynamicMapping.NotMappedYet}) goes round again, its
     * fields mapped first, while the tries {@link #NOT_MAPPED_TRIES} allows
     * last.
     */
    static void serve(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        InfinoWriter writes,
        InfinoTables tables,
        ActionListener<BulkResponse> client
    ) {
        serve(bulk, concrete, infino, answered, writes, tables, System.nanoTime() + bulk.timeout().nanos(), client);
    }

    /**
     * {@link #serve(BulkRequest, List, Map, BulkItemResponse[], InfinoWriter, InfinoTables, ActionListener)},
     * every try's waits for a mapping ending at {@code deadline}, where the
     * bulk's waits before it end too.
     */
    private static void serve(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        InfinoWriter writes,
        InfinoTables tables,
        long deadline,
        ActionListener<BulkResponse> client
    ) {
        long start = System.nanoTime();
        ActionListener<BulkResponse> listener = refreshing(bulk.getRefreshPolicy(), answered, infino.values(), tables, client);
        Attempt attempt = (part, partConcrete, partAnswered, made, then) -> InfinoServices.fork(ThreadPool.Names.WRITE, then::onFailure, () -> {
            // The fields the documents add are mapped first, as a shard maps them, so
            // each table is declared from the mapping that holds them before its rows land.
            BulkItemResponse[] items = partAnswered.clone();
            InfinoDynamicMapping.apply(
                part,
                partConcrete,
                infino,
                items,
                made,
                deadline,
                ActionListener.wrap(mapped -> stageAndSubmit(part, partConcrete, mapped, items, writes, tables, then, start), then::onFailure)
            );
        });
        write(bulk, concrete, answered, Map.of(), NOT_MAPPED_TRIES, false, start, attempt, listener);
    }

    /**
     * One try of a bulk's items ({@link #serve}): their new fields mapped
     * first, then written, each item answered in its slot of {@code bulk},
     * or the whole failed. {@code answered} holds the items answered before
     * any write, and {@code made}, by slot, the document an update made on
     * the try before ({@link InfinoDynamicMapping#apply}).
     */
    @FunctionalInterface
    interface Attempt {
        void write(BulkRequest bulk, List<String> concrete, BulkItemResponse[] answered, Map<Integer, String> made, ActionListener<BulkResponse> listener);
    }

    /**
     * Write {@code bulk} by {@code attempt}, and send again, as a bulk of
     * their own in their order, the items refused for a field not mapped yet
     * ({@link InfinoDynamicMapping.NotMappedYet}) while {@code tries} allows;
     * each answer goes back to its item's slot. Past the last try such an
     * item is answered with that refusal, a 429 the client sends again.
     *
     * <p>A try of items sent {@code again} that writes some of them does not
     * count against {@code tries}. The later writes of an id an update was
     * refused for are refused with it, unwritten ({@link InfinoWriter#heldBack}),
     * so a bulk of updates of one id that each add a field maps one update's
     * fields per try: each try writes one of them, and every update of the
     * chain lands, in the bulk's order. Each such try leaves fewer items to
     * send, so the tries still end; a try that writes none of them counts.
     */
    static void write(
        BulkRequest bulk,
        List<String> concrete,
        BulkItemResponse[] answered,
        Map<Integer, String> made,
        int tries,
        boolean again,
        long start,
        Attempt attempt,
        ActionListener<BulkResponse> listener
    ) {
        attempt.write(bulk, concrete, answered, made, ActionListener.wrap(response -> {
            BulkItemResponse[] items = response.getItems();
            List<Integer> slots = new ArrayList<>();
            Map<Integer, String> documents = new HashMap<>();
            for (int slot = 0; slot < items.length; slot++) {
                BulkItemResponse item = items[slot];
                if (item != null
                    && item.isFailed()
                    && ExceptionsHelper.unwrapCause(item.getFailure().getCause()) instanceof InfinoDynamicMapping.NotMappedYet refused) {
                    if (refused.document() != null) {
                        documents.put(slots.size(), refused.document());
                    }
                    slots.add(slot);
                }
            }
            // A try that wrote some of the items an earlier try refused leaves the tries as they were.
            int left = again && slots.size() < items.length ? tries : tries - 1;
            if (slots.isEmpty() || left < 1) {
                listener.onResponse(response);
                return;
            }
            log.debug("[infino] {} items of a bulk wait for their fields to be mapped and go again", slots.size());
            List<String> partConcrete = new ArrayList<>(slots.size());
            for (int slot : slots) {
                partConcrete.add(concrete.get(slot));
            }
            write(
                partOf(bulk, slots),
                partConcrete,
                new BulkItemResponse[slots.size()],
                documents,
                left,
                true,
                start,
                attempt,
                slotted(bulk, concrete, slots, items, new AtomicInteger(1), start, listener)
            );
        }, listener::onFailure));
    }

    /**
     * The listener of a bulk served here under {@code policy}: when it asks
     * for a refresh, the bulk is answered once every read of its tables sees
     * the writes, and with {@code refresh=true} each item it wrote says it
     * forced a refresh, as a stock shard's does. {@code answered} holds the
     * items answered before any write. Over the node's own storage this node
     * writes the tables and reads its own commits at once; every other node
     * is asked to read their latest commit first ({@link InfinoViewRefresh}).
     */
    static ActionListener<BulkResponse> refreshing(
        WriteRequest.RefreshPolicy policy,
        BulkItemResponse[] answered,
        Collection<IndexMetadata> indices,
        InfinoTables tables,
        ActionListener<BulkResponse> listener
    ) {
        if (policy == WriteRequest.RefreshPolicy.NONE) {
            return listener;
        }
        List<IndexMetadata> written = List.copyOf(indices);
        return ActionListener.wrap(response -> {
            if (policy == WriteRequest.RefreshPolicy.IMMEDIATE) {
                BulkItemResponse[] items = response.getItems();
                for (int slot = 0; slot < items.length; slot++) {
                    if (answered[slot] == null && items[slot] != null && !items[slot].isFailed()) {
                        items[slot].getResponse().setForcedRefresh(true);
                    }
                }
            }
            if (!InfinoNative.hosted()) {
                List<String> touched = new ArrayList<>();
                for (IndexMetadata md : written) {
                    touched.addAll(InfinoTables.tablesOf(md));
                }
                InfinoViewRefresh.everywhere(touched, false, () -> listener.onResponse(response));
                return;
            }
            // The wait for hosted reads may last the read window: not on the writer's thread.
            InfinoServices.fork(ThreadPool.Names.GENERIC, listener::onFailure, () -> {
                for (IndexMetadata md : written) {
                    InfinoNative.awaitVisible(tables.forRead(md));
                }
                listener.onResponse(response);
            });
        }, listener::onFailure);
    }

    private static void stageAndSubmit(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        InfinoWriter writes,
        InfinoTables tables,
        ActionListener<BulkResponse> listener,
        long start
    ) {
        try {
            BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
            if (infino.size() == 1) {
                IndexMetadata md = infino.values().iterator().next();
                submit(md, bulk.requests(), answered, items, writes, tables, start, listener);
                return;
            }
            Map<String, List<Integer>> slotsByIndex = new LinkedHashMap<>();
            for (int slot = 0; slot < bulk.requests().size(); slot++) {
                slotsByIndex.computeIfAbsent(concrete.get(slot), k -> new ArrayList<>()).add(slot);
            }
            AtomicInteger pending = new AtomicInteger(slotsByIndex.size());
            for (Map.Entry<String, List<Integer>> group : slotsByIndex.entrySet()) {
                IndexMetadata md = infino.get(group.getKey());
                List<Integer> slots = group.getValue();
                List<DocWriteRequest<?>> requests = new ArrayList<>(slots.size());
                BulkItemResponse[] partAnswered = new BulkItemResponse[slots.size()];
                for (int i = 0; i < slots.size(); i++) {
                    requests.add(bulk.requests().get(slots.get(i)));
                    partAnswered[i] = answered[slots.get(i)];
                }
                BulkItemResponse[] part = new BulkItemResponse[slots.size()];
                ActionListener<BulkResponse> partListener = slotted(bulk, concrete, slots, items, pending, start, listener);
                try {
                    submit(md, requests, partAnswered, part, writes, tables, start, partListener);
                } catch (Exception e) {
                    log.warn("[infino] bulk items for {} failed", group.getKey(), e);
                    partListener.onFailure(e);
                }
            }
        } catch (Exception e) {
            log.warn("[infino] bulk failed", e);
            listener.onFailure(e);
        }
    }

    /**
     * Stage {@code requests}, a bulk's items of index {@code md}, and hand
     * them to its table's writer. When the account's row limit keeps the table
     * from taking what the index maps, the deletes go on, as they free the
     * space the writes wait for, and each write is answered 429, as the
     * table's append answers it when the table lacks nothing.
     */
    private static void submit(
        IndexMetadata md,
        List<DocWriteRequest<?>> requests,
        BulkItemResponse[] answered,
        BulkItemResponse[] items,
        InfinoWriter writes,
        InfinoTables tables,
        long start,
        ActionListener<BulkResponse> listener
    ) {
        String table;
        InfinoNative.InfinoException full = null;
        try {
            table = tableToWrite(tables, md, requests);
        } catch (InfinoNative.InfinoException e) {
            if (e.lacking() == null) {
                throw e;
            }
            full = e;
            table = tables.forRead(md);
        }
        ShardId shardId = new ShardId(md.getIndex(), 0);
        List<Outcome> outcomes = stage(shardId, requests, answered);
        if (full != null) {
            outcomes = onlyDeletes(outcomes, md.getIndex().getName(), full.getMessage());
        }
        writes.submit(table, new Waiter(shardId, md.getIndex().getName(), outcomes, items, start, listener));
    }

    /** {@code outcomes} with each write but the deletes answered 429 for {@code reason}, the full account's. */
    private static List<Outcome> onlyDeletes(List<Outcome> outcomes, String indexName, String reason) {
        InfinoNative.PreparedFailure full = new InfinoNative.PreparedFailure(0, 0, reason, false, RestStatus.TOO_MANY_REQUESTS, false, false, false);
        return outcomes.stream().map(o -> {
            if (o.answered() != null || o.item().opType() == DocWriteRequest.OpType.DELETE) {
                return o;
            }
            BulkItemResponse.Failure failure = InfinoWriter.notTaken(indexName, o.write().id(), full);
            return new Outcome(o.slot(), o.item(), null, new BulkItemResponse(o.slot(), o.item().opType(), failure));
        }).toList();
    }

    /**
     * {@code md}'s table for a bulk of {@code requests}. One that only deletes
     * needs no more of the table than a read does, so an account at its row
     * limit still takes it, which is what frees the account's space.
     */
    static String tableToWrite(InfinoTables tables, IndexMetadata md, List<DocWriteRequest<?>> requests) {
        boolean deletes = requests.stream().allMatch(request -> request.opType() == DocWriteRequest.OpType.DELETE);
        return deletes ? tables.forRead(md) : tables.ensure(md);
    }

    private static void finish(BulkItemResponse[] items, long start, ActionListener<BulkResponse> listener) {
        listener.onResponse(new BulkResponse(items, (System.nanoTime() - start) / 1_000_000L));
    }

    /** An item's response under the slot it has in the whole bulk. */
    private static BulkItemResponse reslot(BulkItemResponse r, int slot) {
        return r.isFailed() ? new BulkItemResponse(slot, r.getOpType(), r.getFailure()) : new BulkItemResponse(slot, r.getOpType(), r.getResponse());
    }

    /**
     * Turn every item into a write, or answer it now when it cannot be
     * written or {@code answered} already holds its answer (by slot, as
     * {@code requests}). A data stream's timestamp is checked where the
     * bridge parses the document, for every write path.
     */
    private static List<Outcome> stage(ShardId shardId, List<DocWriteRequest<?>> requests, BulkItemResponse[] answered) {
        String indexName = shardId.getIndexName();
        // Parsed by the mapper only when the index may ignore a malformed value: the fields it ignores stay out of the row.
        MapperService ignoring = InfinoIgnored.ignoring(shardId.getIndex());
        List<Outcome> outcomes = new ArrayList<>(requests.size());
        for (int slot = 0; slot < requests.size(); slot++) {
            DocWriteRequest<?> item = requests.get(slot);
            if (answered[slot] != null) {
                outcomes.add(new Outcome(slot, item, null, answered[slot]));
                continue;
            }
            // The table keeps no per-document version, so a version condition is refused here;
            // a sequence-number condition is checked when the item's batch is written.
            String conditioned = conditioned(item);
            if (conditioned != null) {
                outcomes.add(new Outcome(slot, item, null, failure(slot, item, indexName, new IllegalArgumentException("[infino] " + conditioned), RestStatus.BAD_REQUEST)));
                continue;
            }
            if (item instanceof IndexRequest index) {
                boolean generated = index.id() == null;
                if (generated) {
                    index.id(UUIDs.base64UUID());
                }
                // The document is checked against the declared columns when its batch is
                // appended, and a refused one comes back as its own item then; checking it
                // here too would parse every document twice.
                String source = sourceAsJson(index.source(), index.getContentType());
                String unreadable = unreadable(source);
                if (unreadable != null) {
                    outcomes.add(new Outcome(slot, item, null, failure(slot, item, indexName, new MapperParsingException(unreadable), RestStatus.BAD_REQUEST)));
                    continue;
                }
                ParsedDocument parsed;
                try {
                    parsed = InfinoIgnored.parsed(ignoring, indexName, index.id(), source, index.routing());
                } catch (RuntimeException e) {
                    // The mapper refuses it, as a shard's would: a malformed value in a field that does not ignore one.
                    outcomes.add(new Outcome(slot, item, null, failure(slot, item, indexName, e)));
                    continue;
                }
                List<String> ignored = InfinoIgnored.of(parsed);
                // A generated id is new by definition; an explicit id is looked up at flush,
                // to replace its row, or to refuse a create that would duplicate it.
                boolean create = index.opType() == DocWriteRequest.OpType.CREATE;
                Write write = new Write(index.id(), source, !generated, create && !generated, ignored);
                // An ignored field that keeps some of its values keeps those the mapper read,
                // taken from this same parse rather than a second one.
                String values = InfinoMappedValues.ofIgnored(parsed, ignoring, ignored);
                outcomes.add(new Outcome(slot, item, values == null ? write : write.withValues(values), null));
            } else if (item instanceof DeleteRequest delete) {
                outcomes.add(new Outcome(slot, item, new Write(delete.id(), null, true), null));
            } else if (item instanceof UpdateRequest update) {
                // Merged (or its script run) when its batch is written, in the order the
                // batch takes the writes: into the write before it in the batch, else the
                // table as the appends before it left it (see InfinoWriter#apply).
                outcomes.add(new Outcome(slot, item, Write.update(update), null));
            } else {
                outcomes.add(new Outcome(slot, item, null, failure(slot, item, indexName, new IllegalArgumentException("[infino] unsupported write " + item.getClass().getSimpleName()), RestStatus.BAD_REQUEST)));
            }
        }
        return outcomes;
    }

    /** Why a write's version condition cannot be served, or null when it has none (see {@link InfinoDocumentVersion}). */
    static String conditioned(DocWriteRequest<?> item) {
        return InfinoDocumentVersion.conditioned(item);
    }

    private static BulkItemResponse failure(int slot, DocWriteRequest<?> item, String index, Exception cause, RestStatus status) {
        return new BulkItemResponse(slot, item.opType(), new BulkItemResponse.Failure(index, item.id(), cause, status));
    }

    /** An item failed by {@code cause}, under the status the cause carries. */
    private static BulkItemResponse failure(int slot, DocWriteRequest<?> item, String index, Exception cause) {
        return new BulkItemResponse(slot, item.opType(), new BulkItemResponse.Failure(index, item.id(), cause));
    }

    /**
     * Why a client's JSON source is no document, when it holds the character
     * that parts a source from the mapper's values on the way to the bridge
     * ({@link InfinoMappedValues#SEPARATOR}); null otherwise. JSON holds it
     * only escaped, so OpenSearch refuses such a source as it parses it; the
     * bridge would read what follows it as values the mapper read.
     */
    static String unreadable(String source) {
        return source != null && source.indexOf(InfinoMappedValues.SEPARATOR) >= 0
            ? "failed to parse: the document holds an unescaped control character (code 30)"
            : null;
    }

    /** The source in whatever content type the client sent, as JSON for the bridge. */
    static String sourceAsJson(BytesReference source, MediaType type) {
        if (source == null) {
            return "{}";
        }
        try {
            if (type == null || type == MediaTypeRegistry.JSON) {
                return source.utf8ToString();
            }
            return XContentHelper.convertToJson(source, false, type);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The document an update produces: the partial document merged into the
     * current one; the upsert document when there is no current one and the
     * request carries one (or asks for the partial document as the upsert);
     * null when the document is missing and nothing says what to write.
     */
    static String merge(String current, UpdateRequest update) {
        boolean exists = current != null && !current.isEmpty();
        IndexRequest doc = update.doc();
        if (!exists) {
            String upsert = update.docAsUpsert() && doc != null ? sourceAsJson(doc.source(), doc.getContentType())
                : update.upsertRequest() != null ? sourceAsJson(update.upsertRequest().source(), update.upsertRequest().getContentType())
                : null;
            String unreadable = unreadable(upsert);
            if (unreadable != null) {
                throw new MapperParsingException(unreadable);
            }
            return upsert;
        }
        if (doc == null) {
            return current;
        }
        Map<String, Object> merged = XContentHelper.convertToMap(new BytesArray(current), true, MediaTypeRegistry.JSON).v2();
        Map<String, Object> partial = XContentHelper.convertToMap(doc.source(), true, doc.getContentType()).v2();
        XContentHelper.update(merged, partial, true);
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.map(merged);
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
