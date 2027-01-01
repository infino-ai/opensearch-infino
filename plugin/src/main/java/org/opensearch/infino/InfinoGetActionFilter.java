/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.ExceptionsHelper;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.UnavailableShardsException;
import org.opensearch.action.get.GetAction;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.lucene.uid.Versions;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.get.GetResult;
import org.opensearch.index.mapper.IgnoredFieldMapper;
import org.opensearch.index.mapper.RoutingFieldMapper;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.node.NodeClosedException;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.ConnectTransportException;
import org.opensearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Serves {@code GET /index/_doc/id} for an Infino-backed index from the
 * table, through the id column's term index, before the request is routed to
 * the shard that holds nothing. The index may be named through an alias.
 * {@code _source} includes and excludes are applied.
 *
 * <p>A shard-mode document carries the version, sequence number and primary
 * term its shard reports for it, as a stock get does, read from the shard's
 * skeleton together with the document's row ({@link #reads}): a write
 * conditioned on what the get reported is checked against the same numbers,
 * and so is a {@code version} the get asks for. Only the node holding the
 * shard's primary sees the writes the table has not taken yet, so a get that
 * reaches another node is sent on to that one, whatever its
 * {@code preference}. A get that is not realtime finds only what the latest
 * refresh made visible, and reports the latest write of what it finds (see
 * {@link #numbers}). A proxy-mode document carries the sequence number and
 * version the table stored with it (see {@link InfinoDocumentVersion}). On
 * the hosted service a proxy-mode get goes to the node that writes the table
 * too: only that node knows when it last committed each document, and so
 * whether a read of it must wait out the read window ({@link InfinoReadWindow}).
 */
public class InfinoGetActionFilter implements ActionFilter {

    private static final Logger log = InfinoLog.getLogger(InfinoGetActionFilter.class);
    /**
     * The header of a read sent on to the node holding its shard's primary.
     * Only a node sets it: it is no REST header, so no client request carries it.
     */
    static final String FORWARDED = "_infino_read_forwarded";
    /**
     * How many times documents are read again when a write to one of them
     * lands while they are read (see {@link #reads}).
     */
    private static final int READ_TRIES = 3;
    /**
     * How many times a read is run again after waiting for a commit to
     * become visible on the hosted service ({@link InfinoReadWindow}) before
     * it answers 503, which the client tries again.
     */
    static final int VISIBILITY_WAITS = 3;

    private final Supplier<ClusterService> clusterService;
    private final Supplier<IndexNameExpressionResolver> resolver;
    private final InfinoTables tables;

    public InfinoGetActionFilter(Supplier<ClusterService> clusterService, Supplier<IndexNameExpressionResolver> resolver, InfinoTables tables) {
        this.clusterService = clusterService;
        this.resolver = resolver;
        this.tables = tables;
    }

    @Override
    public int order() {
        // After the security plugin's checks, which run first.
        return Integer.MAX_VALUE;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        if (!GetAction.NAME.equals(action) || !(request instanceof GetRequest get)) {
            chain.proceed(task, action, request, listener);
            return;
        }
        ClusterService clusters = clusterService.get();
        ClusterState state = clusters == null ? null : clusters.state();
        IndexMetadata index = state == null ? null : infinoIndex(state, resolver.get(), get.index());
        if (index == null) {
            chain.proceed(task, action, request, listener);
            return;
        }
        String stored = storedFieldAsked(index, get.storedFields());
        if (stored != null) {
            listener.onFailure(InfinoSearchChecks.storedFieldRefused(stored, index.getIndex().getName()));
            return;
        }
        long arrival = System.nanoTime();
        boolean shardMode = InfinoPlugin.inShardMode(index.getSettings());
        @SuppressWarnings("unchecked")
        ActionListener<GetResponse> answer = (ActionListener<GetResponse>) listener;
        if (shardMode || proxyReadsAtWriter(index)) {
            Route route = route(state, shardMode ? shardOf(index, get.id(), get.routing()) : new ShardId(index.getIndex(), 0));
            if (route.node() != null) {
                forward(route.node(), GetAction.INSTANCE, get, answer);
                return;
            }
            // A proxy-mode get with no writer to go to (no active primary, or it moved since the
            // get was sent here) is read here, after a whole read window (proxyUntilVisible).
            if (route.failure() != null && shardMode) {
                listener.onFailure(route.failure());
                return;
            }
        }
        // The table is read on the get pool, never on the thread that took the request. A
        // refresh first may wait out the hosted service's read window: that get goes on the
        // generic pool, which grows with demand, so it holds no thread of the get pool.
        String pool = get.refresh() ? ThreadPool.Names.GENERIC : ThreadPool.Names.GET;
        InfinoServices.fork(pool, listener::onFailure, () -> serve(get, index, shardMode, arrival, 0, answer));
    }

    /**
     * Answer {@code get} of {@code index} from its table, for a get that
     * arrived at {@code arrival}. A read that would reach the table inside
     * the hosted service's read window of a commit it must see is run again
     * once the window has passed, on a scheduled task, so no thread of the
     * {@code get} pool sleeps; after {@link #VISIBILITY_WAITS} such waits it
     * answers 503.
     */
    private void serve(GetRequest get, IndexMetadata index, boolean shardMode, long arrival, int waits, ActionListener<GetResponse> listener) {
        try {
            // The document as the security plugin lets this user see it: under a
            // document rule it is looked up through the rule, and its source is
            // cut to the fields the user may read.
            InfinoAccess access = InfinoAccess.reading(index.getIndex().getName(), "get");
            String table = tables.documentForRead(index, get.id(), get.routing());
            if (get.refresh() && waits == 0) {
                refresh(index, table);
            }
            InfinoNative.Doc doc;
            InfinoEngine.WrittenNumbers written = null;
            Exception conflict;
            if (shardMode) {
                Read read = reads(InfinoEngine.shardReads(table), List.of(get.id()), get.realtime(), docReader(table, access, arrival)).get(get.id());
                if (read.failure() != null) {
                    listener.onFailure(read.failure());
                    return;
                }
                doc = read.doc();
                written = read.written();
                // A found document is at the version its shard reports.
                conflict = doc == null
                    ? null
                    : versionConflict(shardOf(index, get.id(), get.routing()), get.id(), get.versionType(), get.version(), written.version());
            } else {
                doc = proxyDocs(index, table, List.of(get.id()), access, arrival).get(get.id());
                // A found document is at the version the table stores for it.
                conflict = doc == null
                    ? null
                    : versionConflict(new ShardId(index.getIndex(), 0), get.id(), get.versionType(), get.version(), doc.version());
            }
            if (conflict != null) {
                listener.onFailure(conflict);
                return;
            }
            listener.onResponse(
                new GetResponse(
                    result(
                        index.getIndex().getName(),
                        get.id(),
                        doc,
                        written,
                        access,
                        InfinoMappingSource.of(index.mapping()),
                        get.fetchSourceContext(),
                        routingOf(index, doc),
                        ignoredOf(index, table, get.id(), doc, shardMode || get.realtime())
                    )
                )
            );
        } catch (InfinoReadWindow.NotYetVisible wait) {
            if (waits >= VISIBILITY_WAITS) {
                listener.onFailure(new InfinoNative.InfinoException(WRITES_KEEP_LANDING + get.id(), RestStatus.SERVICE_UNAVAILABLE));
                return;
            }
            InfinoServices.forkAfter(
                ThreadPool.Names.GET,
                wait.nanos,
                listener::onFailure,
                () -> serve(get, index, shardMode, arrival, waits + 1, listener)
            );
        } catch (Exception e) {
            logFailure(log, e, "[infino] get of {} from {} failed", get.id(), get.index());
            listener.onFailure(e);
        }
    }

    /**
     * Log a failed read: at {@code debug} when it answers 503, which the
     * client tries again and which a takeover answers many of in a row;
     * otherwise at {@code warn}.
     */
    static void logFailure(Logger log, Exception e, String message, Object... params) {
        if (ExceptionsHelper.status(e) == RestStatus.SERVICE_UNAVAILABLE) {
            log.debug(new ParameterizedMessage(message, params), e);
        } else {
            log.warn(new ParameterizedMessage(message, params), e);
        }
    }

    /**
     * Whether a proxy-mode get or multi-get is answered on the node that
     * writes the table: on the hosted service, where only that node knows
     * when it last committed each document, and so how long a read of one
     * must wait for the commit to become visible ({@link InfinoReadWindow}),
     * and only that node holds what it keeps of {@code index}'s writes while
     * the account is full ({@link InfinoKeptWrites}). Elsewhere every node
     * reads the table's latest commit.
     */
    static boolean proxyReadsAtWriter(IndexMetadata index) {
        return InfinoReadWindow.active() || InfinoNative.hosted() && InfinoKeptWrites.keepsFor(index.getIndex().getName());
    }

    /** The shard of a shard-mode {@code index} that holds {@code id}, written with {@code routing} (null for none). */
    static ShardId shardOf(IndexMetadata index, String id, String routing) {
        return new ShardId(index.getIndex(), OperationRouting.generateShardId(index, id, routing));
    }

    /**
     * Where this node serves a shard-mode read of a shard from: here when
     * it holds the shard's primary ({@code node} and {@code failure} both
     * null), else the {@code node} that does; or the {@code failure} it is
     * answered with, while the shard has no active primary, or when the read
     * was sent here already and the primary has moved on since.
     */
    record Route(DiscoveryNode node, Exception failure) {}

    /** {@link Route} of a shard-mode read of {@code shard}, by {@code state}. */
    static Route route(ClusterState state, ShardId shard) {
        String primary = InfinoBulkActionFilter.writerNode(state, shard);
        if (primary == null) {
            return new Route(null, new UnavailableShardsException(shard, "primary shard is not active"));
        }
        if (primary.equals(state.nodes().getLocalNodeId())) {
            return new Route(null, null);
        }
        DiscoveryNode node = state.nodes().get(primary);
        if (node == null || forwarded()) {
            return new Route(null, new UnavailableShardsException(shard, "the primary moved to another node while the read was sent on to this one"));
        }
        return new Route(node, null);
    }

    /** Whether the read this thread serves was sent here by another node. */
    private static boolean forwarded() {
        ThreadContext context = InfinoServices.threadContext();
        return context != null && context.getHeader(FORWARDED) != null;
    }

    /**
     * Send {@code request} to {@code node}, which holds its shard's primary,
     * marked forwarded, so it is served there and sent on no further. It goes
     * as the caller: the node authorizes it again, and the answer comes back
     * in the caller's context. A node that cannot be reached, or is closing,
     * answers 503 ({@link #unreachable}).
     */
    static <T extends ActionRequest, R extends ActionResponse> void forward(DiscoveryNode node, ActionType<R> action, T request, ActionListener<R> listener) {
        TransportService transport = InfinoServices.transportService();
        ThreadContext context = InfinoServices.threadContext();
        if (transport == null || context == null) {
            listener.onFailure(new InfinoNative.InfinoException(PRIMARY_UNREACHABLE, RestStatus.SERVICE_UNAVAILABLE));
            return;
        }
        ActionListener<R> answer = ActionListener.wrap(listener::onResponse, e -> listener.onFailure(unreachable(e)));
        InfinoForwarding.send(
            transport,
            context,
            node,
            action.name(),
            request,
            action.getResponseReader(),
            FORWARDED,
            null,
            answer
        );
    }

    /** What a read sent on to the primary's node and not answered starts with. */
    static final String PRIMARY_UNREACHABLE = "[infino] the node that holds the primary cannot be reached";

    /**
     * The failure a read sent on to another node is answered with: 503,
     * which the client tries again, when that node could not be reached or
     * is closing (the primary has gone and a copy is not yet promoted, as a
     * stock read finds no copy to serve it); any other failure as it came.
     */
    static Exception unreachable(Exception e) {
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        if (cause instanceof ConnectTransportException || cause instanceof NodeClosedException) {
            return new InfinoNative.InfinoException(PRIMARY_UNREACHABLE + ": " + cause.getMessage(), RestStatus.SERVICE_UNAVAILABLE);
        }
        return e;
    }

    /**
     * A shard-mode document as a get reads it: {@code written}, the
     * version, sequence number and primary term its shard's skeleton holds
     * for it, which a stock get reports, and {@code doc}, its row (each null
     * when no document is found); or the {@code failure} the read of it is
     * answered with instead.
     */
    record Read(InfinoEngine.WrittenNumbers written, InfinoNative.Doc doc, Exception failure) {}

    /**
     * The answer to a get of an id a rebuilt index's skeleton does not hold
     * while it is rebuilt from the table, followed by the id: the table may
     * hold it, so a "not found" could be wrong, and the client tries again.
     */
    static final String SKELETON_REBUILDING = "[infino] the index is rebuilding its documents from its table and cannot "
        + "yet tell whether it holds this document; try again shortly: ";

    /**
     * The answer to a get of a document that writes reached on every try of
     * its read, followed by the id: its row and numbers could not be read
     * from one write, and the client tries again.
     */
    static final String WRITES_KEEP_LANDING = "[infino] writes kept landing on this document while it was read; try again shortly: ";

    /**
     * How a shard-mode get reads documents' rows from {@code table}, by id,
     * as the latest write of each left it (see {@link #reads}): a write the
     * shard has not committed yet is read from its batch. Under a document
     * rule the rows are read through the rule, which sees only what the
     * table holds, so a pending write of those ids is committed first
     * ({@link InfinoEngine#commitForRead}); the skeleton is not refreshed.
     * On the hosted service the rule's read waits until this node's latest
     * commit of those ids is visible ({@link InfinoEngine#untilVisible}); any
     * other read takes a write committed within the read window from memory
     * ({@link InfinoEngine#currentDocs}). {@code arrival} is when the read
     * arrived.
     */
    static Function<Collection<String>, Map<String, InfinoNative.Doc>> docReader(String table, InfinoAccess access, long arrival) {
        if (access.restrictsDocuments()) {
            return ids -> {
                if (ids.stream().anyMatch(id -> InfinoEngine.pending(table, id) != null)) {
                    InfinoEngine.commitForRead(table, ids);
                }
                InfinoReadWindow.require(InfinoEngine.untilVisible(table, ids, arrival));
                return restrictedDocs(table, ids, access, !InfinoEngine.readsEveryCommit(table));
            };
        }
        return ids -> InfinoEngine.currentDocs(table, ids, arrival);
    }

    /**
     * The numbers a shard-mode get of {@code id} reports: its latest
     * write's; null when no document is found. A get that is not realtime
     * finds only a document the latest refresh made visible, and reports its
     * latest write too: the table keeps no row older than its latest commit,
     * so the row of the write that refresh saw may be gone, and the numbers
     * are always those of the row read with them.
     */
    static InfinoEngine.WrittenNumbers numbers(InfinoEngine.ShardReads shard, String id, boolean realtime) {
        if (!realtime && shard.written(id, false) == null) {
            return null;
        }
        return shard.written(id, true);
    }

    /**
     * Shard-mode documents of {@code ids}, by id, each with what its
     * shard's skeleton holds of its latest write ({@link #numbers}) and its
     * row ({@code docs}), read on the node holding the shard's primary. The
     * skeleton is read first, then the rows once every write it found is
     * recorded for the table ({@link InfinoEngine.ShardReads#awaitRecorded}),
     * so a row is never older than the numbers reported with it; the
     * skeleton is read again after, and a document a write reached in
     * between is read again, so the row is the one those numbers belong to.
     * Should writes keep landing through every try, the document answers
     * 503, which the client tries again, rather than a row and numbers that
     * may come from different writes. A document the skeleton does not hold
     * is missing, unless the skeleton is being rebuilt and cannot tell,
     * which answers 503.
     */
    static Map<String, Read> reads(
        InfinoEngine.ShardReads shard,
        Collection<String> ids,
        boolean realtime,
        Function<Collection<String>, Map<String, InfinoNative.Doc>> docs
    ) {
        Map<String, Read> out = new HashMap<>();
        // Null values stand for a document the skeleton does not hold.
        Map<String, InfinoEngine.WrittenNumbers> before = new LinkedHashMap<>();
        for (String id : ids) {
            before.put(id, numbers(shard, id, realtime));
        }
        for (int tries = 1; !before.isEmpty(); tries++) {
            List<String> found = new ArrayList<>();
            for (Map.Entry<String, InfinoEngine.WrittenNumbers> e : before.entrySet()) {
                if (e.getValue() != null) {
                    shard.awaitRecorded(e.getKey());
                    found.add(e.getKey());
                } else if (shard.knowsIds()) {
                    out.put(e.getKey(), new Read(null, null, null));
                } else {
                    out.put(e.getKey(), new Read(null, null, new InfinoNative.InfinoException(SKELETON_REBUILDING + e.getKey(), RestStatus.SERVICE_UNAVAILABLE)));
                }
            }
            Map<String, InfinoNative.Doc> rows = found.isEmpty() ? Map.of() : docs.apply(found);
            Map<String, InfinoEngine.WrittenNumbers> moved = new LinkedHashMap<>();
            for (String id : found) {
                InfinoEngine.WrittenNumbers after = numbers(shard, id, realtime);
                if (before.get(id).equals(after)) {
                    out.put(id, new Read(before.get(id), rows.get(id), null));
                } else if (tries == READ_TRIES) {
                    out.put(id, new Read(null, null, new InfinoNative.InfinoException(WRITES_KEEP_LANDING + id, RestStatus.SERVICE_UNAVAILABLE)));
                } else {
                    moved.put(id, after);
                }
            }
            before = moved;
        }
        return out;
    }

    /**
     * The conflict a get of {@code id} asking for {@code version} under
     * {@code type} meets, as a stock get's, when the document is at
     * {@code current}; null when there is none (or no version was asked).
     */
    static Exception versionConflict(ShardId shard, String id, VersionType type, long version, long current) {
        if (!type.isVersionConflictForReads(current, version)) {
            return null;
        }
        return new VersionConflictEngineException(shard, id, type.explainConflictForReads(current, version));
    }

    /** The first of {@code names} that {@code index} maps with {@code store: true}, or null when none is. */
    static String storedFieldAsked(IndexMetadata index, String[] names) {
        if (names == null || names.length == 0) {
            return null;
        }
        return InfinoSearchChecks.storedField(InfinoSearchChecks.properties(index.mapping()), Arrays.asList(names));
    }

    /**
     * The documents of {@code ids} the document-level rule lets the user
     * see, by id: one statement over the table with the rule as its
     * predicate, as of the table's {@code latest} commit when the node's own
     * view may trail another node's commits. An id the rule hides is absent,
     * as a missing document is.
     */
    static Map<String, InfinoNative.Doc> restrictedDocs(String table, Collection<String> ids, InfinoAccess access, boolean latest) {
        return InfinoNative.docs(table, ids, access.documentsWhere(InfinoNative.columns(table), table, System.currentTimeMillis()), latest);
    }

    /**
     * A document as a read sees it, with the sequence number it was written
     * under: in shard mode a write its shard has acknowledged and not yet
     * committed counts when {@code realtime}, as a stock get reads the
     * translog, and otherwise only what the latest refresh made visible; in
     * proxy mode an acknowledged write has committed to the table, and a
     * read sees it from any node ({@link #proxyDocs}).
     * Null when it is missing or deleted.
     */
    static InfinoNative.Doc docOf(IndexMetadata index, String table, String id, boolean realtime) {
        if (!InfinoPlugin.inShardMode(index.getSettings())) {
            return proxyDocs(index, table, List.of(id), InfinoAccess.NONE, System.nanoTime()).get(id);
        }
        return realtime ? InfinoEngine.currentDoc(table, id) : InfinoEngine.refreshedDoc(table, id);
    }

    /**
     * Proxy-mode documents of {@code ids} in {@code table}, by id, for a get
     * or multi-get, realtime or not, as {@code access} lets the user see
     * them: as of the writer's last commit. Proxy mode has no refresh to
     * wait for, as an acknowledged write has committed to the table. A node
     * other than the one writing the table reads its latest commit, since
     * its own view may trail that node's commits, and would miss a document
     * written moments ago or report the sequence number of a write before
     * the latest ({@link #proxyReadsEveryCommit}); so does a read through a
     * document rule (which the security plugin sends as not realtime). On
     * the hosted service a read inside the read window of a commit may be
     * answered from before it, the latest commit included, so a read of an
     * id this node committed within the window waits for the rest of it
     * (by throwing {@link InfinoReadWindow.NotYetVisible}), as does every
     * read just after this node took the table over, or on a node that does
     * not write it ({@link #proxyUntilVisible}). {@code arrival} is when the
     * read arrived: it need not see a commit made after.
     */
    static Map<String, InfinoNative.Doc> proxyDocs(IndexMetadata index, String table, Collection<String> ids, InfinoAccess access, long arrival) {
        InfinoReadWindow.require(proxyUntilVisible(index, table, ids, arrival, System.nanoTime()));
        boolean everyCommit = proxyReadsEveryCommit(index, table);
        if (access.restrictsDocuments()) {
            return restrictedDocs(table, ids, access, !everyCommit);
        }
        // Taken before the table is read, as a kept document may reach the table meanwhile.
        Map<String, InfinoNative.Doc> kept = keptDocs(index, table, ids);
        Map<String, InfinoNative.Doc> docs = InfinoEngine.committedDocs(table, ids, everyCommit);
        docs.putAll(kept);
        return docs;
    }

    /** The documents of {@code ids} this node keeps in memory for a full account ({@link InfinoKeptWrites}), by id. */
    private static Map<String, InfinoNative.Doc> keptDocs(IndexMetadata index, String table, Collection<String> ids) {
        ClusterService clusters = InfinoServices.clusterService();
        InfinoWriter writer = InfinoServices.writer();
        if (clusters == null || writer == null || !InfinoKeptWrites.keepsFor(index.getIndex().getName())) {
            return Map.of();
        }
        InfinoWriter.Writer writes = InfinoWriter.writer(clusters.state(), index.getIndex());
        return writes.here() ? writer.keptDocs(table, index.getIndex(), writes.allocation(), ids) : Map.of();
    }

    /**
     * Nanoseconds from {@code now} until a proxy-mode read of {@code ids} in
     * {@code index}'s {@code table}, which arrived at {@code arrival}, sees
     * every commit acknowledged before it on the hosted service: this node's
     * latest commit of any of the ids made by then
     * ({@link InfinoReadWindow#untilVisible}), and any commit another node
     * made ({@link InfinoEngine#untilOthersVisible}); zero or less when it
     * does already, or the read window does not apply.
     */
    static long proxyUntilVisible(IndexMetadata index, String table, Collection<String> ids, long arrival, long now) {
        if (!InfinoReadWindow.active()) {
            return 0;
        }
        return Math.max(
            InfinoReadWindow.untilVisible(table, ids, arrival, now),
            InfinoEngine.untilOthersVisible(new ShardId(index.getIndex(), 0), arrival, now)
        );
    }

    /**
     * Whether this node's own connection has read every commit to
     * proxy-mode {@code index}'s {@code table}, so a realtime read may go
     * through it: only on the node holding the index's active primary, which
     * writes the table, once it has committed to it as that copy
     * ({@link InfinoWriter#caughtUp}). Every other node may answer from the
     * commit before the writer's last for up to the engine's staleness
     * window, so its realtime reads read the table's latest commit.
     */
    static boolean proxyReadsEveryCommit(IndexMetadata index, String table) {
        ClusterService clusters = InfinoServices.clusterService();
        InfinoWriter writer = InfinoServices.writer();
        if (clusters == null || writer == null) {
            return false;
        }
        ClusterState state = clusters.state();
        return Objects.equals(state.nodes().getLocalNodeId(), InfinoBulkActionFilter.writerNode(state, index.getIndex()))
            && writer.caughtUp(table, InfinoBulkActionFilter.writerAllocation(state, index.getIndex()));
    }

    /** Refresh the shard behind {@code table} before a get that asks for it; proxy mode has nothing to refresh. */
    static void refresh(IndexMetadata index, String table) {
        if (InfinoPlugin.inShardMode(index.getSettings())) {
            InfinoEngine.refreshFor(table, "refresh_flag_get");
        }
    }

    /** The Infino-backed index a request names, directly or through an alias; null when it names something else. */
    static IndexMetadata infinoIndex(ClusterState state, IndexNameExpressionResolver resolver, String name) {
        String concrete = name;
        if (resolver != null) {
            try {
                String[] names = resolver.concreteIndexNames(state, IndicesOptions.strictSingleIndexNoExpandForbidClosed(), name);
                if (names.length == 1) {
                    concrete = names[0];
                }
            } catch (Exception e) {
                return null; // a missing index is reported the usual way
            }
        }
        IndexMetadata md = state.metadata().index(concrete);
        return md != null && md.getSettings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false) ? md : null;
    }

    /**
     * The routing value a found shard-mode document was written with, which
     * a stock get reports as {@code _routing} and the document was read with;
     * null when it was written with none, when it was not found, or in proxy
     * mode, which routes nothing.
     */
    static String routingOf(IndexMetadata index, InfinoNative.Doc doc) {
        return doc == null || !InfinoPlugin.inShardMode(index.getSettings()) ? null : doc.routing();
    }

    /**
     * The paths of the fields the mapper ignored in a found document, which a
     * stock get reports as {@code _ignored}: a realtime shard-mode read sees
     * a pending write's; a proxy-mode read off the writer reads the table's
     * latest commit, as its document is read ({@link #proxyDocs}); none when
     * it was not found or ignored none.
     */
    static List<String> ignoredOf(IndexMetadata index, String table, String id, InfinoNative.Doc doc, boolean realtime) {
        if (doc == null) {
            return List.of();
        }
        if (InfinoPlugin.inShardMode(index.getSettings())) {
            return realtime ? InfinoEngine.currentIgnored(table, id) : InfinoNative.ignoredOf(table, id);
        }
        return proxyIgnoredOf(index, table, List.of(id)).getOrDefault(id, List.of());
    }

    /** The ignored fields of proxy-mode {@code ids} in {@code index}'s {@code table}, by id, read as {@link #proxyDocs} reads their documents. */
    static Map<String, List<String>> proxyIgnoredOf(IndexMetadata index, String table, Collection<String> ids) {
        return InfinoNative.ignoredOf(table, ids, !proxyReadsEveryCommit(index, table));
    }

    /**
     * A get result from the table's document (null when it is missing): its
     * source as the user may see it (the read reported to the audit log when
     * it watches the index), with the request's source filter applied, the
     * version, sequence number and primary term {@code written} has of a
     * shard-mode document, as its shard reports them (null in proxy mode,
     * where the document carries the sequence number and version the table
     * stored with it, at the primary term of {@link InfinoDocumentVersion}),
     * {@code routing} (null for none) as its {@code _routing}, and
     * {@code ignored} (empty for none) as its {@code _ignored}.
     */
    static GetResult result(
        String index,
        String id,
        InfinoNative.Doc doc,
        InfinoEngine.WrittenNumbers written,
        InfinoAccess access,
        InfinoMappingSource stored,
        FetchSourceContext fetch,
        String routing,
        List<String> ignored
    ) {
        String source = doc == null ? null : access.read(id, doc.source());
        boolean exists = source != null && !source.isEmpty();
        BytesReference bytes = null;
        if (exists && (fetch == null || fetch.fetchSource())) {
            bytes = stored.shown(source, fetch);
        }
        Map<String, DocumentField> meta = new HashMap<>();
        if (exists && routing != null) {
            meta.put(RoutingFieldMapper.NAME, new DocumentField(RoutingFieldMapper.NAME, List.of(routing)));
        }
        if (exists && !ignored.isEmpty()) {
            meta.put(IgnoredFieldMapper.NAME, new DocumentField(IgnoredFieldMapper.NAME, new ArrayList<>(ignored)));
        }
        if (!exists) {
            return new GetResult(index, id, SequenceNumbers.UNASSIGNED_SEQ_NO, SequenceNumbers.UNASSIGNED_PRIMARY_TERM, Versions.NOT_FOUND, false, null, Map.of(), meta);
        }
        return new GetResult(
            index,
            id,
            written != null ? written.seqNo() : doc.seq(),
            written != null ? written.primaryTerm() : InfinoDocumentVersion.PRIMARY_TERM,
            written != null ? written.version() : doc.version(),
            true,
            bytes,
            Map.of(),
            meta
        );
    }
}
