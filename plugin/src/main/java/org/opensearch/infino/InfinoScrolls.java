/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.TotalHits;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.ResourceNotFoundException;
import org.opensearch.common.UUIDs;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The scrolls open on this node. A scroll over Infino-backed indices is a
 * keyset cursor, not a held reader: the first page runs as a sorted search
 * (the request's sorts, the id last; the id alone when it names none) and
 * each later page is the same search after the last sort values handed out
 * for each index, so no page is scanned twice and nothing is pinned. What a
 * scroll keeps is the request as its pages run (query, sorts, fields,
 * size), the cursor per index, the total of the first page (repeated on
 * every page, as a stock scroll does), what the user may see of each index
 * as evaluated when it opened, and who opened it: a scroll is continued
 * only by that user, as the security plugin binds a stock scroll to its
 * user.
 *
 * <p>A scroll expires when its keep-alive passes without a page; a sweep
 * drops expired ones, and a node holds at most {@link #MAX_OPEN} at once.
 */
final class InfinoScrolls {
    private static final Logger log = InfinoLog.getLogger(InfinoScrolls.class);
    /** Scroll ids the node issues start with this, so another node's or OpenSearch's own are left alone. */
    static final String ID_PREFIX = "infino_";
    /** Scrolls a node holds at once: OpenSearch's own default for open scroll contexts. */
    static final int MAX_OPEN = 500;
    /** How often expired scrolls are dropped. */
    private static final TimeValue SWEEP_INTERVAL = TimeValue.timeValueSeconds(30);
    /** Keep-alive when a request names none, as OpenSearch's own default. */
    static final TimeValue DEFAULT_KEEP_ALIVE = TimeValue.timeValueMinutes(5);
    /** The id a clear request names to close every scroll. */
    static final String ALL = "_all";
    /**
     * Ids of documents handed out that a scroll keeps at most (see
     * {@link #once}): about a hundred megabytes, enough for a scroll over a
     * million documents.
     */
    static final int MAX_HANDED_OUT_IDS = 1_000_000;

    private InfinoScrolls() {}

    /**
     * One open scroll. {@code after} is the cursor per index: the sort values
     * of the last hit handed out from it. {@code sortValues} is how many sort
     * values each hit hands the client (see {@link InfinoSearch#requestedSortValues}).
     */
    static final class Scroll {
        final String id;
        final String principal;
        final List<Index> indices;
        final SearchSourceBuilder source;
        final Map<Index, InfinoAccess> access;
        final TotalHits total;
        final int sortValues;
        volatile Map<Index, Object[]> after;
        /** For each index, the ids of the documents handed out from it ({@link #once}); guarded by the scroll. */
        private final Map<String, Set<String>> handedOut = new HashMap<>();
        /** How many ids {@link #handedOut} holds over every index. */
        private int handedOutIds;
        /** Whether the scroll has handed out a document past its cap and said so. */
        private boolean pastCap;
        volatile long expiresAtMillis;

        Scroll(
            String id,
            String principal,
            List<Index> indices,
            SearchSourceBuilder source,
            Map<Index, InfinoAccess> access,
            TotalHits total,
            int sortValues,
            Map<Index, Object[]> after,
            long expiresAtMillis
        ) {
            this.id = id;
            this.principal = principal;
            this.indices = indices;
            this.source = source;
            this.access = access;
            this.total = total;
            this.sortValues = sortValues;
            this.after = after;
            this.expiresAtMillis = expiresAtMillis;
        }
    }

    /**
     * The hits of a page of {@code scroll} that it has not handed out
     * already, recording those it hands out now.
     *
     * <p>A scroll pages after its cursor in the order a search with its sorts
     * reads (ties by the engine's row id, the order the rows were written in,
     * as stock orders tied documents by their place in the index). An update
     * writes a document again as a new row, with a greater row id and its new
     * sort values. So a document handed out and then updated sorts after the
     * cursor again when its sort values tie with the cursor's (a client that
     * tags each document a scroll hands it, as an application's test suite
     * does) or when the update moves them past the cursor. A stock scroll
     * reads the point in time it opened at and hands each document out once.
     *
     * <p>So the scroll keeps, per index, the id of every document it handed
     * out, and drops a hit whose id it holds. In proxy mode this node is the
     * coordinator: the hits a page returns are the hits the client gets, so
     * the ids kept are exactly those handed out. A document updated before
     * its page is read is still handed out at its new version, where stock
     * hands out the version at the point in time the scroll opened.
     *
     * <p>Cost: stock's point in time costs nothing per hit; here the ids grow
     * with the hits handed out (about a hundred bytes each) and are freed
     * when the scroll is cleared or expires. Past {@link #MAX_HANDED_OUT_IDS}
     * a scroll records no more ids and logs a warning, so a document it
     * hands out after that may come back if an update writes it past the
     * cursor.
     *
     * <p>A scroll paged by the document id alone resumes after an id and
     * never meets one again, so it keeps none and every hit is kept.
     */
    static SearchHit[] once(Scroll scroll, SearchHit[] hits, List<String> ids) {
        return once(scroll, hits, ids, MAX_HANDED_OUT_IDS);
    }

    /**
     * {@link #once(Scroll, SearchHit[], List)} recording at most
     * {@code maxIds} ids. {@code ids} are the ids of {@code hits} in order:
     * a hit under {@code stored_fields: _none_} carries none of its own.
     */
    static SearchHit[] once(Scroll scroll, SearchHit[] hits, List<String> ids, int maxIds) {
        if (scroll.sortValues == 0) {
            return hits;
        }
        List<SearchHit> kept = new ArrayList<>(hits.length);
        synchronized (scroll) {
            for (int i = 0; i < hits.length; i++) {
                SearchHit h = hits[i];
                String id = ids.get(i);
                Set<String> handed = scroll.handedOut.computeIfAbsent(h.getIndex(), index -> new HashSet<>());
                if (handed.contains(id)) {
                    continue;
                }
                if (scroll.handedOutIds < maxIds) {
                    handed.add(id);
                    scroll.handedOutIds++;
                } else if (!scroll.pastCap) {
                    scroll.pastCap = true;
                    log.warn(
                        "[infino] scroll {} handed out more than {} documents and keeps no more of their ids: a document updated past its cursor may be handed out again",
                        scroll.id,
                        maxIds
                    );
                }
                kept.add(h);
            }
        }
        return kept.size() == hits.length ? hits : kept.toArray(new SearchHit[0]);
    }

    /** How many sort values the hits of a scroll OpenSearch serves over default-mode indices hand the client, until it expires. */
    private record HandedOut(int sortValues, long expiresAtMillis) {}

    private static final Map<String, Scroll> OPEN = new ConcurrentHashMap<>();
    /** By the scroll ids OpenSearch issued for scrolls over default-mode indices (see {@link #handsOut}). */
    private static final Map<String, HandedOut> HANDED_OUT = new ConcurrentHashMap<>();
    private static volatile Scheduler.Cancellable sweep;

    /** Start the sweep of expired scrolls; once per node. */
    static synchronized void start(ThreadPool threadPool) {
        if (sweep == null && threadPool != null) {
            sweep = threadPool.scheduleWithFixedDelay(InfinoScrolls::dropExpired, SWEEP_INTERVAL, ThreadPool.Names.GENERIC);
        }
    }

    static synchronized void stop() {
        if (sweep != null) {
            sweep.cancel();
            sweep = null;
        }
        OPEN.clear();
        HANDED_OUT.clear();
    }

    /** Whether an id is one of this node's. */
    static boolean owns(String scrollId) {
        return scrollId != null && scrollId.startsWith(ID_PREFIX);
    }

    /** An id for a scroll about to open; refused when the node holds its limit. */
    static String newId() {
        dropExpired();
        if (OPEN.size() >= MAX_OPEN) {
            throw new IllegalArgumentException("[infino] this node holds " + MAX_OPEN + " open scrolls; clear some before opening another");
        }
        return ID_PREFIX + UUIDs.base64UUID();
    }

    /** Register a scroll under the id {@link #newId} gave, after its first page ran. */
    static Scroll register(
        String id,
        String principal,
        List<Index> indices,
        SearchSourceBuilder source,
        Map<Index, InfinoAccess> access,
        TotalHits total,
        int sortValues,
        Map<Index, Object[]> after,
        TimeValue keepAlive
    ) {
        Scroll scroll = new Scroll(id, principal, indices, source, access, total, sortValues, after, expiry(keepAlive));
        OPEN.put(id, scroll);
        return scroll;
    }

    /**
     * Record that the hits of the scroll OpenSearch issued {@code scrollId}
     * for, over default-mode indices, hand the client {@code sortValues} sort
     * values: its shards' hits carry the id their tables break ties on after
     * them. Kept until the scroll's keep-alive passes; each page renews it.
     */
    static void handsOut(String scrollId, int sortValues, TimeValue keepAlive) {
        if (scrollId != null) {
            HANDED_OUT.put(scrollId, new HandedOut(sortValues, expiry(keepAlive)));
        }
    }

    /** How many sort values the hits of the scroll {@code scrollId} hand the client ({@link #handsOut}); null for one not recorded. */
    static Integer handedOut(String scrollId) {
        HandedOut kept = scrollId == null ? null : HANDED_OUT.get(scrollId);
        return kept == null ? null : kept.sortValues();
    }

    /** Forget what {@link #handsOut} recorded for the scrolls named (every one for {@link #ALL}). */
    static void forgetHandedOut(Collection<String> scrollIds) {
        for (String id : scrollIds) {
            if (ALL.equals(id)) {
                HANDED_OUT.clear();
                return;
            }
            HANDED_OUT.remove(id);
        }
    }

    /**
     * The scroll an id names, for {@code principal}, its keep-alive extended
     * by {@code keepAlive}; an unknown or expired id is reported as OpenSearch
     * reports a missing search context, another user's as forbidden.
     */
    static Scroll next(String id, String principal, TimeValue keepAlive) {
        Scroll scroll = OPEN.get(id);
        if (scroll == null || scroll.expiresAtMillis < System.currentTimeMillis()) {
            OPEN.remove(id);
            throw new ResourceNotFoundException("[infino] scroll [" + id + "] is unknown or has expired");
        }
        if (!scroll.principal.equals(principal)) {
            throw new OpenSearchSecurityException("[infino] scroll [" + id + "] was opened by another user", RestStatus.FORBIDDEN);
        }
        scroll.expiresAtMillis = expiry(keepAlive);
        return scroll;
    }

    /** Close the scrolls named (every one of this node's for {@link #ALL}); the number closed. */
    static int close(Collection<String> ids) {
        int freed = 0;
        for (String id : ids) {
            if (ALL.equals(id)) {
                freed += OPEN.size();
                OPEN.clear();
                continue;
            }
            if (OPEN.remove(id) != null) {
                freed++;
            }
        }
        return freed;
    }

    static int openCount() {
        return OPEN.size();
    }

    private static long expiry(TimeValue keepAlive) {
        return System.currentTimeMillis() + (keepAlive == null ? DEFAULT_KEEP_ALIVE : keepAlive).millis();
    }

    private static void dropExpired() {
        long now = System.currentTimeMillis();
        List<String> expired = new ArrayList<>();
        for (Scroll s : OPEN.values()) {
            if (s.expiresAtMillis < now) {
                expired.add(s.id);
            }
        }
        for (String id : expired) {
            OPEN.remove(id);
        }
        if (!expired.isEmpty()) {
            log.debug("[infino] dropped {} expired scroll(s)", expired.size());
        }
        HANDED_OUT.values().removeIf(kept -> kept.expiresAtMillis() < now);
    }
}
