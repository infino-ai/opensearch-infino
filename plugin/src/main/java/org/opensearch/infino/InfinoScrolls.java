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
import java.util.Arrays;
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
        /** For each index, where its cursor stands and what was handed out there ({@link #once}). */
        volatile Map<String, Tie> ties = Map.of();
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
     * The sort values an index's cursor stands at, as the client is handed
     * them, and the ids of the documents handed out from that index with
     * those values.
     */
    record Tie(Object[] values, Set<String> ids) {}

    /**
     * The hits of a page of {@code scroll} that it has not handed out
     * already, recording those it hands out now.
     *
     * <p>A scroll pages after its cursor in the order a search with its sorts
     * reads (ties by the engine's row id, the order the rows were written in,
     * as stock orders tied documents by their place in the index), so a page
     * and a search order tied documents alike. An update writes a document
     * again as a new row with a greater row id, so a document handed out and
     * then updated sorts after the cursor again when it ties with the
     * cursor's sort values: Arkime's hunts tag each session they match while
     * scrolling over them, and a stock scroll, reading a point in time, hands
     * each document out once. Such a document is dropped here. It can come
     * back only while it ties with its index's cursor, since a document
     * sorted strictly before the cursor stays before it, so what is kept is
     * the ids handed out at each index's current sort values, not every id
     * the scroll handed out.
     *
     * <p>A scroll paged by the document id alone hands out no sort values
     * and no ties: every hit is kept.
     */
    static SearchHit[] once(Scroll scroll, SearchHit[] hits) {
        int n = scroll.sortValues;
        if (n == 0) {
            return hits;
        }
        Map<String, Tie> ties = new HashMap<>(scroll.ties);
        List<SearchHit> kept = new ArrayList<>(hits.length);
        for (SearchHit h : hits) {
            Object[] all = h.getSortValues();
            Object[] values = Arrays.copyOf(all, Math.min(n, all.length));
            Tie tie = ties.get(h.getIndex());
            boolean tied = tie != null && Arrays.equals(tie.values(), values);
            if (tied && tie.ids().contains(h.getId())) {
                continue;
            }
            if (!tied) {
                tie = new Tie(values, new HashSet<>());
                ties.put(h.getIndex(), tie);
            }
            tie.ids().add(h.getId());
            kept.add(h);
        }
        scroll.ties = ties;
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
