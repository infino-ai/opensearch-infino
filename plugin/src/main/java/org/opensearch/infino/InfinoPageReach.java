/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.cache.Cache;
import org.opensearch.common.cache.CacheBuilder;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.Index;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.infino.InfinoSearch.Plan;
import org.opensearch.infino.InfinoSearch.SortSpec;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.SortOrder;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.Function;

/**
 * Which tables of a search over several can still put a row on its page,
 * sorted first by a number or a date. Once the tables read fill the page, one
 * whose statistics show no row at or before the page's last place is counted
 * and not read. Safe for the search's threads to share.
 */
final class InfinoPageReach {
    /** The first sort value of a page read of a table, and whether the page held every row its query kept. */
    private record Seen(long first, boolean whole) {}

    /**
     * The last page read of a table, by table and sort. It only decides which
     * tables are read and when, so one gone stale costs time and no row.
     */
    private static final Cache<String, Seen> SEEN = CacheBuilder.<String, Seen>builder()
        .setExpireAfterAccess(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    private final FieldSortBuilder sort;
    private final boolean desc;
    private final boolean exactTotal;
    /** Whether the total is counted only up to a limit. */
    private final boolean limitedTotal;
    /** How many rows the page reaches. */
    private final int reach;
    private final Comparator<Long> bestFirst;
    /** The first sort values of the best rows read so far, at most {@link #reach}, the worst at the head. */
    private final PriorityQueue<Long> best;

    private InfinoPageReach(FieldSortBuilder sort, int reach, boolean exactTotal, boolean limitedTotal) {
        this.sort = sort;
        this.desc = sort.order() == SortOrder.DESC;
        this.reach = reach;
        this.exactTotal = exactTotal;
        this.limitedTotal = limitedTotal;
        this.bestFirst = desc ? Comparator.reverseOrder() : Comparator.naturalOrder();
        this.best = new PriorityQueue<>(bestFirst.reversed());
    }

    /** The reach of {@code source}'s page; null when it needs every table's rows whatever their first sort value. */
    static InfinoPageReach of(SearchSourceBuilder source) {
        int size = source.size() < 0 ? InfinoSearch.DEFAULT_SIZE : source.size();
        if (size == 0
            || source.trackScores()
            || source.collapse() != null
            || !InfinoSearch.builders(source).isEmpty()
            || source.sorts() == null
            || source.sorts().isEmpty()
            || InfinoSearch.sortsByDocFirst(source)
            || !(source.sorts().get(0) instanceof FieldSortBuilder sort)) {
            return null;
        }
        return new InfinoPageReach(sort, Math.max(0, source.from()) + size, InfinoSearch.trackTotal(source), InfinoSearch.countCap(source) != Long.MAX_VALUE);
    }

    /** {@code indices} with those whose rows lead the page first, and before them those no page was read of. */
    List<Index> inReadingOrder(List<Index> indices, Function<Index, String> tableOf) {
        record Read(Index index, Long first) {}
        List<Read> reads = new ArrayList<>(indices.size());
        for (Index index : indices) {
            Seen seen = SEEN.get(key(tableOf.apply(index)));
            reads.add(new Read(index, seen == null ? null : seen.first()));
        }
        reads.sort(Comparator.comparing(Read::first, Comparator.nullsFirst(bestFirst)));
        return reads.stream().map(Read::index).toList();
    }

    /**
     * Whether {@code plan}'s table is better counted than read: its statistics
     * prove that none of its rows can be on the page, and the page would not
     * count them on its way ({@link #isItsOwnTotal}).
     */
    boolean rulesOut(Plan plan) {
        Long last = last();
        SortSpec sort = plan.sorts().isEmpty() ? null : plan.sorts().get(0);
        if (last == null || sort == null || !readsColumn(sort)) {
            return false;
        }
        String reaching = reaching(sort, last, plan.nowMillis());
        return reaching != null && !isItsOwnTotal(plan) && !InfinoNative.mayMatch(plan.table(), reaching);
    }

    /** Whether the page likely holds every row the query keeps of the table, and counting them takes a statement, which costs more than reading it. */
    private boolean isItsOwnTotal(Plan plan) {
        boolean everyRow = plan.query().principal() == null && plan.query().where().equals(InfinoQueryTranslator.ALL) && plan.postWhere() == null;
        if (!exactTotal || everyRow) {
            // No total to count, or one the engine keeps.
            return false;
        }
        Seen seen = SEEN.get(key(plan.table()));
        return seen != null && seen.whole() && !countsWithNoStatement(plan);
    }

    /** Whether {@link InfinoSearch#count} counts the total without a statement: up to a limit, only what an index counts alone. */
    private boolean countsWithNoStatement(Plan plan) {
        if (plan.postWhere() != null) {
            return false;
        }
        return limitedTotal ? InfinoAggregationProcessor.countWithNoStatement(plan) != null : InfinoAggregationProcessor.asksTable(plan);
    }

    /** Counts the rows of a page read of {@code plan}'s table, in its order. */
    void add(Plan plan, List<SearchHit> hits) {
        if (hits.isEmpty() || plan.sorts().isEmpty() || !readsColumn(plan.sorts().get(0))) {
            return;
        }
        List<Long> values = new ArrayList<>(hits.size());
        for (SearchHit hit : hits) {
            Object value = hit.getSortValues()[0];
            if (!(value instanceof Long || value instanceof Integer)) {
                return;
            }
            values.add(((Number) value).longValue());
        }
        SEEN.put(key(plan.table()), new Seen(values.get(0), values.size() < reach));
        synchronized (best) {
            for (Long value : values) {
                if (best.size() == reach) {
                    if (bestFirst.compare(value, best.peek()) >= 0) {
                        return;
                    }
                    best.poll();
                }
                best.add(value);
            }
        }
    }

    /** The first sort value of the page's last place so far; null while the rows read do not fill it. */
    private Long last() {
        synchronized (best) {
            return best.size() < reach ? null : best.peek();
        }
    }

    /** Whether {@code sort} orders by a column of whole numbers or dates itself. */
    private static boolean readsColumn(SortSpec sort) {
        return (sort.type() == SqlType.INT || sort.type() == SqlType.DATE) && sort.expr().equals(InfinoQueryTranslator.quoteIdent(sort.name()));
    }

    /** The condition every row at or before {@code last} holds; null when any row may be. */
    private String reaching(SortSpec sort, long last, long now) {
        // A row without the value is merged by the value standing in for it.
        long missing = ((Number) sort.orStandIn(null)).longValue();
        boolean missingReaches = bestFirst.compare(missing, last) <= 0;
        if (missingReaches && !sort.nullsFirst()) {
            return null;
        }
        // A date's hit holds whole milliseconds, so a later part of the same millisecond ties with it.
        boolean within = !desc && sort.type() == SqlType.DATE;
        if (within && last == Long.MAX_VALUE) {
            return null;
        }
        String literal = InfinoQueryTranslator.literalForType(sort.type(), within ? last + 1 : last, now);
        if (literal == null) {
            return null;
        }
        String reaches = sort.expr() + (desc ? " >= " : within ? " < " : " <= ") + literal;
        return missingReaches ? "(" + reaches + " OR " + sort.expr() + " IS NULL)" : reaches;
    }

    private String key(String table) {
        return table + "\u0000" + sort.getFieldName() + "\u0000" + desc + "\u0000" + sort.missing();
    }
}
