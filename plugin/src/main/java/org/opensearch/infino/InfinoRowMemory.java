/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.infino;

import org.opensearch.common.lease.Releasable;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.indices.breaker.CircuitBreakerStats;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The heap taken by the rows one search reads to compute aggregations from,
 * charged to the node's request breaker as stock charges an aggregation's
 * buckets, until it is released or the search ends. When the breaker has no
 * room the rows are not read, and SQL statements answer instead.
 */
final class InfinoRowMemory implements Releasable {
    /** About the most heap the rows one search keeps for its aggregations over several tables may take. */
    static final long MAX_KEPT_BYTES = 8L * InfinoAggregationProcessor.MAX_WALKED_BYTES;

    /** About the heap bytes of a row's map, of each value in it, and of a string value beside its characters. */
    static final int ROW_BYTES = 128;
    static final int VALUE_BYTES = 64;
    static final int STRING_BYTES = 24;

    /** The highest character Java stores in one byte; a string with any higher one stores every character in two. */
    private static final char LAST_ONE_BYTE_CHAR = 0xFF;

    private final CircuitBreakerService breakers = InfinoServices.breakers();
    private final CircuitBreaker breaker = breakers.getBreaker(CircuitBreaker.REQUEST);
    private final AtomicLong charged = new AtomicLong();
    private final AtomicLong kept = new AtomicLong();

    /** Charges {@code bytes} (gives them back when negative); false, charging nothing, when the breaker has no room. */
    boolean charge(long bytes) {
        if (bytes > 0) {
            if (!hasRoom(bytes)) {
                return false;
            }
            try {
                breaker.addEstimateBytesAndMaybeBreak(bytes, "<infino_aggregation_rows>");
            } catch (CircuitBreakingException e) {
                return false;
            }
        } else {
            breaker.addWithoutBreaking(bytes);
        }
        charged.addAndGet(bytes);
        return true;
    }

    /**
     * Whether the request breaker and the parent breaker over all of them have {@code bytes} free. A breaker counts
     * each charge it refuses as a trip, and a search answered by statements instead should count none.
     */
    private boolean hasRoom(long bytes) {
        for (CircuitBreakerStats s : breakers.stats().getAllStats()) {
            boolean charged = CircuitBreaker.REQUEST.equals(s.getName()) || CircuitBreaker.PARENT.equals(s.getName());
            if (charged && s.getLimit() >= 0 && (s.getEstimated() + bytes) * s.getOverhead() > s.getLimit()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Counts {@code bytes} toward {@link #MAX_KEPT_BYTES} before they are read. False, counting nothing, when they pass
     * it; with {@code force} they are counted all the same, and the answer is true.
     */
    boolean reserve(long bytes, boolean force) {
        if (kept.addAndGet(bytes) > MAX_KEPT_BYTES && !force) {
            kept.addAndGet(-bytes);
            return false;
        }
        return true;
    }

    /** Corrects what is reserved by {@code delta}, negative to give some back, and never refuses; whether the total is within {@link #MAX_KEPT_BYTES}. */
    boolean settle(long delta) {
        return kept.addAndGet(delta) <= MAX_KEPT_BYTES;
    }

    /** Gives back the memory of {@code rows}, which were kept; skips nulls. */
    void release(Iterable<InfinoAggregationProcessor.KeptRows> rows) {
        for (InfinoAggregationProcessor.KeptRows k : rows) {
            if (k != null) {
                charge(-k.bytes());
                settle(-k.bytes());
            }
        }
    }

    /** Gives back all that is still charged. */
    @Override
    public void close() {
        breaker.addWithoutBreaking(-charged.getAndSet(0));
    }

    /** About the heap {@code rows} take, a list's values counted one by one. */
    static long bytesOf(Iterable<Map<String, Object>> rows) {
        long bytes = 0;
        for (Map<String, Object> row : rows) {
            bytes += ROW_BYTES;
            for (Object value : row.values()) {
                if (value instanceof Iterable<?> several) {
                    bytes += VALUE_BYTES;
                    for (Object one : several) {
                        bytes += bytesOfValue(one);
                    }
                } else {
                    bytes += bytesOfValue(value);
                }
            }
        }
        return bytes;
    }

    private static long bytesOfValue(Object value) {
        return VALUE_BYTES + (value instanceof String text ? STRING_BYTES + charBytes(text) : 0);
    }

    private static long charBytes(String text) {
        for (int i = 0; i < text.length(); i++) {
            if (text.charAt(i) > LAST_ONE_BYTE_CHAR) {
                return 2L * text.length();
            }
        }
        return text.length();
    }
}
