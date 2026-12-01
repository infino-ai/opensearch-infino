/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.ToLongFunction;

/**
 * What a read by id needs of the hosted service's read window
 * ({@link InfinoPlugin#PLATFORM_READ_WINDOW}): for up to the window after a
 * commit, a read may be answered from a snapshot taken before it. A read of
 * a document the table holds must therefore not reach the table inside the
 * window of a commit that wrote that document. Default mode keeps what its
 * commits wrote in memory for the window, up to a bound past which a commit
 * waits the window out instead, and reads it from there
 * ({@link InfinoEngine}); proxy mode records which ids each of this node's
 * appends and deletes wrote ({@link #committed}), and a get of one of them
 * waits for the rest of the window. A wait holds no thread: the read is
 * stopped with {@link NotYetVisible} and run again once the window has
 * passed ({@link InfinoServices#forkAfter}). With the node's own storage
 * every read sees every commit, and nothing is recorded or waited for.
 */
final class InfinoReadWindow {

    private InfinoReadWindow() {}

    /** The ids each of this node's proxy-mode commits wrote or deleted, by table, for the read window after it. */
    private static final Map<String, Recent<Set<String>>> COMMITTED = new ConcurrentHashMap<>();

    /** Whether the tables are on the hosted service with a read window: only then may a read trail a commit. */
    static boolean active() {
        return InfinoNative.hosted() && InfinoNative.readWindowNanos() > 0;
    }

    /** The read window, in nanoseconds. */
    static long window() {
        return InfinoNative.readWindowNanos();
    }

    /**
     * Record that a commit of this node to {@code table} has just written or
     * deleted {@code ids}, before the writes are acknowledged; nothing when
     * the read window does not apply.
     */
    static void committed(String table, Set<String> ids) {
        if (active() && !ids.isEmpty()) {
            COMMITTED.computeIfAbsent(table, t -> new Recent<>()).addNow(ids, window());
        }
    }

    /** Record that a commit to {@code table} at {@code at} ({@link System#nanoTime}) wrote or deleted {@code ids}. */
    static void committed(String table, Set<String> ids, long at) {
        COMMITTED.computeIfAbsent(table, t -> new Recent<>()).add(at, ids, window());
    }

    /**
     * Nanoseconds from {@code now} until every read of {@code table} sees
     * this node's latest commit, made no later than {@code upTo}, that wrote
     * or deleted any of {@code ids}; zero or less when none needs waiting
     * for. A commit after {@code upTo} (when a get arrived) is one the get
     * need not see, so a get waits once at most.
     */
    static long untilVisible(String table, Collection<String> ids, long upTo, long now) {
        Recent<Set<String>> recent = COMMITTED.get(table);
        if (recent == null || ids.isEmpty()) {
            return 0;
        }
        long window = window();
        Long at = recent.newest(now, window, (when, wrote) -> when - upTo <= 0 && ids.stream().anyMatch(wrote::contains) ? when : null);
        return at == null ? 0 : at + window - now;
    }

    /** Forget what was recorded for {@code table}, which no longer exists. */
    static void dropped(String table) {
        COMMITTED.remove(table);
    }

    /**
     * Stop a read that would reach the table before it may: {@code left}
     * nanoseconds remain of the window it waits out.
     */
    static void require(long left) {
        if (left > 0) {
            throw new NotYetVisible(left);
        }
    }

    /**
     * Thrown to stop a read that would reach the table inside the read
     * window of a commit it must see: the read is run again after
     * {@code nanos}, on a scheduled task, rather than sleeping on its thread.
     */
    static final class NotYetVisible extends RuntimeException {
        final long nanos;

        NotYetVisible(long nanos) {
            super("[infino] a read waits " + nanos + " ns for a commit to become visible", null, false, false);
            this.nanos = nanos;
        }
    }

    /**
     * The commits made within the read window, oldest first, each with what
     * it {@code carried}; a commit is dropped once the window has passed
     * since it. What each carries is weighed ({@code weigh}), so the kept
     * total can be capped ({@link #addNow(Object, long, long)}).
     */
    static final class Recent<T> {
        private record Commit<T>(long at, T carried, long weight) {}

        private final ArrayDeque<Commit<T>> commits = new ArrayDeque<>();
        private final ToLongFunction<T> weigh;
        /** The total weight of {@link #commits}. */
        private long weight = 0;

        /** Commits whose carried values weigh nothing: nothing caps them. */
        Recent() {
            this(t -> 0L);
        }

        Recent(ToLongFunction<T> weigh) {
            this.weigh = weigh;
        }

        /**
         * Add a commit made just now, dropping those whose {@code window} has
         * passed. The time is read under the lock, so the commits stay in
         * the order of their times however many threads add them.
         */
        synchronized void addNow(T carried, long window) {
            add(System.nanoTime(), carried, window);
        }

        /**
         * {@link #addNow(Object, long)}, unless the commits kept would then
         * weigh more than {@code cap}: then nothing is added, and false is
         * returned for the caller to wait the window out instead.
         */
        synchronized boolean addNow(T carried, long window, long cap) {
            long now = System.nanoTime();
            prune(now, window);
            long w = weigh.applyAsLong(carried);
            if (weight + w > cap) {
                return false;
            }
            commits.addLast(new Commit<>(now, carried, w));
            weight += w;
            return true;
        }

        /** Add a commit made at {@code at}, no earlier than any added before, dropping those whose {@code window} has passed by then. */
        synchronized void add(long at, T carried, long window) {
            prune(at, window);
            long w = weigh.applyAsLong(carried);
            commits.addLast(new Commit<>(at, carried, w));
            weight += w;
        }

        /**
         * The first non-null answer of {@code match} (given each commit's time
         * and what it carried), newest commit first, over the commits still
         * inside their {@code window} at {@code now}; null when none answers.
         */
        synchronized <R> R newest(long now, long window, BiFunction<Long, T, R> match) {
            prune(now, window);
            for (Iterator<Commit<T>> it = commits.descendingIterator(); it.hasNext();) {
                Commit<T> c = it.next();
                R r = match.apply(c.at(), c.carried());
                if (r != null) {
                    return r;
                }
            }
            return null;
        }

        /**
         * Drop the commits whose {@code window} has passed at {@code now}:
         * nanoseconds until the oldest left is dropped, or -1 when none is
         * left.
         */
        synchronized long dropExpired(long now, long window) {
            prune(now, window);
            Commit<T> oldest = commits.peekFirst();
            return oldest == null ? -1 : Math.max(1, oldest.at() + window - now);
        }

        /** Drop every commit. */
        synchronized void clear() {
            commits.clear();
            weight = 0;
        }

        /** What the commits kept weigh together. */
        synchronized long weight() {
            return weight;
        }

        private void prune(long now, long window) {
            while (!commits.isEmpty() && commits.peekFirst().at() + window - now <= 0) {
                weight -= commits.pollFirst().weight();
            }
        }
    }
}
