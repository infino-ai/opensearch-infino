/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.index.Index;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** A search reads each index it names beside the others ({@link InfinoSearch#eachIndex}). */
public class InfinoEachIndexTests extends OpenSearchTestCase {

    private static final List<Index> INDICES = List.of(new Index("a", "_na_"), new Index("b", "_na_"), new Index("c", "_na_"));

    private <T> T withPool(Function<ThreadPool, T> body) {
        ThreadPool pool = new TestThreadPool(
            getTestName(),
            InfinoPlugin.searchPool(Settings.builder().put("thread_pool." + InfinoPlugin.SEARCH_POOL + ".size", INDICES.size()).build())
        );
        try {
            InfinoServices.bind(null, pool);
            return body.apply(pool);
        } finally {
            InfinoServices.bind(null, null);
            terminate(pool);
        }
    }

    /** The answers come back in the order the indices were named, whichever finishes first. */
    public void testAnswersInTheOrderNamed() {
        List<String> answers = withPool(pool -> InfinoSearch.eachIndex(INDICES, index -> {
            if (index.getName().equals("a")) {
                sleepQuietly(50);
            }
            return index.getName();
        }));
        assertEquals(List.of("a", "b", "c"), answers);
    }

    /** Every index is read at once: none finishes until all have started. */
    public void testReadsTheIndicesAtOnce() {
        CountDownLatch allStarted = new CountDownLatch(INDICES.size());
        List<Boolean> met = withPool(pool -> InfinoSearch.eachIndex(INDICES, index -> {
            allStarted.countDown();
            try {
                return allStarted.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }));
        assertEquals("each index waited for the others to start, so they ran together", List.of(true, true, true), met);
    }

    /** A failure is thrown as raised, after every index still running is done. */
    public void testThrowsTheFirstFailureInOrderOnceAllAreDone() {
        AtomicInteger done = new AtomicInteger();
        IllegalArgumentException thrown = expectThrows(IllegalArgumentException.class, () -> withPool(pool -> InfinoSearch.eachIndex(INDICES, index -> {
            if (index.getName().equals("c")) {
                sleepQuietly(100);
                done.incrementAndGet();
                throw new IllegalStateException("c failed");
            }
            if (index.getName().equals("b")) {
                done.incrementAndGet();
                throw new IllegalArgumentException("b failed");
            }
            done.incrementAndGet();
            return index.getName();
        })));
        assertEquals("b failed", thrown.getMessage());
        assertEquals("every index was done before the failure was thrown", 3, done.get());
    }

    /** An Error from a worker read is thrown as raised, after every index still running is done. */
    public void testAnErrorFromAWorkerReadWaitsForTheRest() {
        AtomicInteger done = new AtomicInteger();
        withPool(pool -> {
            AssertionError thrown = expectThrows(AssertionError.class, () -> InfinoSearch.eachIndex(INDICES, index -> {
                if (index.getName().equals("c")) {
                    sleepQuietly(100);
                    done.incrementAndGet();
                    return index.getName();
                }
                if (index.getName().equals("b")) {
                    done.incrementAndGet();
                    throw new AssertionError("b failed");
                }
                done.incrementAndGet();
                return index.getName();
            }));
            assertEquals("b failed", thrown.getMessage());
            assertEquals("every index was done before the failure was thrown", 3, done.get());
            return null;
        });
    }

    /** An Error on the calling thread is thrown as raised, after every index still running is done. */
    public void testAnErrorOnTheCallingThreadWaitsForTheRest() {
        AtomicInteger done = new AtomicInteger();
        withPool(pool -> {
            AssertionError thrown = expectThrows(AssertionError.class, () -> InfinoSearch.eachIndex(INDICES, index -> {
                if (index.getName().equals("a")) {
                    throw new AssertionError("a failed");
                }
                sleepQuietly(100);
                done.incrementAndGet();
                return index.getName();
            }));
            assertEquals("a failed", thrown.getMessage());
            assertEquals("every index was done before the failure was thrown", 2, done.get());
            return null;
        });
    }

    /**
     * Every read sees the request's thread context, the one the security
     * plugin keeps the user in: the pool's executor carries it to its threads.
     */
    public void testEveryReadSeesTheCallersThreadContext() {
        List<String> seen = withPool(pool -> {
            ThreadContext context = pool.getThreadContext();
            try (ThreadContext.StoredContext ignored = context.stashContext()) {
                context.putHeader("caller", "the-request");
                return InfinoSearch.eachIndex(INDICES, index -> context.getHeader("caller"));
            }
        });
        assertEquals(List.of("the-request", "the-request", "the-request"), seen);
    }

    /** With no thread pool bound, the indices are read in turn on the calling thread. */
    public void testInTurnWithoutAPool() {
        InfinoServices.bind(null, null);
        Thread caller = Thread.currentThread();
        assertEquals(List.of(true, true, true), InfinoSearch.eachIndex(INDICES, index -> Thread.currentThread() == caller));
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
