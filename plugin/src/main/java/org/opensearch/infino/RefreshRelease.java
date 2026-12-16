/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.ReferenceManager;
import org.opensearch.index.shard.RefreshListeners;
import org.opensearch.index.translog.Translog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Holds a shard's {@code wait_for} listeners back from a refresh until every
 * read of its table sees what the refresh covers, and waits for that outside
 * Lucene's refresh lock, so concurrent refreshes of one shard do not queue
 * behind the wait.
 *
 * <p>In place of the shard's {@link RefreshListeners} on the external reader,
 * it notes, under the lock, where the translog ends as a refresh begins.
 * {@link #release} runs once the refresh has returned: it makes the writes
 * readable on every node that answers searches of the table (on the hosted
 * service it commits; over the node's own storage the primary has the other
 * copies' nodes read the latest commit, see {@link InfinoViewRefresh}), waits
 * on the read window ({@link InfinoNative#awaitVisible}), and only then hands
 * {@link RefreshListeners} the location the latest refreshed reader holds,
 * which releases the {@code wait_for} requests it covers and lets later ones
 * through at once.
 */
final class RefreshRelease implements ReferenceManager.RefreshListener {

    private static final Logger log = InfinoLog.getLogger(RefreshRelease.class);

    private final String table;
    private final RefreshListeners waiting;
    private final Supplier<Translog.Location> lastWrite;
    private final Runnable commit;
    private final Consumer<Runnable> commitThen;

    /** Where the translog ended as the refresh under way began; under the refresh lock. */
    private Translog.Location starting;
    /** Where the translog ended as the latest finished refresh began: what its reader holds. */
    private volatile Translog.Location refreshed;
    /** The location last handed to {@link #waiting}. */
    private Translog.Location released;

    /**
     * @param waiting the shard's listeners, or null when it has none
     * @param lastWrite where the shard's translog ends
     * @param commit makes the writes applied so far readable on every node, ahead of the wait
     */
    RefreshRelease(String table, RefreshListeners waiting, Supplier<Translog.Location> lastWrite, Runnable commit) {
        this(table, waiting, lastWrite, commit, then -> {
            commit.run();
            then.run();
        });
    }

    /**
     * @param commitThen what {@code commit} does, then runs its argument once
     *     the writes are readable on every node, on whatever thread that is
     *     known: for {@link #releaseLater}, which holds no thread for it
     */
    RefreshRelease(
        String table,
        RefreshListeners waiting,
        Supplier<Translog.Location> lastWrite,
        Runnable commit,
        Consumer<Runnable> commitThen
    ) {
        this.table = table;
        this.waiting = waiting;
        this.lastWrite = lastWrite;
        this.commit = commit;
        this.commitThen = commitThen;
    }

    @Override
    public void beforeRefresh() {
        starting = lastWrite.get();
    }

    @Override
    public void afterRefresh(boolean didRefresh) {
        Translog.Location at = starting;
        if (at != null && (refreshed == null || refreshed.compareTo(at) < 0)) {
            refreshed = at;
        }
    }

    /**
     * Wait, after a refresh has returned and before it is acknowledged, until
     * every read sees the writes the latest refreshed reader holds, then
     * release the {@code wait_for} requests they cover. Those writes were in
     * the translog before the wait began, so the commit and the wait cover
     * them; a later refresh's release covers anything newer.
     */
    void release() {
        Translog.Location through = refreshed;
        commit.run();
        releaseThrough(through);
    }

    /**
     * {@link #release} for a refresh nobody waits on but its {@code wait_for}
     * requests (a scheduled one): the refreshing thread goes on at once, and
     * the requests are released once the writes are readable on every node,
     * from whichever thread learns it.
     */
    void releaseLater() {
        Translog.Location through = refreshed;
        commitThen.accept(() -> {
            try {
                releaseThrough(through);
            } catch (RuntimeException e) {
                log.warn("[infino] releasing the wait_for requests of a refresh of {} failed", table, e);
            }
        });
    }

    /** Wait out the read window, then release the {@code wait_for} requests the writes through {@code through} cover. */
    private void releaseThrough(Translog.Location through) {
        InfinoNative.awaitVisible(table);
        if (waiting == null) {
            return;
        }
        synchronized (this) {
            if (released != null && (through == null || through.compareTo(released) < 0)) {
                through = released; // a later release went further: keep its location
            }
            Translog.Location at = through;
            try {
                waiting.setCurrentRefreshLocationSupplier(() -> at);
                waiting.beforeRefresh();
                waiting.afterRefresh(true);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            released = at;
        }
    }
}
