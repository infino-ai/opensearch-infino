/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotAction;
import org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest;
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotAction;
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.regex.Regex;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.repositories.IndexId;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.RepositoryData;
import org.opensearch.repositories.RepositoryMissingException;
import org.opensearch.snapshots.SnapshotId;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Refuses a snapshot that would hold an Infino-backed index, and the
 * restore of one from a snapshot taken before this refusal. Such an index
 * keeps its documents in its table, which a snapshot does not copy: the
 * snapshot reports success, and the index it restores answers no search, so
 * the refusal is the honest answer until snapshots carry the table.
 *
 * <p>A snapshot's indices are the ones the cluster would put in it (its
 * names, wildcards, aliases and exclusions resolved as the snapshot resolves
 * them; none, or {@code _all}, is every index). A snapshot that leaves every
 * Infino-backed index out goes on as it came. A restore reads the settings
 * each index it would restore was snapshotted with, from the repository. A
 * restore whose repository or snapshot does not exist goes on, and the stock
 * action reports it; one whose repository cannot be read is refused with a
 * 503, since the stock restore could read it a moment later and bring an
 * Infino-backed index back empty.
 */
public class InfinoSnapshotActionFilter implements ActionFilter {

    private static final Logger log = InfinoLog.getLogger(InfinoSnapshotActionFilter.class);

    /** The most indices a refusal names one by one; the rest are counted. */
    static final int NAMED_IN_REFUSAL = 20;

    /** The prefix of a data stream's backing indices, as the cluster names them. */
    private static final String BACKING_PREFIX = ".ds-";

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
        if (CreateSnapshotAction.NAME.equals(action) && request instanceof CreateSnapshotRequest create) {
            ClusterService clusters = InfinoServices.clusterService();
            IndexNameExpressionResolver resolver = InfinoServices.indexNameExpressionResolver();
            OpenSearchStatusException refused = clusters == null || resolver == null ? null : snapshotRefusal(clusters.state(), resolver, create);
            if (refused != null) {
                listener.onFailure(refused);
            } else {
                chain.proceed(task, action, request, listener);
            }
            return;
        }
        if (RestoreSnapshotAction.NAME.equals(action) && request instanceof RestoreSnapshotRequest restore) {
            applyRestore(InfinoServices.repositoriesService(), task, action, request, restore, listener, chain);
            return;
        }
        chain.proceed(task, action, request, listener);
    }

    /**
     * {@link #apply} for a restore: once the check of {@code restore}'s
     * indices ({@link #checkRestore}) has answered, refuse it, or send it on
     * once. The check answers once: a later answer, such as the failure of
     * the work that sent the request on, is dropped, so the request is never
     * sent on twice. A failure thrown while sending it on goes to
     * {@code listener}.
     */
    static <Request extends ActionRequest, Response extends ActionResponse> void applyRestore(
        RepositoriesService repositories,
        Task task,
        String action,
        Request request,
        RestoreSnapshotRequest restore,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        AtomicBoolean answered = new AtomicBoolean();
        checkRestore(repositories, restore, new ActionListener<>() {
            @Override
            public void onResponse(OpenSearchStatusException refused) {
                if (answered.compareAndSet(false, true)) {
                    decide(refused);
                }
            }

            @Override
            public void onFailure(Exception e) {
                if (!answered.compareAndSet(false, true)) {
                    log.debug("[infino] a failure after the check of snapshot [{}] answered is dropped", restore.snapshot(), e);
                    return;
                }
                if (ExceptionsHelper.unwrap(e, RepositoryMissingException.class) != null) {
                    decide(null); // the stock restore reports the missing repository
                    return;
                }
                decide(unreadable(restore, e));
            }

            private void decide(OpenSearchStatusException refused) {
                if (refused != null) {
                    listener.onFailure(refused);
                    return;
                }
                try {
                    chain.proceed(task, action, request, listener);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            }
        });
    }

    /**
     * The refusal of {@code restore} when its repository or snapshot could
     * not be read ({@code cause}) to check its indices: 503, so the client
     * tries again.
     */
    static OpenSearchStatusException unreadable(RestoreSnapshotRequest restore, Exception cause) {
        return new OpenSearchStatusException(
            "[infino] snapshot [{}:{}] could not be read to check whether it holds Infino-backed indices, which a restore would bring "
                + "back empty; try again",
            RestStatus.SERVICE_UNAVAILABLE,
            cause,
            restore.repository(),
            restore.snapshot()
        );
    }

    /**
     * Why a snapshot of {@code create}'s indices is refused, or null when
     * none of them is Infino-backed. Indices that do not resolve are left to
     * the stock action, which reports them.
     */
    static OpenSearchStatusException snapshotRefusal(ClusterState state, IndexNameExpressionResolver resolver, CreateSnapshotRequest create) {
        String[] names;
        try {
            names = resolver.concreteIndexNames(state, create);
        } catch (RuntimeException e) {
            log.debug("[infino] the indices of snapshot [{}] do not resolve; the snapshot action reports it", create.snapshot(), e);
            return null;
        }
        List<String> infino = new ArrayList<>();
        for (String name : names) {
            IndexMetadata md = state.metadata().index(name);
            if (md != null && infinoBacked(md.getSettings())) {
                infino.add(name);
            }
        }
        return infino.isEmpty() ? null : refusal("snapshot", infino);
    }

    /** Whether an index with these settings keeps its documents in a table, in either mode. */
    static boolean infinoBacked(Settings settings) {
        return InfinoPlugin.INFINO_ENABLED.get(settings);
    }

    /** The refusal of a snapshot or a restore ({@code what}) of the Infino-backed {@code indices}: 400, naming them. */
    static OpenSearchStatusException refusal(String what, List<String> indices) {
        List<String> named = indices.size() > NAMED_IN_REFUSAL ? indices.subList(0, NAMED_IN_REFUSAL) : indices;
        String more = indices.size() > NAMED_IN_REFUSAL ? " and " + (indices.size() - NAMED_IN_REFUSAL) + " more" : "";
        String example = "\"indices\": \"*,-" + String.join(",-", named) + "\"";
        String advice;
        if (!"snapshot".equals(what)) {
            advice = "leave them out of the restore";
        } else if (more.isEmpty()) {
            advice = "leave them out of the snapshot, for example with " + example;
        } else {
            // Excluding only the named ones would be refused again for the rest: say how to find them all.
            advice = "leave all "
                + indices.size()
                + " out of the snapshot, by name or by a pattern that covers them, as in "
                + example
                + "; GET _all/_settings/"
                + InfinoPlugin.INFINO_ENABLED.getKey()
                + " lists every index with whether it is Infino-backed";
        }
        return new OpenSearchStatusException(
            "[infino] a {} of Infino-backed indices is not supported yet: {}{} keep their documents in their tables, which a snapshot "
                + "does not hold, so a restore would bring them back empty; {}",
            RestStatus.BAD_REQUEST,
            what,
            named,
            more,
            advice
        );
    }

    /**
     * Hand {@code then} the refusal of {@code restore} when an index it would
     * restore was Infino-backed when snapshotted, or null (also when the
     * snapshot does not exist). The repository is read on the snapshot pool;
     * a repository that does not exist or cannot be read fails {@code then}.
     */
    private static void checkRestore(RepositoriesService repositories, RestoreSnapshotRequest restore, ActionListener<OpenSearchStatusException> then) {
        if (repositories == null) {
            then.onResponse(null);
            return;
        }
        Repository repository;
        try {
            repository = repositories.repository(restore.repository());
        } catch (RuntimeException e) {
            then.onFailure(e);
            return;
        }
        repository.getRepositoryData(
            ActionListener.wrap(
                data -> InfinoServices.fork(ThreadPool.Names.SNAPSHOT, then::onFailure, () -> {
                    OpenSearchStatusException refused;
                    try {
                        refused = restoreRefusal(repository, data, restore);
                    } catch (Exception e) {
                        then.onFailure(e);
                        return;
                    }
                    then.onResponse(refused);
                }),
                then::onFailure
            )
        );
    }

    /** {@link #checkRestore} once the repository's data is read; reads each selected index's metadata. */
    private static OpenSearchStatusException restoreRefusal(Repository repository, RepositoryData data, RestoreSnapshotRequest restore) throws Exception {
        SnapshotId snapshot = null;
        for (SnapshotId id : data.getSnapshotIds()) {
            if (id.getName().equals(restore.snapshot())) {
                snapshot = id;
                break;
            }
        }
        if (snapshot == null) {
            return null;
        }
        List<String> held = new ArrayList<>();
        for (Map.Entry<String, IndexId> e : data.getIndices().entrySet()) {
            if (data.getSnapshots(e.getValue()).contains(snapshot)) {
                held.add(e.getKey());
            }
        }
        SnapshotId id = snapshot;
        return restoreRefusal(held, restore.indices(), name -> {
            IndexMetadata md = repository.getSnapshotIndexMetaData(data, id, data.resolveIndexId(name));
            return md == null ? Settings.EMPTY : md.getSettings();
        });
    }

    /** How {@link #restoreRefusal(List, String[], SnapshotSettings)} reads the settings an index was snapshotted with. */
    @FunctionalInterface
    interface SnapshotSettings {
        Settings of(String index) throws Exception;
    }

    /**
     * Why a restore of the {@code patterns} selected from the indices a
     * snapshot {@code held} is refused, reading each selected index's
     * snapshotted settings by {@code settings}; null when none was
     * Infino-backed.
     */
    static OpenSearchStatusException restoreRefusal(List<String> held, String[] patterns, SnapshotSettings settings) throws Exception {
        List<String> infino = new ArrayList<>();
        for (String name : selected(held, patterns)) {
            if (infinoBacked(settings.of(name))) {
                infino.add(name);
            }
        }
        return infino.isEmpty() ? null : refusal("restore", infino);
    }

    /**
     * The indices of {@code held} that {@code patterns} select, as a
     * restore selects them: none, {@code _all} or {@code *} is every one; a
     * name or wildcard adds what it matches, and one led by {@code -} takes
     * away what it matches (a first such pattern starts from every index). A
     * pattern also selects the backing indices of a data stream it names.
     * This may select more than the restore would, never less, so an index
     * the restore brings back is always checked.
     */
    static List<String> selected(List<String> held, String[] patterns) {
        if (patterns == null || patterns.length == 0 || (patterns.length == 1 && "_all".equals(patterns[0]))) {
            return held;
        }
        Set<String> out = new LinkedHashSet<>();
        for (int i = 0; i < patterns.length; i++) {
            String pattern = patterns[i];
            boolean exclude = pattern.startsWith("-") && pattern.length() > 1;
            if (exclude && i == 0) {
                out.addAll(held);
            }
            String match = exclude ? pattern.substring(1) : pattern;
            for (String name : held) {
                if (matches(match, name)) {
                    if (exclude) {
                        out.remove(name);
                    } else {
                        out.add(name);
                    }
                }
            }
        }
        return new ArrayList<>(out);
    }

    /** Whether {@code pattern} names {@code index}, or the data stream it backs ({@code .ds-<stream>-<generation>}). */
    private static boolean matches(String pattern, String index) {
        if (Regex.simpleMatch(pattern, index)) {
            return true;
        }
        if (index.startsWith(BACKING_PREFIX) && index.lastIndexOf('-') > BACKING_PREFIX.length()) {
            return Regex.simpleMatch(pattern, index.substring(BACKING_PREFIX.length(), index.lastIndexOf('-')));
        }
        return false;
    }
}
