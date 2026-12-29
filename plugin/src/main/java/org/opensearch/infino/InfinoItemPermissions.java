/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.bulk.BulkItemRequest;
import org.opensearch.action.bulk.BulkShardRequest;
import org.opensearch.action.get.MultiGetAction;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.TransportAction;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.support.single.shard.SingleShardRequest;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Asks the security plugin whether the caller may write or read the items of
 * a bulk or multi-get the plugin answers itself.
 *
 * <p>The security plugin checks a bulk or multi-get twice. The request as a
 * whole needs only the right to send one, whatever indices its items name.
 * The right to each index is checked when the stock action splits the request
 * and sends each shard its part, as an action of its own. A request answered
 * from the tables is never split, so that second check has to be asked for:
 * an action under the same name, carrying the same items, is run through the
 * node's action filters and does nothing past them. The security plugin then
 * judges and audits it as it does the stock one, on every release, and the
 * plugin holds no permission rules of its own.
 */
final class InfinoItemPermissions {
    /** The action a stock bulk sends each shard its items as. */
    static final String BULK_SHARD = BulkAction.NAME + "[s]";
    /** The action a stock multi-get asks each shard for its items as. */
    static final String MULTI_GET_SHARD = MultiGetAction.NAME + "[shard]";

    /** The two checks; null where the security plugin does not run, and so nothing is checked. */
    private static volatile Checks checks;

    private record Checks(Check<BulkShardRequest> bulk, Check<ItemsRead> multiGet, ThreadContext context) {}

    private InfinoItemPermissions() {}

    /** Check items through {@code filters} from now on, or not at all unless {@code securityRuns}. */
    static void bind(ActionFilters filters, TaskManager tasks, ThreadContext context, boolean securityRuns) {
        checks = securityRuns
            ? new Checks(
                new Check<>(BULK_SHARD, filters, tasks, context),
                new Check<>(MULTI_GET_SHARD, filters, tasks, context),
                context
            )
            : null;
    }

    /**
     * Check the caller may write {@code items}, grouped by the shard whose
     * stock request would carry them, then run {@code then}. {@code refused}
     * is told of each group the caller may not write, with the reason, before
     * {@code then} runs. A group is refused whole, as a stock shard's is.
     * {@code onFailure} is told when {@code then} throws.
     */
    static void writes(
        Map<ShardId, List<BulkItemRequest>> items,
        BiConsumer<ShardId, Exception> refused,
        Consumer<Exception> onFailure,
        Runnable then
    ) {
        Checks on = checks;
        Map<ShardId, BulkShardRequest> requests = new LinkedHashMap<>();
        if (on != null) {
            items.forEach(
                (shard, group) -> requests.put(shard, new BulkShardRequest(shard, WriteRequest.RefreshPolicy.NONE, group.toArray(new BulkItemRequest[0])))
            );
        }
        run(on == null ? null : on.bulk(), requests, on, refused, onFailure, then);
    }

    /** Check the caller may read items of each of {@code indices} by a multi-get, as {@link #writes} checks a bulk's. */
    static void reads(Collection<String> indices, BiConsumer<String, Exception> refused, Consumer<Exception> onFailure, Runnable then) {
        Checks on = checks;
        Map<String, ItemsRead> requests = new LinkedHashMap<>();
        if (on != null) {
            indices.forEach(index -> requests.put(index, new ItemsRead(index)));
        }
        run(on == null ? null : on.multiGet(), requests, on, refused, onFailure, then);
    }

    /** Run {@code check} on every request, then tell the refusals and run {@code then}, in the caller's own thread context. */
    private static <K, R extends ActionRequest> void run(
        Check<R> check,
        Map<K, R> requests,
        Checks on,
        BiConsumer<K, Exception> refused,
        Consumer<Exception> onFailure,
        Runnable then
    ) {
        // A filter may answer on another thread, so the refusals are told together, once the last check has answered.
        Map<K, Exception> refusals = new ConcurrentHashMap<>();
        Runnable resume = () -> {
            try {
                refusals.forEach(refused);
                then.run();
            } catch (Exception e) {
                onFailure.accept(e);
            }
        };
        if (requests.isEmpty()) {
            resume.run();
            return;
        }
        // What a filter puts in the thread context for a check does not reach the request itself.
        Runnable inCallersContext = on.context().preserveContext(resume);
        AtomicInteger left = new AtomicInteger(requests.size());
        requests.forEach((key, request) -> check.ask(request, refusal -> {
            if (refusal != null) {
                refusals.put(key, refusal);
            }
            if (left.decrementAndGet() == 0) {
                inCallersContext.run();
            }
        }));
    }

    /** An action of a stock shard-level name that does nothing: running it asks the node's action filters whether it may run. */
    private static final class Check<R extends ActionRequest> extends TransportAction<R, ActionResponse> {
        private final ThreadContext context;

        Check(String action, ActionFilters filters, TaskManager tasks, ThreadContext context) {
            super(action, filters, tasks);
            this.context = context;
        }

        /** Tell {@code answer}, once, why {@code request} may not run, or null when it may. */
        void ask(R request, Consumer<Exception> answer) {
            ActionListener<ActionResponse> once = ActionListener.notifyOnce(new ActionListener<>() {
                @Override
                public void onResponse(ActionResponse allowed) {
                    answer.accept(null);
                }

                @Override
                public void onFailure(Exception refusal) {
                    answer.accept(refusal);
                }
            });
            // Whatever a filter leaves in the thread context stays in this check.
            try (ThreadContext.StoredContext own = context.newStoredContext(true)) {
                execute(request, once);
            } catch (Exception e) {
                once.onFailure(e);
            }
        }

        @Override
        protected void doExecute(Task task, R request, ActionListener<ActionResponse> listener) {
            listener.onResponse(null);
        }
    }

    /** A read of some items of one index, as a stock multi-get's request to a shard names it (that request's class cannot be made here). */
    static final class ItemsRead extends SingleShardRequest<ItemsRead> {
        ItemsRead(String index) {
            super(index);
        }

        @Override
        public ActionRequestValidationException validate() {
            return validateNonNullIndex();
        }
    }
}
