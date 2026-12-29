/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.bulk.BulkItemRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkShardRequest;
import org.opensearch.action.bulk.BulkShardResponse;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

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
 *
 * <p>Only a security exception is taken as a refusal. Any other failure of a
 * check (a filter that throws, say) fails the whole request with that
 * failure, rather than refusing the items with a reason that is not theirs.
 */
final class InfinoItemPermissions {
    /** The action a stock bulk sends each shard its items as. */
    static final String BULK_SHARD = BulkAction.NAME + "[s]";
    /** The action a stock multi-get asks each shard for its items as. */
    static final String MULTI_GET_SHARD = MultiGetAction.NAME + "[shard]";

    /**
     * The two checks; null where the security plugin does not run, and so
     * nothing is checked. One per JVM, as the plugin's other node bindings
     * are (see InfinoServices): with several nodes in one test JVM the last
     * bound serves them all, through filters alike on every node.
     */
    private static volatile Checks checks;

    private record Checks(Check<BulkShardRequest> bulk, Check<ItemsRead> multiGet, ThreadContext context) {}

    private InfinoItemPermissions() {}

    /** Check items through {@code filters} from now on, or not at all unless {@code securityRuns}. */
    static void bind(ActionFilters filters, TaskManager tasks, ThreadContext context, boolean securityRuns) {
        checks = securityRuns
            ? new Checks(
                new Check<>(BULK_SHARD, filters, tasks, context, r -> new BulkShardResponse(r.shardId(), new BulkItemResponse[0])),
                // The stock shard response of a multi-get has no public constructor: its check answers with none.
                new Check<>(MULTI_GET_SHARD, filters, tasks, context, r -> null),
                context
            )
            : null;
    }

    /**
     * Check the caller may write {@code items}, grouped by the shard whose
     * stock request would carry them, then run {@code then}. {@code refused}
     * is told of each group the caller may not write, with the reason, before
     * {@code then} runs. A group is refused whole, as a stock shard's is.
     * {@code onFailure} is told, and {@code then} does not run, when a check
     * fails for a reason other than a refusal; it is told too when
     * {@code then} throws. {@code then} runs on the thread that delivers the
     * last answer: the caller's own while the security plugin answers at
     * once, as it does, so a {@code then} that must run on a pool forks to it.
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

    /**
     * Run {@code check} on every request, then tell the refusals and run
     * {@code then}, in the caller's own thread context; or, when a check
     * failed other than by a refusal, tell {@code onFailure} instead.
     */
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
        AtomicReference<Exception> failed = new AtomicReference<>();
        Runnable resume = () -> {
            Exception failure = failed.get();
            if (failure != null) {
                onFailure.accept(failure);
                return;
            }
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
        requests.forEach((key, request) -> check.ask(request, failure -> {
            if (failure != null && isRefusal(failure)) {
                refusals.put(key, failure);
            } else if (failure != null) {
                failed.compareAndSet(null, failure);
            }
            if (left.decrementAndGet() == 0) {
                inCallersContext.run();
            }
        }));
    }

    /** Whether {@code failure} of a check is the security plugin refusing it, as against the check failing to run. */
    static boolean isRefusal(Exception failure) {
        return ExceptionsHelper.unwrapCause(failure) instanceof OpenSearchSecurityException;
    }

    /**
     * An action of a stock shard-level name that does nothing: running it
     * asks the node's action filters whether it may run. It answers with an
     * empty response of the stock action's type where one can be made, so a
     * filter that reads the response finds what it expects.
     */
    private static final class Check<R extends ActionRequest> extends TransportAction<R, ActionResponse> {
        private final ThreadContext context;
        private final Function<R, ActionResponse> allowed;

        Check(String action, ActionFilters filters, TaskManager tasks, ThreadContext context, Function<R, ActionResponse> allowed) {
            super(action, filters, tasks);
            this.context = context;
            this.allowed = allowed;
        }

        /** Tell {@code answer}, once, why {@code request} could not run, or null when it ran. */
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
            listener.onResponse(allowed.apply(request));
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
