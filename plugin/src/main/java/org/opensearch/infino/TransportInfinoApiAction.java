/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionRunnable;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

/**
 * Runs {@link InfinoApiAction} on the node that took it, once the security
 * plugin has authorized it: a read the plugin answers on the search pool, as
 * a search runs; a call the service answers, which may wait minutes on the
 * service's retrieval loop, on the generic pool, so it holds no search thread.
 */
public final class TransportInfinoApiAction extends HandledTransportAction<InfinoApiRequest, InfinoApiResponse> {

    @Inject
    public TransportInfinoApiAction(TransportService transportService, ActionFilters actionFilters) {
        super(InfinoApiAction.NAME, transportService, actionFilters, InfinoApiRequest::new);
    }

    @Override
    protected void doExecute(Task task, InfinoApiRequest request, ActionListener<InfinoApiResponse> listener) {
        ThreadPool pool = InfinoServices.threadPool();
        if (pool == null) {
            listener.onFailure(new IllegalStateException("[infino] the node is not ready"));
            return;
        }
        String executor = InfinoApi.LOCAL.contains(request.op()) ? ThreadPool.Names.SEARCH : ThreadPool.Names.GENERIC;
        pool.executor(executor).execute(ActionRunnable.supply(listener, () -> {
            InfinoApi.Answer answer = InfinoApi.run(request);
            return new InfinoApiResponse(answer.status(), answer.body(), answer.contentType());
        }));
    }
}
