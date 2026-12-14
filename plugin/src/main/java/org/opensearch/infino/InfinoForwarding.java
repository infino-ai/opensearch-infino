/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionListenerResponseHandler;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.transport.TransportService;

/** The plugin's one hop of a request to another node, as the caller and marked forwarded. */
final class InfinoForwarding {
    private InfinoForwarding() {}

    /**
     * Sends {@code request} to {@code node} as {@code action}. The answer comes
     * back in the caller's context; the outgoing request carries only the
     * forwarding header, not the context it arrived with.
     *
     * @param forwarded the header marking the first hop
     * @param forwardedAgain the header marking a second hop, or null for a
     *        route that never forwards again
     */
    static <Request extends ActionRequest, Response extends ActionResponse> void send(
        TransportService transport,
        ThreadContext context,
        DiscoveryNode node,
        String action,
        Request request,
        Writeable.Reader<Response> responseReader,
        String forwarded,
        String forwardedAgain,
        ActionListener<Response> listener
    ) {
        ActionListener<Response> inCallerContext = new ContextPreservingActionListener<>(context.newRestorableContext(false), listener);
        try (ThreadContext.StoredContext ignored = context.newStoredContext(true)) {
            // A header once set stays for the request's life: one sent on again carries a second.
            String header = forwardedAgain != null && context.getHeader(forwarded) != null ? forwardedAgain : forwarded;
            context.putHeader(header, "true");
            transport.sendRequest(
                node,
                action,
                request,
                new ActionListenerResponseHandler<>(inCallerContext, responseReader)
            );
        }
    }
}