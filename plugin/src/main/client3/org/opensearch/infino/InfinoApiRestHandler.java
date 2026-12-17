/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.RestRequest;
import org.opensearch.transport.client.node.NodeClient;

import java.util.List;

/**
 * The Infino API route (see {@link InfinoApiRoute}). The node client's package
 * moved in 3.0 and this handler's signature names it, so this class has a
 * copy per major; everything it does is the route's.
 */
public final class InfinoApiRestHandler extends BaseRestHandler {

    @Override
    public String getName() {
        return "infino_api";
    }

    @Override
    public List<Route> routes() {
        return InfinoApiRoute.methods().stream().map(method -> new Route(method, InfinoApiRoute.ROUTE)).toList();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
        InfinoApiRoute.consumeParameters(request);
        return channel -> InfinoApiRoute.handle(request, channel, (call, listener) -> client.execute(InfinoApiAction.INSTANCE, call, listener));
    }
}
