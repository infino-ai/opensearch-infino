/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * {@code /_plugins/_infino/v1/<op>/<database>}: one call of the Infino API
 * over Infino-backed indices, answered as the hosted service answers it (see
 * {@link InfinoApi}). The route names the indices the call reads and sends it
 * as {@link InfinoApiAction}, so the security plugin authorizes the caller
 * for each before anything runs. The database segment is the hosted API's
 * shape, which a client builds every URL with; here the tables are the
 * cluster's indices, whatever it names. The handler that takes the request
 * is a copy per major ({@code InfinoApiRestHandler}); this is the route.
 */
final class InfinoApiRoute {

    private static final Logger log = InfinoLog.getLogger(InfinoApiRoute.class);

    static final String ROUTE = InfinoApi.ROUTE;
    private static final String OP = "op";
    private static final String DATABASE = "database";
    /** The parameters OpenSearch reads off every request for its own answer, which are not the call's. */
    private static final Set<String> RESPONSE_PARAMS = Set.of("pretty", "human", "error_trace", "filter_path", "source", "source_content_type");

    private InfinoApiRoute() {}

    /**
     * Read the request's parameters before the handler checks for unconsumed
     * ones: a parameter counts as recognised only when it is read before the
     * consumer runs.
     */
    static void consumeParameters(RestRequest request) {
        for (String name : List.copyOf(request.params().keySet())) {
            request.param(name);
        }
    }

    /** Answer {@code request} on {@code channel}, sending the call through {@code execute} (the node client's). */
    static void handle(RestRequest request, RestChannel channel, BiConsumer<InfinoApiRequest, ActionListener<InfinoApiResponse>> execute) {
        InfinoApiRequest call;
        try {
            call = call(request);
        } catch (Exception e) {
            fail(channel, e);
            return;
        }
        execute.accept(call, ActionListener.wrap(response -> {
            RestStatus status = RestStatus.fromCode(response.status());
            channel.sendResponse(new BytesRestResponse(status == null ? RestStatus.INTERNAL_SERVER_ERROR : status, response.contentType(), new BytesArray(response.body())));
        }, e -> fail(channel, e)));
    }

    /** The call {@code request} makes: its op, method, query string, body, and the indices it reads. */
    static InfinoApiRequest call(RestRequest request) {
        String op = request.param(OP);
        request.param(DATABASE); // consumed: the hosted API's shape, which names no index here
        String method = request.method().name();
        InfinoApi.checkServed(op, method);
        Map<String, String> query = new LinkedHashMap<>();
        for (String name : List.copyOf(request.params().keySet())) {
            if (!name.equals(OP) && !name.equals(DATABASE) && !RESPONSE_PARAMS.contains(name)) {
                query.put(name, request.param(name));
            }
        }
        String body = null;
        // The body, or the source parameter a client sends it in instead (as on a GET).
        if (request.hasContentOrSourceParam()) {
            var content = request.contentOrSourceParam();
            try {
                body = XContentHelper.convertToJson(content.v2(), false, content.v1());
            } catch (IOException e) {
                throw new IllegalArgumentException("[infino] the body is not JSON: " + e.getMessage(), e);
            }
        }
        List<String> indices = InfinoApi.indices(op, query, InfinoApi.object(body));
        return new InfinoApiRequest(op, method, query, body, indices.toArray(new String[0]));
    }

    private static void fail(RestChannel channel, Exception e) {
        try {
            channel.sendResponse(new BytesRestResponse(channel, e));
        } catch (IOException io) {
            log.warn("[infino] the Infino API route could not answer", io);
        }
    }

    /** The methods the route answers: GET for a table's card, as the service reads it, POST for every other call. */
    static List<RestRequest.Method> methods() {
        return List.of(RestRequest.Method.GET, RestRequest.Method.POST);
    }
}
