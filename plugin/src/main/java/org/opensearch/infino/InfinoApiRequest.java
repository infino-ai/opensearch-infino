/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.IndicesRequest;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.action.ValidateActions.addValidationError;

/**
 * A call of the Infino API (see {@link InfinoApi}): its op, its method, its
 * query string and body as the caller sent them, and the indices it reads,
 * which the route names from them. The security plugin authorizes the request
 * for those indices; the action reads no index outside them.
 */
public final class InfinoApiRequest extends ActionRequest implements IndicesRequest.Replaceable {

    /**
     * How a call over every index resolves {@link InfinoApi#EVERY_INDEX}: the
     * open indices it matches, none of them refused, so the security plugin
     * may cut it down to the indices the caller may read, as it does a
     * search over every index.
     */
    static final IndicesOptions EVERY_INDEX_OPTIONS = IndicesOptions.lenientExpandOpen();

    private final String op;
    private final String method;
    private final Map<String, String> query;
    private final String body;
    private final boolean everyIndex;
    private String[] indices;

    public InfinoApiRequest(String op, String method, Map<String, String> query, String body, String[] indices) {
        this.op = op;
        this.method = method;
        this.query = query == null ? Map.of() : Map.copyOf(query);
        this.body = body;
        this.indices = indices;
        this.everyIndex = Arrays.asList(indices).equals(List.of(InfinoApi.EVERY_INDEX));
    }

    public InfinoApiRequest(StreamInput in) throws IOException {
        super(in);
        op = in.readString();
        method = in.readString();
        query = Map.copyOf(new LinkedHashMap<>(in.readMap(StreamInput::readString, StreamInput::readString)));
        body = in.readOptionalString();
        everyIndex = in.readBoolean();
        indices = in.readStringArray();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(op);
        out.writeString(method);
        out.writeMap(query, StreamOutput::writeString, StreamOutput::writeString);
        out.writeOptionalString(body);
        out.writeBoolean(everyIndex);
        out.writeStringArray(indices);
    }

    public String op() {
        return op;
    }

    public String method() {
        return method;
    }

    public Map<String, String> query() {
        return query;
    }

    public String body() {
        return body;
    }

    /**
     * Whether the call reads every index the caller may read, rather than
     * indices it names: as it was made, whatever the security plugin has
     * cut its indices down to since.
     */
    boolean everyIndex() {
        return everyIndex;
    }

    @Override
    public String[] indices() {
        return indices;
    }

    @Override
    public IndicesRequest indices(String... indices) {
        this.indices = indices;
        return this;
    }

    /**
     * Named indices resolve as a SQL read resolves them ({@link InfinoSql#OPTIONS});
     * a call over every index leniently, so the security plugin may cut it
     * down to the caller's indices.
     */
    @Override
    public IndicesOptions indicesOptions() {
        return everyIndex ? EVERY_INDEX_OPTIONS : InfinoSql.OPTIONS;
    }

    /** A data stream resolves to its backing indices, as for a search. */
    @Override
    public boolean includeDataStreams() {
        return true;
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException e = null;
        if (op == null || op.isBlank()) {
            e = addValidationError("a call names its op", e);
        }
        if (indices == null) {
            e = addValidationError("the call reads no index", e);
        }
        return e;
    }
}
