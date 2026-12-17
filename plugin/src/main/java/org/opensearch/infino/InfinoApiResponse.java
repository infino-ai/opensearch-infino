/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;

/** A call's answer as the route sends it: the HTTP status, the body, and its content type. */
public final class InfinoApiResponse extends ActionResponse {

    private final int status;
    private final String body;
    private final String contentType;

    public InfinoApiResponse(int status, String body, String contentType) {
        this.status = status;
        this.body = body;
        this.contentType = contentType;
    }

    public InfinoApiResponse(StreamInput in) throws IOException {
        super(in);
        status = in.readVInt();
        body = in.readString();
        contentType = in.readString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVInt(status);
        out.writeString(body);
        out.writeString(contentType);
    }

    public int status() {
        return status;
    }

    public String body() {
        return body;
    }

    public String contentType() {
        return contentType;
    }
}
