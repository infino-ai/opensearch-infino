/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.util.concurrent.ThreadContext;

/**
 * The caller's ids for the request a thread is serving, as one tag that
 * leads every log line the plugin and the bridge write for it.
 *
 * <p>A caller that sends {@code X-Request-Id} or {@code X-Opaque-Id} can find
 * every line Infino logged for that request by searching for the id. OpenSearch
 * copies both headers into the request's thread context ({@code X-Request-Id}
 * on the releases that know it, 3.9 among them), and the thread context
 * follows the request across the threads that serve it, so the tag is read
 * from there whenever a line is written: never kept, never minted here.
 *
 * <p>The ids are the caller's text, so they are cut to {@value #MAX_CHARS}
 * characters and anything outside printable ASCII, and the brackets and
 * {@code =} the tag is written with, becomes {@code _}: an id cannot start a
 * new log line or forge the tag of another request.
 */
final class InfinoRequestId {
    static final String REQUEST_ID = "X-Request-Id";
    static final String OPAQUE_ID = "X-Opaque-Id";
    /** The most characters of one id a tag carries. */
    static final int MAX_CHARS = 128;

    private InfinoRequestId() {}

    /** The tag of the request this thread is serving, or null when it carries no id. */
    static String current() {
        return tag(InfinoServices.threadContext());
    }

    /**
     * The tag for {@code context}: {@code [X-Request-Id=a]}, {@code [X-Opaque-Id=b]},
     * or both, in that order; null when the context is absent or carries neither.
     */
    static String tag(ThreadContext context) {
        if (context == null) {
            return null;
        }
        String request = clean(context.getHeader(REQUEST_ID));
        String opaque = clean(context.getHeader(OPAQUE_ID));
        if (request == null && opaque == null) {
            return null;
        }
        StringBuilder tag = new StringBuilder();
        if (request != null) {
            tag.append('[').append(REQUEST_ID).append('=').append(request).append(']');
        }
        if (opaque != null) {
            if (tag.length() > 0) {
                tag.append(' ');
            }
            tag.append('[').append(OPAQUE_ID).append('=').append(opaque).append(']');
        }
        return tag.toString();
    }

    /** {@code id} as a tag may carry it, or null when nothing of it is left. */
    static String clean(String id) {
        if (id == null || id.isEmpty()) {
            return null;
        }
        int n = Math.min(id.length(), MAX_CHARS);
        StringBuilder out = new StringBuilder(n);
        for (int i = 0; i < n; i++) {
            char c = id.charAt(i);
            boolean plain = c > ' ' && c < 0x7f && c != '[' && c != ']' && c != '=';
            out.append(plain ? c : '_');
        }
        return out.toString();
    }
}
