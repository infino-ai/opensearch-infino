/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Library;

import org.apache.logging.log4j.Logger;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Tells the bridge which request each of its calls serves, so the lines the
 * bridge writes to stderr lead with the same tag as the plugin's
 * ({@link InfinoRequestId}).
 *
 * <p>The bridge keeps the tag per thread, and a JNA call runs on the calling
 * thread, so the tag is sent before a call only when it differs from the last
 * one this thread sent: a thread serving one request sends it once, and a
 * thread that moves to a request with no id clears it, so no line is tagged
 * with a request it does not belong to.
 */
final class InfinoBridgeRequest {
    private static final Logger log = InfinoLog.getLogger(InfinoBridgeRequest.class);

    /** The bridge's one entry point for the tag, loaded from the same library. */
    interface TagLib extends Library {
        /** The tag of the request this thread's next calls serve; null clears it. */
        void infino_set_request_id(String tag);
    }

    private InfinoBridgeRequest() {}

    /**
     * {@code lib}, sending {@code tags} the tag {@code current} returns before
     * each call whenever it changed on the calling thread.
     */
    static InfinoLib tagging(InfinoLib lib, TagLib tags, Supplier<String> current) {
        return (InfinoLib) Proxy.newProxyInstance(
            InfinoLib.class.getClassLoader(),
            new Class<?>[] { InfinoLib.class },
            new Handler(lib, tags, current)
        );
    }

    private static final class Handler implements InvocationHandler {
        /** No tag sent yet on a thread: distinct from null, which is a sent "none". */
        private static final Object UNSENT = new Object();

        private final InfinoLib lib;
        private final TagLib tags;
        private final Supplier<String> current;
        private final ThreadLocal<Object> sent = ThreadLocal.withInitial(() -> UNSENT);
        /** Cleared when the library has no tag entry point: the calls go on untagged. */
        private volatile boolean sending = true;

        Handler(InfinoLib lib, TagLib tags, Supplier<String> current) {
            this.lib = lib;
            this.tags = tags;
            this.current = current;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (method.getDeclaringClass() == Object.class) {
                return method.invoke(lib, args);
            }
            if (sending) {
                send(current.get());
            }
            try {
                return method.invoke(lib, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private void send(String tag) {
            Object last = sent.get();
            if (last != UNSENT && Objects.equals(last, tag)) {
                return;
            }
            try {
                tags.infino_set_request_id(tag);
                sent.set(tag);
            } catch (UnsatisfiedLinkError e) {
                sending = false;
                log.warn("[infino] the bridge has no infino_set_request_id; its lines carry no request id", e);
            }
        }
    }
}
