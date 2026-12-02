/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.spi.ExtendedLogger;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.test.OpenSearchTestCase;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** The caller's request ids on the lines the plugin and the bridge write. */
public class InfinoRequestIdTests extends OpenSearchTestCase {

    public void testTheTagNamesEachIdTheCallerSent() {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        assertNull(InfinoRequestId.tag(null));
        assertNull(InfinoRequestId.tag(context));

        context.putHeader(InfinoRequestId.OPAQUE_ID, "nightly-export");
        assertEquals("[X-Opaque-Id=nightly-export]", InfinoRequestId.tag(context));

        ThreadContext both = new ThreadContext(Settings.EMPTY);
        both.putHeader(InfinoRequestId.OPAQUE_ID, "nightly-export");
        both.putHeader(InfinoRequestId.REQUEST_ID, "4bf92f3577b34da6a3ce929d0e0e4736");
        assertEquals("[X-Request-Id=4bf92f3577b34da6a3ce929d0e0e4736] [X-Opaque-Id=nightly-export]", InfinoRequestId.tag(both));
    }

    public void testAnIdCannotStartALineOrForgeAnotherTag() {
        assertEquals("a_b_c", InfinoRequestId.clean("a\nb\rc"));
        assertEquals("_X-Request-Id_other_", InfinoRequestId.clean("[X-Request-Id=other]"));
        assertEquals("tab_space_", InfinoRequestId.clean("tab\tspace "));
        assertEquals("caf_", InfinoRequestId.clean("café"));
        assertNull(InfinoRequestId.clean(""));
        assertNull(InfinoRequestId.clean(null));
        assertEquals(InfinoRequestId.MAX_CHARS, InfinoRequestId.clean("x".repeat(InfinoRequestId.MAX_CHARS + 40)).length());
    }

    public void testAPluginLineLeadsWithItsRequestsTag() {
        Logger target = LogManager.getLogger("org.opensearch.infino.request-id-test." + randomAlphaOfLength(8).toLowerCase(java.util.Locale.ROOT));
        Captured captured = new Captured();
        captured.start();
        Loggers.addAppender(target, captured);
        try {
            AtomicReference<String> tag = new AtomicReference<>("[X-Request-Id=abc]");
            Logger log = InfinoLog.tagging((ExtendedLogger) target, tag::get);
            log.warn("[infino] dropped {} rows", 3);
            tag.set(null);
            log.warn("[infino] dropped {} rows", 4);
            assertEquals(List.of("[X-Request-Id=abc] [infino] dropped 3 rows", "[infino] dropped 4 rows"), captured.lines);
        } finally {
            Loggers.removeAppender(target, captured);
            captured.stop();
        }
    }

    public void testTheBridgeHearsOfEachChangeOfRequestOnce() {
        List<String> sent = new ArrayList<>();
        List<String> calls = new ArrayList<>();
        AtomicReference<String> current = new AtomicReference<>("[X-Request-Id=a]");
        InfinoLib lib = InfinoBridgeRequest.tagging(recording(calls), sent::add, current::get);

        lib.infino_drop(null, "logs");
        lib.infino_drop(null, "logs");
        current.set("[X-Request-Id=b]");
        lib.infino_drop(null, "logs");
        current.set(null);
        lib.infino_drop(null, "logs");
        lib.infino_drop(null, "logs");

        assertEquals(Arrays.asList("[X-Request-Id=a]", "[X-Request-Id=b]", null), sent);
        assertEquals(5, calls.size());
    }

    public void testABridgeWithoutTheEntryPointStillAnswers() {
        List<String> calls = new ArrayList<>();
        AtomicInteger tried = new AtomicInteger();
        AtomicReference<String> current = new AtomicReference<>("[X-Request-Id=a]");
        InfinoLib lib = InfinoBridgeRequest.tagging(recording(calls), tag -> {
            tried.incrementAndGet();
            throw new UnsatisfiedLinkError("infino_set_request_id");
        }, current::get);

        lib.infino_drop(null, "logs");
        current.set("[X-Request-Id=b]");
        lib.infino_drop(null, "logs");

        assertEquals(1, tried.get());
        assertEquals(2, calls.size());
    }

    public void testABridgeFailureReachesTheCallerAsItWas() {
        InfinoLib failing = (InfinoLib) Proxy.newProxyInstance(
            InfinoLib.class.getClassLoader(),
            new Class<?>[] { InfinoLib.class },
            (proxy, method, args) -> { throw new IllegalStateException("bridge refused " + method.getName()); }
        );
        InfinoLib lib = InfinoBridgeRequest.tagging(failing, tag -> {}, () -> "[X-Request-Id=a]");
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> lib.infino_optimize(null, "logs"));
        assertEquals("bridge refused infino_optimize", e.getMessage());
    }

    /** A bridge that records each call's name and answers 0 or null. */
    private static InfinoLib recording(List<String> calls) {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            calls.add(method.getName());
            return method.getReturnType() == int.class ? 0 : null;
        });
    }

    /** The formatted text of each line a logger writes. */
    private static final class Captured extends AbstractAppender {
        final List<String> lines = new ArrayList<>();

        Captured() {
            super("infino-request-id-test", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            lines.add(event.getMessage().getFormattedMessage());
        }
    }
}
