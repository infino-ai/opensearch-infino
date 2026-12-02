/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.Marker;
import org.apache.logging.log4j.message.Message;
import org.apache.logging.log4j.message.ReusableMessage;
import org.apache.logging.log4j.spi.ExtendedLogger;
import org.apache.logging.log4j.spi.ExtendedLoggerWrapper;

import java.util.function.Supplier;

/**
 * The plugin's loggers: each line leads with the tag of the request the
 * thread is serving ({@link InfinoRequestId}), so a caller's request id finds
 * every line logged for it. A line written for no request is as it was.
 *
 * <p>The tag goes into the message rather than a log4j context map, because
 * OpenSearch's log pattern prints no context map and a request moves between
 * threads: the request's own thread context is read when the line is written.
 */
final class InfinoLog {
    private InfinoLog() {}

    /** The logger for {@code owner}, tagging each line with its request. */
    static Logger getLogger(Class<?> owner) {
        return tagging((ExtendedLogger) LogManager.getLogger(owner), InfinoRequestId::current);
    }

    /** {@code logger}, with each line led by what {@code tag} returns when it is written. */
    static Logger tagging(ExtendedLogger logger, Supplier<String> tag) {
        return new Tagging(logger, tag);
    }

    private static final class Tagging extends ExtendedLoggerWrapper {
        private static final long serialVersionUID = 1L;
        private final transient Supplier<String> tag;

        Tagging(ExtendedLogger logger, Supplier<String> tag) {
            super(logger, logger.getName(), logger.getMessageFactory());
            this.tag = tag;
        }

        @Override
        public void logMessage(String fqcn, Level level, Marker marker, Message message, Throwable t) {
            String current = tag.get();
            super.logMessage(fqcn, level, marker, current == null ? message : new Tagged(current, message), t);
        }
    }

    /**
     * {@code inner}, its formatted text led by {@code tag}. A reusable message
     * is copied first: log4j hands the same instance to the thread's next line,
     * and this one may still be waiting to be written.
     */
    static final class Tagged implements Message {
        private static final long serialVersionUID = 1L;
        private final String tag;
        private final Message inner;

        Tagged(String tag, Message inner) {
            this.tag = tag;
            this.inner = inner instanceof ReusableMessage reusable ? reusable.memento() : inner;
        }

        @Override
        public String getFormattedMessage() {
            return tag + " " + inner.getFormattedMessage();
        }

        @Override
        public String getFormat() {
            return inner.getFormat();
        }

        @Override
        public Object[] getParameters() {
            return inner.getParameters();
        }

        @Override
        public Throwable getThrowable() {
            return inner.getThrowable();
        }
    }
}
