/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;

import java.util.ArrayList;
import java.util.List;

/** The statements {@link InfinoNative#sql} logs while it is attached. */
final class InfinoSqlStatements extends AbstractAppender {
    final List<String> sql = new ArrayList<>();

    InfinoSqlStatements() {
        super("infino-statements", null, null, false, null);
        start();
    }

    @Override
    public void append(LogEvent event) {
        String message = event.getMessage().getFormattedMessage();
        if (message.startsWith("[infino] sql: ")) {
            sql.add(message);
        }
    }
}