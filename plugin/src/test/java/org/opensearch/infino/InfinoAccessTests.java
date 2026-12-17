/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchSecurityException;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

/** The security plugin's rules as the table applies them: columns, sources and the document predicate. */
public class InfinoAccessTests extends OpenSearchTestCase {

    private static final UnaryOperator<String> HASH = s -> "h(" + s + ")";

    private static Map<String, Column> cols() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("source", new Column("source", "str", false, false));
        cols.put("tag", new Column("tag", "str", false, false));
        cols.put("secret", new Column("secret", "str", false, false));
        cols.put("ip", new Column("ip", "str", false, false));
        cols.put("n", new Column("n", "i64", false, false));
        return cols;
    }

    public void testUnrestrictedAccessChangesNothing() {
        Map<String, Column> cols = cols();
        assertSame(cols, InfinoAccess.NONE.columns(cols));
        String src = "{\"tag\":\"x\",\"secret\":\"a\"}";
        assertSame(src, InfinoAccess.NONE.source(src));
        assertNull(InfinoAccess.NONE.documentsWhere(cols, "t", 0));
        assertTrue(InfinoAccess.NONE.unrestricted());
    }

    public void testASearchReadsTheSecurityIndexAsEmptyOnlyWhileTheSecurityPluginRuns() {
        try {
            InfinoAccess.securityRuns(true);
            assertTrue(InfinoAccess.searching(InfinoAccess.DEFAULT_SECURITY_INDEX).readsNothing());
            assertFalse(InfinoAccess.searching("logs").readsNothing());
            // Disabled, in SSL-only mode or not installed, the security plugin hides nothing.
            InfinoAccess.securityRuns(false);
            assertFalse(InfinoAccess.searching(InfinoAccess.DEFAULT_SECURITY_INDEX).readsNothing());
            assertTrue(InfinoAccess.searching(InfinoAccess.DEFAULT_SECURITY_INDEX).unrestricted());
        } finally {
            InfinoAccess.securityRuns(true);
        }
    }

    /**
     * With the security plugin installed but disabled, a request that carries
     * a user (the job scheduler reads its lock index as its plugin user) reads
     * and writes under no rule, as on a node without the security plugin. A
     * disabled security plugin registers no rules, so asking it for them
     * refused the read and stopped every scheduled job.
     */
    public void testARequestWithAUserIsUnrestrictedWhileTheSecurityPluginDoesNotRun() {
        ThreadPool pool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        try {
            InfinoServices.bind(null, pool);
            InfinoAccess.securityRuns(false);
            pool.getThreadContext().putTransient(InfinoSecurityCalls.USER, new PluginUser());
            assertSame(InfinoAccess.NONE, InfinoAccess.reading(".opendistro-job-scheduler-lock", "get"));
            assertSame(InfinoAccess.NONE, InfinoAccess.searching(".opendistro-job-scheduler-lock"));
            assertSame(InfinoAccess.NONE, InfinoAccess.rules("logs", "write"));
        } finally {
            InfinoAccess.securityRuns(true);
            InfinoServices.bind(null, null);
            terminate(pool);
        }
    }

    /** A user as the security plugin's user object answers the plugin: a plugin user. */
    public static final class PluginUser {
        public boolean isPluginUser() {
            return true;
        }
    }

    public void testHiddenFieldLeavesTheColumnsAndTheSource() {
        // A rule hiding every field named secret and, as the security plugin's
        // recursive check does, everything under a hidden object.
        InfinoAccess access = new InfinoAccess(
            null,
            field -> !(field.equals("secret") || field.startsWith("secret.") || field.endsWith(".secret") || field.contains(".secret.")),
            null
        );
        Map<String, Column> cols = access.columns(cols());
        assertFalse(cols.containsKey("secret"));
        assertTrue(cols.containsKey("tag"));
        assertTrue(cols.containsKey("osid"));
        // The raw source holds the hidden field: a query, aggregation or script
        // over that column would read it, so the plan cannot name it.
        assertFalse(cols.containsKey("source"));
        String shown = access.source("{\"tag\":\"x\",\"secret\":{\"a\":1},\"nested\":{\"secret\":2,\"keep\":3},\"list\":[{\"secret\":1},{\"keep\":2}]}");
        // A visible object stays, with whatever of it is visible, an empty one included.
        assertEquals("{\"tag\":\"x\",\"nested\":{\"keep\":3},\"list\":[{},{\"keep\":2}]}", shown);
    }

    public void testIncludedObjectKeepsItsMembers() {
        // An include rule on a.b shows a.b.c; a itself is shown for what it holds.
        InfinoAccess access = new InfinoAccess(null, field -> field.equals("a.b") || field.startsWith("a.b."), null);
        String shown = access.source("{\"a\":{\"b\":{\"c\":1,\"d\":2},\"e\":3},\"f\":4}");
        assertEquals("{\"a\":{\"b\":{\"c\":1,\"d\":2}}}", shown);
    }

    public void testMaskedFieldHashesValuesAndMarksTheColumn() {
        InfinoAccess access = new InfinoAccess(null, null, field -> field.equals("ip") ? HASH : null);
        Map<String, Column> cols = access.columns(cols());
        assertTrue(cols.get("ip").masked());
        assertFalse(cols.get("tag").masked());
        // The raw source holds the clear value of the masked field.
        assertFalse(cols.containsKey("source"));
        assertFalse(InfinoAccess.scriptColumns(cols).containsKey("ip"));
        assertTrue(InfinoAccess.scriptColumns(cols).containsKey("tag"));
        String shown = access.source("{\"ip\":\"10.0.0.1\",\"ips\":[\"a\",\"b\"],\"tag\":\"x\",\"ip2\":5}");
        assertEquals("{\"ip\":\"h(10.0.0.1)\",\"ips\":[\"a\",\"b\"],\"tag\":\"x\",\"ip2\":5}", shown);
    }

    public void testDocumentRuleBecomesOnePredicate() {
        Map<String, Column> cols = cols();
        InfinoAccess one = new InfinoAccess(List.of(QueryBuilders.termQuery("tag", "x")), null, null);
        assertEquals("\"tag\" = 'x'", one.documentsWhere(cols, "t", 0));
        InfinoAccess either = new InfinoAccess(List.of(QueryBuilders.termQuery("tag", "x"), QueryBuilders.termQuery("n", 3)), null, null);
        assertEquals("(\"tag\" = 'x' OR \"n\" = 3)", either.documentsWhere(cols, "t", 0));
        InfinoAccess none = new InfinoAccess(List.of(new MatchNoneQueryBuilder()), null, null);
        assertEquals(InfinoQueryTranslator.NONE, none.documentsWhere(cols, "t", 0));
    }

    public void testAnAliasFilterNarrowsEveryDocumentRule() {
        Map<String, Column> cols = cols();
        assertSame(InfinoAccess.NONE, InfinoAccess.NONE.filteredBy(null));
        // No rule: the filter is the rule.
        assertEquals("\"n\" = 3", InfinoAccess.NONE.filteredBy(QueryBuilders.termQuery("n", 3)).documentsWhere(cols, "t", 0));
        // A rule: a row is kept when the rule and the filter both keep it.
        InfinoAccess either = new InfinoAccess(List.of(QueryBuilders.termQuery("tag", "x"), QueryBuilders.termQuery("tag", "y")), null, null);
        String where = either.filteredBy(QueryBuilders.termQuery("n", 3)).documentsWhere(cols, "t", 0);
        assertTrue(where, where.contains("\"tag\" = 'x'") && where.contains("\"tag\" = 'y'") && where.contains("\"n\" = 3"));
        assertTrue(where, where.startsWith("(") && where.contains(" OR "));
        // The filter is read as the user's own query: a field the user may not see
        // is as if unmapped, and keeps nothing.
        InfinoAccess hidden = new InfinoAccess(null, field -> !field.equals("n"), null).filteredBy(QueryBuilders.termQuery("n", 3));
        assertEquals(InfinoQueryTranslator.NONE, hidden.documentsWhere(cols, "t", 0));
        assertTrue(hidden.restrictsDocuments());
    }

    public void testDocumentRuleOverAVectorQueryIsAColumnPredicate() {
        Map<String, Column> cols = cols();
        InfinoAccess either = new InfinoAccess(List.of(QueryBuilders.termQuery("tag", "x"), QueryBuilders.termsQuery("n", new int[] { 3, 4 })), null, null);
        assertEquals("(\"tag\" = 'x' OR \"n\" IN (3, 4))", either.documentsWhere(cols, "t", 0, true));
        assertEquals(either.documentsWhere(cols, "t", 0), either.documentsWhere(cols, "t", 0, true));
        assertNull(InfinoAccess.NONE.documentsWhere(cols, "t", 0, true));
    }

    public void testATextMatchRuleOverAVectorQueryRefuses() {
        Map<String, Column> cols = new LinkedHashMap<>(cols());
        cols.put("title", new Column("title", "str", true, false));
        InfinoAccess access = new InfinoAccess(List.of(QueryBuilders.matchQuery("title", "wool")), null, null);
        OpenSearchSecurityException e = expectThrows(OpenSearchSecurityException.class, () -> access.documentsWhere(cols, "t", 0, true));
        assertEquals(RestStatus.FORBIDDEN, e.status());
        assertTrue(e.getMessage(), e.getMessage().contains("is not served with a vector query"));
        assertTrue(e.getMessage(), e.getMessage().contains("matching text on [title]"));
    }

    public void testDocumentRuleTheTableCannotAnswerRefuses() {
        // A fuzzy query has no counterpart over the table's columns.
        InfinoAccess access = new InfinoAccess(List.of(QueryBuilders.fuzzyQuery("tag", "x")), null, null);
        OpenSearchSecurityException e = expectThrows(OpenSearchSecurityException.class, () -> access.documentsWhere(cols(), "t", 0));
        assertEquals(RestStatus.FORBIDDEN, e.status());
    }
}
