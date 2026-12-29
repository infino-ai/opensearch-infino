/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.IndicesRequest;
import org.opensearch.action.bulk.BulkItemRequest;
import org.opensearch.action.bulk.BulkShardResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** How the items of a bulk or multi-get answered from the tables are put to the node's action filters. */
public class InfinoItemPermissionsTests extends OpenSearchTestCase {
    private static final String MARK = "set-by-a-filter";

    private final List<String> asked = new ArrayList<>();
    /** What each check answered, as a filter that reads the response sees it. */
    private final List<ActionResponse> answered = new ArrayList<>();
    private TestThreadPool pool;
    private ThreadContext context;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        pool = new TestThreadPool(getTestName());
        context = pool.getThreadContext();
    }

    @Override
    public void tearDown() throws Exception {
        InfinoItemPermissions.bind(new ActionFilters(Set.of()), null, context, false);
        terminate(pool);
        super.tearDown();
    }

    /**
     * Checks through a filter that refuses every request over an index named
     * {@code closed}, fails every one over {@code broken} other than by a
     * refusal, and reads the response of every other.
     */
    private void bind(boolean securityRuns) {
        ActionFilter filter = new ActionFilter() {
            @Override
            public int order() {
                return 0;
            }

            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                Task task,
                String action,
                Request request,
                ActionListener<Response> listener,
                ActionFilterChain<Request, Response> chain
            ) {
                String index = ((IndicesRequest) request).indices()[0];
                asked.add(action + " " + index);
                context.putTransient(MARK, index);
                if (index.equals("closed")) {
                    listener.onFailure(new OpenSearchSecurityException("no permissions"));
                } else if (index.equals("broken")) {
                    listener.onFailure(new IllegalStateException("the filter broke"));
                } else {
                    chain.proceed(task, action, request, ActionListener.wrap(response -> {
                        answered.add(response);
                        listener.onResponse(response);
                    }, listener::onFailure));
                }
            }
        };
        InfinoItemPermissions.bind(new ActionFilters(Set.of(filter)), new TaskManager(Settings.EMPTY, pool, Set.of()), context, securityRuns);
    }

    private static Map<ShardId, List<BulkItemRequest>> items(String... indices) {
        Map<ShardId, List<BulkItemRequest>> items = new LinkedHashMap<>();
        for (String index : indices) {
            items.put(
                new ShardId(index, "uuid", 0),
                List.of(new BulkItemRequest(0, new IndexRequest(index).id("1")), new BulkItemRequest(1, new DeleteRequest(index, "2")))
            );
        }
        return items;
    }

    public void testEachIndexOfABulkIsAskedUnderTheStockShardAction() {
        bind(true);
        Map<String, Exception> refused = new HashMap<>();
        List<String> ran = new ArrayList<>();
        InfinoItemPermissions.writes(items("open"), (s, e) -> refused.put(s.getIndexName(), e), e -> fail(e.toString()), () -> ran.add("then"));
        assertEquals(List.of("indices:data/write/bulk[s] open"), asked);
        assertTrue(refused.isEmpty());
        assertEquals(List.of("then"), ran);
        assertNull("what a filter put in the context reached the request", context.getTransient(MARK));
    }

    public void testARefusedIndexIsToldBeforeTheRestGoesOn() {
        bind(true);
        List<String> told = new ArrayList<>();
        InfinoItemPermissions.writes(
            items("open", "closed", "other"),
            (s, e) -> told.add(s.getIndexName() + ": " + e.getMessage()),
            e -> fail(e.toString()),
            () -> told.add("then")
        );
        assertEquals("every index is asked on its own", 3, asked.size());
        assertEquals(List.of("closed: no permissions", "then"), told);
    }

    public void testAMultiGetIsAskedUnderTheStockShardAction() {
        bind(true);
        List<String> told = new ArrayList<>();
        InfinoItemPermissions.reads(List.of("closed"), (index, e) -> told.add(index), e -> fail(e.toString()), () -> told.add("then"));
        assertEquals(List.of("indices:data/read/mget[shard] closed"), asked);
        assertEquals(List.of("closed", "then"), told);
    }

    public void testAFailureOfTheRequestItselfAnswersItOnce() {
        bind(true);
        List<String> failures = new ArrayList<>();
        InfinoItemPermissions.reads(List.of("open"), (index, e) -> fail("refused"), e -> failures.add(e.getMessage()), () -> {
            throw new IllegalStateException("then failed");
        });
        assertEquals(List.of("then failed"), failures);
    }

    public void testABulkCheckAnswersWithAnEmptyResponseOfTheStockShardType() {
        bind(true);
        List<String> ran = new ArrayList<>();
        InfinoItemPermissions.writes(items("open"), (s, e) -> fail("refused"), e -> fail(e.toString()), () -> ran.add("then"));
        assertEquals(List.of("then"), ran);
        assertEquals(1, answered.size());
        BulkShardResponse response = (BulkShardResponse) answered.get(0);
        assertEquals("open", response.getShardId().getIndexName());
        assertEquals(0, response.getResponses().length);
    }

    public void testAFailureOtherThanARefusalFailsTheWholeRequest() {
        bind(true);
        List<String> told = new ArrayList<>();
        InfinoItemPermissions.writes(
            items("closed", "broken", "open"),
            (s, e) -> told.add("refused " + s.getIndexName()),
            e -> told.add("failed: " + e.getMessage()),
            () -> told.add("then")
        );
        assertEquals("every index is still asked", 3, asked.size());
        assertEquals(List.of("failed: the filter broke"), told);
    }

    public void testOnlyASecurityExceptionIsARefusal() {
        assertTrue(InfinoItemPermissions.isRefusal(new OpenSearchSecurityException("no permissions")));
        assertFalse(InfinoItemPermissions.isRefusal(new IllegalStateException("the filter broke")));
    }

    public void testNothingIsAskedWhereTheSecurityPluginDoesNotRun() {
        bind(false);
        List<String> ran = new ArrayList<>();
        InfinoItemPermissions.writes(items("closed"), (s, e) -> fail("refused"), e -> fail(e.toString()), () -> ran.add("then"));
        assertTrue(asked.isEmpty());
        assertEquals(List.of("then"), ran);
    }
}
