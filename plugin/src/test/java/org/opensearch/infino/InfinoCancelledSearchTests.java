/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.opensearch.Version;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollAction;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.search.SearchShardTask;
import org.opensearch.action.search.SearchTask;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.search.SearchModule;
import org.opensearch.search.SearchHit;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.metrics.Cardinality;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.tasks.Task;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** A search whose task is cancelled runs no further statement. */
public class InfinoCancelledSearchTests extends OpenSearchTestCase {

    private static final List<String> TABLES = List.of("cancelled_a", "cancelled_b");
    private static final int GROUPS = 60;
    /** More rows than are ever grouped here rather than by the engine. */
    private static final int ROWS = InfinoAggregationProcessor.MAX_WALKED_ROWS + 1_000;

    private ThreadPool pool;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        pool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        InfinoServices.bind(null, pool);
        // On storage that keeps its tables: a table served from memory takes no delete.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        String[] ids = IntStream.range(0, ROWS).mapToObj(Integer::toString).toArray(String[]::new);
        String[] docs = IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + i + ",\"tag\":\"t" + i % GROUPS + "\",\"flag\":true}").toArray(String[]::new);
        for (String table : TABLES) {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"n\":{\"type\":\"long\"},\"tag\":{\"type\":\"keyword\"},\"flag\":{\"type\":\"boolean\"}}}");
            assertEquals(ROWS, InfinoNative.indexBatch(table, ids, docs, ROWS).ok());
        }
    }

    @Override
    public void tearDown() throws Exception {
        TABLES.forEach(InfinoNative::dropTable);
        InfinoNative.configure(InfinoNative.Target.node());
        InfinoServices.bind(null, null);
        terminate(pool);
        super.tearDown();
    }

    public void testACancelledSearchStops() {
        SearchTask task = task();
        int all = search(task, Integer.MAX_VALUE);
        assertTrue("the search runs " + all + " statements", all > GROUPS);
        TaskCancelledException stopped = expectThrows(TaskCancelledException.class, () -> search(task, 3));
        assertEquals("cancelled task with reason: the client left", stopped.getMessage());
    }

    public void testTheNextSearchOfTheThreadIsNotStopped() {
        SearchTask cancelled = task();
        cancelled.cancel("the client left");
        expectThrows(TaskCancelledException.class, () -> search(cancelled, Integer.MAX_VALUE));
        assertTrue(search(task(), Integer.MAX_VALUE) > GROUPS);
    }

    /** What the pools run for the search stops with it. */
    public void testWorkHandedToAPoolStops() {
        SearchTask task = task();
        task.cancel("the client left");
        try (ThreadContext.StoredContext reading = InfinoServices.readingFor(task)) {
            expectThrows(TaskCancelledException.class, () -> InfinoServices.await(InfinoServices.beside(() -> InfinoNative.sql("SELECT 1"))));
        }
    }

    /** A count alone asks the engine without a statement. */
    public void testACancelledCountStops() {
        SearchTask task = task();
        task.cancel("the client left");
        for (QueryBuilder query : List.of(QueryBuilders.wildcardQuery("tag", "*1*"), QueryBuilders.rangeQuery("n").gte(5), QueryBuilders.matchAllQuery())) {
            SearchSourceBuilder count = new SearchSourceBuilder().size(0).trackTotalHits(true).query(query);
            assertTrue(search(count) > 0);
            try (ThreadContext.StoredContext reading = InfinoServices.readingFor(task)) {
                expectThrows(TaskCancelledException.class, () -> search(count));
            }
        }
    }

    /** An aggregation the coordinating node answers over every shard's table. */
    public void testACancelledFinalReduceStops() {
        SearchTask task = task();
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            // Planning a boolean term reads how many rows hold the field.
            .query(QueryBuilders.termQuery("flag", true))
            .aggregation(AggregationBuilders.cardinality("distinct").field("tag"));
        List<InfinoExactAggregation.Part> parts = TABLES.stream().map(t -> new InfinoExactAggregation.Part(t, "_na_", t, null, 0)).toList();
        InfinoExactAggregation shards = new InfinoExactAggregation("distinct", null, "cancelled-request", parts);
        InfinoExactAggregation.record("cancelled-request", task, source, 0L, TABLES.stream().collect(Collectors.toMap(t -> t, t -> InfinoAccess.NONE)));
        try {
            InternalAggregation.ReduceContext last = InternalAggregation.ReduceContext.forFinalReduction(
                BigArrays.NON_RECYCLING_INSTANCE,
                null,
                buckets -> {},
                PipelineAggregator.PipelineTree.EMPTY
            );
            assertEquals(GROUPS, ((Cardinality) shards.reduce(List.of(shards), last)).getValue());
            task.cancel("the client left");
            InfinoSqlStatements statements = new InfinoSqlStatements();
            withStatements(statements, () -> expectThrows(TaskCancelledException.class, () -> shards.reduce(List.of(shards), last)));
            assertEquals(List.of(), statements.sql);
        } finally {
            InfinoExactAggregation.forget("cancelled-request");
        }
    }

    /** A search, and a later page of its scroll, sent through the plugin's filters with their tasks. */
    public void testTheFiltersReadForTheTaskOfTheirRequest() throws Exception {
        ClusterService clusters = ClusterServiceUtils.createClusterService(pool);
        try {
            IndexMetadata index = IndexMetadata.builder("idx")
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                        .put(IndexMetadata.SETTING_INDEX_UUID, "cancelled-" + randomAlphaOfLength(8))
                        .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                        .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
                )
                .numberOfShards(1)
                .numberOfReplicas(0)
                .putMapping("{\"properties\":{\"n\":{\"type\":\"long\"}}}")
                .build();
            ClusterServiceUtils.setState(
                clusters,
                ClusterState.builder(clusters.state()).metadata(Metadata.builder().put(index, true)).routingTable(RoutingTable.builder().addAsNew(index).build())
            );
            InfinoServices.bind(clusters, pool);
            String table = InfinoPlugin.tables().ensure(index);
            assertEquals(3, InfinoNative.indexBatch(table, new String[] { "a", "b", "c" }, new String[] { "{\"n\":1}", "{\"n\":2}", "{\"n\":3}" }, 3).ok());
            InfinoSearchActionFilter searches = new InfinoSearchActionFilter(() -> clusters, () -> new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)), () -> null);
            InfinoScrollActionFilter scrolls = new InfinoScrollActionFilter(() -> clusters, () -> null);
            SearchTask gone = task();
            gone.cancel("the client left");

            SearchRequest request = new SearchRequest("idx").source(new SearchSourceBuilder().size(1).sort("n")).scroll(TimeValue.timeValueMinutes(1));
            expectThrows(TaskCancelledException.class, () -> through(searches, gone, SearchAction.NAME, request));
            String scroll = through(searches, task(), SearchAction.NAME, request).getScrollId();
            SearchScrollRequest page = new SearchScrollRequest(scroll).scroll(TimeValue.timeValueMinutes(1));
            expectThrows(TaskCancelledException.class, () -> through(scrolls, gone, SearchScrollAction.NAME, page));
            assertEquals("b", through(scrolls, task(), SearchScrollAction.NAME, page).getHits().getAt(0).getId());
            InfinoScrolls.close(List.of(scroll));

            // The second page reads again for the document it was handed before; wherever it is stopped, no hit is lost.
            String[] ids = { "a", "b", "c", "d" };
            SearchRequest two = new SearchRequest("idx").source(new SearchSourceBuilder().size(2).sort("n")).scroll(TimeValue.timeValueMinutes(1));
            int stopped = 0;
            for (int most = 1; most <= 4; most++) {
                assertEquals(0, InfinoNative.deleteOsids(table, ids, 4));
                InfinoNative.indexBatch(table, ids, new String[] { "{\"n\":1}", "{\"n\":2}", "{\"n\":3}", "{\"n\":5}" }, 4);
                String id = through(searches, task(), SearchAction.NAME, two).getScrollId();
                assertEquals(0, InfinoNative.deleteOsids(table, new String[] { "a" }, 1));
                InfinoNative.indexBatch(table, new String[] { "a" }, new String[] { "{\"n\":4}" }, 1);
                SearchScrollRequest next = new SearchScrollRequest(id).scroll(TimeValue.timeValueMinutes(1));
                SearchTask task = task();
                SearchResponse[] answer = new SearchResponse[1];
                withStatements(cancelling(task, most), () -> {
                    try {
                        answer[0] = through(scrolls, task, SearchScrollAction.NAME, next);
                    } catch (TaskCancelledException e) {
                        assertTrue(task.isCancelled());
                    }
                });
                if (answer[0] == null) {
                    stopped++;
                    answer[0] = through(scrolls, task(), SearchScrollAction.NAME, next);
                }
                assertEquals(List.of("c", "d"), Arrays.stream(answer[0].getHits().getHits()).map(SearchHit::getId).toList());
                InfinoScrolls.close(List.of(id));
            }
            assertTrue(stopped + " of 4 pages were stopped", stopped < 4);
            InfinoNative.dropTable(table);
        } finally {
            clusters.close();
        }
    }

    /** A shard's part of a search over a shard-mode index. */
    public void testACancelledShardSearchStops() throws Exception {
        IndexMetadata index = IndexMetadata.builder("idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "cancelled-" + randomAlphaOfLength(8))
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping("{\"properties\":{\"n\":{\"type\":\"long\"}}}")
            .build();
        IndexShard shard = mock(IndexShard.class);
        when(shard.indexSettings()).thenReturn(new IndexSettings(index, Settings.EMPTY));
        when(shard.shardId()).thenReturn(new ShardId(index.getIndex(), 0));
        SearchSourceBuilder count = new SearchSourceBuilder().size(0).trackTotalHits(true).query(QueryBuilders.rangeQuery("n").gte(5));
        ShardSearchRequest request = mock(ShardSearchRequest.class);
        when(request.source()).thenReturn(InfinoQueryExt.route(count, "cancelled-shard", false, 0L));
        when(request.numberOfShards()).thenReturn(1);
        SearchContext context = mock(SearchContext.class);
        when(context.indexShard()).thenReturn(shard);
        when(context.request()).thenReturn(request);
        SearchShardTask task = new SearchShardTask(1, "transport", "indices:data/read/search[phase/query]", "", TaskId.EMPTY_TASK_ID, Map.of());
        task.cancel("the client left");
        when(context.getTask()).thenReturn(task);
        expectThrows(TaskCancelledException.class, () -> new InfinoQueryPhaseSearcher().searchWith(context, mock(ContextIndexSearcher.class), null, null, false, false));
        InfinoNative.dropTable(InfinoPlugin.tables().ensure(index, 0));
    }

    private static <Request extends ActionRequest> SearchResponse through(InfinoActionFilter filter, Task task, String action, Request request) {
        PlainActionFuture<SearchResponse> answer = new PlainActionFuture<>();
        filter.filter(task, action, request, answer, (t, a, r, l) -> fail("[" + a + "] went past the filter"));
        return answer.actionGet();
    }

    private static long search(SearchSourceBuilder source) {
        return InfinoSearch.search(TABLES.stream().map(t -> new Index(t, "_na_")).toList(), Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime())
            .getHits()
            .getTotalHits()
            .value();
    }

    private static SearchTask task() {
        return new SearchTask(1, "transport", "indices:data/read/search", () -> "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    /** The statements the search ran for {@code task}, cancelled once {@code most} have run; it fails if one ran after. */
    private static int search(SearchTask task, int most) {
        InfinoSqlStatements statements = cancelling(task, most);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .aggregation(
                AggregationBuilders.terms("tag").field("tag").size(GROUPS)
                    .subAggregation(
                        AggregationBuilders.range("range").field("n").addUnboundedFrom(10)
                            .subAggregation(AggregationBuilders.significantTerms("every").field("tag"))
                    )
            );
        try (ThreadContext.StoredContext reading = InfinoServices.readingFor(task)) {
            withStatements(statements, () -> search(source));
            return statements.sql.size();
        } finally {
            assertTrue(statements.sql.size() + " statements ran", most == Integer.MAX_VALUE || statements.sql.size() <= most + TABLES.size());
        }
    }

    /** Cancels {@code task} once {@code most} statements have run. */
    private static InfinoSqlStatements cancelling(SearchTask task, int most) {
        return new InfinoSqlStatements() {
            @Override
            public synchronized void append(LogEvent event) {
                super.append(event);
                if (sql.size() == most) {
                    task.cancel("the client left");
                }
            }
        };
    }

    private static void withStatements(InfinoSqlStatements statements, Runnable work) {
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            work.run();
        } finally {
            Loggers.setLevel(logger, was);
            Loggers.removeAppender(logger, statements);
        }
    }
}
