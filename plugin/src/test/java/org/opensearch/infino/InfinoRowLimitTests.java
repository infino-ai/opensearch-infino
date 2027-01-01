/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.Cardinality;
import org.opensearch.search.aggregations.metrics.Max;
import org.opensearch.search.aggregations.metrics.Percentiles;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Reads on a hosted account at its row limit, where the service refuses to
 * create a table and to add columns to one: a table that does not exist reads
 * as an empty index, and a column it lacks as a field with no value.
 */
public class InfinoRowLimitTests extends OpenSearchTestCase {

    /** The mapping the tables that exist were made from. */
    private static final String BEFORE = "\"level\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}";
    /** The fields a later mapping adds, one of each kind a read treats apart. */
    private static final String ADDED = ",\"region\":{\"type\":\"keyword\"},\"note\":{\"type\":\"text\",\"fields\":{\"raw\":{\"type\":\"keyword\"}}}"
        + ",\"took\":{\"type\":\"scaled_float\",\"scaling_factor\":100},\"span\":{\"type\":\"integer_range\"}"
        + ",\"at\":{\"type\":\"date\"},\"where\":{\"type\":\"alias\",\"path\":\"region\"}";
    /** A vector field a later mapping adds: a document must give it a value, so only a test that writes none maps it. */
    private static final String ADDED_VECTOR = ",\"vec\":{\"type\":\"knn_vector\",\"dimension\":16}";
    private static final int DOCS = 3;

    private RowLimitedService service;
    private InfinoTables tables;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        service = RowLimitedService.start(createTempDir());
        tables = new InfinoTables();
    }

    @Override
    public void tearDown() throws Exception {
        try {
            assertEquals("no write leaves the account", List.of(), service.misplaced);
        } finally {
            RowLimitedService.stop();
            super.tearDown();
        }
    }

    private static IndexMetadata index(String name, long mappingVersion, String fields) {
        return index(name, mappingVersion, fields, InfinoPlugin.MODE_PROXY, 1);
    }

    private static IndexMetadata index(String name, long mappingVersion, String fields, String mode, int shards) {
        IndexMetadata.Builder md = IndexMetadata.builder(name)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid")
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), mode)
            )
            .creationDate(1);
        try {
            return md.putMapping("{\"_doc\":{\"properties\":{" + fields + "}}}").mappingVersion(mappingVersion).build();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** An index whose table exists and holds {@link #DOCS} documents, its mapping since grown by {@link #ADDED}. */
    private IndexMetadata grown(String name) {
        String table = tables.ensure(index(name, 1, BEFORE));
        for (int i = 0; i < DOCS; i++) {
            assertEquals(1, InfinoNative.indexBatch(table, new String[] { "d" + i }, new String[] { "{\"level\":\"info\",\"n\":" + i + "}" }, 1).ok());
        }
        return index(name, 2, BEFORE + ADDED);
    }

    private SearchResponse search(SearchSourceBuilder source, IndexMetadata... indices) {
        Map<Index, IndexMetadata> of = new TreeMap<>((a, b) -> a.getName().compareTo(b.getName()));
        for (IndexMetadata md : indices) {
            of.put(md.getIndex(), md);
        }
        return InfinoSearch.search(List.copyOf(of.keySet()), i -> tables.forRead(of.get(i)), i -> InfinoAccess.NONE, source, false, null, System.nanoTime());
    }

    private static long total(SearchResponse response) {
        return response.getHits().getTotalHits().value();
    }

    /** A search of an index whose table does not exist finds nothing, whatever it asks, and makes no table. */
    public void testATableThatDoesNotExistReadsAsAnEmptyIndex() {
        service.full = true;
        IndexMetadata md = index("fresh", 1, BEFORE + ADDED);
        SearchSourceBuilder source = new SearchSourceBuilder().query(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("note", "slow")).filter(QueryBuilders.termQuery("level", "info"))
        )
            .sort("n", SortOrder.DESC)
            .aggregation(AggregationBuilders.terms("levels").field("level"))
            .aggregation(AggregationBuilders.cardinality("regions").field("region"))
            .aggregation(AggregationBuilders.max("top").field("n"));
        SearchResponse response = search(source, md);
        assertEquals(0, total(response));
        assertEquals(0, response.getAggregations().<Terms>get("levels").getBuckets().size());
        assertEquals(0, response.getAggregations().<Cardinality>get("regions").getValue());
        assertEquals(Double.NEGATIVE_INFINITY, response.getAggregations().<Max>get("top").getValue(), 0);
        assertNull(InfinoNative.getDoc(tables.forRead(md), "d0"));
        assertFalse("the read made no table", service.holds("os_fresh"));
    }

    /** Over an alias, an index whose table does not exist adds nothing to the others' answer, an aggregation over all of them included. */
    public void testAnIndexWithNoTableAddsNothingToASearchOverSeveral() {
        IndexMetadata held = grown("held");
        IndexMetadata other = grown("other");
        service.full = true;
        IndexMetadata fresh = index("fresh", 1, BEFORE + ADDED);
        SearchSourceBuilder source = new SearchSourceBuilder().size(10)
            .sort("region", SortOrder.ASC)
            .sort("n", SortOrder.DESC)
            .aggregation(AggregationBuilders.terms("levels").field("level"))
            .aggregation(AggregationBuilders.cardinality("ns").field("n"))
            .aggregation(AggregationBuilders.cardinality("regions").field("region"));
        SearchResponse response = search(source, fresh, held, other);
        assertEquals(0, response.getFailedShards());
        assertEquals(2 * DOCS, total(response));
        assertEquals(2 * DOCS, response.getAggregations().<Terms>get("levels").getBucketByKey("info").getDocCount());
        assertEquals(DOCS, response.getAggregations().<Cardinality>get("ns").getValue());
        assertEquals(0, response.getAggregations().<Cardinality>get("regions").getValue());
    }

    /** A query, sort or aggregation on a field the table has no column for reads it as a field no document has. */
    public void testAFieldTheTableLacksHasNoValue() {
        grown("grown");
        IndexMetadata md = index("grown", 2, BEFORE + ADDED + ADDED_VECTOR);
        service.full = true;
        for (QueryBuilder on : List.of(
            QueryBuilders.termQuery("region", "eu"),
            QueryBuilders.termQuery("where", "eu"),
            QueryBuilders.matchQuery("note", "slow"),
            QueryBuilders.matchPhraseQuery("note", "slow query"),
            QueryBuilders.termQuery("note.raw", "slow"),
            QueryBuilders.rangeQuery("took").gte(1),
            QueryBuilders.rangeQuery("at").gte("2026-01-01"),
            QueryBuilders.termQuery("span", 4),
            QueryBuilders.rangeQuery("span").gte(4),
            QueryBuilders.existsQuery("region"),
            QueryBuilders.existsQuery("span")
        )) {
            assertEquals(on.toString(), 0, total(search(new SearchSourceBuilder().query(on), md)));
            assertEquals("not " + on, DOCS, total(search(new SearchSourceBuilder().query(QueryBuilders.boolQuery().mustNot(on)), md)));
        }
        assertEquals(0, total(search(new SearchSourceBuilder().query(new InfinoKnnQueryBuilder("vec", new float[16], 2)), md)));
        for (String field : List.of("region", "where", "note.raw", "took", "at")) {
            SearchHit[] hits = search(new SearchSourceBuilder().sort(field, SortOrder.ASC).sort("n", SortOrder.DESC), md).getHits().getHits();
            assertEquals(field, List.of("d2", "d1", "d0"), Arrays.stream(hits).map(SearchHit::getId).toList());
        }
        SearchHit[] first = search(new SearchSourceBuilder().sort(SortBuilders.fieldSort("took").missing(7)), md).getHits().getHits();
        assertEquals(7.0, ((Number) first[0].getSortValues()[0]).doubleValue(), 0);
        SearchResponse response = search(
            new SearchSourceBuilder().query(QueryBuilders.termQuery("level", "info"))
                .aggregation(AggregationBuilders.terms("regions").field("region"))
                .aggregation(AggregationBuilders.terms("levels").field("level").subAggregation(AggregationBuilders.max("took").field("took"))),
            md
        );
        assertEquals(DOCS, total(response));
        assertEquals(0, response.getAggregations().<Terms>get("regions").getBuckets().size());
        assertEquals(DOCS, response.getAggregations().<Terms>get("levels").getBucketByKey("info").getDocCount());
    }

    /** Once rows are deleted, the next read declares the table whole, and reads what is then written. */
    public void testReadsSeeTheTableOnceThereIsRoom() {
        IndexMetadata md = grown("grown");
        IndexMetadata fresh = index("fresh", 1, BEFORE + ADDED);
        service.full = true;
        SearchSourceBuilder eu = new SearchSourceBuilder().query(QueryBuilders.termQuery("region", "eu"));
        assertEquals(0, total(search(eu, md)));
        assertEquals(0, total(search(new SearchSourceBuilder(), fresh)));
        service.full = false;
        for (IndexMetadata written : List.of(md, fresh)) {
            String table = tables.ensure(written);
            assertTrue(service.holds(table));
            assertEquals(List.of(), InfinoNative.indexBatch(table, new String[] { "new" }, new String[] { "{\"level\":\"info\",\"region\":\"eu\"}" }, 1).failed());
        }
        assertEquals(1, total(search(eu, md)));
        assertEquals(1, total(search(new SearchSourceBuilder(), fresh)));
        int asked = service.declarations.get();
        search(eu, md);
        assertEquals("a declared table is not declared again", asked, service.declarations.get());
    }

    /** A write is refused with the service's own answer, before and after a read went on without the table. */
    public void testAWriteIsStillRefused() {
        service.full = true;
        IndexMetadata md = index("fresh", 1, BEFORE);
        for (int i = 0; i < 2; i++) {
            InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, () -> tables.ensure(md));
            assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
            assertTrue(e.getMessage(), e.getMessage().contains("account row limit reached"));
            assertEquals("os_fresh", tables.forRead(md));
        }
    }

    /** A bulk that only deletes goes on, and removes rows: that is how an account gets below its limit. */
    public void testABulkThatOnlyDeletesIsTaken() {
        IndexMetadata md = grown("grown");
        service.full = true;
        DeleteRequest delete = new DeleteRequest("grown", "d0");
        String table = InfinoBulkActionFilter.tableToWrite(tables, md, List.of(delete));
        assertEquals(0, InfinoNative.deleteOsids(table, new String[] { "d0" }, 1));
        assertEquals(DOCS - 1, total(search(new SearchSourceBuilder(), md)));
        // One of an index with no table has nothing to remove.
        String none = InfinoBulkActionFilter.tableToWrite(tables, index("fresh", 1, BEFORE), List.of(delete));
        assertEquals(0, InfinoNative.deleteOsids(none, new String[] { "d0" }, 1));
        expectThrows(
            InfinoNative.InfinoException.class,
            () -> InfinoBulkActionFilter.tableToWrite(tables, md, List.of(delete, new IndexRequest("grown").id("d9").source("n", 9)))
        );
    }

    /** Serve {@code requests}, a bulk over {@code indices}, and give its items. */
    private BulkItemResponse[] bulk(List<DocWriteRequest<?>> requests, IndexMetadata... indices) {
        BulkRequest bulk = new BulkRequest();
        requests.forEach(bulk::add);
        Map<String, IndexMetadata> infino = new LinkedHashMap<>();
        for (IndexMetadata md : indices) {
            infino.put(md.getIndex().getName(), md);
        }
        AtomicReference<BulkResponse> answered = new AtomicReference<>();
        AtomicReference<Exception> failed = new AtomicReference<>();
        InfinoBulkActionFilter.serve(
            bulk,
            requests.stream().map(DocWriteRequest::index).toList(),
            infino,
            new BulkItemResponse[requests.size()],
            new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE),
            tables,
            ActionListener.wrap(answered::set, failed::set)
        );
        assertNull(String.valueOf(failed.get()), failed.get());
        return answered.get().getItems();
    }

    /** A bulk that writes and deletes, over a table that lacks a field of the mapping: its deletes remove rows, and each write is answered 429 in its own slot. */
    public void testABulkThatWritesTooStillDeletes() {
        IndexMetadata md = grown("grown");
        IndexMetadata other = grown("other");
        IndexMetadata fresh = index("fresh", 1, BEFORE);
        service.full = true;
        for (List<IndexMetadata> indices : List.of(List.of(md), List.of(md, other, fresh))) {
            String gone = indices.size() == 1 ? "d0" : "d1";
            List<DocWriteRequest<?>> requests = new ArrayList<>();
            for (IndexMetadata to : indices) {
                String name = to.getIndex().getName();
                requests.add(new IndexRequest(name).source("n", 9));
                requests.add(new DeleteRequest(name, gone));
                requests.add(new IndexRequest(name).id("c").create(true).source("n", 9));
                requests.add(new UpdateRequest(name, "d2").doc("n", 9));
                requests.add(new IndexRequest(name).id("x").source("n", 9).version(4));
            }
            BulkItemResponse[] items = bulk(requests, indices.toArray(IndexMetadata[]::new));
            for (int slot = 0; slot < items.length; slot++) {
                BulkItemResponse item = items[slot];
                DocWriteRequest<?> request = requests.get(slot);
                assertEquals(slot, item.getItemId());
                assertEquals(request.index(), item.getIndex());
                assertEquals(request.opType(), item.getOpType());
                if (request.opType() == DocWriteRequest.OpType.DELETE) {
                    assertEquals("fresh".equals(request.index()) ? RestStatus.NOT_FOUND : RestStatus.OK, item.status());
                    continue;
                }
                if ("x".equals(request.id())) {
                    assertEquals("refused for what it asks, full or not", RestStatus.BAD_REQUEST, item.status());
                    continue;
                }
                assertEquals(RestStatus.TOO_MANY_REQUESTS, item.status());
                assertNotNull(item.getId());
                assertTrue(item.getFailureMessage(), item.getFailureMessage().contains("account row limit reached"));
                assertTrue("as a full table answers a write", item.getFailure().getCause() instanceof OpenSearchRejectedExecutionException);
            }
        }
        assertEquals(List.of("d2"), Arrays.stream(search(new SearchSourceBuilder(), md).getHits().getHits()).map(SearchHit::getId).toList());
        assertEquals(DOCS - 1, total(search(new SearchSourceBuilder(), other)));
        assertFalse("no table is made", service.holds("os_fresh"));
    }

    /** Any other refusal of a table still fails a bulk that deletes too. */
    public void testABulkWhoseTableIsRefusedForAnythingElseFails() {
        IndexMetadata md = grown("grown");
        service.refusal = "{\"error\":\"schema: server returned 403: the key was refused for this call: the key may not write\",\"status\":403}";
        List<DocWriteRequest<?>> requests = List.of(new DeleteRequest("grown", "d0"), new IndexRequest("grown").id("a").source("n", 9));
        AssertionError e = expectThrows(AssertionError.class, () -> bulk(requests, md));
        assertTrue(e.getMessage(), e.getMessage().contains("the key may not write"));
        service.refusal = null;
        assertEquals(DOCS, total(search(new SearchSourceBuilder(), md)));
    }

    /** Aggregations over indices or shards none of which has a table answer as over empty indices, those that read all tables as one among them. */
    public void testAggregationsOverOnlyTablesThatDoNotExist() {
        service.full = true;
        IndexMetadata a = index("fresh-a", 1, BEFORE + ADDED);
        IndexMetadata b = index("fresh-b", 1, BEFORE + ADDED);
        IndexMetadata sharded = index("sharded", 1, BEFORE + ADDED, InfinoPlugin.MODE_SHARD, 2);
        SearchSourceBuilder source = new SearchSourceBuilder().query(QueryBuilders.matchAllQuery())
            .aggregation(AggregationBuilders.terms("levels").field("level").subAggregation(AggregationBuilders.cardinality("ns").field("n")))
            .aggregation(AggregationBuilders.cardinality("regions").field("region"))
            .aggregation(AggregationBuilders.percentiles("p").field("n"))
            .aggregation(AggregationBuilders.max("top").field("n"));
        for (IndexMetadata[] over : List.of(new IndexMetadata[] { a }, new IndexMetadata[] { a, b })) {
            SearchResponse response = search(source, over);
            assertEquals(0, response.getFailedShards());
            assertEquals(0, total(response));
            assertEmpty(response.getAggregations());
        }
        for (List<String> read : List.of(List.of(tables.forRead(a)), List.of(tables.forRead(a), tables.forRead(b)), tables.allForRead(sharded))) {
            List<InfinoSearch.Plan> plans = read.stream().map(table -> InfinoSearch.plan(table, source, System.currentTimeMillis())).toList();
            for (Long total : Arrays.asList(null, 0L)) {
                InfinoAggregationProcessor.Counted counted = new InfinoAggregationProcessor(a.getIndex()).evaluateOver(
                    source.aggregations().getAggregatorFactories(),
                    plans.get(0),
                    plans,
                    read,
                    total,
                    null,
                    null,
                    new InfinoRowMemory()
                );
                assertEquals(0, counted.total());
                assertEmpty(counted.aggregations());
            }
        }
    }

    private static void assertEmpty(Aggregations aggregations) {
        assertEquals(0, aggregations.<Terms>get("levels").getBuckets().size());
        assertEquals(0, aggregations.<Cardinality>get("regions").getValue());
        assertEquals(Double.NaN, aggregations.<Percentiles>get("p").percentile(50), 0);
        assertEquals(Double.NEGATIVE_INFINITY, aggregations.<Max>get("top").getValue(), 0);
    }

    /** A sort on a field the table lacks, of a type stock makes no unmapped field of, sorts every hit as missing. */
    public void testASortOnALackedFieldOfAnyTypeSortsEveryHitAsMissing() {
        grown("grown");
        IndexMetadata md = index(
            "grown",
            2,
            BEFORE + ",\"u\":{\"type\":\"unsigned_long\"},\"words\":{\"type\":\"token_count\",\"analyzer\":\"standard\"}"
                + ",\"same\":{\"type\":\"constant_keyword\",\"value\":\"x\"}"
        );
        service.full = true;
        Map<String, Object> missing = new LinkedHashMap<>();
        missing.put("u", Long.MAX_VALUE);
        missing.put("words", (long) Integer.MAX_VALUE);
        missing.put("same", null);
        missing.forEach((field, value) -> {
            SearchHit[] hits = search(new SearchSourceBuilder().sort(field, SortOrder.ASC).sort("n", SortOrder.DESC), md).getHits().getHits();
            assertEquals(field, List.of("d2", "d1", "d0"), Arrays.stream(hits).map(SearchHit::getId).toList());
            Object sorted = hits[0].getSortValues()[0];
            assertEquals(field, value, sorted instanceof Number number ? (Object) number.longValue() : sorted);
        });
    }

    /** SQL reads an index with no table as an empty one; a statement over it and another index says why it is not served. */
    public void testSqlOverATableThatDoesNotExist() {
        IndexMetadata held = grown("held");
        service.full = true;
        String table = tables.forRead(held);
        String none = tables.forRead(index("fresh", 1, BEFORE));
        InfinoSql.Part part = new InfinoSql.Part(none, Map.of("level", "\"level\""), false, null);
        String view = InfinoSql.view(List.of(part), false);
        String fresh = InfinoSql.readsJson(
            new InfinoSql.Reads(Map.of("fresh", view), Map.of(), Map.of(), Map.of(), Map.of(), Map.of("fresh", List.of(none)), Set.of())
        );
        assertTrue(InfinoNative.sqlRead("SELECT level FROM fresh", fresh, List.of(none)).contains("\"rows\":[]"));
        InfinoNative.InfinoException e = expectThrows(
            InfinoNative.InfinoException.class,
            () -> InfinoNative.sqlRead("SELECT level FROM fresh", fresh, List.of(none, table))
        );
        assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
        assertTrue(e.getMessage(), e.getMessage().contains("row limit"));
    }

    /** Any other refusal fails the read: it does not say that no row holds what the table would be read without. */
    public void testAnyOtherRefusalStillFailsTheRead() {
        IndexMetadata md = grown("grown");
        for (String refusal : List.of(
            "{\"error\":\"schema: server returned 403: the key was refused for this call: the key may not write\",\"status\":403}",
            "{\"error\":\"schema: server returned 429: rate limit exceeded\",\"status\":429}"
        )) {
            service.refusal = refusal;
            expectThrows(InfinoNative.InfinoException.class, () -> tables.forRead(md));
            expectThrows(InfinoNative.InfinoException.class, () -> tables.forRead(index("fresh", 1, BEFORE)));
        }
    }

    /** An index of several shards, some with a table and some without, reads the rows of those with one. */
    public void testShardsWithoutATableAddNothingToTheOthers() {
        IndexMetadata md = index("sharded", 1, BEFORE, InfinoPlugin.MODE_SHARD, 2);
        String held = tables.ensure(md, 0);
        assertEquals(1, InfinoNative.indexBatch(held, new String[] { "a" }, new String[] { "{\"level\":\"info\"}" }, 1).ok());
        service.full = true;
        List<String> both = tables.allForRead(md);
        assertEquals(2, both.size());
        assertFalse(InfinoNative.absent(both.get(0)));
        assertTrue(InfinoNative.absent(both.get(1)));
        assertEquals(List.of(held), InfinoNative.present(both, t -> t));
    }

    /** A deleted index leaves nothing behind of a table that was only read. */
    public void testADroppedTableIsNoLongerReadWithout() {
        service.full = true;
        String table = tables.forRead(index("fresh", 1, BEFORE));
        assertTrue(InfinoNative.absent(table));
        InfinoNative.dropTable(table);
        tables.forget(table);
        assertFalse(InfinoNative.absent(table));
        assertFalse(tables.keepsAnythingFor(table));
        // The next index of the name reads by its own mapping, though the last one's disagrees.
        IndexMetadata next = index("fresh", 1, "\"level\":{\"type\":\"long\"}");
        assertEquals(0, total(search(new SearchSourceBuilder().query(QueryBuilders.termQuery("level", 4)), next)));
    }

    /** A drop the service fails leaves the index read as an empty one: the table may still be there, and an index of the name made next is read. */
    public void testATableWhoseDropFailsIsStillReadWithout() {
        service.full = true;
        IndexMetadata md = index("fresh", 1, BEFORE);
        String table = tables.forRead(md);
        service.failsDrops = true;
        assertEquals(1, InfinoNative.dropTable(table));
        tables.forget(table);
        assertEquals(0, total(search(new SearchSourceBuilder().query(QueryBuilders.termQuery("level", "info")), md)));
        service.failsDrops = false;
        assertEquals(0, InfinoNative.dropTable(table));
        assertFalse(InfinoNative.absent(table));
    }
}
