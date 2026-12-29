/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

/** A table's count is its statement's, whichever way it is read. */
public class InfinoSmallCountTests extends OpenSearchTestCase {
    private static final String TABLE = "small_count";
    private static final String MAPPING = "{\"properties\":{\"k\":{\"type\":\"keyword\"},\"m\":{\"type\":\"keyword\"},\"l\":{\"type\":\"long\"},\"i\":{\"type\":\"integer\"},"
        + "\"d\":{\"type\":\"double\"},\"t\":{\"type\":\"date\"},\"n\":{\"type\":\"date_nanos\"},\"b\":{\"type\":\"boolean\"},\"a\":{\"type\":\"ip\"},\"x\":{\"type\":\"text\"}}}";
    private static final String[] WORDS = { "", " ", "a", "A", "ab", "é", "漢", "😀", "10", "it's", "x_y%" };

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, MAPPING);
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static String document(int i) {
        List<String> f = new ArrayList<>();
        if (!rarely()) f.add("\"k\":\"" + randomFrom(WORDS) + "\"");
        if (!rarely()) f.add("\"m\":" + (randomBoolean() ? "[\"a\",\"" + randomFrom("b", "c") + "\"]" : "\"b\""));
        if (!rarely()) f.add("\"l\":" + randomFrom("0", "-1", "9007199254740993", "9007199254740992", "7"));
        if (!rarely()) f.add("\"i\":" + (i % 1000));
        if (!rarely()) f.add("\"d\":" + randomFrom("0.0", "-0.0", "1.5", "-2.25", "0.1"));
        if (!rarely()) f.add("\"t\":" + between(-2, 2));
        if (!rarely()) f.add("\"n\":\"2020-01-01T00:00:00.00000" + between(0, 9) + "Z\"");
        if (!rarely()) f.add("\"b\":" + randomBoolean());
        if (!rarely()) f.add("\"a\":\"" + randomFrom("10.0.0.1", "10.0.0.2", "::1", "192.168.1.1") + "\"");
        if (!rarely()) f.add("\"x\":\"" + randomFrom("quick brown fox", "lazy dog", "brown dog") + "\"");
        return "{" + String.join(",", f) + "}";
    }

    private static void index(int from, int count) {
        String[] ids = IntStream.range(from, from + count).mapToObj(i -> "r" + i).toArray(String[]::new);
        String[] docs = IntStream.range(from, from + count).mapToObj(InfinoSmallCountTests::document).toArray(String[]::new);
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, ids, docs, count).failed());
    }

    private static QueryBuilder leaf() {
        return switch (between(0, 13)) {
            case 0 -> QueryBuilders.termQuery("k", randomFrom(WORDS));
            case 1 -> QueryBuilders.termsQuery("m", "a", "c");
            case 2 -> QueryBuilders.termQuery("l", 9007199254740993L);
            case 3 -> QueryBuilders.rangeQuery("d").gte(-0.0).lt(1.5);
            case 4 -> QueryBuilders.rangeQuery("t").gte("1970-01-01").lte("1970-01-01T00:00:00.001Z");
            case 5 -> QueryBuilders.rangeQuery("n").gt("2020-01-01T00:00:00.000004Z");
            case 6 -> QueryBuilders.termQuery("b", randomBoolean());
            case 7 -> QueryBuilders.termQuery("a", randomFrom("10.0.0.0/24", "::1"));
            case 8 -> QueryBuilders.matchQuery("x", randomFrom("brown", "lazy fox"));
            case 9 -> QueryBuilders.existsQuery(randomFrom("k", "m", "l", "x", "a", "none"));
            case 10 -> QueryBuilders.prefixQuery("k", randomFrom("a", "it", "x_"));
            case 11 -> QueryBuilders.wildcardQuery("k", randomFrom("*a*", "x_?%"));
            case 12 -> QueryBuilders.idsQuery().addIds("r1", "r2", "r9999");
            default -> QueryBuilders.rangeQuery("i").gte(between(0, 500));
        };
    }

    public void testAnyConditionCountsAsItsStatementDoes() {
        index(0, 900);
        index(300, 200);
        index(900, 100);
        for (int n = 0; n < 250; n++) {
            BoolQueryBuilder q = QueryBuilders.boolQuery();
            for (int c = between(1, 3); c > 0; c--) {
                switch (between(0, 2)) {
                    case 0 -> q.filter(leaf());
                    case 1 -> q.mustNot(leaf());
                    default -> q.filter(QueryBuilders.boolQuery().should(leaf()).should(leaf()));
                }
            }
            InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, new SearchSourceBuilder().query(q), 0);
            String where = plan.query().where();
            long expected = ((Number) InfinoNative.sqlRows("SELECT COUNT(*) AS c FROM " + plan.query().from() + " WHERE " + where).get(0).get("c")).longValue();
            assertEquals(where, expected, InfinoSearch.count(TABLE, plan.query()));
            int cap = randomFrom(1, 2, 11, 1000, 10001);
            assertEquals(where, Math.min(expected, cap), Math.min(cap, InfinoSearch.count(TABLE, plan.query(), cap)));
        }
    }

    public void testALongConditionOnASmallStack() throws Exception {
        index(0, 100);
        BoolQueryBuilder q = QueryBuilders.boolQuery();
        for (int i = 0; i < 230; i++) {
            q.should(QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("i").gte(i).lt(i + 1)).filter(QueryBuilders.rangeQuery("l").gte(-i)));
        }
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, new SearchSourceBuilder().query(q), 0);
        Object[] got = new Object[1];
        Thread t = new Thread(null, () -> {
            try {
                got[0] = InfinoSearch.count(TABLE, plan.query()) + " " + InfinoNative.countWhere(TABLE, List.of(plan.query().where()))[0];
            } catch (Throwable e) {
                got[0] = e;
            }
        }, "small-stack", 1 << 20);
        t.start();
        t.join();
        assertEquals(got[0].toString(), 2, got[0].toString().split(" ").length);
        assertEquals(got[0].toString().split(" ")[1], got[0].toString().split(" ")[0]);
    }
}
