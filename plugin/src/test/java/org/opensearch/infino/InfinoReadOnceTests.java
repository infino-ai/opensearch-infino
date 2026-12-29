/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.test.OpenSearchTestCase;

/**
 * A statement over several tables read as one names their union once
 * however often it reads it ({@link InfinoAggregationProcessor#readOnce}),
 * so the union's predicates count once against the engine's limit of AND /
 * OR connectives.
 */
public class InfinoReadOnceTests extends OpenSearchTestCase {

    /** A union of two tables as {@link InfinoAggregationProcessor#unionOf} writes it, a parenthesis and a quote inside a literal. */
    private static final String UNION = "(SELECT 0 AS \"_infino_shard\", \"a\" AS \"a\" FROM \"t0\" WHERE (\"a\" = 'x)''y' OR \"a\" = 'z')"
        + " UNION ALL SELECT 1 AS \"_infino_shard\", \"a\" AS \"a\" FROM \"t1\" WHERE (\"a\" = 'x)''y' OR \"a\" = 'z'))";

    public void testOneNamingIsLeftAsWritten() {
        String sql = "SELECT COUNT(*) AS n FROM " + UNION + " AS \"_infino_shards\" WHERE TRUE";
        assertEquals(sql, InfinoAggregationProcessor.readOnce(sql));
    }

    public void testTwoNamingsReadOneCommonTable() {
        String sql = "SELECT COUNT(*) AS n FROM (SELECT * FROM " + UNION + " AS \"_infino_shards\") k JOIN " + UNION + " d ON d.osid = k.osid";
        String once = InfinoAggregationProcessor.readOnce(sql);
        assertEquals(
            "WITH \"_infino_union_0\" AS " + UNION
                + " SELECT COUNT(*) AS n FROM (SELECT * FROM \"_infino_union_0\" AS \"_infino_shards\") k JOIN \"_infino_union_0\" d ON d.osid = k.osid",
            once
        );
        assertEquals(InfinoAggregationProcessor.connectives(UNION), InfinoAggregationProcessor.connectives(once));
    }

    public void testEachUnionNamedTwiceHasItsOwnName() {
        String other = UNION.replace("\"t1\"", "\"t2\"");
        String sql = "SELECT * FROM " + UNION + " a JOIN " + UNION + " b ON TRUE JOIN " + other + " c ON TRUE JOIN " + other + " d ON TRUE";
        assertEquals(
            "WITH \"_infino_union_0\" AS " + UNION + ", \"_infino_union_1\" AS " + other
                + " SELECT * FROM \"_infino_union_0\" a JOIN \"_infino_union_0\" b ON TRUE JOIN \"_infino_union_1\" c ON TRUE JOIN \"_infino_union_1\" d ON TRUE",
            InfinoAggregationProcessor.readOnce(sql)
        );
    }

    public void testAStatementWithNoUnionIsLeftAsWritten() {
        String sql = "SELECT COUNT(*) AS n FROM \"t0\" WHERE (\"a\" = 'x' OR \"a\" = 'y')";
        assertEquals(sql, InfinoAggregationProcessor.readOnce(sql));
    }

    /** A union of only some shards' branches starts at another shard's number, and is shared as one of every shard's is. */
    public void testAUnionOfSomeShardsIsReadOnceToo() {
        String some = "(SELECT 1 AS \"_infino_shard\", \"a\" AS \"a\" FROM \"t1\" WHERE (\"a\" = 'x' OR \"a\" = 'z'))";
        String sql = "SELECT * FROM " + UNION + " a JOIN " + some + " b ON TRUE JOIN " + some + " c ON TRUE";
        assertEquals(
            "WITH \"_infino_union_0\" AS " + some + " SELECT * FROM " + UNION
                + " a JOIN \"_infino_union_0\" b ON TRUE JOIN \"_infino_union_0\" c ON TRUE",
            InfinoAggregationProcessor.readOnce(sql)
        );
    }
}
