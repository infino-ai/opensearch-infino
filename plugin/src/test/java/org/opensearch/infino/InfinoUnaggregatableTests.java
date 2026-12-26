/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

/** Which aggregations a shard of an index fails to build, as stock fails it, by the index's mapping. */
public class InfinoUnaggregatableTests extends OpenSearchTestCase {

    /** A text field with a keyword sub-field, one with fielddata, a keyword, an ip, a long, an alias to the text field, and an object. */
    private static final Map<String, Object> PROPERTIES = Map.of(
        "service",
        Map.of("type", "text", "fields", Map.of("keyword", Map.of("type", "keyword"))),
        "tagged",
        Map.of("type", "text", "fielddata", true),
        "host",
        Map.of("type", "keyword"),
        "addr",
        Map.of("type", "ip"),
        "status",
        Map.of("type", "long"),
        "svc",
        Map.of("type", "alias", "path", "service"),
        "client",
        Map.of("properties", Map.of("ip", Map.of("type", "text")))
    );

    private static final MappingMetadata MAPPING = new MappingMetadata("_doc", Map.of("properties", PROPERTIES));

    private static String why(SearchSourceBuilder source) {
        return InfinoSearchChecks.unaggregatable(InfinoSearchChecks.fieldReads(source), MAPPING);
    }

    public void testATextFieldWithoutFielddataFailsAtAnyDepth() {
        String top = why(new SearchSourceBuilder().aggregation(AggregationBuilders.cardinality("c").field("client.ip")));
        assertTrue(top, top.startsWith("Text fields are not optimised for operations that require per-document field data"));
        assertTrue(top, top.contains("set fielddata=true on [client.ip]"));
        String nested = why(
            new SearchSourceBuilder().aggregation(
                AggregationBuilders.terms("t").field("host").subAggregation(AggregationBuilders.terms("s").field("service"))
            )
        );
        assertTrue(nested, nested.contains("set fielddata=true on [service]"));
        String composite = why(
            new SearchSourceBuilder().aggregation(new CompositeAggregationBuilder("c", List.of(new TermsValuesSourceBuilder("s").field("service"))))
        );
        assertTrue(composite, composite.contains("set fielddata=true on [service]"));
    }

    /** One field read by two types of aggregation is two reads: each type takes fields of its own. */
    public void testAFieldIsLookedUpOnceForEachTypeThatReadsIt() {
        assertEquals(
            List.of(
                new InfinoSearchChecks.FieldRead("host", "terms"),
                new InfinoSearchChecks.FieldRead("status", "sum"),
                new InfinoSearchChecks.FieldRead("status", "avg")
            ),
            List.copyOf(
                InfinoSearchChecks.fieldReads(
                    new SearchSourceBuilder().aggregation(
                        AggregationBuilders.terms("t").field("host").subAggregation(AggregationBuilders.sum("s").field("status"))
                    ).aggregation(AggregationBuilders.sum("total").field("status")).aggregation(AggregationBuilders.avg("a").field("status"))
                )
            )
        );
    }

    public void testAnAliasNamesItsTarget() {
        String why = why(new SearchSourceBuilder().aggregation(AggregationBuilders.terms("t").field("svc")));
        assertTrue(why, why.contains("set fielddata=true on [service]"));
    }

    public void testAFieldTheShardCanReadBuilds() {
        assertNull(why(new SearchSourceBuilder()));
        assertNull(why(new SearchSourceBuilder().aggregation(AggregationBuilders.terms("t").field("service.keyword"))));
        assertNull(why(new SearchSourceBuilder().aggregation(AggregationBuilders.terms("t").field("tagged"))));
        assertNull(why(new SearchSourceBuilder().aggregation(AggregationBuilders.cardinality("c").field("addr"))));
        assertNull(why(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("a").field("status"))));
        // A field the index does not map has no values to read, and fails nothing.
        assertNull(why(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("a").field("unmapped"))));
    }

    public void testAMetricOverNumbersOnAKeywordOrAnIpFails() {
        assertEquals(
            "Field [host] of type [keyword] is not supported for aggregation [avg]",
            why(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("a").field("host")))
        );
        assertEquals(
            "Field [addr] of type [ip] is not supported for aggregation [percentiles]",
            why(new SearchSourceBuilder().aggregation(AggregationBuilders.percentiles("p").field("addr")))
        );
        assertEquals(
            "Field [host] of type [keyword] is not supported for aggregation [date_histogram]",
            why(new SearchSourceBuilder().aggregation(AggregationBuilders.dateHistogram("h").field("host")))
        );
    }

    /** What a mapping refuses is kept by the mapping: a second search is told the same, and an index mapped another way its own. */
    public void testEachMappingKeepsItsOwnAnswers() {
        SearchSourceBuilder source = new SearchSourceBuilder().aggregation(AggregationBuilders.avg("a").field("host"));
        assertEquals("Field [host] of type [keyword] is not supported for aggregation [avg]", why(source));
        assertEquals(why(source), why(source));
        MappingMetadata numbers = new MappingMetadata("_doc", Map.of("properties", Map.of("host", Map.of("type", "long"))));
        assertNull(InfinoSearchChecks.unaggregatable(InfinoSearchChecks.fieldReads(source), numbers));
        assertNull(InfinoSearchChecks.unaggregatable(InfinoSearchChecks.fieldReads(source), null));
    }
}
