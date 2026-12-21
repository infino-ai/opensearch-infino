/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.search.join.ScoreMode;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.Fuzziness;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryShardException;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.index.query.RegexpFlag;
import org.opensearch.index.query.SimpleQueryStringBuilder;
import org.opensearch.index.query.SimpleQueryStringFlag;
import org.opensearch.index.search.MatchQuery.ZeroTermsQuery;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoQueryTranslator.Translation;
import org.opensearch.test.OpenSearchTestCase;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The SQL a query-DSL tree translates to, over a log table's columns. */
public class InfinoQueryTranslatorTests extends OpenSearchTestCase {

    private static final String TABLE = "os_logs_0";
    private static final long NOW = Instant.parse("2026-10-24T12:00:00Z").toEpochMilli();

    private static Map<String, Column> columns() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("@timestamp", new Column("@timestamp", "ts", false, false).rangeIndexed());
        cols.put("level", new Column("level", "str", false, false));
        cols.put("message", new Column("message", "str", true, false));
        cols.put("status", new Column("status", "i64", false, false).rangeIndexed());
        cols.put("host.name", new Column("host.name", "str", false, false));
        return cols;
    }

    /** Every counted clause is required: a plain AND, with no count. */
    private static void assertAllOf(String where) {
        assertTrue(where, where.contains(" AND ") && !where.contains("count(*)") && !where.contains("CASE"));
    }

    private static Translation translate(QueryBuilder qb) {
        return InfinoQueryTranslator.translate(qb, columns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
    }

    /** Answers any read of the table with one row: whatever a query string's keyword clauses ask for, some row has it. */
    private static List<Map<String, Object>> aRowMatches(String sql) {
        return List.of(Map.of("infino_hit", 1));
    }

    public void testARangeOnADateColumnCarriesItsSpan() {
        // Both bounds as written: from the lower, inclusive, to the upper, exclusive.
        InfinoQueryTranslator.Span span = translate(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-02T00:00:00").lt("2023-01-02T10:00:00")).span();
        assertEquals(new InfinoQueryTranslator.Span("@timestamp", Instant.parse("2023-01-02T00:00:00Z").toEpochMilli(), Instant.parse("2023-01-02T10:00:00Z").toEpochMilli()), span);
        // gt and lte on a day round up to its last millisecond, so the span starts and ends a millisecond past it.
        span = translate(QueryBuilders.rangeQuery("@timestamp").gt("2023-01-01").lte("2023-01-02").format("yyyy-MM-dd")).span();
        assertEquals(Instant.parse("2023-01-02T00:00:00Z").toEpochMilli(), span.fromMillis());
        assertEquals(Instant.parse("2023-01-03T00:00:00Z").toEpochMilli(), span.untilMillis());
        // An open range, a range on a number, or anything but a range carries none.
        assertNull(translate(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-02T00:00:00")).span());
        assertNull(translate(QueryBuilders.rangeQuery("status").gte(500).lt(600)).span());
        assertNull(
            translate(QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-02T00:00:00").lt("2023-01-03T00:00:00")).filter(QueryBuilders.termQuery("level", "error")))
                .span()
        );
        assertNull(translate(QueryBuilders.matchAllQuery()).span());
        assertEquals(
            "arrow_cast('2023-01-02T00:00:00Z', 'Timestamp(Millisecond, Some(\"UTC\"))')",
            InfinoAggregationProcessor.timestampLiteral(Instant.parse("2023-01-02T00:00:00Z").toEpochMilli())
        );
    }

    public void testMatchAllAndFilters() {
        assertEquals("1=1", translate(QueryBuilders.matchAllQuery()).where());
        assertEquals("\"level\" = 'error'", translate(QueryBuilders.termQuery("level", "error")).where());
        assertEquals("\"host.name\" = 'n1'", translate(QueryBuilders.termQuery("host.name.keyword", "n1")).where());
        assertEquals("\"status\" IN (200, 204)", translate(QueryBuilders.termsQuery("status", java.util.List.of(200, 204))).where());
        assertEquals("(\"status\" >= 500 AND \"status\" < 600)", translate(QueryBuilders.rangeQuery("status").gte(500).lt(600)).where());
        assertEquals("\"level\" IS NOT NULL", translate(QueryBuilders.existsQuery("level")).where());
        assertEquals("\"host.name\" LIKE 'n%'", translate(QueryBuilders.prefixQuery("host.name", "n")).where());
        assertEquals("\"host.name\" LIKE 'n_de%'", translate(QueryBuilders.wildcardQuery("host.name", "n?de*")).where());
        assertEquals("osid IN ('a', 'b')", translate(QueryBuilders.idsQuery().addIds("a", "b")).where());
    }

    /** An object exists where any field under it does, and a pattern names the fields it matches; no field means no row. */
    public void testExistsOnAnObjectOrAPattern() {
        assertEquals("(\"host.name\" IS NOT NULL)", translate(QueryBuilders.existsQuery("host")).where());
        assertEquals(
            "(\"@timestamp\" IS NOT NULL OR \"status\" IS NOT NULL OR \"host.name\" IS NOT NULL)",
            translate(QueryBuilders.existsQuery("*t*")).where()
        );
        assertEquals("1=0", translate(QueryBuilders.existsQuery("missing")).where());
    }

    /**
     * A field with a column of its own exists where a column under it holds a value too: a
     * table written before a geo_point was kept whole holds the points given as objects in the
     * columns under it, and the points written since in the field's own column.
     */
    public void testExistsOnAFieldWithAColumnCountsTheColumnsUnderIt() {
        Map<String, Column> cols = columns();
        cols.put("loc", new Column("loc", "str", false, false));
        cols.put("loc.lat", new Column("loc.lat", "f64", false, false));
        cols.put("loc.lon", new Column("loc.lon", "f64", false, false));
        assertEquals(
            "(\"loc\" IS NOT NULL OR \"loc.lat\" IS NOT NULL OR \"loc.lon\" IS NOT NULL)",
            InfinoQueryTranslator.translate(QueryBuilders.existsQuery("loc"), cols, TABLE, NOW).where()
        );
        // A field with no column under it reads its own alone.
        assertEquals("\"level\" IS NOT NULL", InfinoQueryTranslator.translate(QueryBuilders.existsQuery("level"), cols, TABLE, NOW).where());
    }

    public void testDateRangeUsesDateMath() {
        Translation t = translate(QueryBuilders.rangeQuery("@timestamp").gte("now-15m").lte("now"));
        assertEquals("(\"@timestamp\" >= '2026-10-24T11:45:00Z' AND \"@timestamp\" <= '2026-10-24T12:00:00Z')", t.where());
        // An exclusive bound on a day rounds past the day.
        t = translate(QueryBuilders.rangeQuery("@timestamp").gt("2026-10-23"));
        assertEquals("(\"@timestamp\" > '2026-10-23T23:59:59.999Z')", t.where());
    }

    public void testATermOnADateCoversEveryInstantTheValueNames() {
        // As stock's date field reads a term: from the value rounded down to the value rounded up.
        String day = "(\"@timestamp\" >= '2026-10-24T00:00:00Z' AND \"@timestamp\" <= '2026-10-24T23:59:59.999Z')";
        assertEquals(day, translate(QueryBuilders.termQuery("@timestamp", "2026-10-24")).where());
        assertEquals(day, translate(QueryBuilders.matchQuery("@timestamp", "2026-10-24")).where());
        assertEquals(day, translate(QueryBuilders.queryStringQuery("@timestamp:2026-10-24")).where());
        assertEquals(
            "(\"@timestamp\" >= '2026-10-24T10:00:00Z' AND \"@timestamp\" <= '2026-10-24T10:59:59.999Z')",
            translate(QueryBuilders.termQuery("@timestamp", "2026-10-24T10")).where()
        );
        // A value to the millisecond is that instant alone.
        assertEquals("\"@timestamp\" = '2026-10-24T10:00:00.250Z'", translate(QueryBuilders.termQuery("@timestamp", "2026-10-24T10:00:00.250Z")).where());
        assertEquals(
            "\"@timestamp\" IN ('2026-10-24T10:00:00.250Z', '1970-01-01T00:00:01Z')",
            translate(QueryBuilders.termsQuery("@timestamp", "2026-10-24T10:00:00.250Z", 1000L)).where()
        );
        // A terms query with a day among its values: each value its own span.
        assertEquals(
            "(" + day + " OR \"@timestamp\" = '1970-01-01T00:00:01Z')",
            translate(QueryBuilders.termsQuery("@timestamp", "2026-10-24", 1000L)).where()
        );
    }

    public void testPhrasesOnExactColumnsAreEqualities() {
        // A match_phrase on a keyword column is the value as given (Dashboards' filter pills), never a quoted query.
        assertEquals("\"level\" = 'error'", translate(QueryBuilders.matchPhraseQuery("level", "error")).where());
        assertEquals("\"host.name\" = 'web-2'", translate(QueryBuilders.matchPhraseQuery("host.name", "web-2")).where());
        // A multi_match phrase over a text and a keyword column: the phrase on the text column, the value on the keyword one.
        Translation t = translate(QueryBuilders.multiMatchQuery("disk full", "message", "level").type(MultiMatchQueryBuilder.Type.PHRASE));
        assertEquals("(\"level\" = 'disk full' OR osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"disk full\"', 'or')))", t.where());
        assertEquals("\"os_logs_0\"", t.from());
    }

    public void testAFieldPatternSearchesTheTextFieldsItMatches() {
        // A pattern names the text fields it matches, as the fields themselves would.
        List<QueryBuilder[]> same = List.of(
            new QueryBuilder[] { QueryBuilders.multiMatchQuery("disk", "ti*"), QueryBuilders.multiMatchQuery("disk", "title") },
            new QueryBuilder[] {
                QueryBuilders.multiMatchQuery("disk", "mess*", "title"),
                QueryBuilders.multiMatchQuery("disk", "message", "title") },
            new QueryBuilder[] {
                QueryBuilders.queryStringQuery("disk").field("ti*"),
                QueryBuilders.queryStringQuery("disk").field("title") },
            new QueryBuilder[] {
                QueryBuilders.simpleQueryStringQuery("disk").field("mess*"),
                QueryBuilders.simpleQueryStringQuery("disk").field("message") }
        );
        for (QueryBuilder[] pair : same) {
            Translation pattern = translateWithTitle(pair[0]);
            Translation named = translateWithTitle(pair[1]);
            assertEquals(pair[0].toString(), named.where(), pattern.where());
            assertEquals(pair[0].toString(), named.from(), pattern.from());
        }
        // * reaches the keyword fields too, as stock's does (see DISK_ON_EVERY_FIELD); the number and date fields drop out, as it is lenient.
        assertEquals(
            "(\"level\" = 'disk' OR \"host.name\" = 'disk' OR text_match(\"message\", 'disk', 'or') OR text_match(\"title\", 'disk', 'or'))",
            translateWithTitle(QueryBuilders.multiMatchQuery("disk", "*")).where()
        );
        // A pattern matching no text field matches nothing, as stock's does.
        assertEquals("1=0", translateWithTitle(QueryBuilders.multiMatchQuery("disk", "nomatch*")).where());
    }

    public void testTextClauseBecomesTheSource() {
        Translation t = translate(QueryBuilders.matchQuery("message", "disk full"));
        assertEquals("1=1", t.where());
        assertEquals("token_match('os_logs_0', 'message', 'disk full', 'or')", t.from());
        assertEquals("bm25_search('os_logs_0', 'message', 'disk full', 10, 'or')", t.rankedFrom(10));

        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .must(QueryBuilders.matchPhraseQuery("message", "node 3"))
            .filter(QueryBuilders.termQuery("level", "error"));
        t = translate(b);
        // A phrase goes to the engine quoted: adjacent terms in order, through its positions. Beside
        // the word on its column the two are one search, which scores both.
        assertEquals("token_match('os_logs_0', 'message', '+disk +\"node 3\"', 'or')", t.from());
        assertEquals("(\"level\" = 'error')", t.where());
    }

    /**
     * A match's text is its words: a leading + or - or a quote in it is no
     * clause syntax to the engine, as it is none to OpenSearch's analyzer.
     * Before, "-error timeout" asked the engine for "timeout and not error".
     */
    public void testAMatchsTextIsAskedForAsPlainWords() {
        assertEquals("token_match('os_logs_0', 'message', 'error timeout', 'or')", translate(QueryBuilders.matchQuery("message", "-error timeout")).from());
        assertEquals("token_match('os_logs_0', 'message', 'a b c', 'or')", translate(QueryBuilders.matchQuery("message", "+a \"b c")).from());
        String where = translate(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "-error").operator(Operator.AND))).where();
        assertTrue(where, where.contains("text_match(\"message\", 'error', 'and')"));
        assertFalse(where, where.contains("-error"));
        // A term is not analyzed: -error is no term of the field, so it matches nothing, as on stock.
        assertEquals("1=0", translate(QueryBuilders.termQuery("message", "-error")).where());
        // Text with no term matches nothing rather than reaching the engine empty.
        String none = translate(QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("message", "--"))).where();
        assertTrue(none, none.contains("1=0"));
    }

    /** name.keyword over a text field is the field's whole value, compared exactly, as a keyword subfield holds it. */
    public void testAKeywordViewOfATextFieldComparesTheWholeValue() {
        assertEquals("\"message\" = 'disk full'", translate(QueryBuilders.termQuery("message.keyword", "disk full")).where());
        assertEquals("\"message\" LIKE 'disk%'", translate(QueryBuilders.prefixQuery("message.keyword", "disk")).where());
    }

    /** The hit statement for a translated query, with no sort, collapse, post_filter or search_after. */
    private static String hits(Translation t, Column collapse, int fetch) {
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            t,
            java.util.List.of(),
            null,
            null,
            collapse,
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        return InfinoSearch.hitStatement(plan, fetch, false);
    }

    /** The hit statement for a match_all sorted by {@code status}, under {@code collapse} (null for none). */
    private static String sortedHits(Column collapse) {
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            translate(QueryBuilders.matchAllQuery()),
            java.util.List.of(InfinoSearch.SortSpec.of(columns().get("status"), true)),
            null,
            null,
            collapse,
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        return InfinoSearch.hitStatement(plan, 10, false);
    }

    /** The hit statement for {@code t} sorted by {@code status}. */
    private static String sortedHitsOf(Translation t) {
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            t,
            java.util.List.of(InfinoSearch.SortSpec.of(columns().get("status"), true)),
            null,
            null,
            null,
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        return InfinoSearch.hitStatement(plan, 10, false);
    }

    /**
     * A sorted page ranks nothing, so its plain-words text clause is a
     * text_match on the table's rows, which the engine's top-k checks row by
     * row in the sort's order. A phrase needs the token index and keeps it.
     */
    public void testASortedPagesPlainWordsAreAPredicateOnTheTable() {
        String plain = sortedHitsOf(translate(QueryBuilders.matchQuery("message", "error timeout")));
        assertTrue(plain, plain.contains(" FROM \"os_logs_0\" WHERE (1=1) AND text_match(\"message\", 'error timeout', 'or') ORDER BY "));
        assertFalse(plain, plain.contains("token_match("));
        String phrase = sortedHitsOf(translate(QueryBuilders.matchPhraseQuery("message", "error timeout")));
        assertTrue(phrase, phrase.contains(" FROM token_match("));
    }

    public void testASortedPageReadsItsSourcesAfterTheSort() {
        // The sort weighs every row it keeps; its statement selects ids and sort
        // values only, and the page's sources are read by id afterwards.
        String sorted = sortedHits(null);
        assertTrue(sorted, sorted.startsWith("SELECT osid, \"status\" AS \"status\" FROM \"os_logs_0\" WHERE 1=1 ORDER BY "));
        assertFalse(sorted, sorted.contains("source"));
        // A collapse keeps the first row of each value through a window, whose rows carry their sources.
        String collapsed = sortedHits(columns().get("level"));
        assertTrue(collapsed, collapsed.startsWith("SELECT osid, source, "));
    }

    /** {@code t} over {@code sorts} then the row id, as a request's plan orders it. */
    private static InfinoSearch.Plan sortedPlan(Translation t, java.util.List<InfinoSearch.SortSpec> sorts) {
        return sortedPlan(columns(), t, sorts, null);
    }

    /** As {@link #sortedPlan(Translation, java.util.List)}, over {@code cols} and with {@code postWhere} (null for none). */
    private static InfinoSearch.Plan sortedPlan(Map<String, Column> cols, Translation t, java.util.List<InfinoSearch.SortSpec> sorts, String postWhere) {
        java.util.List<InfinoSearch.SortSpec> all = new ArrayList<>(sorts);
        all.add(InfinoSearch.SortSpec.rowId());
        return new InfinoSearch.Plan(TABLE, cols, t, all, null, postWhere, null, null, java.util.List.of(), InfinoAccess.NONE, NOW);
    }

    public void testASortedPageTheRangeIndexAloneAnswersReadsItsSourcesInItsStatement() {
        org.opensearch.search.sort.SortOrder desc = org.opensearch.search.sort.SortOrder.DESC;
        InfinoSearch.Keyset whole = InfinoSearch.Keyset.WHOLE;
        // A range-indexed numeric or date column then the row id, over every
        // row: the range index picks the page's rows, and the engine reads
        // the sources of those rows alone.
        InfinoSearch.Plan plan = sortedPlan(translate(QueryBuilders.matchAllQuery()), statusSort(desc, null));
        assertTrue(InfinoSearch.sourceInSortedStatement(plan, 10, whole));
        assertTrue(InfinoSearch.selectsSource(plan, 10, whole, true));
        String sql = InfinoSearch.hitStatement(plan, 10, false, whole, 10_000, InfinoSearch.selectsSource(plan, 10, whole, true));
        assertTrue(sql, sql.startsWith("SELECT osid, source, \"status\" AS \"status\", \"_id\" AS \"_id\" FROM \"os_logs_0\" WHERE 1=1 ORDER BY "));
        // A page whose hits need no source selects none.
        assertFalse(InfinoSearch.selectsSource(plan, 10, whole, false));
        String bare = InfinoSearch.hitStatement(plan, 10, false, whole, 10_000, InfinoSearch.selectsSource(plan, 10, whole, false));
        assertFalse(bare, bare.contains("source"));
        // One bounded range on the sort column is the range index's too.
        java.util.List<InfinoSearch.SortSpec> byTime = java.util.List.of(InfinoSearch.SortSpec.of(columns().get("@timestamp"), false));
        Translation span = translate(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-02T00:00:00").lt("2023-01-03T00:00:00"));
        assertTrue(InfinoSearch.sourceInSortedStatement(sortedPlan(span, byTime), 10, whole));
        // The same range under a post_filter, or on another column than the sort's, is checked on each row.
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(columns(), span, byTime, "\"status\" = 500"), 10, whole));
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(span, statusSort(desc, null)), 10, whole));
        // Any other predicate has the engine walk the index checking each row,
        // and a walk that gives up reads every matching row: a term, plain
        // words, a phrase, or a range nested in a bool.
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(translate(QueryBuilders.termQuery("level", "error")), byTime), 10, whole));
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(translate(QueryBuilders.matchQuery("message", "error timeout")), byTime), 10, whole));
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(translate(QueryBuilders.matchPhraseQuery("message", "error timeout")), byTime), 10, whole));
        Translation nested = translate(
            QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-02T00:00:00").lt("2023-01-03T00:00:00"))
        );
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(nested, byTime), 10, whole));
        // A selective filter, whose walk would give up, reads its sources by id.
        InfinoSearch.Plan rare = sortedPlan(translate(QueryBuilders.termQuery("level", "fatal")), byTime);
        String rareSql = InfinoSearch.hitStatement(rare, 10, false, whole, 10_000, InfinoSearch.selectsSource(rare, 10, whole, true));
        assertFalse(rareSql, rareSql.contains("source"));
        // A keyword column has no range index; a missing value or missing first is not the column's own order.
        java.util.List<InfinoSearch.SortSpec> byLevel = java.util.List.of(InfinoSearch.SortSpec.of(columns().get("level"), false));
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(translate(QueryBuilders.matchAllQuery()), byLevel), 10, whole));
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(translate(QueryBuilders.matchAllQuery()), statusSort(desc, "_first")), 10, whole));
        assertFalse(InfinoSearch.sourceInSortedStatement(sortedPlan(translate(QueryBuilders.matchAllQuery()), statusSort(desc, 0)), 10, whole));
        // A deep page reads its rows first and the returned ones' sources by id.
        assertFalse(InfinoSearch.sourceInSortedStatement(plan, InfinoSearch.SORTED_SOURCE_ROWS + 1, whole));
        int deepFetch = InfinoSearch.SORTED_SOURCE_ROWS + 1;
        String deep = InfinoSearch.hitStatement(plan, deepFetch, false, whole, 10_000, InfinoSearch.selectsSource(plan, deepFetch, whole, true));
        assertFalse(deep, deep.contains("source"));
        // After the sort's value alone, the present part is one more range on the column.
        InfinoSearch.Plan afterValue = afterPlan(new Object[] { 404 }, null);
        assertTrue(InfinoSearch.sourceInSortedStatement(afterValue, 10, InfinoSearch.Keyset.PRESENT));
        assertFalse(InfinoSearch.sourceInSortedStatement(afterValue, 10, InfinoSearch.Keyset.MISSING));
        // A keyset that also breaks ties by id is a predicate the engine walks, in either part.
        InfinoSearch.Plan after = afterPlan(new Object[] { 404, "7" }, null);
        assertFalse(InfinoSearch.sourceInSortedStatement(after, 10, InfinoSearch.Keyset.PRESENT));
        assertFalse(InfinoSearch.sourceInSortedStatement(after, 10, InfinoSearch.Keyset.MISSING));
        InfinoSearch.Keyset presentPart = InfinoSearch.Keyset.PRESENT;
        String present = InfinoSearch.hitStatement(after, 10, false, presentPart, 10_000, InfinoSearch.selectsSource(after, 10, presentPart, true));
        assertFalse(present, present.contains("source"));
        assertFalse(InfinoSearch.sourceInSortedStatement(afterPlan(new Object[] { null, "7" }, null), 10, whole));
        // A collapse's statement reads its sources as before.
        assertFalse(InfinoSearch.sourceInSortedStatement(afterPlan(null, columns().get("level")), 10, whole));
    }

    public void testAColumnWithNoRangeIndexReadsItsSourcesById() {
        // A numeric field mapped "index": false: the table keeps no range index on its column.
        Map<String, Column> cols = columns();
        cols.put("bytes", new Column("bytes", "i64", false, false));
        Translation all = InfinoQueryTranslator.translate(QueryBuilders.matchAllQuery(), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        java.util.List<InfinoSearch.SortSpec> byBytes = java.util.List.of(InfinoSearch.SortSpec.of(cols.get("bytes"), true));
        InfinoSearch.Plan plan = sortedPlan(cols, all, byBytes, null);
        InfinoSearch.Keyset whole = InfinoSearch.Keyset.WHOLE;
        assertFalse(InfinoSearch.sourceInSortedStatement(plan, 10, whole));
        String sql = InfinoSearch.hitStatement(plan, 10, false, whole, 10_000, InfinoSearch.selectsSource(plan, 10, whole, true));
        assertFalse(sql, sql.contains("source"));
        // The same column with its range index does.
        cols.put("bytes", cols.get("bytes").rangeIndexed());
        byBytes = java.util.List.of(InfinoSearch.SortSpec.of(cols.get("bytes"), true));
        assertTrue(InfinoSearch.sourceInSortedStatement(sortedPlan(cols, all, byBytes, null), 10, whole));
    }

    /** The sorts of a request sorted on {@code status} in {@code order}, with {@code missing} (null for none). */
    private static java.util.List<InfinoSearch.SortSpec> statusSort(org.opensearch.search.sort.SortOrder order, Object missing) {
        org.opensearch.search.sort.FieldSortBuilder sort = org.opensearch.search.sort.SortBuilders.fieldSort("status").order(order);
        if (missing != null) {
            sort.missing(missing);
        }
        return InfinoSearch.sorts(java.util.List.of(sort), columns(), NOW);
    }

    /** A match_all over {@code sorts} then the row id, continuing after {@code after}. */
    private static InfinoSearch.Plan afterSorted(java.util.List<InfinoSearch.SortSpec> sorts, Object[] after) {
        return afterSorted(sorts, after, null);
    }

    /** A match_all sorted by {@code status} descending, then by the row id, continuing after {@code after}, under {@code collapse}. */
    private static InfinoSearch.Plan afterPlan(Object[] after, Column collapse) {
        return afterSorted(java.util.List.of(InfinoSearch.SortSpec.of(columns().get("status"), true)), after, collapse);
    }

    /** A match_all over {@code sorts} then the row id, continuing after {@code after}, under {@code collapse}. */
    private static InfinoSearch.Plan afterSorted(java.util.List<InfinoSearch.SortSpec> sorts, Object[] after, Column collapse) {
        java.util.List<InfinoSearch.SortSpec> all = new ArrayList<>(sorts);
        all.add(InfinoSearch.SortSpec.rowId());
        return new InfinoSearch.Plan(
            TABLE,
            columns(),
            translate(QueryBuilders.matchAllQuery()),
            all,
            null,
            null,
            collapse,
            after,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
    }

    public void testASortsMissingPutsTheMissingRowsWhereItSays() {
        org.opensearch.search.sort.SortOrder desc = org.opensearch.search.sort.SortOrder.DESC;
        // _last, or none, keeps them last in either direction.
        assertEquals(java.util.List.of("\"status\" DESC NULLS LAST"), InfinoSearch.orderBy(statusSort(desc, null)));
        assertEquals(java.util.List.of("\"status\" DESC NULLS LAST"), InfinoSearch.orderBy(statusSort(desc, "_last")));
        // _first puts them first, in either direction.
        assertEquals(java.util.List.of("\"status\" DESC NULLS FIRST"), InfinoSearch.orderBy(statusSort(desc, "_first")));
        assertEquals(
            java.util.List.of("\"status\" ASC NULLS FIRST"),
            InfinoSearch.orderBy(statusSort(org.opensearch.search.sort.SortOrder.ASC, "_first"))
        );
        // A value stands in for a missing one, which then sorts as that value.
        InfinoSearch.SortSpec custom = statusSort(desc, 300).get(0);
        assertEquals("COALESCE(\"status\", 300)", custom.expr());
        assertFalse(custom.nullsFirst());
        expectThrows(IllegalArgumentException.class, () -> statusSort(desc, "not a number"));
    }

    public void testASortsMissingValueIsReadAsStockReadsIt() {
        org.opensearch.search.sort.SortOrder desc = org.opensearch.search.sort.SortOrder.DESC;
        // An integer stays exact past a double's precision, and a fraction is cut to a long.
        assertEquals("COALESCE(\"status\", 9007199254740993)", statusSort(desc, 9007199254740993L).get(0).expr());
        assertEquals("COALESCE(\"status\", 3)", statusSort(desc, 3.5).get(0).expr());
        assertEquals("COALESCE(\"status\", 300)", statusSort(desc, "300").get(0).expr());
        expectThrows(IllegalArgumentException.class, () -> statusSort(desc, "3.5"));
        // A date's is its epoch milliseconds, as a literal of the column's type.
        org.opensearch.search.sort.FieldSortBuilder date = org.opensearch.search.sort.SortBuilders.fieldSort("@timestamp").order(desc).missing(1000);
        assertEquals(
            "COALESCE(\"@timestamp\", arrow_cast(1000, 'Timestamp(Millisecond, Some(\"UTC\"))'))",
            InfinoSearch.sorts(java.util.List.of(date), columns(), NOW).get(0).expr()
        );
        org.opensearch.search.sort.FieldSortBuilder dateText = org.opensearch.search.sort.SortBuilders.fieldSort("@timestamp").order(desc).missing("2020-01-01");
        expectThrows(IllegalArgumentException.class, () -> InfinoSearch.sorts(java.util.List.of(dateText), columns(), NOW));
    }

    /**
     * A query string's word on the date field it names is read in the
     * query's time_zone, as stock reads it; a quoted phrase is read through
     * the field's term query, in UTC.
     */
    public void testAQueryStringDayOnANamedDateFieldIsReadInItsTimeZone() {
        assertEquals(
            "(\"@timestamp\" >= '2026-10-23T19:00:00Z' AND \"@timestamp\" <= '2026-10-24T18:59:59.999Z')",
            translate(QueryBuilders.queryStringQuery("@timestamp:2026-10-24").timeZone("+05:00")).where()
        );
        assertEquals(
            "(\"@timestamp\" >= '2026-10-24T04:00:00Z' AND \"@timestamp\" <= '2026-10-25T03:59:59.999Z')",
            translate(QueryBuilders.queryStringQuery("@timestamp:2026-10-24").timeZone("America/New_York")).where()
        );
        assertEquals(
            "(\"@timestamp\" >= '2026-10-24T00:00:00Z' AND \"@timestamp\" <= '2026-10-24T23:59:59.999Z')",
            translate(QueryBuilders.queryStringQuery("@timestamp:\"2026-10-24\"").timeZone("+05:00")).where()
        );
    }

    /**
     * A query string's range on a date field, bracketed or a comparison, is
     * read in its time_zone too, as stock reads it: so one string reads all
     * its dates in one zone.
     */
    public void testAQueryStringRangeOnADateFieldIsReadInItsTimeZone() {
        assertEquals(
            translate(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24").timeZone("+05:00")).where(),
            translate(QueryBuilders.queryStringQuery("@timestamp:>=2026-10-24").timeZone("+05:00")).where()
        );
        assertEquals(
            translate(QueryBuilders.rangeQuery("@timestamp").lt("2026-10-24").timeZone("America/New_York")).where(),
            translate(QueryBuilders.queryStringQuery("@timestamp:<2026-10-24").timeZone("America/New_York")).where()
        );
        assertEquals(
            translate(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24").lte("2026-10-25").timeZone("+05:00")).where(),
            translate(QueryBuilders.queryStringQuery("@timestamp:[2026-10-24 TO 2026-10-25]").timeZone("+05:00")).where()
        );
        // With none set, UTC, and on a number field the zone changes nothing.
        assertEquals(
            translate(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24")).where(),
            translate(QueryBuilders.queryStringQuery("@timestamp:>=2026-10-24")).where()
        );
        assertEquals(
            translate(QueryBuilders.rangeQuery("status").gte(500)).where(),
            translate(QueryBuilders.queryStringQuery("status:>=500").timeZone("+05:00")).where()
        );
        assertNotEquals(
            translate(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24")).where(),
            translate(QueryBuilders.queryStringQuery("@timestamp:>=2026-10-24").timeZone("+05:00")).where()
        );
    }

    /** The sort on a field the table has no column for, asc, with {@code unmappedType} and {@code missing} (null for none). */
    private static InfinoSearch.SortSpec unmappedSort(String unmappedType, Object missing) {
        org.opensearch.search.sort.FieldSortBuilder sort = org.opensearch.search.sort.SortBuilders.fieldSort("region").unmappedType(unmappedType);
        if (missing != null) {
            sort.missing(missing);
        }
        java.util.List<InfinoSearch.SortSpec> sorts = InfinoSearch.sorts(java.util.List.of(sort), columns(), NOW);
        assertEquals(1, sorts.size());
        return sorts.get(0);
    }

    public void testASortWithAnUnmappedTypeReadsAFieldWithNoColumnAsMissingEverywhere() {
        // Without unmapped_type the sort is refused, as before.
        expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearch.sorts(java.util.List.of(org.opensearch.search.sort.SortBuilders.fieldSort("region")), columns(), NOW)
        );
        // Every row missing, each carries the type's stand-in, as stock's do.
        assertEquals((long) Integer.MAX_VALUE, unmappedSort("boolean", null).orStandIn(null));
        assertEquals((long) Integer.MIN_VALUE, unmappedSort("boolean", "_first").orStandIn(null));
        assertEquals((long) Integer.MAX_VALUE, unmappedSort("integer", null).orStandIn(null));
        assertEquals(Long.MAX_VALUE, unmappedSort("long", null).orStandIn(null));
        assertEquals(Long.MAX_VALUE, unmappedSort("date", null).orStandIn(null));
        assertEquals(Double.POSITIVE_INFINITY, unmappedSort("double", null).orStandIn(null));
        assertNull(unmappedSort("keyword", null).orStandIn(null));
        assertEquals(java.util.List.of("CAST(NULL AS BIGINT) ASC NULLS LAST"), InfinoSearch.orderBy(java.util.List.of(unmappedSort("boolean", null))));
        // A missing value stands in for every row.
        assertEquals("COALESCE(CAST(NULL AS BIGINT), 7)", unmappedSort("long", 7).expr());
        // A type the table does not serve is refused, and the refusal does not call it unknown.
        IllegalArgumentException bogus = expectThrows(IllegalArgumentException.class, () -> unmappedSort("bogus", null));
        assertEquals("[infino] a sort on [region] with unmapped_type [bogus] is not served", bogus.getMessage());
    }

    /**
     * The unmapped types stock serves with a null sort value, those it
     * refuses, and unsigned_long, whose stand-in is past every long, as
     * stock 3.9 answers each.
     */
    public void testASortWithAnUnmappedTypeServesAndRefusesAsStock() {
        for (String type : java.util.List.of("integer_range", "long_range", "float_range", "double_range", "date_range", "ip_range", "join")) {
            assertNull(type, unmappedSort(type, null).orStandIn(null));
            assertEquals(type, java.util.List.of("CAST(NULL AS VARCHAR) ASC NULLS LAST"), InfinoSearch.orderBy(java.util.List.of(unmappedSort(type, null))));
        }
        for (String type : java.util.List.of("text", "match_only_text")) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> unmappedSort(type, null));
            assertTrue(e.getMessage(), e.getMessage().startsWith("Text fields are not optimised for operations that require per-document field data"));
            assertTrue(e.getMessage(), e.getMessage().contains("set fielddata=true on [__anonymous_" + type + "]"));
        }
        assertEquals("Field [scaling_factor] is required", expectThrows(IllegalArgumentException.class, () -> unmappedSort("scaled_float", null)).getMessage());
        assertEquals(
            "Field [__anonymous_constant_keyword] is missing required parameter [value]",
            expectThrows(org.opensearch.OpenSearchParseException.class, () -> unmappedSort("constant_keyword", null)).getMessage()
        );
        assertEquals(
            "[infino] a sort on [region] with unmapped_type [unsigned_long] is not served",
            expectThrows(IllegalArgumentException.class, () -> unmappedSort("unsigned_long", null)).getMessage()
        );
    }

    /**
     * A field the index maps but the table keeps no column of is not
     * unmapped: stock sorts by its values, so the sort is refused rather
     * than read as the unmapped type.
     */
    public void testASortWithAnUnmappedTypeOnAMappedFieldWithNoColumnIsRefused() {
        String table = "os_unmapped_sort_0";
        InfinoNative.keepMapping(table, "{\"properties\":{\"region\":{\"type\":\"integer_range\"}}}", true);
        try {
            org.opensearch.search.sort.FieldSortBuilder sort = org.opensearch.search.sort.SortBuilders.fieldSort("region").unmappedType("boolean");
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> InfinoSearch.sorts(java.util.List.of(sort), columns(), java.util.Set.of(), java.util.Set.of(), NOW, false, table)
            );
            assertTrue(e.getMessage(), e.getMessage().contains("which the table has no column for"));
            org.opensearch.search.sort.FieldSortBuilder other = org.opensearch.search.sort.SortBuilders.fieldSort("nowhere").unmappedType("boolean");
            assertEquals(
                (long) Integer.MAX_VALUE,
                InfinoSearch.sorts(java.util.List.of(other), columns(), java.util.Set.of(), java.util.Set.of(), NOW, false, table).get(0).orStandIn(null)
            );
        } finally {
            InfinoNative.forgetMapping(table);
        }
    }

    /**
     * An object, a nested field and an object with {@code enabled: false}
     * have no value of their own, and stock has no field type for them: a
     * sort on one with an {@code unmapped_type} reads it as unmapped, as a
     * sort on a field the index does not map.
     */
    public void testASortWithAnUnmappedTypeOnAnObjectPathReadsItAsUnmapped() {
        String table = "os_unmapped_sort_objects_0";
        InfinoNative.keepMapping(
            table,
            "{\"properties\":{\"obj\":{\"properties\":{\"a\":{\"type\":\"keyword\"}}},"
                + "\"nst\":{\"type\":\"nested\",\"properties\":{\"b\":{\"type\":\"keyword\"}}},"
                + "\"off\":{\"type\":\"object\",\"enabled\":false}}}",
            true
        );
        try {
            for (String field : List.of("obj", "nst", "off", "off.z")) {
                org.opensearch.search.sort.FieldSortBuilder sort = org.opensearch.search.sort.SortBuilders.fieldSort(field).unmappedType("boolean");
                assertEquals(
                    field,
                    (long) Integer.MAX_VALUE,
                    InfinoSearch.sorts(java.util.List.of(sort), columns(), java.util.Set.of(), java.util.Set.of(), NOW, false, table).get(0).orStandIn(null)
                );
            }
            assertFalse(InfinoNative.maps(table, "obj"));
            assertTrue(InfinoNative.maps(table, "obj.a"));
        } finally {
            InfinoNative.forgetMapping(table);
        }
    }

    public void testACollapseUnderASortsMissingValueKeepsItsOwnValue() {
        // The sort selects the stand-in under the column's name; the collapse value is the column's own.
        java.util.List<InfinoSearch.SortSpec> sorts = new ArrayList<>(statusSort(org.opensearch.search.sort.SortOrder.DESC, 3));
        sorts.add(InfinoSearch.SortSpec.rowId());
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            translate(QueryBuilders.matchAllQuery()),
            sorts,
            null,
            null,
            columns().get("status"),
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        String sql = InfinoSearch.hitStatement(plan, 10, false);
        assertTrue(sql, sql.contains("COALESCE(\"status\", 3) AS \"status\""));
        assertTrue(sql, sql.contains(", \"status\" AS \"collapse_key\""));
    }

    public void testACollapseKeyAliasStepsAroundAFieldOfItsName() {
        // A field named collapse_key (or collapse_rank) would make the
        // statement's own alias ambiguous, so the alias takes a leading underscore.
        Map<String, Column> cols = new LinkedHashMap<>(columns());
        cols.put("collapse_key", new Column("collapse_key", "str", false, false));
        cols.put("collapse_rank", new Column("collapse_rank", "i64", false, false));
        java.util.List<InfinoSearch.SortSpec> sorts = java.util.List.of(InfinoSearch.SortSpec.of(cols.get("collapse_key"), false), InfinoSearch.SortSpec.rowId());
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            cols,
            translate(QueryBuilders.matchAllQuery()),
            sorts,
            null,
            null,
            cols.get("status"),
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        assertEquals("_collapse_key", InfinoSearch.freeAlias(plan, "collapse_key"));
        String sql = InfinoSearch.hitStatement(plan, 10, false);
        assertTrue(sql, sql.contains(", \"collapse_key\" AS \"collapse_key\", "));
        assertTrue(sql, sql.contains(", \"status\" AS \"_collapse_key\""));
        assertTrue(sql, sql.contains("AS \"_collapse_rank\" FROM ") && sql.contains("WHERE \"_collapse_rank\" = 1"));
    }

    public void testABooleanSortsMissingValueIsALong() {
        // Stock's comparator reads a boolean as a long (true is 1), and its
        // missing value as one: 1 ties with true, and text is refused.
        Map<String, Column> cols = new LinkedHashMap<>(columns());
        cols.put("ok", new Column("ok", "bool", false, false));
        org.opensearch.search.sort.FieldSortBuilder one = org.opensearch.search.sort.SortBuilders.fieldSort("ok").missing(1);
        InfinoSearch.SortSpec s = InfinoSearch.sorts(java.util.List.of(one), cols, NOW).get(0);
        assertEquals("COALESCE(CAST(\"ok\" AS BIGINT), 1)", s.expr());
        assertEquals(InfinoScriptTranslator.SqlType.INT, s.type());
        assertFalse(s.missingStandIn(Long.MAX_VALUE));
        org.opensearch.search.sort.FieldSortBuilder text = org.opensearch.search.sort.SortBuilders.fieldSort("ok").missing("1");
        assertEquals("COALESCE(CAST(\"ok\" AS BIGINT), 1)", InfinoSearch.sorts(java.util.List.of(text), cols, NOW).get(0).expr());
        org.opensearch.search.sort.FieldSortBuilder word = org.opensearch.search.sort.SortBuilders.fieldSort("ok").missing("true");
        expectThrows(IllegalArgumentException.class, () -> InfinoSearch.sorts(java.util.List.of(word), cols, NOW));
    }

    public void testAFloatSortsMissingValueAtItsMappingsPrecision() {
        // A float field's column holds each value as the 32-bit float stock
        // keeps, and stock's comparator reads the missing value as one too.
        Map<String, Column> cols = new LinkedHashMap<>(columns());
        cols.put("took", new Column("took", "f64", false, false));
        org.opensearch.search.sort.FieldSortBuilder sort = org.opensearch.search.sort.SortBuilders.fieldSort("took").missing(3.1);
        assertEquals("COALESCE(\"took\", 3.0999999046325684)", InfinoSearch.sorts(java.util.List.of(sort), cols, java.util.Set.of("took"), NOW).get(0).expr());
        org.opensearch.search.sort.FieldSortBuilder text = org.opensearch.search.sort.SortBuilders.fieldSort("took").missing("3.1");
        assertEquals("COALESCE(\"took\", 3.0999999046325684)", InfinoSearch.sorts(java.util.List.of(text), cols, java.util.Set.of("took"), NOW).get(0).expr());
        // A double keeps the value as written.
        assertEquals("COALESCE(\"took\", 3.1)", InfinoSearch.sorts(java.util.List.of(sort), cols, NOW).get(0).expr());
    }

    public void testAnInfiniteMissingValuePutsTheMissingRowsOnItsSide() {
        // No present value is infinite, so +Infinity is past every one: last
        // ascending, first descending; -Infinity the other way; NaN as
        // +Infinity. The statement holds no infinite literal.
        Map<String, Column> cols = new LinkedHashMap<>(columns());
        cols.put("took", new Column("took", "f64", false, false));
        org.opensearch.search.sort.SortOrder asc = org.opensearch.search.sort.SortOrder.ASC;
        org.opensearch.search.sort.SortOrder desc = org.opensearch.search.sort.SortOrder.DESC;
        Object[][] cases = {
            { "Infinity", asc, "\"took\" ASC NULLS LAST" },
            { "Infinity", desc, "\"took\" DESC NULLS FIRST" },
            { Double.POSITIVE_INFINITY, desc, "\"took\" DESC NULLS FIRST" },
            { "-Infinity", asc, "\"took\" ASC NULLS FIRST" },
            { "-Infinity", desc, "\"took\" DESC NULLS LAST" },
            { "NaN", asc, "\"took\" ASC NULLS LAST" },
            { 1e300, desc, "\"took\" DESC NULLS LAST" } };
        for (Object[] c : cases) {
            org.opensearch.search.sort.FieldSortBuilder sort = org.opensearch.search.sort.SortBuilders.fieldSort("took")
                .order((org.opensearch.search.sort.SortOrder) c[1])
                .missing(c[0]);
            java.util.List<InfinoSearch.SortSpec> sorts = InfinoSearch.sorts(java.util.List.of(sort), cols, NOW);
            if (c[0] instanceof Double d && Double.isFinite(d)) {
                // A finite double stays one, past a float's range.
                assertEquals("COALESCE(\"took\", 1.0E300)", sorts.get(0).expr());
                // The same value on a float field is a float's infinity: the missing rows past every present one.
                sorts = InfinoSearch.sorts(java.util.List.of(sort), cols, java.util.Set.of("took"), NOW);
                assertEquals(java.util.List.of("\"took\" DESC NULLS FIRST"), InfinoSearch.orderBy(sorts));
                continue;
            }
            assertEquals(java.util.Arrays.toString(c), java.util.List.of((String) c[2]), InfinoSearch.orderBy(sorts));
        }
        // The hit hands back the infinity, which a search_after reads back as missing.
        org.opensearch.search.sort.FieldSortBuilder inf = org.opensearch.search.sort.SortBuilders.fieldSort("took").order(desc).missing("Infinity");
        assertTrue(InfinoSearch.sorts(java.util.List.of(inf), cols, NOW).get(0).missingStandIn(Double.POSITIVE_INFINITY));
    }

    public void testASearchAfterPageIsOneStatementWhenNoMissingRowFollowsThePresentOnes() {
        // Under missing: _first the missing rows come first, so none follow a
        // present value; under a missing value none is missing at all.
        org.opensearch.search.sort.SortOrder desc = org.opensearch.search.sort.SortOrder.DESC;
        assertFalse(InfinoSearch.splitsMissingTail(afterSorted(statusSort(desc, "_first"), new Object[] { 404, "7" })));
        assertFalse(InfinoSearch.splitsMissingTail(afterSorted(statusSort(desc, 300), new Object[] { 404, "7" })));
        assertTrue(InfinoSearch.splitsMissingTail(afterSorted(statusSort(desc, "_last"), new Object[] { 404, "7" })));
    }

    public void testAScrollResumesFromItsLastHitsSortValuesAsTheyAre() {
        // The plan reads a stand-in back as missing by its own sort; a scroll
        // sorted under missing: Long.MAX_VALUE resumes from that value.
        assertArrayEquals(
            new Object[] { Long.MAX_VALUE, Long.MIN_VALUE, Double.POSITIVE_INFINITY, "a", null },
            InfinoQueryPhaseSearcher.searchAfter(
                new Object[] { Long.MAX_VALUE, Long.MIN_VALUE, Double.POSITIVE_INFINITY, new org.apache.lucene.util.BytesRef("a"), null },
                List.of()
            )
        );
        // An ip field's address, carried in its 16-byte form, resumes as the address.
        InfinoSearch.SortSpec ip = new InfinoSearch.SortSpec("k", "addr", InfinoScriptTranslator.SqlType.STRING, false, false, false, false, true);
        assertArrayEquals(
            new Object[] { "10.1.2.3", "2001:db8::1" },
            InfinoQueryPhaseSearcher.searchAfter(
                new Object[] { InfinoIp.encoded("::ffff:10.1.2.3"), InfinoIp.encoded("2001:DB8::1") },
                List.of(ip, ip)
            )
        );
        assertFalse(statusSort(org.opensearch.search.sort.SortOrder.ASC, Long.MAX_VALUE).get(0).missingStandIn(Long.MAX_VALUE));
        assertTrue(statusSort(org.opensearch.search.sort.SortOrder.ASC, null).get(0).missingStandIn(Long.MAX_VALUE));
    }

    public void testASearchAfterPageUnderMissingFirst() {
        java.util.List<InfinoSearch.SortSpec> first = statusSort(org.opensearch.search.sort.SortOrder.DESC, "_first");
        // After a present value the missing rows are behind the page, so they are not read.
        InfinoSearch.Plan present = afterSorted(first, new Object[] { 404, "7" });
        String sql = InfinoSearch.hitStatement(present, 10, false);
        assertTrue(sql, sql.contains("AND ((\"status\" < 404) OR (\"status\" = 404 AND (\"_id\" > CAST('7' AS DECIMAL(38, 0)) OR \"_id\" IS NULL)))"));
        assertFalse(sql, sql.contains("\"status\" IS NULL"));
        // After a missing value every present row follows.
        String afterMissing = InfinoSearch.hitStatement(afterSorted(first, new Object[] { null, "7" }), 10, false);
        assertTrue(afterMissing, afterMissing.contains("((\"status\" IS NOT NULL) OR (\"status\" IS NULL AND (\"_id\" > CAST('7' AS DECIMAL(38, 0)) OR \"_id\" IS NULL)))"));
    }

    public void testAMissingStandInIsReadBackAsMissing() {
        // A shard-mode hit hands back the least long for a row missing a value
        // sorted descending (missing last), the greatest ascending, and the
        // other way round under missing: _first; the client sends it back.
        InfinoSearch.SortSpec desc = InfinoSearch.SortSpec.of(columns().get("status"), true);
        assertTrue(desc.missingStandIn(Long.MIN_VALUE));
        assertTrue(desc.missingStandIn("-9223372036854775808"));
        assertFalse(desc.missingStandIn(Long.MAX_VALUE));
        assertFalse(desc.missingStandIn(404));
        InfinoSearch.SortSpec asc = InfinoSearch.SortSpec.of(columns().get("status"), false);
        assertTrue(asc.missingStandIn(Long.MAX_VALUE));
        assertFalse(asc.missingStandIn(Long.MIN_VALUE));
        InfinoSearch.SortSpec descFirst = statusSort(org.opensearch.search.sort.SortOrder.DESC, "_first").get(0);
        assertTrue(descFirst.missingStandIn(Long.MAX_VALUE));
        assertFalse(descFirst.missingStandIn(Long.MIN_VALUE));
        // A missing value given as a value leaves no row missing: the least long is a value then.
        assertFalse(statusSort(org.opensearch.search.sort.SortOrder.DESC, 300).get(0).missingStandIn(Long.MIN_VALUE));
        assertFalse(statusSort(org.opensearch.search.sort.SortOrder.ASC, Long.MAX_VALUE).get(0).missingStandIn(Long.MAX_VALUE));
        // Text has no stand-in: its missing value is handed back as null.
        assertFalse(InfinoSearch.SortSpec.of(columns().get("level"), true).missingStandIn("-9223372036854775808"));
    }

    public void testASearchAfterPageReadsThePresentRowsBeforeTheMissingOnes() {
        // After a present first value, the rows past it are a plain range on
        // the sort column; the rows missing it sort after them all and are
        // their own statement, read only for a short page.
        InfinoSearch.Plan plan = afterPlan(new Object[] { 404, "7" }, null);
        assertTrue(InfinoSearch.splitsMissingTail(plan));
        String whole = InfinoSearch.hitStatement(plan, 10, false);
        assertTrue(whole, whole.contains("(\"status\" < 404 OR \"status\" IS NULL)"));
        String present = InfinoSearch.hitStatement(plan, 10, false, InfinoSearch.Keyset.PRESENT);
        assertTrue(present, present.contains("AND ((\"status\" < 404) OR (\"status\" = 404 AND (\"_id\" > CAST('7' AS DECIMAL(38, 0)) OR \"_id\" IS NULL)))"));
        assertFalse(present, present.contains("\"status\" IS NULL"));
        assertTrue(present, present.endsWith("ORDER BY \"status\" DESC NULLS LAST, \"_id\" ASC NULLS LAST LIMIT 10"));
        String missing = InfinoSearch.hitStatement(plan, 3, false, InfinoSearch.Keyset.MISSING);
        assertTrue(missing, missing.contains("WHERE (1=1) AND \"status\" IS NULL ORDER BY "));
        assertTrue(missing, missing.endsWith(" LIMIT 3"));
        // After a missing first value only the deeper sorts decide, and a
        // collapse ranks a value's rows across both parts: one statement each.
        assertFalse(InfinoSearch.splitsMissingTail(afterPlan(new Object[] { null, "7" }, null)));
        assertFalse(InfinoSearch.splitsMissingTail(afterPlan(new Object[] { 404, "7" }, columns().get("level"))));
        assertFalse(InfinoSearch.splitsMissingTail(afterPlan(null, null)));
    }

    public void testAScrollPageIsReadInItsSortsOrder() {
        // A page a later page resumes from (a scroll's) is read in its sort's
        // order even when the sort orders nothing, so each hit carries the row
        // id the next page resumes after: the column's presence is not counted.
        InfinoSearch.Plan plan = afterPlan(null, null);
        assertFalse(InfinoSearch.readsUnsorted(plan, true));
        String hits = InfinoSearch.hitStatement(plan, 10, false);
        assertTrue(hits, hits.contains("\"_id\" AS \"_id\""));
        assertTrue(hits, hits.endsWith("ORDER BY \"status\" DESC NULLS LAST, \"_id\" ASC NULLS LAST LIMIT 10"));
    }

    public void testAnUnsortedPageKeepsTheSortsUnrankedRows() {
        // A text query sorted on a field no row holds is read with no order,
        // from the same unranked relation the sorted read selects from: not
        // BM25's best, and with no score.
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            translate(QueryBuilders.matchQuery("message", "disk")),
            java.util.List.of(InfinoSearch.SortSpec.of(columns().get("status"), true), InfinoSearch.SortSpec.rowId()),
            null,
            null,
            null,
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        String sorted = InfinoSearch.hitStatement(plan, 1, false);
        String unsorted = InfinoSearch.unsortedStatement(plan, 1, false, true);
        // Plain words are a text_match on the table in both: rows in the page's order, each checked.
        assertEquals("SELECT osid, source FROM \"os_logs_0\" WHERE (1=1) AND text_match(\"message\", 'disk', 'or') LIMIT 1", unsorted);
        assertTrue(sorted, sorted.contains(" FROM \"os_logs_0\" WHERE (1=1) AND text_match(\"message\", 'disk', 'or') ORDER BY "));
        assertEquals(
            "SELECT osid, source, osseq FROM \"os_logs_0\" WHERE 1=1 LIMIT 5",
            InfinoSearch.unsortedStatement(afterPlan(null, null), 5, true, true)
        );
        // A hit that neither returns its source nor reads fields from it does not read it.
        assertEquals("SELECT osid, osseq FROM \"os_logs_0\" WHERE 1=1 LIMIT 5", InfinoSearch.unsortedStatement(afterPlan(null, null), 5, true, false));
    }

    public void testAPageWithNoOrderLeavesTheOrderToTheEngine() {
        // A page with no sort and no score carries no ORDER BY: the engine
        // reads a scan under a LIMIT with no order in file order, so each page
        // of one search starts where the last one ended. Its source is read
        // in the same scan.
        assertEquals(
            "SELECT osid, source FROM \"os_logs_0\" WHERE \"level\" = 'error' LIMIT 10",
            hits(translate(QueryBuilders.termQuery("level", "error")), null, 10)
        );
    }

    public void testAPageWithNoOrderThatIsNotAPlainScanIsReadInRowIdOrder() {
        // A filter joined by id, or rows read from the token index, come out
        // of the engine in no fixed order once it has read them all, so the
        // page orders them by the row id. A plain scan, a plain-words
        // text_match included, keeps no order.
        String byRowId = " ORDER BY " + InfinoSearch.ROW_ID_ORDER + " LIMIT 10";
        String noSort = hits(translate(QueryBuilders.boolQuery().mustNot(QueryBuilders.matchPhraseQuery("message", "disk full"))), null, 10);
        assertTrue(noSort, noSort.contains("osid IN (SELECT osid FROM token_match("));
        assertTrue(noSort, noSort.endsWith(byRowId));
        // A sort on a field no row holds reads the same way.
        String phraseOut = unsortedHits(QueryBuilders.boolQuery().mustNot(QueryBuilders.matchPhraseQuery("message", "disk full")), columns());
        assertTrue(phraseOut, phraseOut.contains("osid IN (SELECT osid FROM token_match("));
        assertTrue(phraseOut, phraseOut.endsWith(byRowId));
        Map<String, Column> cols = columns();
        cols.put("level[]", Column.list("level[]", "str"));
        String listed = unsortedHits(QueryBuilders.termQuery("level", "error"), cols);
        // A keyword list's membership is an index filter in the scan itself,
        // not a subquery joined by id, so it keeps the scan's order.
        assertEquals(
            "SELECT osid, source FROM \"os_logs_0\" WHERE ((\"level[]\" IS NULL AND \"level\" = 'error') OR array_has(\"level[]\", 'error')) LIMIT 10",
            listed
        );
        String phrase = unsortedHits(QueryBuilders.matchPhraseQuery("message", "disk full"), columns());
        assertTrue(phrase, phrase.startsWith("SELECT osid, source FROM token_match("));
        assertTrue(phrase, phrase.endsWith(byRowId));
        assertEquals(
            "SELECT osid, source FROM \"os_logs_0\" WHERE (1=1) AND text_match(\"message\", 'disk', 'or') LIMIT 10",
            unsortedHits(QueryBuilders.matchQuery("message", "disk"), columns())
        );
        assertEquals("SELECT osid, source FROM \"os_logs_0\" WHERE \"level\" = 'error' LIMIT 10", unsortedHits(QueryBuilders.termQuery("level", "error"), columns()));
    }

    /**
     * A phrase on a text field some documents give several values (a list
     * column beside its own) holds within one value, as stock keeps a gap of
     * positions between two: the index finds the candidates, and a document
     * with several values is kept only where one of them holds the words in
     * order. A field no document gives several values reads as before.
     */
    public void testAPhraseOnAFieldOfSeveralValuesHoldsWithinOneValue() {
        Map<String, Column> cols = columns();
        cols.put("message[]", Column.list("message[]", "str"));
        Translation t = InfinoQueryTranslator.translate(QueryBuilders.matchPhraseQuery("message", "disk full"), cols, TABLE, NOW);
        assertNotNull(t.principal());
        assertTrue(t.where(), t.where().contains("\"message[]\" IS NULL OR osid IN (SELECT list_rows.list_id FROM "));
        assertTrue(t.where(), t.where().contains("regexp_like(list_rows.list_value, "));
        String alone = InfinoQueryTranslator.translate(QueryBuilders.matchPhraseQuery("message", "disk full"), columns(), TABLE, NOW).where();
        assertFalse(alone, alone.contains("regexp_like"));
        // One word is no phrase across values.
        String one = InfinoQueryTranslator.translate(QueryBuilders.matchPhraseQuery("message", "disk"), cols, TABLE, NOW).where();
        assertFalse(one, one.contains("regexp_like"));
        // The same through a query string's quoted field term.
        String quoted = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("message:\"disk full\""), cols, TABLE, NOW).where();
        assertTrue(quoted, quoted.contains("regexp_like(list_rows.list_value, "));
        // A phrase among other clauses: each clause read as its own predicate, the phrase held
        // within one value; served sorted by a field, refused when read by its score.
        for (String query : List.of("\"disk full\" OR error", "+\"disk full\" +error", "\"disk full\" -error")) {
            Translation mixed = InfinoQueryTranslator.translate(
                QueryBuilders.queryStringQuery(query).defaultField("message"),
                cols,
                TABLE,
                NOW,
                InfinoQueryTranslatorTests::aRowMatches
            );
            assertTrue(mixed.where(), mixed.where().contains("regexp_like(list_rows.list_value, "));
            String refused = mixed.scoring().refused();
            assertTrue(query + ": " + refused, refused != null && refused.contains("holds a phrase among other clauses"));
            assertTrue(refused, refused.startsWith("[infino] query_string ["));
        }
        // A simple_query_string is refused under its own name.
        String simple = InfinoQueryTranslator.translate(
            QueryBuilders.simpleQueryStringQuery("\"disk full\" | error").field("message"),
            cols,
            TABLE,
            NOW,
            InfinoQueryTranslatorTests::aRowMatches
        ).scoring().refused();
        assertTrue(simple, simple != null && simple.startsWith("[infino] simple_query_string [\"disk full\" | error]"));
        // Required clauses under AND are one ranked clause: served whether sorted or scored.
        Translation required = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("\"disk full\" error").defaultField("message").defaultOperator(Operator.AND),
            cols,
            TABLE,
            NOW,
            InfinoQueryTranslatorTests::aRowMatches
        );
        assertTrue(required.where(), required.where().contains("regexp_like(list_rows.list_value, "));
        assertNull(required.scoring().refused());
        // A field no document gives several values composes one engine query, as before.
        Translation composed = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("\"disk full\" OR error").defaultField("message"),
            columns(),
            TABLE,
            NOW,
            InfinoQueryTranslatorTests::aRowMatches
        );
        assertFalse(composed.where(), composed.where().contains("regexp_like"));
        assertNull(composed.scoring().refused());
        // A word the exact pattern cannot read as Lucene does is served, held within one value by the loose pattern.
        for (String text : List.of("café full", "東京")) {
            String loose = InfinoQueryTranslator.translate(QueryBuilders.matchPhraseQuery("message", text), cols, TABLE, NOW).where();
            assertTrue(loose, loose.contains("regexp_like(list_rows.list_value, ") && loose.contains("(?i)"));
        }
    }

    /** The pattern {@link InfinoQueryTranslator#phraseLooselyInValuePattern} finds a phrase by, matched as the engine's regex does. */
    public void testTheLoosePatternOfAPhraseWithinOneValue() {
        Pattern cafe = Pattern.compile(
            InfinoQueryTranslator.phraseLooselyInValuePattern(List.of("café", "crème")),
            Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS
        );
        assertTrue(cafe.matcher("café crème").find());
        assertTrue(cafe.matcher("un CAFÉ, CRÈME glacée").find());
        assertFalse(cafe.matcher("café au crème").find());
        assertFalse(cafe.matcher("crème café").find());
        // Chinese letters are words of their own, with no space between them.
        Pattern tokyo = Pattern.compile(
            InfinoQueryTranslator.phraseLooselyInValuePattern(InfinoQueryTranslator.standardWords("東京")),
            Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS
        );
        assertTrue(tokyo.matcher("東京都").find());
        assertFalse(tokyo.matcher("東 大 京").find());
        assertFalse(tokyo.matcher("京都").find());
    }

    /** The pattern {@link InfinoQueryTranslator#phraseInValuePattern} finds a phrase by, matched as the engine's regex does. */
    public void testThePatternOfAPhraseWithinOneValue() {
        // Java names the emoji property otherwise than the engine's regex does.
        Pattern standard = Pattern.compile(
            InfinoQueryTranslator.phraseInValuePattern(List.of("brown", "fox"), null).replace("\\p{Extended_Pictographic}", "\\p{IsExtended_Pictographic}"),
            Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS
        );
        assertTrue(standard.matcher("the Brown  Fox!").find());
        assertTrue(standard.matcher("brown fox").find());
        assertTrue(standard.matcher("brown fox.10").find());
        assertFalse(standard.matcher("brown foxes").find());
        assertFalse(standard.matcher("brown fox.trot").find());
        assertFalse(standard.matcher("brownfox").find());
        assertFalse(standard.matcher("abrown fox").find());
        Pattern pattern = Pattern.compile(InfinoQueryTranslator.phraseInValuePattern(List.of("google", "com"), InfinoPatternAnalyzer.Split.PATTERN));
        assertTrue(pattern.matcher("www.Google.com").find());
        assertTrue(pattern.matcher("google--com:443").find());
        assertFalse(pattern.matcher("google.community").find());
        assertFalse(pattern.matcher("xgoogle.com").find());
    }

    /**
     * A query_string atom on a keyword field reads the field's list column as
     * the query DSL does: a document that gave the field several values holds
     * them there, its own column null, so "has a value", a wildcard and a
     * regexp each match it by any of its values.
     */
    public void testQueryStringAtomsReadAKeywordsListColumn() {
        Map<String, Column> cols = columns();
        cols.put("level[]", Column.list("level[]", "str"));
        for (String q : List.of("level:*", "level:[* TO *]")) {
            String where = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery(q), cols, TABLE, NOW).where();
            assertEquals(q, "(\"level\" IS NOT NULL OR \"level[]\" IS NOT NULL)", where);
        }
        String wildcard = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("level:er*"), cols, TABLE, NOW).where();
        assertTrue(wildcard, wildcard.contains("(\"level[]\" IS NULL AND \"level\" LIKE 'er%')"));
        assertTrue(wildcard, wildcard.contains("WHERE list_rows.list_value LIKE 'er%'"));
        String regexp = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("level:/er.*/"), cols, TABLE, NOW).where();
        assertTrue(regexp, regexp.contains("(\"level[]\" IS NULL AND regexp_like(\"level\", '^(?:er.*)$'))"));
        assertTrue(regexp, regexp.contains("WHERE regexp_like(list_rows.list_value, '^(?:er.*)$')"));
        // On the default fields a pattern reaches a keyword field too, as a bare term does: a simple_query_string prefix.
        String bare = InfinoQueryTranslator.translate(QueryBuilders.simpleQueryStringQuery("er*").field("level"), cols, TABLE, NOW).where();
        assertTrue(bare, bare.contains("WHERE list_rows.list_value LIKE 'er%'"));
        String bareRegexp = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("/er.*/").field("level"), cols, TABLE, NOW).where();
        assertTrue(bareRegexp, bareRegexp.contains("WHERE regexp_like(list_rows.list_value, '^(?:er.*)$')"));
        // Without a list column each reads the own column alone, as before.
        assertEquals("\"level\" IS NOT NULL", translate(QueryBuilders.queryStringQuery("level:*")).where());
        assertEquals("\"level\" LIKE 'er%'", translate(QueryBuilders.queryStringQuery("level:er*")).where());
    }

    /** The unsorted statement for {@code qb} over {@code cols}, sorted on a field no row holds. */
    private static String unsortedHits(QueryBuilder qb, Map<String, Column> cols) {
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            cols,
            InfinoQueryTranslator.translate(qb, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches),
            java.util.List.of(InfinoSearch.SortSpec.of(cols.get("status"), true), InfinoSearch.SortSpec.rowId()),
            null,
            null,
            null,
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        return InfinoSearch.unsortedStatement(plan, 10, false, true);
    }

    public void testACollapseWithNoOrderKeepsTheRowIdOrder() {
        // The window's rows come out grouped by value, so the first row of
        // each value and the page's rows both follow the row id's order.
        String collapsed = hits(translate(QueryBuilders.matchAllQuery()), columns().get("level"), 10);
        assertTrue(collapsed, collapsed.contains("PARTITION BY \"level\" ORDER BY " + InfinoSearch.ROW_ID_ORDER + ")"));
        assertTrue(collapsed, collapsed.endsWith(" = 1 ORDER BY " + InfinoSearch.ROW_ID_ORDER + " LIMIT 10"));
        assertEquals("\"_id\" ASC NULLS LAST", InfinoSearch.ROW_ID_ORDER);
    }

    public void testTiesBreakByTheEngineRowId() {
        // Rows sharing the sort value are ordered by the engine's row id, which
        // the engine answers from its range index; a page continuing from a row
        // reads the id back as a decimal, past what an integer literal holds.
        String id = "31415926535897932384626433832795";
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            translate(QueryBuilders.matchAllQuery()),
            java.util.List.of(InfinoSearch.SortSpec.of(columns().get("status"), true), InfinoSearch.SortSpec.rowId()),
            null,
            null,
            null,
            new Object[] { 404, id },
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        String sql = InfinoSearch.hitStatement(plan, 10, false);
        assertTrue(sql, sql.startsWith("SELECT osid, \"status\" AS \"status\", \"_id\" AS \"_id\" FROM \"os_logs_0\" WHERE "));
        assertTrue(sql, sql.contains("\"_id\" > CAST('" + id + "' AS DECIMAL(38, 0))"));
        assertTrue(sql, sql.endsWith("ORDER BY \"status\" DESC NULLS LAST, \"_id\" ASC NULLS LAST LIMIT 10"));
        assertNull(InfinoSearch.rowIdLiteral("12; DROP TABLE x"));
        assertNull(InfinoSearch.rowIdLiteral(""));
    }

    public void testRankedSearchUnderAFilterAsksForThePage() {
        // The engine ranks within the rows the filter keeps, as Lucene filters
        // while it collects: the filter rides with the ranked search, which is
        // asked for the page alone.
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .filter(QueryBuilders.termQuery("level", "error"))
            .filter(QueryBuilders.rangeQuery("status").gte(500));
        assertEquals(
            "SELECT osid, source, score FROM bm25_search('os_logs_0', 'message', 'disk', 10, 'or') "
                + "WHERE (1=1 AND \"level\" = 'error' AND (\"status\" >= 500)) ORDER BY score DESC, \"_id\" ASC LIMIT 10",
            hits(translate(b), null, 10)
        );
        // No filter: the page, as before.
        assertEquals(
            "SELECT osid, source, score FROM bm25_search('os_logs_0', 'message', 'disk', 10, 'or') WHERE 1=1 ORDER BY score DESC, \"_id\" ASC LIMIT 10",
            hits(translate(QueryBuilders.matchQuery("message", "disk")), null, 10)
        );
        // Every filter shape the translator writes over the table's columns (a
        // negation, a pattern, a null check, a list, a disjunction, date math,
        // ids) is evaluated by the engine before it ranks, so each asks for the
        // page; InfinoRankedFilterIT checks the engine does so.
        List<QueryBuilder> filters = List.of(
            QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("level", "info")),
            QueryBuilders.regexpQuery("level", "err.*"),
            QueryBuilders.wildcardQuery("level", "e*r"),
            QueryBuilders.existsQuery("host.name"),
            QueryBuilders.termsQuery("level", "error", "fatal"),
            QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "fatal")).should(QueryBuilders.rangeQuery("status").gte(500)).minimumShouldMatch(1),
            QueryBuilders.rangeQuery("@timestamp").gte("now-1d"),
            QueryBuilders.idsQuery().addIds("a", "b")
        );
        for (QueryBuilder filter : filters) {
            Translation t = translate(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).filter(filter));
            assertFalse(filter.toString(), InfinoQueryTranslator.joinsAfterRanking(t.where()));
            assertTrue(filter.toString(), hits(t, null, 10).contains("bm25_search('os_logs_0', 'message', 'disk', 10, 'or')"));
        }
    }

    public void testRankedSearchOrdersItsTiesAsWritten() {
        // Stock orders hits that tie on the score by their place in the index,
        // the first written first. The engine's row id holds that order, so
        // every ranked statement breaks its ties on it: a filtered page, one
        // narrowed after the ranking, and a collapse's window and its groups.
        String tie = "score DESC, \"_id\" ASC";
        BoolQueryBuilder filtered = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .mustNot(QueryBuilders.termQuery("level", "info"));
        assertTrue(hits(translate(filtered), null, 10).endsWith("ORDER BY " + tie + " LIMIT 10"));
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        BoolQueryBuilder joined = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .filter(QueryBuilders.matchQuery("title", "outage"));
        String joinedSql = hits(InfinoQueryTranslator.translate(joined, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches), null, 10);
        assertTrue(joinedSql, joinedSql.endsWith("ORDER BY " + tie + " LIMIT 10"));
        String collapsed = hits(translate(filtered), columns().get("level"), 10);
        assertTrue(collapsed, collapsed.contains("ORDER BY " + tie + ")"));
        assertTrue(collapsed, collapsed.endsWith("ORDER BY " + tie + " LIMIT 10"));
    }

    public void testRankedSearchKeepsTheWindowWhereRowsGoAfterTheRanking() {
        // A text clause on another column is a subquery joined above the
        // ranked search, so the search ranks more candidates than the page.
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .filter(QueryBuilders.matchQuery("title", "outage"));
        Translation t = InfinoQueryTranslator.translate(b, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertTrue(InfinoQueryTranslator.joinsAfterRanking(t.where()));
        assertTrue(hits(t, null, 10).contains("bm25_search('os_logs_0', 'message', 'disk', 10000, 'or')"));
        // A collapse keeps one row per value after the ranking: a filtered one
        // keeps the window, an unfiltered one the page, as before.
        Column level = columns().get("level");
        BoolQueryBuilder filtered = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .filter(QueryBuilders.rangeQuery("status").gte(500));
        assertTrue(hits(translate(filtered), level, 10).contains("bm25_search('os_logs_0', 'message', 'disk', 10000, 'or')"));
        assertTrue(hits(translate(QueryBuilders.matchQuery("message", "disk")), level, 10).contains(", 10, 'or')"));
        // A plain filter has no subquery.
        assertFalse(InfinoQueryTranslator.joinsAfterRanking("\"level\" = 'error'"));
    }

    public void testQueryStringOverSeveralTextColumnsRanksAcrossThem() {
        // Stock: message:monkey is one clause, the run "jackal bear" one dis_max over the default fields; summed.
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        Translation t = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("message: monkey jackal bear").field("message").field("title"),
            cols,
            TABLE,
            NOW
        , InfinoQueryTranslatorTests::aRowMatches);
        assertNull(t.principal());
        InfinoQueryTranslator.Across across = t.scoring().across();
        assertNotNull(across);
        assertEquals(
            List.of(
                List.of(new InfinoQueryTranslator.TextClause("message", "monkey", "or")),
                List.of(new InfinoQueryTranslator.TextClause("message", "jackal bear", "or"), new InfinoQueryTranslator.TextClause("title", "jackal bear", "or"))
            ),
            across.clauses()
        );
        assertEquals(t.where(), across.match());
        String sql = hits(t, null, 10);
        // One engine search ranks every clause by its best column and sums them, for the page alone: the match is no filter of its.
        assertEquals(
            "SELECT osid, score, \"_id\" AS infino_row FROM bm25_search_fields('os_logs_0', "
                + "'[{\"query\":\"monkey\",\"fields\":[\"message\"]},{\"query\":\"jackal bear\",\"fields\":[\"message\",\"title\"]}]', 10, 'or')"
                + " ORDER BY score DESC, infino_row ASC LIMIT 10",
            sql
        );

        // One run alone: one clause, scored by its best column.
        Translation one = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("jackal bear").field("message").field("title"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(1, one.scoring().across().clauses().size());
        assertTrue(
            hits(one, null, 10).contains("bm25_search_fields('os_logs_0', '[{\"query\":\"jackal bear\",\"fields\":[\"message\",\"title\"]}]', 10, 'or')")
        );

        // A must range beside it adds its constant and filters the engine's ranking.
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.rangeQuery("status").gte(500))
            .must(QueryBuilders.queryStringQuery("jackal bear").field("message").field("title"));
        Translation filtered = InfinoQueryTranslator.translate(b, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertNotNull(filtered.scoring().across());
        assertEquals(1.0, filtered.scoring().offset(), 0);
        String filteredSql = hits(filtered, null, 10);
        assertTrue(
            filteredSql,
            filteredSql.contains("\"fields\":[\"message\",\"title\"]}]', 10, 'or') WHERE ((\"status\" >= 500) AND 1=1) ORDER BY score DESC")
        );

        // Forms read otherwise are left unranked, as before.
        for (QueryStringQueryBuilder qs : List.of(
            QueryBuilders.queryStringQuery("jackal AND bear").field("message").field("title"),
            QueryBuilders.queryStringQuery("\"jackal bear\"").field("message").field("title"),
            QueryBuilders.queryStringQuery("jack*").field("message").field("title"),
            QueryBuilders.queryStringQuery("jackal bear").field("message").field("title").defaultOperator(Operator.AND),
            QueryBuilders.queryStringQuery("jackal bear").field("message", 2f).field("title"),
            QueryBuilders.queryStringQuery("jackal bear").field("message").field("level"),
            QueryBuilders.queryStringQuery("jackal jackal").field("message").field("title")
        )) {
            assertNull(qs.toString(), InfinoQueryTranslator.translate(qs, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across());
        }
        // Beside another scoring text clause, or on one column, it is not ranked across.
        BoolQueryBuilder two = QueryBuilders.boolQuery()
            .must(QueryBuilders.queryStringQuery("jackal bear").field("message").field("title"))
            .should(QueryBuilders.matchQuery("title", "owl"));
        assertNull(InfinoQueryTranslator.translate(two, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across());
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("jackal bear").defaultField("message"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across());
        // An ascending score sort reads it unscored.
        assertNull(one.ascending().scoring().across());
    }

    /**
     * A multi_match over several text columns ranks across them as stock's
     * dis_max does: best_fields (tie_breaker 0) by the best column, most_fields
     * (tie_breaker 1) by their sum, each column's BM25 times its field's boost
     * and the query's.
     */
    public void testMultiMatchOverSeveralTextColumnsRanksAcrossThem() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        InfinoQueryTranslator.TextClause title = new InfinoQueryTranslator.TextClause("title", "disk error", "or");
        InfinoQueryTranslator.TextClause message = new InfinoQueryTranslator.TextClause("message", "disk error", "or");

        // best_fields, the default: one clause, scored by its best weighted column.
        Translation best = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error").field("title", 3f).field("message"),
            cols,
            TABLE,
            NOW
        );
        assertNull(best.principal());
        InfinoQueryTranslator.Across across = best.scoring().across();
        assertNotNull(across);
        assertEquals(List.of(List.of(message, title)), across.clauses());
        assertEquals(best.where(), across.match());
        assertEquals(Map.of("title", 3f), across.weights());
        assertEquals(
            "SELECT osid, score, \"_id\" AS infino_row FROM bm25_search_fields('os_logs_0', "
                + "'[{\"query\":\"disk error\",\"fields\":[\"message\",\"title\"]}]', 10, 'or', '{\"title\":3.0}')"
                + " ORDER BY score DESC, infino_row ASC LIMIT 10",
            hits(best, null, 10)
        );

        // most_fields: a clause per column, summed; the query's boost weighs every column.
        Translation most = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.MOST_FIELDS).boost(2f),
            cols,
            TABLE,
            NOW
        );
        assertEquals(List.of(List.of(message), List.of(title)), most.scoring().across().clauses());
        assertEquals(Map.of("title", 2f, "message", 2f), most.scoring().across().weights());
        assertTrue(
            hits(most, null, 10),
            hits(most, null, 10).contains(
                "'[{\"query\":\"disk error\",\"fields\":[\"message\"]},{\"query\":\"disk error\",\"fields\":[\"title\"]}]', 10, 'or', '{\"message\":2.0,\"title\":2.0}')"
            )
        );

        // best_fields with tie_breaker 1 sums as most_fields does; most_fields with tie_breaker 0 takes the best.
        assertEquals(
            2,
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error", "title", "message").tieBreaker(1f), cols, TABLE, NOW)
                .scoring()
                .across()
                .clauses()
                .size()
        );
        assertEquals(
            1,
            InfinoQueryTranslator.translate(
                QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.MOST_FIELDS).tieBreaker(0f),
                cols,
                TABLE,
                NOW
            ).scoring().across().clauses().size()
        );

        // Operator and: one column must hold every word, which one clause in mode and reads.
        Translation and = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error", "title", "message").operator(Operator.AND),
            cols,
            TABLE,
            NOW
        );
        assertEquals("and", and.scoring().across().mode());
        assertTrue(hits(and, null, 10), hits(and, null, 10).contains("\"fields\":[\"message\",\"title\"]}]', 10, 'and')"));

        // phrase: one clause of the phrase, scored by its best column.
        Translation phrase = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.PHRASE),
            cols,
            TABLE,
            NOW
        );
        assertEquals(
            List.of(
                List.of(new InfinoQueryTranslator.TextClause("message", "\"disk error\"", "or"), new InfinoQueryTranslator.TextClause("title", "\"disk error\"", "or"))
            ),
            phrase.scoring().across().clauses()
        );
        // A phrase is one run of words: operator and changes nothing, summed or not.
        Translation phraseAnd = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.PHRASE).operator(Operator.AND).tieBreaker(1f),
            cols,
            TABLE,
            NOW
        );
        assertEquals("or", phraseAnd.scoring().across().mode());
        assertEquals(
            List.of(List.of(new InfinoQueryTranslator.TextClause("message", "\"disk error\"", "or")), List.of(new InfinoQueryTranslator.TextClause("title", "\"disk error\"", "or"))),
            phraseAnd.scoring().across().clauses()
        );

        // A field the mapping does not have adds nothing; one text column left is the principal, ranked alone.
        Translation alone = InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error", "title", "nosuch"), cols, TABLE, NOW);
        assertNull(alone.scoring().across());
        assertEquals(new InfinoQueryTranslator.TextClause("title", "disk error", "or"), alone.principal());
        assertEquals(
            List.of(List.of(message, title)),
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error", "title", "nosuch", "message"), cols, TABLE, NOW)
                .scoring()
                .across()
                .clauses()
        );

        // Left unranked: a keyword field beside the text ones, options that change the words read,
        // and a sum of fields that must each hold every word.
        for (MultiMatchQueryBuilder unranked : List.of(
            QueryBuilders.multiMatchQuery("disk error", "title", "message", "level"),
            QueryBuilders.multiMatchQuery("disk error", "title", "message").minimumShouldMatch("2"),
            QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.MOST_FIELDS).operator(Operator.AND)
        )) {
            assertNull(unranked.toString(), InfinoQueryTranslator.translate(unranked, cols, TABLE, NOW).scoring().across());
        }
    }

    /**
     * A field pattern ranks the text columns it matches, as stock expands
     * it, at the pattern's boost; a column two named fields reach weighs the
     * product of their boosts, as stock's.
     */
    public void testMultiMatchPatternRanksTheColumnsItMatches() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        Translation t = InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("ti*", 3f).field("mess*"), cols, TABLE, NOW);
        InfinoQueryTranslator.Across across = t.scoring().across();
        assertNotNull(across);
        assertEquals(1, across.clauses().size());
        assertEquals(
            java.util.Set.of(new InfinoQueryTranslator.TextClause("title", "disk error", "or"), new InfinoQueryTranslator.TextClause("message", "disk error", "or")),
            java.util.Set.copyOf(across.clauses().get(0))
        );
        assertEquals(Map.of("title", 3f), across.weights());
        assertNull(across.ranks());

        Translation twice = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error").field("title", 2f).field("ti*", 3f).field("message"),
            cols,
            TABLE,
            NOW
        );
        assertEquals(Map.of("title", 6f), twice.scoring().across().weights());
    }

    /**
     * A bool whose should clauses are plain matches, one of which must match,
     * ranks by the sum of their BM25 where each matches, as stock sums them:
     * alone, under a filter with minimum_should_match 1, and across columns.
     * Where the should clauses are optional beside a filter, two must match,
     * or a clause scores otherwise than plain BM25 (a boost), the hits are
     * still left unranked.
     */
    public void testRequiredShouldMatchesRankBySummedBm25() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        BoolQueryBuilder two = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("message", "full"));
        Translation alone = InfinoQueryTranslator.translate(two, cols, TABLE, NOW);
        // Clauses on one column are one search of their words, which ranks by the same sum.
        assertNull(alone.scoring().across());
        assertFalse(alone.scoring().unrankable());
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk full", "or"), alone.ranked());
        assertEquals(InfinoQueryTranslator.ALL, alone.where());

        org.opensearch.index.query.QueryBuilder level = QueryBuilders.termQuery("level", "error");
        Translation filtered = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("title", "full")).minimumShouldMatch(1).filter(level),
            cols,
            TABLE,
            NOW
        );
        assertNotNull(filtered.scoring().across());
        assertEquals(2, filtered.scoring().across().clauses().size());
        assertTrue(filtered.where().contains(filtered.scoring().across().match()));

        for (org.opensearch.index.query.QueryBuilder q : List.<org.opensearch.index.query.QueryBuilder>of(
            QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("message", "full")).filter(level),
            QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("message", "full")).minimumShouldMatch(2),
            QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk").boost(2f)).should(QueryBuilders.matchQuery("message", "full"))
        )) {
            Translation t = InfinoQueryTranslator.translate(q, cols, TABLE, NOW);
            assertNull(q.toString(), t.scoring().across());
            assertTrue(q.toString(), t.scoring().unrankable());
        }
    }

    /**
     * A field weighing 0 adds 0 to stock's dis_max: the other fields rank
     * the hits, and a hit only it matches scores 0, after every ranked one.
     * One text column beside it ranks too, rather than being the principal.
     */
    public void testMultiMatchFieldWeighingZeroScoresZero() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        Translation t = InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("message"), cols, TABLE, NOW);
        assertNull(t.principal());
        InfinoQueryTranslator.Across across = t.scoring().across();
        assertNotNull(across);
        assertEquals(List.of(List.of(new InfinoQueryTranslator.TextClause("message", "disk error", "or"))), across.clauses());
        assertEquals("text_match(\"message\", 'disk error', 'or')", across.ranks());
        assertEquals(
            "SELECT * FROM (SELECT * FROM (SELECT osid, score, \"_id\" AS infino_row FROM bm25_search_fields('os_logs_0', "
                + "'[{\"query\":\"disk error\",\"fields\":[\"message\"]}]', 10, 'or') ORDER BY score DESC, infino_row ASC LIMIT 10) AS infino_ranked"
                + " UNION ALL SELECT * FROM (SELECT osid, 0.0 AS score, \"_id\" AS infino_row FROM \"os_logs_0\" WHERE ("
                + t.where()
                + ") AND NOT COALESCE((text_match(\"message\", 'disk error', 'or')), FALSE) ORDER BY infino_row ASC LIMIT 10) AS infino_unranked) AS infino_hits"
                + " ORDER BY score DESC, infino_row ASC LIMIT 10",
            hits(t, null, 10)
        );

        // Over one column weighing more than 0, a tie_breaker or a sum under operator and weighs only 0s: that column ranks.
        Translation tie = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("message").tieBreaker(0.3f),
            cols,
            TABLE,
            NOW
        );
        assertNull(tie.scoring().refused());
        assertEquals(across.clauses(), tie.scoring().across().clauses());
        Translation mostAnd = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("message").type(MultiMatchQueryBuilder.Type.MOST_FIELDS).operator(Operator.AND),
            cols,
            TABLE,
            NOW
        );
        assertEquals("and", mostAnd.scoring().across().mode());
        assertEquals(List.of(List.of(new InfinoQueryTranslator.TextClause("message", "disk error", "and"))), mostAnd.scoring().across().clauses());
        assertEquals("text_match(\"message\", 'disk error', 'and')", mostAnd.scoring().across().ranks());
        // Over two such columns a tie_breaker between 0 and 1 is still refused.
        assertNotNull(
            InfinoQueryTranslator.translate(
                QueryBuilders.multiMatchQuery("disk error").field("title").field("message").field("level", 0f).tieBreaker(0.3f),
                cols,
                TABLE,
                NOW
            ).scoring().refused()
        );
        // A column weighing 0 through one named field weighs 0 whatever another adds: 0 times 2.
        assertEquals(
            across.clauses(),
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("ti*", 2f).field("message"), cols, TABLE, NOW)
                .scoring()
                .across()
                .clauses()
        );

        // A keyword field weighing 0 is no value bonus: the text ranks, its matches alone score 0.
        Translation keyword = InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk").field("title").field("message").field("level", 0f), cols, TABLE, NOW);
        assertEquals(2, keyword.scoring().across().clauses().get(0).size());
        assertNotNull(keyword.scoring().across().ranks());
    }

    /**
     * A full-text query whose boost is 0, or whose every field weighs 0,
     * scores 0 on every hit, as stock's: it matches as before and ranks
     * nothing, as a filter clause. So does a constant-score clause of boost 0.
     * Beside a clause that scores, it adds nothing.
     */
    public void testQueriesWeighingZeroScoreZero() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        for (QueryBuilder zero : List.<QueryBuilder>of(
            QueryBuilders.multiMatchQuery("disk error", "title", "message").boost(0f),
            QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.MOST_FIELDS).boost(0f),
            QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("message", 0f),
            QueryBuilders.multiMatchQuery("disk error", "title").boost(0f),
            QueryBuilders.multiMatchQuery("disk error", "title", "message").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS).boost(0f),
            QueryBuilders.matchQuery("message", "disk error").boost(0f),
            QueryBuilders.matchPhraseQuery("message", "disk error").boost(0f),
            QueryBuilders.queryStringQuery("disk error").field("title").field("message").boost(0f),
            QueryBuilders.termsQuery("level", "error").boost(0f),
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk").boost(0f))
        )) {
            Translation t = InfinoQueryTranslator.translate(zero, cols, TABLE, NOW);
            assertNull(zero.toString(), t.ranked());
            assertTrue(zero.toString(), t.scoring().zero());
        }
        // The match keeps the rows it matched before.
        assertEquals(
            InfinoQueryTranslator.translate(QueryBuilders.matchQuery("message", "disk error"), cols, TABLE, NOW).principal(),
            InfinoQueryTranslator.translate(QueryBuilders.matchQuery("message", "disk error").boost(0f), cols, TABLE, NOW).principal()
        );
        // Beside a ranked match it adds nothing: the match ranks.
        Translation beside = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery().must(QueryBuilders.multiMatchQuery("disk", "title", "message").boost(0f)).must(QueryBuilders.matchQuery("message", "error")),
            cols,
            TABLE,
            NOW
        );
        assertEquals(new InfinoQueryTranslator.TextClause("message", "error", "or"), beside.ranked());
        assertFalse(beside.scoring().zero());
    }

    /**
     * A field and an alias of it are keyed as stock keys them. Named apart
     * they are two of stock's clauses on one column, combined as the type
     * combines fields: the greater weight under best_fields, the sum under
     * most_fields. A pattern matching both keys the alias by its field and
     * multiplies in its boost again; a key two names reach weighs the
     * product of their boosts.
     */
    public void testMultiMatchWeighsAFieldAndItsAliasAsStockKeysThem() {
        Map<String, Column> cols = columns();
        Column title = new Column("title", "str", true, false);
        cols.put("title", title);
        // An alias reads its field's column.
        cols.put("t", title);
        MultiMatchQueryBuilder apart = QueryBuilders.multiMatchQuery("disk error").field("title", 2f).field("t", 3f).field("message");
        assertEquals(Map.of("title", 3f), InfinoQueryTranslator.translate(apart, cols, TABLE, NOW).scoring().across().weights());
        assertEquals(
            Map.of("title", 5f),
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("title", 2f).field("t", 3f).field("message").type(MultiMatchQueryBuilder.Type.MOST_FIELDS), cols, TABLE, NOW)
                .scoring()
                .across()
                .weights()
        );
        // t* matches title and t: 2 x 2.
        assertEquals(
            Map.of("title", 4f),
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("t*", 2f).field("message"), cols, TABLE, NOW).scoring().across().weights()
        );
        // title's 2 times t*'s 3 x 3.
        assertEquals(
            Map.of("title", 18f),
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("title", 2f).field("t*", 3f).field("message"), cols, TABLE, NOW)
                .scoring()
                .across()
                .weights()
        );
        // A key weighing 0 beside one of the same column that weighs more: that column ranks.
        Translation zero = InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("t", 3f).field("message"), cols, TABLE, NOW);
        assertEquals(Map.of("title", 3f), zero.scoring().across().weights());
        assertNull(zero.scoring().across().ranks());
    }

    /**
     * Whether every field of a multi_match weighs 0 is read from the columns
     * it reaches, not the weights written: a pattern at 0 times a field it
     * matches, or a field the mapping does not have beside one at 0.
     */
    public void testMultiMatchWhoseEveryColumnWeighsZeroScoresZero() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        for (QueryBuilder zero : List.<QueryBuilder>of(
            QueryBuilders.multiMatchQuery("disk error").field("*", 0f).field("message"),
            QueryBuilders.multiMatchQuery("disk error").field("title", 0f).field("nosuch")
        )) {
            Translation t = InfinoQueryTranslator.translate(zero, cols, TABLE, NOW);
            assertNull(zero.toString(), t.ranked());
            assertTrue(zero.toString(), t.scoring().zero());
        }
        // * at 0 reaches title too, so it weighs 0 x 1 there: still 0. A pattern that misses title leaves it ranking.
        assertTrue(InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("*", 0f).field("message", 2f).field("title"), cols, TABLE, NOW).scoring().zero());
        assertFalse(InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk error").field("mess*", 0f).field("title"), cols, TABLE, NOW).scoring().zero());
    }

    /**
     * A should clause with boost 0 adds 0 where it matches: no bonus is
     * read for it, so a ranked match keeps its own ranking. A bool whose
     * one scoring clause it is still scores 0, as stock's.
     */
    public void testAShouldClauseWeighingZeroAddsNoBonus() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        Translation beside = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("title", "error").boost(0f)),
            cols,
            TABLE,
            NOW
        );
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk", "or"), beside.ranked());
        assertTrue(beside.scoring().bonuses().isEmpty());
        assertFalse(beside.scoring().reorders());
        for (QueryBuilder alone : List.<QueryBuilder>of(
            QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("title", "error").boost(0f)),
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.termsQuery("level", "error").boost(0f))
        )) {
            assertTrue(alone.toString(), InfinoQueryTranslator.translate(alone, cols, TABLE, NOW).scoring().zero());
        }
    }

    /**
     * A multi_match over several text columns that would rank the hits, with
     * a score the table cannot give, carries its refusal rather than be
     * answered unranked: cross_fields, and a tie_breaker between 0 and 1. The
     * search refuses it when it reads the hits by their score. In filter
     * context it scores nothing and is served, except cross_fields under
     * operator and, which matches other rows and is refused outright.
     */
    public void testMultiMatchScoresTheTableCannotGiveAreRefused() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        MultiMatchQueryBuilder cross = QueryBuilders.multiMatchQuery("red", "title", "message").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS);
        String crossRefused = "[infino] multi_match of type [cross_fields] on [message, title] is not served: "
            + "the table matches and scores each text field apart, not as one field";
        for (QueryBuilder q : List.<QueryBuilder>of(
            cross,
            QueryBuilders.boolQuery().must(cross),
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error")).must(cross)
        )) {
            Translation t = InfinoQueryTranslator.translate(q, cols, TABLE, NOW);
            assertTrue(q.toString(), t.scoring().unrankable());
            assertEquals(q.toString(), crossRefused, t.scoring().refused());
            // Ordered by score ascending the hits still read the score; unscored (a _doc page) they do not.
            assertEquals(q.toString(), crossRefused, t.ascending().scoring().refused());
            assertNull(q.toString(), t.unscored().scoring().refused());
        }
        IllegalArgumentException andRefused = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoQueryTranslator.translate(
                QueryBuilders.boolQuery().filter(QueryBuilders.multiMatchQuery("red", "title", "message").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS).operator(Operator.AND)),
                cols,
                TABLE,
                NOW
            )
        );
        assertEquals(crossRefused, andRefused.getMessage());
        // A pattern names every text column it matches: over title and message, cross_fields under operator and keeps other rows.
        QueryBuilder crossPattern = QueryBuilders.boolQuery()
            .filter(QueryBuilders.multiMatchQuery("red", "title", "mess*").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS).operator(Operator.AND));
        IllegalArgumentException patternRefused = expectThrows(IllegalArgumentException.class, () -> InfinoQueryTranslator.translate(crossPattern, cols, TABLE, NOW));
        assertTrue(patternRefused.getMessage(), patternRefused.getMessage().startsWith("[infino] multi_match of type [cross_fields] on [message, title] is not served"));
        // With no fields, the index's default ones (every field) are read, and the refusal names the text fields they reached.
        IllegalArgumentException byDefault = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("red").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS).operator(Operator.AND), cols, TABLE, NOW)
        );
        assertEquals(crossRefused, byDefault.getMessage());
        assertEquals(
            crossRefused,
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("red").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS), cols, TABLE, NOW).scoring().refused()
        );
        // Where the multi_match would not rank the hits it is served as a multi_match of any type is there: in
        // should, left unranked; beside a ranked text clause, which alone ranks the hits.
        // Beside another clause that scores, in either order, it is not the one ranking the hits: they are unranked, as
        // beside any clause the table cannot score, and served. So in should, and beside a ranked text clause.
        MultiMatchQueryBuilder other = QueryBuilders.multiMatchQuery("blue", "title", "message");
        for (QueryBuilder q : List.<QueryBuilder>of(
            QueryBuilders.boolQuery().should(cross),
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error")).should(cross),
            QueryBuilders.boolQuery().must(cross).must(other),
            QueryBuilders.boolQuery().must(other).must(cross),
            QueryBuilders.boolQuery().must(cross).must(QueryBuilders.multiMatchQuery("blue", "title", "message").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS)),
            QueryBuilders.boolQuery().must(cross).should(QueryBuilders.matchQuery("message", "blue"))
        )) {
            Translation t = InfinoQueryTranslator.translate(q, cols, TABLE, NOW);
            assertTrue(q.toString(), t.scoring().unrankable());
            assertNull(q.toString(), t.scoring().refused());
            assertNull(q.toString(), t.scoring().across());
        }
        Translation beside = InfinoQueryTranslator.translate(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(cross), cols, TABLE, NOW);
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk", "or"), beside.principal());
        assertNull(beside.scoring().across());
        assertNull(beside.scoring().refused());
        MultiMatchQueryBuilder tie = QueryBuilders.multiMatchQuery("red", "title", "message").tieBreaker(0.3f);
        assertEquals(
            "[infino] multi_match on [message, title] with tie_breaker [0.3] is not served: "
                + "the table scores several text fields by the best one (tie_breaker 0) or by their sum (tie_breaker 1)",
            InfinoQueryTranslator.translate(tie, cols, TABLE, NOW).scoring().refused()
        );
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.boolQuery().must(tie).must(cross), cols, TABLE, NOW).scoring().refused());
        // In filter context neither scores; cross_fields under operator or matches the rows best_fields does.
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.boolQuery().filter(cross), cols, TABLE, NOW).scoring().refused());
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.boolQuery().filter(tie), cols, TABLE, NOW).scoring().refused());
        // On one text column there is nothing to blend or break ties between: it is a match on that column.
        Translation one = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("red", "message", "level").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS).tieBreaker(0.3f),
            cols,
            TABLE,
            NOW
        );
        assertNotNull(one);
    }

    public void testTheWordAfterAnOrIsAClauseOfItsOwn() {
        // Stock: jackal OR bear owl cat is jackal | bear | (owl cat); a run starts only at the word after the OR's.
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        InfinoQueryTranslator.Across across = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("jackal OR bear owl cat").field("message").field("title"),
            cols,
            TABLE,
            NOW
        , InfinoQueryTranslatorTests::aRowMatches).scoring().across();
        assertNotNull(across);
        assertEquals(
            List.of(List.of("jackal"), List.of("bear"), List.of("owl cat")),
            across.clauses().stream().map(c -> c.stream().map(InfinoQueryTranslator.TextClause::query).distinct().toList()).toList()
        );
        for (List<InfinoQueryTranslator.TextClause> clause : across.clauses()) {
            assertEquals(List.of("message", "title"), clause.stream().map(InfinoQueryTranslator.TextClause::column).toList());
        }
        // A field:word after an OR is its own clause, and the word after it may start a run.
        InfinoQueryTranslator.Across fielded = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("jackal OR message:bear owl cat").field("message").field("title"),
            cols,
            TABLE,
            NOW
        , InfinoQueryTranslatorTests::aRowMatches).scoring().across();
        assertNotNull(fielded);
        assertEquals(
            List.of(List.of("jackal"), List.of("bear"), List.of("owl cat")),
            fielded.clauses().stream().map(c -> c.stream().map(InfinoQueryTranslator.TextClause::query).distinct().toList()).toList()
        );
        assertEquals(List.of(new InfinoQueryTranslator.TextClause("message", "bear", "or")), fielded.clauses().get(1));
        assertEquals(
            List.of(new InfinoQueryTranslator.TextClause("message", "owl cat", "or"), new InfinoQueryTranslator.TextClause("title", "owl cat", "or")),
            fielded.clauses().get(2)
        );
    }

    public void testAFieldTheMappingDoesNotHaveAddsNothing() {
        // Stock's dis_max has no clause for an unmapped field: the others still rank the page.
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        InfinoQueryTranslator.Across across = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("jackal bear").field("message").field("title").field("nosuch"),
            cols,
            TABLE,
            NOW
        , InfinoQueryTranslatorTests::aRowMatches).scoring().across();
        assertNotNull(across);
        assertEquals(
            List.of(List.of(new InfinoQueryTranslator.TextClause("message", "jackal bear", "or"), new InfinoQueryTranslator.TextClause("title", "jackal bear", "or"))),
            across.clauses()
        );
        // Nor does a field:word on such a field: it matches nothing, and the other clauses rank.
        InfinoQueryTranslator.Across fielded = InfinoQueryTranslator.translate(
            QueryBuilders.queryStringQuery("jackal OR nosuch:bear owl").field("message").field("title"),
            cols,
            TABLE,
            NOW
        , InfinoQueryTranslatorTests::aRowMatches).scoring().across();
        assertNotNull(fielded);
        assertEquals(
            List.of(List.of("jackal"), List.of("owl")),
            fielded.clauses().stream().map(c -> c.stream().map(InfinoQueryTranslator.TextClause::query).distinct().toList()).toList()
        );
        // A mapped column with no text index still leaves it unranked.
        QueryStringQueryBuilder keyword = QueryBuilders.queryStringQuery("jackal bear").field("message").field("title").field("level");
        assertNull(InfinoQueryTranslator.translate(keyword, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across());
        // A field pattern is the fields it matches, as stock expands it over the mapping: here the two text columns.
        assertEquals(
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("jackal bear").field("title").field("message"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across(),
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("jackal bear").field("title").field("mess*"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across()
        );
    }

    private static Translation translateWithTitle(QueryBuilder qb) {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        return InfinoQueryTranslator.translate(qb, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
    }

    private static final String RANGE_FILTER = "WHERE (\"@timestamp\" >= '2023-01-03T00:00:00Z') AND (\"@timestamp\" < '2023-01-03T10:00:00Z')";

    /**
     * A query string over several text columns beside a filter is counted from
     * the token index: per column one any-word match (a one-word all-words
     * clause joins it) under the filter, each later one leaving out the rows an
     * earlier one holds, so a row holding words in several columns counts once,
     * and the cap stops the count.
     */
    public void testTextOrIsCountedFromTheTokenIndex() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-03T00:00:00Z").lt("2023-01-03T10:00:00Z"))
            .must(QueryBuilders.queryStringQuery("message: monkey jackal bear").field("message").field("title"));
        Translation t = translateWithTitle(b);
        assertNull(t.principal());
        assertEquals(
            "SELECT COUNT(*) AS c FROM (SELECT one FROM ("
                + "SELECT 1 AS one FROM token_match('os_logs_0', 'message', 'monkey jackal bear', 'or') " + RANGE_FILTER
                + " UNION ALL SELECT 1 AS one FROM token_match('os_logs_0', 'title', 'jackal bear', 'or') " + RANGE_FILTER
                + " AND NOT COALESCE((text_match(\"message\", 'monkey jackal bear', 'or')), FALSE)"
                + ") matched LIMIT 10001) capped",
            InfinoQueryTranslator.textCountStatement(TABLE, t.where(), 10001)
        );
        // With no filter a part has only the earlier parts to leave out.
        Translation bare = translateWithTitle(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("title", "disk")));
        assertEquals(
            "SELECT COUNT(*) AS c FROM (SELECT one FROM ("
                + "SELECT 1 AS one FROM token_match('os_logs_0', 'message', 'disk', 'or')"
                + " UNION ALL SELECT 1 AS one FROM token_match('os_logs_0', 'title', 'disk', 'or') WHERE NOT COALESCE((text_match(\"message\", 'disk', 'or')), FALSE)"
                + ") matched LIMIT 3) capped",
            InfinoQueryTranslator.textCountStatement(TABLE, bare.where(), 3)
        );
    }

    /** An all-words clause of several words keeps its own part; one column's one clause needs no union. */
    public void testAllWordsClauseKeepsItsOwnMatch() {
        Translation t = translateWithTitle(
            QueryBuilders.boolQuery()
                .filter(QueryBuilders.termQuery("level", "error"))
                .should(QueryBuilders.matchQuery("message", "disk full").operator(Operator.AND))
                .should(QueryBuilders.matchQuery("message", "cache"))
                .minimumShouldMatch(1)
        );
        assertEquals(
            "SELECT COUNT(*) AS c FROM (SELECT one FROM ("
                + "SELECT 1 AS one FROM token_match('os_logs_0', 'message', 'cache', 'or') WHERE (\"level\" = 'error')"
                + " UNION ALL SELECT 1 AS one FROM token_match('os_logs_0', 'message', 'disk full', 'and') WHERE (\"level\" = 'error')"
                + " AND NOT COALESCE((text_match(\"message\", 'cache', 'or')), FALSE)"
                + ") matched LIMIT 11) capped",
            InfinoQueryTranslator.textCountStatement(TABLE, t.where(), 11)
        );
        Translation one = translateWithTitle(
            QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("level", "error"))
        );
        // An OR mixing text with a filter is no text OR: the scan counts it.
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, one.where(), 11));
        Translation single = translateWithTitle(
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.matchQuery("message", "disk cache")).minimumShouldMatch(1)
        );
        assertEquals(
            "SELECT COUNT(*) AS c FROM (SELECT 1 AS one FROM token_match('os_logs_0', 'message', 'disk cache', 'or') WHERE (\"level\" = 'error') LIMIT 11) capped",
            InfinoQueryTranslator.textCountStatement(TABLE, single.where(), 11)
        );
    }

    /** Anything but filters AND one OR of plain-words text_match calls keeps the scan. */
    public void testOtherTextPredicatesKeepTheScan() {
        // A phrase reads the token index through a subquery.
        assertNull(count(translateWithTitle(QueryBuilders.boolQuery().should(QueryBuilders.matchPhraseQuery("message", "disk full")).should(QueryBuilders.matchQuery("title", "x")))));
        // An excluded text clause.
        assertNull(
            count(
                translateWithTitle(
                    QueryBuilders.boolQuery()
                        .filter(QueryBuilders.termQuery("level", "error"))
                        .mustNot(QueryBuilders.matchQuery("message", "disk"))
                        .should(QueryBuilders.matchQuery("title", "x"))
                        .minimumShouldMatch(1)
                )
            )
        );
        // Two text clauses both required: an AND of text, not one OR.
        assertNull(
            count(
                translateWithTitle(
                    QueryBuilders.boolQuery()
                        .filter(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "a")).should(QueryBuilders.matchQuery("title", "a")))
                        .filter(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "b")).should(QueryBuilders.matchQuery("title", "b")))
                )
            )
        );
        // Statements the translator does not write, read conservatively.
        String tm = "text_match(\"message\", 'a', 'or')";
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "(\"status\" BETWEEN 1 AND 2) AND " + tm, 5));
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "\"status\" = 1 OR \"status\" = 2 AND " + tm, 5));
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "(" + tm + " AND text_match(\"title\", 'b', 'or'))", 5));
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "NOT COALESCE((" + tm + "), FALSE)", 5));
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "(" + tm + " OR text_match(\"title\", '+b', 'or'))", 5));
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "(" + tm, 5));
        assertNull(InfinoQueryTranslator.textCountStatement(TABLE, "\"level\" = 'error'", 5));
        // Quotes hide what is inside them: an AND in a literal or a doubled quote is text.
        assertEquals(
            "SELECT COUNT(*) AS c FROM (SELECT 1 AS one FROM token_match('os_logs_0', 'me\"ss', 'it''s', 'or') WHERE (\"level\" = 'x AND y') LIMIT 5) capped",
            InfinoQueryTranslator.textCountStatement(TABLE, "(\"level\" = 'x AND y' AND text_match(\"me\"\"ss\", 'it''s', 'or'))", 5)
        );
    }

    private static String count(Translation t) {
        return InfinoQueryTranslator.textCountStatement(TABLE, t.where(), 10001);
    }

    public void testTextUnderShouldIsARowPredicate() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("message", "disk"))
            .should(QueryBuilders.termQuery("level", "error"));
        Translation t = translate(b);
        assertNull(t.principal());
        assertEquals("\"os_logs_0\"", t.from());
        assertEquals("((text_match(\"message\", 'disk', 'or') OR \"level\" = 'error'))", t.where());
        assertTrue(InfinoQueryTranslator.readsTextIndex(t.where()));
    }

    /**
     * Only plain words become text_match: a phrase or a clause the engine
     * reads with a + or - sigil keeps the token_match subquery, which reads them.
     */
    /**
     * A query string's optional words that all reach one text column are that
     * column matching any of them: one clause, the ranked source of the page,
     * not a clause per word. Words that reach another column, a phrase, or a
     * required clause keep the clauses apart.
     */
    public void testOptionalWordsOnOneTextColumnAreOneRankedClause() {
        Translation t = translate(QueryBuilders.queryStringQuery("message: monkey jackal bear").defaultField("message"));
        assertEquals("token_match('os_logs_0', 'message', 'monkey jackal bear', 'or')", t.from());
        assertEquals(InfinoQueryTranslator.ALL, t.where());
        Translation phrase = translate(QueryBuilders.queryStringQuery("message: monkey \"jackal bear\"").defaultField("message"));
        assertFalse(phrase.from(), phrase.from().contains("'monkey jackal bear'"));
        Translation required = translate(QueryBuilders.queryStringQuery("message:monkey AND jackal").defaultField("message"));
        assertFalse(required.from(), required.from().contains("'monkey jackal'"));
    }

    /**
     * A word the analyzer splits ({@code disk-full}) is a clause needing all
     * its tokens, so it stays apart; one-token words beside it still merge.
     */
    public void testAWordOfSeveralTokensKeepsItsClause() {
        Translation merged = translate(
            QueryBuilders.queryStringQuery("message:disk OR message:cache").defaultOperator(org.opensearch.index.query.Operator.AND)
        );
        assertEquals("token_match('os_logs_0', 'message', 'disk cache', 'or')", merged.from());
        Translation split = translate(
            QueryBuilders.queryStringQuery("message:disk-full OR message:cache").defaultOperator(org.opensearch.index.query.Operator.AND)
        );
        assertFalse(split.from() + " " + split.where(), (split.from() + split.where()).contains("'disk full cache'"));
        assertFalse(split.from() + " " + split.where(), (split.from() + split.where()).contains("'disk-full cache'"));
        assertTrue(InfinoQueryTranslator.oneToken("disk"));
        assertTrue(InfinoQueryTranslator.oneToken("e2e"));
        assertFalse(InfinoQueryTranslator.oneToken("disk-full"));
        assertFalse(InfinoQueryTranslator.oneToken("disk.full,"));
        assertFalse(InfinoQueryTranslator.oneToken("di*"));
        assertFalse(InfinoQueryTranslator.oneToken("日本"));
        assertFalse(InfinoQueryTranslator.oneToken(""));
    }

    public void testAWordPastTheTokenLengthKeepsItsClause() {
        String atBound = "a".repeat(254) + "b";
        String pastBound = "a".repeat(255) + "b";
        assertTrue(InfinoQueryTranslator.oneToken(atBound));
        assertFalse(InfinoQueryTranslator.oneToken(pastBound));
        Translation merged = translate(
            QueryBuilders.queryStringQuery("message:" + atBound + " OR message:cache").defaultOperator(org.opensearch.index.query.Operator.AND)
        );
        assertEquals("token_match('os_logs_0', 'message', '" + atBound + " cache', 'or')", merged.from());
        Translation split = translate(
            QueryBuilders.queryStringQuery("message:" + pastBound + " OR message:cache").defaultOperator(org.opensearch.index.query.Operator.AND)
        );
        assertFalse(split.from() + " " + split.where(), (split.from() + split.where()).contains(pastBound + " cache"));
    }

    /**
     * Only ASCII letters and digits merge. The engine splits Thai into a token
     * per character ({@code ไทย} is three), as it does Han and Hiragana, so
     * such a word keeps the clause that requires all its tokens; other
     * non-ASCII words keep theirs too.
     */
    public void testANonAsciiWordKeepsItsClause() {
        assertFalse(InfinoQueryTranslator.oneToken("ไทย"));
        assertFalse(InfinoQueryTranslator.oneToken("ພາສາ"));
        assertFalse(InfinoQueryTranslator.oneToken("ひらがな"));
        assertFalse(InfinoQueryTranslator.oneToken("カタカナ"));
        assertFalse(InfinoQueryTranslator.oneToken("café"));
        assertFalse(InfinoQueryTranslator.oneToken("İstanbul"));
        assertFalse(InfinoQueryTranslator.oneToken("ｄｉｓｋ"));
        assertFalse(InfinoQueryTranslator.oneToken("disk_full"));
        assertTrue(InfinoQueryTranslator.oneToken("Disk42"));
        Translation split = translate(
            QueryBuilders.queryStringQuery("message:ไทย OR message:cache").defaultOperator(org.opensearch.index.query.Operator.AND)
        );
        assertFalse(split.from() + " " + split.where(), (split.from() + split.where()).contains("ไทย cache"));
    }

    public void testAPhraseOrASigilKeepsTheSubquery() {
        assertTrue(InfinoQueryTranslator.plainQuery("disk full"));
        assertFalse(InfinoQueryTranslator.plainQuery("\"disk full\""));
        assertFalse(InfinoQueryTranslator.plainQuery("disk -full"));
        assertFalse(InfinoQueryTranslator.plainQuery("+disk cache"));
        String where = translate(
            QueryBuilders.boolQuery()
                .should(QueryBuilders.matchPhraseQuery("message", "disk full"))
                .should(QueryBuilders.termQuery("level", "error"))
        ).where();
        assertTrue(where, where.contains("osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"disk full\"', 'and'))"));
    }

    /** The subquery a text clause beside one engine search is, over {@code message}. */
    private static String messageIds(String words, String mode) {
        return "osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '" + words + "', '" + mode + "'))";
    }

    /** {@code b} translates to one ranked engine search of {@code search} on message, keeping {@code where}, scored by that search alone. */
    private static void assertOneSearch(BoolQueryBuilder b, String search, String where) {
        Translation t = translate(b);
        assertEquals(b.toString(), "token_match('os_logs_0', 'message', '" + search + "', 'or')", t.from());
        assertEquals(b.toString(), where, t.where());
        assertEquals(t.principal(), t.ranked());
        assertNull(t.scoring().across());
        assertNull(t.scoring().text());
        assertNull(t.scoring().refused());
        assertTrue(t.scoring().bonuses().isEmpty());
    }

    /**
     * A bool beside another scoring clause is not read as one search: that
     * search would rank the hits by the bool's clauses alone, and drop what
     * the clause beside it adds. One that filters and excluded clauses alone
     * stand around still is.
     */
    public void testABoolBesideAnotherScoringClauseIsNotOneSearch() {
        QueryBuilder inner = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "python"))
            .mustNot(QueryBuilders.matchQuery("message", "snake"));
        for (QueryBuilder around : List.of(
            QueryBuilders.boolQuery().must(inner).should(QueryBuilders.matchQuery("message", "code")),
            QueryBuilders.boolQuery().must(inner).must(QueryBuilders.matchQuery("message", "code"))
        )) {
            Translation t = translate(around);
            assertFalse(around + " ranked by the nested bool alone: " + t.from(), t.from().contains("-snake"));
            assertNotNull(around + " sums both clauses", t.scoring().across());
            assertEquals(2, t.scoring().across().clauses().size());
        }
        assertOneSearch(
            QueryBuilders.boolQuery().must(inner).filter(QueryBuilders.termQuery("level", "error")),
            "+python -snake",
            "(" + InfinoQueryTranslator.ALL + " AND \"level\" = 'error')"
        );
    }

    /**
     * A bool's text clauses on one text column are one engine search: required
     * with +, excluded with -, optional bare, so no clause is a text_match read
     * on each of another clause's rows. A clause of any of several words that
     * is required goes bare, for its score, and a subquery keeps its rows.
     */
    public void testABoolsTextClausesOnOneColumnAreOneSearch() {
        // must + must_not
        assertOneSearch(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "python")).mustNot(QueryBuilders.matchQuery("message", "snake")),
            "+python -snake",
            InfinoQueryTranslator.ALL
        );
        // A must of any of two words is the search's own rows.
        assertOneSearch(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk full")).mustNot(QueryBuilders.matchQuery("message", "warn error")),
            "disk full -warn -error",
            InfinoQueryTranslator.ALL
        );
        // must + should, one of which must match: the shoulds score bare, a subquery keeps their rows.
        assertOneSearch(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "election"))
                .should(QueryBuilders.matchQuery("message", "vote"))
                .should(QueryBuilders.matchQuery("message", "ballot"))
                .minimumShouldMatch(1),
            "+election vote ballot",
            "(" + messageIds("vote ballot", "or") + ")"
        );
        // Without minimum_should_match the shoulds only score.
        assertOneSearch(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "election")).should(QueryBuilders.matchQuery("message", "vote")),
            "+election vote",
            InfinoQueryTranslator.ALL
        );
        // A phrase or a term.
        assertOneSearch(
            QueryBuilders.boolQuery().should(QueryBuilders.matchPhraseQuery("message", "disk full")).should(QueryBuilders.matchQuery("message", "timeout")),
            "\"disk full\" timeout",
            InfinoQueryTranslator.ALL
        );
        // A phrase and a term.
        assertOneSearch(
            QueryBuilders.boolQuery().must(QueryBuilders.matchPhraseQuery("message", "disk full")).must(QueryBuilders.matchQuery("message", "timeout")),
            "+\"disk full\" +timeout",
            InfinoQueryTranslator.ALL
        );
        // A phrase keeps its slop, required, optional or excluded.
        assertOneSearch(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchPhraseQuery("message", "disk full").slop(2))
                .should(QueryBuilders.matchPhraseQuery("message", "node down").slop(1))
                .mustNot(QueryBuilders.matchPhraseQuery("message", "no space").slop(3)),
            "+\"disk full\"~2 \"node down\"~1 -\"no space\"~3",
            InfinoQueryTranslator.ALL
        );
        // A must of all its words requires each.
        assertOneSearch(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "disk full").operator(Operator.AND))
                .mustNot(QueryBuilders.matchPhraseQuery("message", "no space")),
            "+disk +full -\"no space\"",
            InfinoQueryTranslator.ALL
        );
        // A nested bool of should clauses is a required group.
        assertOneSearch(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "policy"))
                .must(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "climate")).should(QueryBuilders.matchQuery("message", "weather"))),
            "+policy climate weather",
            "(" + messageIds("climate weather", "or") + ")"
        );
        // Two must clauses of any of their words: each keeps its rows.
        assertOneSearch(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk full")).must(QueryBuilders.matchQuery("message", "slow timeout")),
            "disk full slow timeout",
            "(" + messageIds("disk full", "or") + " AND " + messageIds("slow timeout", "or") + ")"
        );
        // A text filter scores nothing: a subquery; another filter and must_not are read as before.
        assertOneSearch(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "disk full"))
                .filter(QueryBuilders.matchQuery("message", "policy"))
                .filter(QueryBuilders.termQuery("level", "error"))
                .mustNot(QueryBuilders.termQuery("status", 500)),
            "disk full",
            "(" + messageIds("policy", "or") + " AND \"level\" = 'error' AND NOT COALESCE((\"status\" = 500), FALSE))"
        );
    }

    /**
     * A bool whose clauses one engine search does not read as stock's bool
     * reads them stays clause by clause: one text clause alone, a should
     * clause needing all of several words, two should clauses required, a
     * boost, fuzziness, a scoring clause on a value column, or text on a
     * second column beside the ranked one.
     */
    public void testABoolOneSearchCannotReadStaysClauseByClause() {
        List<BoolQueryBuilder> apart = List.of(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "python")),
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "python"))
                .should(QueryBuilders.matchQuery("message", "disk full").operator(Operator.AND)),
            QueryBuilders.boolQuery()
                .should(QueryBuilders.matchQuery("message", "a"))
                .should(QueryBuilders.matchQuery("message", "b"))
                .should(QueryBuilders.matchQuery("message", "c"))
                .minimumShouldMatch(2),
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "python")).mustNot(QueryBuilders.matchQuery("message", "snake")).boost(2f),
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "python").boost(2f))
                .mustNot(QueryBuilders.matchQuery("message", "snake")),
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "python").fuzziness(Fuzziness.ONE))
                .mustNot(QueryBuilders.matchQuery("message", "snake")),
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "python")).must(QueryBuilders.termQuery("level", "error")),
            QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("message", "python")).should(QueryBuilders.matchQuery("message", "snake")),
            // No token: it matches nothing, where one search would drop it.
            QueryBuilders.boolQuery().must(QueryBuilders.matchPhraseQuery("message", "...")).must(QueryBuilders.matchQuery("message", "python"))
        );
        for (BoolQueryBuilder b : apart) {
            Translation t = translate(b);
            assertFalse(b.toString(), t.from().contains("'+") || t.from().contains(" -"));
        }
        // Two of three clauses: a bare search of their words would keep the rows holding one, so they are counted.
        Translation two = translate(
            QueryBuilders.boolQuery()
                .should(QueryBuilders.matchQuery("message", "a"))
                .should(QueryBuilders.matchQuery("message", "b"))
                .should(QueryBuilders.matchQuery("message", "c"))
                .minimumShouldMatch(2)
        );
        assertTrue(two.where(), two.where().contains(">= 2)"));
        assertFalse(two.from(), two.from().contains("a b c"));
    }

    /**
     * A query string's required group of words over one text column is one
     * search too: the group's words score bare, a subquery keeps its rows.
     */
    public void testAQueryStringsRequiredGroupIsOneSearch() {
        Translation t = translate(QueryBuilders.queryStringQuery("(climate OR weather) AND policy").defaultField("message"));
        assertEquals("token_match('os_logs_0', 'message', '+policy climate weather', 'or')", t.from());
        assertEquals(messageIds("climate weather", "or"), t.where());
        assertEquals(t.principal(), t.ranked());
        assertNull(t.scoring().across());
        // The one group alone is the search's own rows.
        Translation alone = translate(QueryBuilders.queryStringQuery("(climate OR weather) AND NOT policy").defaultField("message"));
        assertEquals("token_match('os_logs_0', 'message', 'climate weather -policy', 'or')", alone.from());
        assertEquals(InfinoQueryTranslator.ALL, alone.where());
    }

    /**
     * A ranked page whose candidates a subquery narrows after the ranking
     * reads its sources by id, for the hits alone: in the statement, the
     * source of every candidate in the window would be read.
     */
    public void testAPageNarrowedAfterRankingReadsItsSourcesById() {
        Translation narrowed = translate(
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "election")).filter(QueryBuilders.matchQuery("message", "vote"))
        );
        InfinoSearch.Plan plan = unsortedPlan(narrowed, columns());
        assertTrue(InfinoSearch.sourcesById(plan));
        String sql = InfinoSearch.hitStatement(plan, 10, false, InfinoSearch.Keyset.WHOLE);
        assertTrue(sql, sql.startsWith("SELECT osid, score FROM bm25_search("));
        // With nothing to narrow it, the search ranks the page's rows alone and their sources come with them.
        assertFalse(InfinoSearch.sourcesById(unsortedPlan(translate(QueryBuilders.matchQuery("message", "election")), columns())));
    }

    /** An excluded text clause on another column beside one search is a subquery over its token index, not a text_match. */
    public void testAnExcludedTextClauseOnAnotherColumnIsASubquery() {
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        Translation t = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "python"))
                .mustNot(QueryBuilders.matchQuery("message", "snake"))
                .mustNot(QueryBuilders.matchQuery("title", "draft")),
            cols,
            TABLE,
            NOW,
            InfinoQueryTranslatorTests::aRowMatches
        );
        assertEquals("token_match('os_logs_0', 'message', '+python -snake', 'or')", t.from());
        assertEquals("(NOT COALESCE((osid IN (SELECT osid FROM token_match('os_logs_0', 'title', 'draft', 'or'))), FALSE))", t.where());
    }

    public void testShouldIsOptionalBesideMust() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("level", "error"))
            .should(QueryBuilders.termQuery("status", 500));
        assertEquals("(\"level\" = 'error')", translate(b).where());
        b.minimumShouldMatch(1);
        assertEquals("(\"level\" = 'error' AND (\"status\" = 500))", translate(b).where());
    }

    public void testBoolMinimumShouldMatchAsStockResolvesIt() {
        // No must or filter clause: one should clause must match even when
        // minimum_should_match resolves to none, as a Lucene boolean query
        // with no required clause matches only where a should clause does.
        for (String none : new String[] { "0", "-0", "50%", "-100%" }) {
            BoolQueryBuilder b = QueryBuilders.boolQuery()
                .should(QueryBuilders.termQuery("level", "error"))
                .mustNot(QueryBuilders.termQuery("status", 500))
                .minimumShouldMatch(none);
            assertEquals(none, "((\"level\" = 'error') AND NOT COALESCE((\"status\" = 500), FALSE))", translate(b).where());
        }
        // More should clauses asked for than there are: nothing matches, beside a must too.
        BoolQueryBuilder over = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "error")).minimumShouldMatch(2);
        assertEquals("(1=0)", translate(over).where());
        over.must(QueryBuilders.termQuery("status", 500));
        assertEquals("(\"status\" = 500 AND 1=0)", translate(over).where());
        // A combination is read as stock reads it: below three clauses all are needed, from three on 90%.
        BoolQueryBuilder combo = QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("level", "error"))
            .should(QueryBuilders.termQuery("status", 500))
            .minimumShouldMatch("2<90%");
        assertEquals("((\"level\" = 'error' AND \"status\" = 500))", translate(combo).where());
        // A malformed form fails the query, as stock fails to build it.
        expectThrows(
            QueryShardException.class,
            () -> translate(QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "error")).minimumShouldMatch("two"))
        );
    }

    public void testBoolMinimumShouldMatchCountsValueClausesFromTheTable() {
        // A text clause's ids come from the token index, a keyword clause's from the table; one id counts once per clause.
        BoolQueryBuilder mixed = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("message", "alpha"))
            .should(QueryBuilders.termQuery("level", "error"))
            .should(QueryBuilders.termQuery("status", 500))
            .minimumShouldMatch(2);
        String where = translate(mixed).where();
        assertTrue(where, where.contains("SELECT osid FROM \"os_logs_0\" WHERE \"level\" = 'error'"));
        assertTrue(where, where.contains("SELECT osid FROM \"os_logs_0\" WHERE \"status\" = 500"));
        assertTrue(where, where.contains("UNION ALL"));
        assertTrue(where, where.contains("HAVING count(*) >= 2)"));
    }

    public void testMatchMinimumShouldMatchCountsFromTheTokenIndex() {
        // Each word's ids come from the token index and are counted per row: a text match inside a CASE would read
        // and split every row's text, which on a large table takes seconds and the node's memory.
        String match = translate(QueryBuilders.matchQuery("message", "alpha beta gamma").minimumShouldMatch("2")).where();
        String multi = translate(QueryBuilders.multiMatchQuery("alpha beta gamma", "message").minimumShouldMatch("2")).where();
        for (String where : List.of(match, multi)) {
            assertTrue(where, where.contains("HAVING count(*) >= 2)"));
            assertEquals(where, 3, where.split("token_match\\(", -1).length - 1);
            assertFalse(where, where.contains("CASE"));
        }
    }

    public void testMinimumShouldMatchOfEveryWordSearchesAsOperatorAnd() {
        // Every word is operator AND to stock, hits and scores alike; the engine reads that in one search, where
        // an OR search narrowed by an AND of text matches reads every hit, or every row.
        List<Translation> all = List.of(
            translate(QueryBuilders.matchQuery("message", "alpha beta").minimumShouldMatch("2")),
            translate(QueryBuilders.matchQuery("message", "alpha beta").minimumShouldMatch("100%")),
            translate(QueryBuilders.matchQuery("message", "alpha alpha beta").minimumShouldMatch("3")),
            translate(QueryBuilders.multiMatchQuery("alpha beta", "message").minimumShouldMatch("2"))
        );
        Translation and = translate(QueryBuilders.matchQuery("message", "alpha beta").operator(Operator.AND));
        assertEquals("and", and.principal().mode());
        for (Translation t : all) {
            assertEquals(t.toString(), "and", t.principal().mode());
            assertEquals(t.toString(), and.where(), t.where());
        }
    }

    public void testMinimumShouldMatchIsRefusedOnAFieldAnalyzedOtherwise() {
        // Stock counts the words a field's own analyzers keep, where the table counts the standard analyzer's.
        String table = "os_msm_analyzed_0";
        InfinoNative.keepMapping(
            table,
            "{\"properties\":{\"message\":{\"type\":\"text\"},\"en\":{\"type\":\"text\",\"analyzer\":\"english\"},"
                + "\"stopf\":{\"type\":\"text\",\"analyzer\":\"stop\"},"
                + "\"s\":{\"type\":\"text\",\"search_analyzer\":\"stop\"}}}",
            true
        );
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        for (String f : List.of("message", "en", "stopf", "s")) {
            cols.put(f, new Column(f, "str", true, false));
        }
        Function<QueryBuilder, String> where = qb -> InfinoQueryTranslator.translate(
            qb,
            cols,
            table,
            NOW,
            InfinoQueryTranslatorTests::aRowMatches
        ).where();
        for (QueryBuilder qb : List.of(
            QueryBuilders.matchQuery("en", "the solar wind").minimumShouldMatch("2"),
            QueryBuilders.matchQuery("en", "the solar wind").minimumShouldMatch("2").analyzer("standard"),
            QueryBuilders.matchQuery("stopf", "the solar wind").minimumShouldMatch("2"),
            QueryBuilders.matchQuery("stopf", "the solar wind").minimumShouldMatch("2").analyzer("standard"),
            QueryBuilders.matchQuery("s", "the solar wind").minimumShouldMatch("2"),
            QueryBuilders.multiMatchQuery("the solar wind", "message", "en").minimumShouldMatch("2")
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> where.apply(qb));
            assertTrue(e.getMessage(), e.getMessage().contains("minimum_should_match [2]") && e.getMessage().contains("the field's analyzer"));
        }
        // A query naming the standard analyzer reads the words the field indexed; a count that asks for one word counts nothing.
        where.apply(QueryBuilders.matchQuery("s", "the solar wind").minimumShouldMatch("2").analyzer("standard"));
        where.apply(QueryBuilders.matchQuery("en", "the solar wind").minimumShouldMatch("1"));
        where.apply(QueryBuilders.matchQuery("message", "the solar wind").minimumShouldMatch("2"));
    }

    /** A count that asks for at most one word changes nothing, so it is served whatever reads the field's words, as without it. */
    public void testAMinimumShouldMatchOfAtMostOneWordIsServedOnAnyField() {
        String table = "os_msm_one_0";
        InfinoNative.keepMapping(
            table,
            "{\"_pattern_analyzer\":[\"p\"],\"properties\":{\"message\":{\"type\":\"text\"},\"title\":{\"type\":\"text\"},"
                + "\"p\":{\"type\":\"text\",\"analyzer\":\"pattern\"},\"en\":{\"type\":\"text\",\"analyzer\":\"english\"}}}",
            true
        );
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        for (String f : List.of("message", "title", "p", "en")) {
            cols.put(f, new Column(f, "str", true, false));
        }
        Function<QueryBuilder, Translation> read = qb -> InfinoQueryTranslator.translate(qb, cols, table, NOW, InfinoQueryTranslatorTests::aRowMatches);
        Function<String, MatchQueryBuilder> accented = msm -> QueryBuilders.matchQuery("message", "caf\u00e9 latte").minimumShouldMatch(msm);
        Function<String, MatchQueryBuilder> pattern = msm -> QueryBuilders.matchQuery("p", "error").minimumShouldMatch(msm);
        Function<String, MultiMatchQueryBuilder> both = msm -> QueryBuilders.multiMatchQuery("error", "message", "p").minimumShouldMatch(msm);
        Function<String, MatchQueryBuilder> own = msm -> QueryBuilders.matchQuery("message", "solar wind").analyzer("whitespace").minimumShouldMatch(msm);
        Function<String, MatchQueryBuilder> english = msm -> QueryBuilders.matchQuery("en", "the solar wind").minimumShouldMatch(msm);
        Function<String, MultiMatchQueryBuilder> cross = msm -> QueryBuilders.multiMatchQuery("solar wind", "message", "title")
            .type(MultiMatchQueryBuilder.Type.CROSS_FIELDS)
            .minimumShouldMatch(msm);
        Map<QueryBuilder, QueryBuilder> served = new LinkedHashMap<>();
        for (String msm : List.of("1", "75%", "-100%")) {
            served.put(accented.apply(msm), accented.apply(null));
        }
        for (String msm : List.of("1", "75%", "2")) {
            served.put(pattern.apply(msm), pattern.apply(null));
            served.put(both.apply(msm), both.apply(null));
        }
        for (String msm : List.of("1", "0%")) {
            served.put(own.apply(msm), own.apply(null));
            served.put(english.apply(msm), english.apply(null));
            served.put(cross.apply(msm), cross.apply(null));
        }
        served.forEach((counted, plain) -> {
            assertEquals(counted.toString(), read.apply(plain).where(), read.apply(counted).where());
            assertEquals(counted.toString(), read.apply(plain).from(), read.apply(counted).from());
        });
        for (QueryBuilder narrows : List.of(
            accented.apply("2"),
            QueryBuilders.matchQuery("p", "error disk").minimumShouldMatch("2"),
            own.apply("75%"),
            own.apply("2"),
            cross.apply("2")
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> read.apply(narrows));
            assertTrue(e.getMessage(), e.getMessage().contains("minimum_should_match"));
        }
    }

    public void testBoolMinimumShouldMatchCountsTextFromTheTokenIndex() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("message", "alpha"))
            .should(QueryBuilders.matchQuery("message", "beta"))
            .should(QueryBuilders.matchQuery("message", "gamma"));
        // The count reads the token index, so an aggregation keeps it in a filter, where the engine plans its subquery.
        String two = translate(b.minimumShouldMatch(2)).where();
        assertTrue(two, two.contains("HAVING count(*) >= 2)"));
        assertTrue(two, InfinoQueryTranslator.readsTextIndex(two));
        // More than there are matches nothing, as stock does.
        assertTrue(translate(b.minimumShouldMatch(5)).where().contains("1=0"));
    }

    public void testQueryStringReadsMinimumShouldMatch() {
        // Two of three optional words: the engine query still ranks, and a count narrows it.
        Translation ranked = translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("2"));
        assertEquals(new InfinoQueryTranslator.TextClause("message", "alpha beta gamma", "or"), ranked.principal());
        String two = ranked.where();
        // Each word's ids come from the token index, counted per row: a text match inside a CASE would read every row's text.
        assertTrue(two, two.contains("HAVING count(*) >= 2)"));
        assertEquals(3, two.split("token_match\\(", -1).length - 1);
        assertFalse(two, two.contains("CASE"));
        // One of the optional words alone asks nothing more than the list: the plain translation, ranked, no count.
        Translation one = translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("1"));
        Translation plain = translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message"));
        assertEquals(plain.where(), one.where());
        assertEquals(plain.principal(), one.principal());
        // More than there are matches nothing, as stock does; exactly as many is all of them.
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("4")).where());
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("200%")).where());
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("+alpha beta gamma").defaultField("message").minimumShouldMatch("3")).where());
        for (String all : List.of(
            translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("3")).where(),
            translate(QueryBuilders.queryStringQuery("+alpha beta gamma").defaultField("message").minimumShouldMatch("2")).where()
        )) {
            assertTrue(all, all.contains("'beta', 'or') AND text_match(\"message\", 'gamma'"));
            assertAllOf(all);
        }
        // A malformed form is the request's error, reported as stock reports a query it cannot build.
        for (String bad : new String[] { "2<", "two" }) {
            QueryShardException e = expectThrows(
                QueryShardException.class,
                () -> translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch(bad))
            );
            assertEquals(RestStatus.BAD_REQUEST, e.status());
            assertTrue(e.getMessage(), e.getMessage().startsWith("failed to create query: "));
        }
        // Stock's reading of the forms: 100% of three is three, -1 of three is two.
        assertAllOf(translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("100%")).where());
        assertTrue(translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("-1")).where().contains(">= 2)"));
        // One is a plain OR over the optional words, ANDed with the required one.
        String required = translate(QueryBuilders.queryStringQuery("+alpha beta gamma").defaultField("message").minimumShouldMatch("1")).where();
        assertTrue(required, required.contains(" AND ("));
        // Without it, nothing changes; and simple_query_string reads it too.
        String none = translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message")).where();
        assertFalse(none, none.contains("THEN 1 ELSE 0 END"));
        assertTrue(translate(QueryBuilders.simpleQueryStringQuery("alpha beta gamma").field("message").minimumShouldMatch("2")).where().contains(">= 2)"));
    }

    public void testQueryStringMinimumShouldMatchWithNoOptionalClause() {
        // Stock applies the value to a clause list with no optional clause too, and it then matches nothing.
        assertEquals(
            "1=0",
            translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").defaultOperator(Operator.AND).minimumShouldMatch("2"))
                .where()
        );
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("-delta").defaultField("message").minimumShouldMatch("1")).where());
        // A lone clause with + is such a list; the same clause without it is no list at all.
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("+alpha").defaultField("message").minimumShouldMatch("1")).where());
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("+(alpha beta)").defaultField("message").minimumShouldMatch("1")).where());
        Translation lone = translate(QueryBuilders.queryStringQuery("alpha").defaultField("message"));
        Translation loneAsked = translate(QueryBuilders.queryStringQuery("alpha").defaultField("message").minimumShouldMatch("2"));
        assertEquals(lone.where(), loneAsked.where());
        assertEquals(lone.principal(), loneAsked.principal());
        // A value asking for none changes nothing.
        Translation required = translate(QueryBuilders.queryStringQuery("+alpha").defaultField("message"));
        assertEquals(required.where(), translate(QueryBuilders.queryStringQuery("+alpha").defaultField("message").minimumShouldMatch("-1")).where());
        // Stock builds every clause before it counts: a numeric clause the column cannot read is still refused.
        assertNull(translate(QueryBuilders.queryStringQuery("status:abc message:alpha message:beta").defaultField("message").minimumShouldMatch("4")));
    }

    public void testQueryStringMinimumShouldMatchSkipsBlankPhrasesOnText() {
        // Stock's analysis drops "" and " " on a text field: 75% of two optional clauses is one.
        String blank = translate(QueryBuilders.queryStringQuery("alpha \"\" beta").defaultField("message").minimumShouldMatch("75%")).where();
        assertEquals(translate(QueryBuilders.queryStringQuery("alpha \"\" beta").defaultField("message")).where(), blank);
        assertEquals(
            blank,
            translate(QueryBuilders.queryStringQuery("alpha \" \" beta").defaultField("message").minimumShouldMatch("75%")).where()
        );
        assertEquals(blank, translate(QueryBuilders.simpleQueryStringQuery("alpha \"\" beta").field("message").minimumShouldMatch("75%")).where());
        // Three of the three words that are not blank: all of them.
        String three = translate(QueryBuilders.queryStringQuery("alpha \"\" beta gamma").defaultField("message").minimumShouldMatch("3"))
            .where();
        assertTrue(three, three.contains("'gamma', 'or') AND ") || three.contains(" AND text_match(\"message\", 'gamma', 'or')"));
        assertAllOf(three);
        // On a keyword column the empty value is a clause: 75% of three is two.
        assertTrue(
            translate(QueryBuilders.queryStringQuery("level:alpha level:\"\" level:beta").minimumShouldMatch("75%")).where().contains(">= 2)")
        );
    }

    public void testQueryStringMinimumShouldMatchOnAKeywordDefaultField() {
        // A keyword column keeps foo-bar whole: one exact value, a lone term, no list.
        assertEquals(
            translate(QueryBuilders.queryStringQuery("level:foo-bar")).where(),
            translate(QueryBuilders.queryStringQuery("foo-bar").defaultField("level").minimumShouldMatch("2")).where()
        );
        // Beside another clause it is one counted clause.
        String two = translate(QueryBuilders.queryStringQuery("foo-bar message:alpha").defaultField("level").minimumShouldMatch("2")).where();
        assertTrue(two, two.contains("\"level\" = 'foo-bar' AND "));
        // A run of words is one value there for stock: refused.
        IllegalArgumentException run = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("foo bar").defaultField("level").minimumShouldMatch("2"))
        );
        assertTrue(run.getMessage(), run.getMessage().contains("keyword fields only"));
        // Next to a text column it may still be split: refused as before.
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("foo-bar").field("message").field("level").minimumShouldMatch("2"))
        );
    }

    public void testAShortPageRankedInAWindowIsRankedAgain() {
        // A count over the optional clauses removes rows after the ranking: a short page may have used up the window.
        Translation counted = translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message").minimumShouldMatch("2"));
        InfinoSearch.Plan plan = new InfinoSearch.Plan(
            TABLE,
            columns(),
            counted,
            java.util.List.of(),
            null,
            null,
            null,
            null,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
        assertTrue(InfinoSearch.rankedInWindow(plan));
        String wider = InfinoSearch.hitStatement(plan, 10, false, InfinoSearch.Keyset.WHOLE, 50_000);
        assertTrue(wider, wider.contains(", 50000, 'or')"));
        assertTrue(InfinoSearch.hitStatement(plan, 10, false).contains(", 10000, 'or')"));
        // A filter the engine applies while it ranks leaves no window to run out.
        Translation plain = translate(QueryBuilders.queryStringQuery("alpha beta gamma").defaultField("message"));
        assertFalse(
            InfinoSearch.rankedInWindow(
                new InfinoSearch.Plan(TABLE, columns(), plain, java.util.List.of(), null, null, null, null, java.util.List.of(), InfinoAccess.NONE, NOW)
            )
        );
    }

    public void testQueryStringMinimumShouldMatchRefusedWhereStockCountsOtherClauses() {
        // Over several fields stock reads a run of words as one dis_max clause.
        IllegalArgumentException fields = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("alpha beta").field("message").field("level").minimumShouldMatch("2"))
        );
        assertTrue(fields.getMessage(), fields.getMessage().contains("more than one field"));
        // Each word with its field is a clause of its own, as in stock.
        assertTrue(
            translate(QueryBuilders.queryStringQuery("message:alpha message:beta").field("message").field("level").minimumShouldMatch("2"))
                .where()
                .contains("'alpha', 'and') AND text_match(")
        );
        // A word the analyzer may split is one clause or several in stock, by where it sits.
        IllegalArgumentException lone = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("foo-bar").defaultField("message").minimumShouldMatch("2"))
        );
        assertTrue(lone.getMessage(), lone.getMessage().contains("[foo-bar]"));
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("alpha foo-bar").defaultField("message").minimumShouldMatch("2"))
        );
        // Quoted, it is one phrase clause in both.
        String quoted = translate(QueryBuilders.queryStringQuery("alpha \"foo-bar\"").defaultField("message").minimumShouldMatch("2")).where();
        assertAllOf(quoted);
        // simple_query_string's own syntax makes other clauses of an operator: there -gamma is optional.
        IllegalArgumentException simple = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.simpleQueryStringQuery("alpha beta -gamma").field("message").minimumShouldMatch("2"))
        );
        assertTrue(simple.getMessage(), simple.getMessage().contains("[-gamma]"));
        // Inside a phrase a word is no operator in either syntax; after it, ~ still is.
        assertNotNull(translate(QueryBuilders.simpleQueryStringQuery("\"alpha OR beta\"").field("message").minimumShouldMatch("2")));
        String both = translate(QueryBuilders.simpleQueryStringQuery("gamma \"alpha -beta\"").field("message").minimumShouldMatch("2")).where();
        assertAllOf(both);
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.simpleQueryStringQuery("alpha OR beta").field("message").minimumShouldMatch("2"))
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.simpleQueryStringQuery("\"alpha beta\"~2 gamma").field("message").minimumShouldMatch("2"))
        );
        // An operator touching a phrase's quote is still a word of its own.
        IllegalArgumentException touching = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.simpleQueryStringQuery("\"alpha\"OR beta").field("message").minimumShouldMatch("2"))
        );
        assertTrue(touching.getMessage(), touching.getMessage().contains("[OR]"));
        assertNotNull(translate(QueryBuilders.simpleQueryStringQuery("\"alpha\"beta gamma").field("message").minimumShouldMatch("2")));
        // The standard tokenizer splits a word where its script changes.
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("alpha ไทยabc beta").defaultField("message").minimumShouldMatch("3"))
        );
        assertAllOf(translate(QueryBuilders.queryStringQuery("alpha ไทย beta").defaultField("message").minimumShouldMatch("3")).where());
        assertAllOf(translate(QueryBuilders.queryStringQuery("alpha abc123 beta").defaultField("message").minimumShouldMatch("3")).where());
        // The standard tokenizer splits a word longer than 255 characters there.
        assertAllOf(
            translate(QueryBuilders.queryStringQuery("alpha " + "a".repeat(255) + " beta").defaultField("message").minimumShouldMatch("3")).where()
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("alpha " + "a".repeat(256) + " beta").defaultField("message").minimumShouldMatch("3"))
        );
        // Without minimum_should_match, nothing here is refused.
        assertNotNull(translate(QueryBuilders.queryStringQuery("alpha beta").field("message").field("level")));
        assertNotNull(translate(QueryBuilders.queryStringQuery("foo-bar").defaultField("message")));
    }

    /** What a word typed into Discover's search bar searches: every field, each as stock reads the word on it. */
    private static final String DISK_ON_EVERY_FIELD = "(\"level\" = 'disk' OR \"host.name\" = 'disk' OR text_match(\"message\", 'disk', 'or'))";

    /**
     * A multi_match or a query string naming no field searches the index's
     * default fields, every field unless index.query.default_field says
     * otherwise, as stock does: a text field by its words, a keyword field by
     * its whole value, and a number or date field by the value read as its
     * type, skipped where it cannot be (lenient, which a query over every
     * field is unless it says not). Before, a multi_match naming no field
     * matched nothing and a query string searched the text fields alone.
     */
    public void testAQueryNamingNoFieldSearchesEveryField() {
        assertEquals("1=1", translate(QueryBuilders.queryStringQuery("*")).where());
        // Discover's search bar: a multi_match naming no field.
        assertEquals(DISK_ON_EVERY_FIELD, translate(QueryBuilders.multiMatchQuery("disk").lenient(true)).where());
        assertEquals(DISK_ON_EVERY_FIELD, translate(QueryBuilders.multiMatchQuery("disk")).where());
        assertEquals(DISK_ON_EVERY_FIELD, translate(QueryBuilders.multiMatchQuery("disk", "*")).where());
        assertEquals(DISK_ON_EVERY_FIELD, translate(QueryBuilders.queryStringQuery("disk")).where());
        assertEquals(DISK_ON_EVERY_FIELD, translate(QueryBuilders.queryStringQuery("disk").defaultField("*")).where());
        assertEquals(DISK_ON_EVERY_FIELD, translate(QueryBuilders.simpleQueryStringQuery("disk")).where());
        // As Discover wraps it, beside its time filter.
        assertEquals(
            "(" + DISK_ON_EVERY_FIELD + " AND (\"@timestamp\" >= '2026-10-24T00:00:00Z'))",
            translate(
                QueryBuilders.boolQuery()
                    .must(QueryBuilders.multiMatchQuery("disk").type(MultiMatchQueryBuilder.Type.BEST_FIELDS).lenient(true))
                    .filter(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24T00:00:00Z"))
            ).where()
        );
        // A number is a value of a number field too, and a date of a date field: the whole day it names.
        assertEquals(
            "(\"@timestamp\" = '1970-01-01T00:00:00.500Z' OR \"level\" = '500' OR \"status\" = 500 "
                + "OR \"host.name\" = '500' OR text_match(\"message\", '500', 'or'))",
            translate(QueryBuilders.multiMatchQuery("500")).where()
        );
        assertEquals(
            "((\"@timestamp\" >= '2026-10-24T00:00:00Z' AND \"@timestamp\" <= '2026-10-24T23:59:59.999Z') OR \"level\" = '2026-10-24' "
                + "OR \"host.name\" = '2026-10-24' OR text_match(\"message\", '2026-10-24', 'or'))",
            translate(QueryBuilders.queryStringQuery("2026-10-24")).where()
        );
        // Not lenient, a field the word is no value of fails the request, as stock's does.
        IllegalArgumentException strict = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.multiMatchQuery("disk").lenient(false)));
        assertTrue(strict.getMessage(), strict.getMessage().contains("is no value of the field"));
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.multiMatchQuery("disk", "status")));
        assertEquals("1=0", translate(QueryBuilders.multiMatchQuery("disk", "status").lenient(true)).where());
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("disk").defaultField("*").lenient(false)));
        // A pattern is the fields it matches.
        assertEquals("\"host.name\" = 'disk'", translate(QueryBuilders.multiMatchQuery("disk", "host.*")).where());
        assertEquals("token_match('os_logs_0', 'message', 'disk', 'or')", translate(QueryBuilders.multiMatchQuery("disk", "mess*")).from());
        // Stock refuses a query string naming both.
        IllegalArgumentException both = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.queryStringQuery("disk").field("message").defaultField("message"))
        );
        assertEquals("cannot use [fields] parameter in conjunction with [default_field]", both.getMessage());
    }

    /**
     * A keyword multi-field is a field of its own, its whole value; the
     * table's own columns, a list column, a vector field and an alias's
     * second name are not.
     */
    public void testEveryFieldIsEachFieldOnce() {
        Map<String, Column> cols = columns();
        cols.put("message.keyword", cols.get("message").exact());
        cols.put("msg", cols.get("message"));
        cols.put("tags[]", Column.list("tags[]", "str"));
        cols.put("embedding", new Column("embedding", "vec", false, true));
        cols.put("source", new Column("source", "str", false, false));
        // A metadata field (its name starts with _): * leaves it out, as stock does.
        cols.put("_note", new Column("_note", "str", false, false));
        assertEquals(
            "(\"level\" = 'disk' OR \"host.name\" = 'disk' OR \"message\" = 'disk' OR text_match(\"message\", 'disk', 'or'))",
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).where()
        );
        // A pattern that names it reaches it.
        assertEquals(
            "\"_note\" = 'disk'",
            InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk", "_n*"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).where()
        );
    }

    /**
     * A wildcard or regular expression a query string's {@code fields} name a
     * keyword field for matches its whole value, as the same pattern written
     * {@code field:pattern} does (Dashboards sends {@code host:pay*} that
     * way); before, it matched nothing. On a number field stock reads no
     * pattern: refused, or skipped when lenient.
     */
    public void testAPatternOnAKeywordFieldMatchesItsValue() {
        assertEquals("\"host.name\" LIKE 'n%'", translate(QueryBuilders.queryStringQuery("n*").field("host.name")).where());
        assertEquals(
            translate(QueryBuilders.queryStringQuery("host.name:n*")).where(),
            translate(QueryBuilders.queryStringQuery("n*").field("host.name")).where()
        );
        assertEquals("regexp_like(\"host.name\", '^(?:n.*)$')", translate(QueryBuilders.queryStringQuery("/n.*/").field("host.name")).where());
        assertEquals(
            "(\"level\" LIKE 'n%' OR " + translate(QueryBuilders.wildcardQuery("message", "n*")).where() + " OR \"host.name\" LIKE 'n%')",
            translate(QueryBuilders.queryStringQuery("n*")).where()
        );
        IllegalArgumentException number = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("5*").field("status")));
        assertTrue(number.getMessage(), number.getMessage().contains("not a text or keyword field"));
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("5*").field("status").lenient(true)).where());
    }

    /**
     * Stock's query string reads a run of words with no operator between them
     * as one clause, one value on a keyword field: beside a keyword field the
     * tree keeps the run as one term, alone or beside other clauses. A word
     * right before OR ends a run, so {@code disk full OR x} is three clauses;
     * simple_query_string has no runs.
     */
    public void testARunOfWordsOverKeywordFields() {
        assertEquals(
            "(\"level\" = 'disk full' OR \"host.name\" = 'disk full' OR text_match(\"message\", 'disk full', 'or'))",
            translate(QueryBuilders.queryStringQuery("disk full")).where()
        );
        assertEquals(
            translate(QueryBuilders.multiMatchQuery("disk full").operator(Operator.AND)).where(),
            translate(QueryBuilders.queryStringQuery("disk full").defaultOperator(Operator.AND)).where()
        );
        // The run is one value beside the clauses around it: error before OR is a clause of its own.
        String beside = translate(QueryBuilders.queryStringQuery("disk full error OR x")).where();
        assertTrue(beside, beside.contains("\"level\" = 'disk full'") && beside.contains("\"level\" = 'error'") && beside.contains("\"level\" = 'x'"));
        assertFalse(beside, beside.contains("\"level\" = 'disk'"));
        String field = translate(QueryBuilders.queryStringQuery("level:error disk full")).where();
        assertTrue(field, field.contains("\"level\" = 'error'") && field.contains("\"host.name\" = 'disk full'"));
        assertTrue(field, field.contains("text_match(\"message\", 'disk full', 'or')"));
        // On a named field a run is that field's one value, or a text field's words.
        String named = translate(QueryBuilders.queryStringQuery("level:(disk full) OR message:(disk full)")).where();
        assertTrue(named, named.contains("\"level\" = 'disk full'") && named.contains("text_match(\"message\", 'disk full', 'or')"));
        String each = translate(QueryBuilders.queryStringQuery("disk full OR x")).where();
        assertTrue(each, each.contains("\"level\" = 'disk'") && each.contains("\"level\" = 'full'") && each.contains("\"level\" = 'x'"));
        assertNotNull(translate(QueryBuilders.queryStringQuery("disk AND full")));
        String simple = translate(QueryBuilders.simpleQueryStringQuery("disk full")).where();
        assertTrue(simple, simple.contains("\"level\" = 'disk'") && simple.contains("\"level\" = 'full'"));
        // A number or date field matches no word that is not a number or a date: beside it a run is the words, as before.
        Map<String, Column> dated = new LinkedHashMap<>();
        dated.put("@timestamp", columns().get("@timestamp"));
        dated.put("status", columns().get("status"));
        dated.put("message", columns().get("message"));
        assertEquals(
            "token_match('os_logs_0', 'message', 'monkey jackal bear', 'or')",
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("message: monkey jackal bear"), dated, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).from()
        );
        // Beside 500 the run is "jackal 500", which no number or date field reads: the text column alone, ranked.
        assertEquals(
            "token_match('os_logs_0', 'message', 'monkey jackal 500', 'or')",
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("message:monkey jackal 500"), dated, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).from()
        );
        // Over text fields alone a run is the words, as before.
        assertEquals("token_match('os_logs_0', 'message', 'disk full', 'or')", translate(QueryBuilders.queryStringQuery("disk full").defaultField("message")).from());
    }

    /**
     * A word over every field reaches a long field only where stock's long
     * field reads it: a plain number, not a Java double literal such as
     * {@code 7d}, {@code 30d} or {@code 1D}, and every digit of a 19-digit id
     * kept. A long id read as a date past what the table compares adds
     * nothing on the date field, where it failed the statement before.
     */
    public void testAWordReadsAsANumberOrADateAsStockReadsIt() {
        for (String javaDouble : List.of("7d", "30d", "7f", "1D")) {
            String where = translate(QueryBuilders.multiMatchQuery(javaDouble)).where();
            assertFalse(where, where.contains("\"status\""));
        }
        assertTrue(translate(QueryBuilders.multiMatchQuery("30")).where().contains("\"status\" = 30"));
        assertTrue(translate(QueryBuilders.multiMatchQuery("3e1")).where().contains("\"status\" = 30"));
        assertTrue(translate(QueryBuilders.multiMatchQuery("7.0")).where().contains("\"status\" = 7"));
        String id = translate(QueryBuilders.multiMatchQuery("1234567890123456789")).where();
        assertTrue(id, id.contains("\"status\" = 1234567890123456789"));
        // Read as epoch milliseconds it is a date past 2262, compared as the milliseconds the column holds.
        assertTrue(id, id.contains("\"@timestamp\" = arrow_cast(1234567890123456789, 'Timestamp(Millisecond, Some(\"UTC\"))')"));
        // So is a date word past 2262, and a range reaching there.
        String far = translate(QueryBuilders.multiMatchQuery("3000-01-01")).where();
        assertTrue(far, far.contains("\"@timestamp\" >= arrow_cast(32503680000000, 'Timestamp(Millisecond, Some(\"UTC\"))')"));
        assertTrue(far, far.contains("\"@timestamp\" <= arrow_cast(32503766399999, 'Timestamp(Millisecond, Some(\"UTC\"))')"));
        String range = translate(QueryBuilders.rangeQuery("@timestamp").gte("2999-01-01")).where();
        assertTrue(range, range.contains("\"@timestamp\" >= arrow_cast("));
        // A term on a long keeps every digit too, given as text or as a number.
        assertEquals("\"status\" = 1234567890123456789", translate(QueryBuilders.termQuery("status", "1234567890123456789")).where());
        assertEquals("\"status\" = 1234567890123456789", translate(QueryBuilders.termQuery("status", 1234567890123456789L)).where());
        // A date the table compares is still read as one.
        assertTrue(translate(QueryBuilders.multiMatchQuery("1700000000000")).where().contains("\"@timestamp\" = "));
    }

    /**
     * An integer, short or byte field reads a word as a double first, as
     * stock's field does, so {@code 7d} is 7 there; a long field next to it
     * still reads no number in it.
     */
    public void testAnIntegerFieldReadsAWordAsADouble() {
        String table = "os_ints_0";
        InfinoNative.keepMapping(table, "{\"properties\":{\"code\":{\"type\":\"integer\"},\"small\":{\"type\":\"short\"},\"status\":{\"type\":\"long\"}}}", true);
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("code", new Column("code", "i64", false, false));
        cols.put("small", new Column("small", "i64", false, false));
        cols.put("status", new Column("status", "i64", false, false));
        cols.put("message", new Column("message", "str", true, false));
        for (String word : List.of("7d", "7f", "7D", "7.0")) {
            String where = InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery(word), cols, table, NOW, InfinoQueryTranslatorTests::aRowMatches)
                .where();
            assertTrue(word + " -> " + where, where.contains("\"code\" = 7"));
            assertTrue(word + " -> " + where, where.contains("\"small\" = 7"));
            assertEquals(word + " -> " + where, word.equals("7.0"), where.contains("\"status\" = 7"));
        }
    }

    /**
     * A boost or a fuzziness on a word ({@code 500^2}) is no part of its
     * value: on an index with text and number fields and no keyword field,
     * {@code 500^2 OR timeout} still reaches the number field. Before, the
     * word was judged as {@code 500^2}, no number, and the query read the
     * text field alone.
     */
    public void testABoostedWordStillReachesANumberField() {
        Map<String, Column> numbers = new LinkedHashMap<>();
        numbers.put("status", columns().get("status"));
        numbers.put("message", columns().get("message"));
        for (String q : List.of("500^2 OR timeout", "(500)^2 OR timeout", "500^2.5 timeout")) {
            String where = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery(q), numbers, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).where();
            assertTrue(q + " -> " + where, where.contains("\"status\" = 500"));
        }
    }

    /**
     * A run on a named text field ({@code message:(disk full)}) ranks by the
     * field's BM25 for its words, as stock scores it, on an index with a
     * keyword field too, where the tree keeps the run as one term. Before,
     * it was a row predicate and every hit scored the same.
     */
    public void testARunOnANamedTextFieldRanks() {
        assertEquals(
            new InfinoQueryTranslator.TextClause("message", "disk full", "or"),
            translate(QueryBuilders.queryStringQuery("message:(disk full)")).ranked()
        );
        assertEquals(
            new InfinoQueryTranslator.TextClause("message", "disk full", "and"),
            translate(QueryBuilders.queryStringQuery("message:(disk full)").defaultOperator(Operator.AND)).ranked()
        );
        // In filter context it still scores nothing.
        assertNull(translate(QueryBuilders.boolQuery().filter(QueryBuilders.queryStringQuery("message:(disk full)"))).ranked());
        // On a keyword field the run is still the one value, which ranks nothing.
        Translation level = translate(QueryBuilders.queryStringQuery("level:(disk full)"));
        assertNull(level.ranked());
        assertEquals("\"level\" = 'disk full'", level.where());
    }

    /**
     * A keyword, number or date field that none of a query string's clauses
     * on the default fields matches in any row adds no hit and no score in
     * stock, so the query is read over the text columns, which rank it as
     * stock does (big5's message: monkey jackal bear over every field). One
     * read asks for such a row; where one exists the fields stay, unranked.
     */
    public void testKeywordFieldsNoRowMatchesLeaveTheTextToRank() {
        List<String> reads = new java.util.ArrayList<>();
        Function<String, List<Map<String, Object>>> none = sql -> {
            reads.add(sql);
            return List.of();
        };
        Translation big5 = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("message: monkey jackal bear"), columns(), TABLE, NOW, none);
        assertEquals("token_match('os_logs_0', 'message', 'monkey jackal bear', 'or')", big5.from());
        assertEquals(1, reads.size());
        String read = reads.get(0);
        assertTrue(read, read.startsWith("SELECT 1 AS infino_hit FROM \"os_logs_0\" WHERE "));
        assertTrue(read, read.contains("\"level\" = 'jackal bear'") && read.contains("\"host.name\" = 'jackal bear'") && read.endsWith(" LIMIT 1"));
        // Beside a range, as big5's filtered search sends it: the same, read once.
        reads.clear();
        Translation filtered = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.rangeQuery("@timestamp").gte("2023-01-03T00:00:00").lt("2023-01-03T10:00:00"))
                .must(QueryBuilders.queryStringQuery("message: monkey jackal bear")),
            columns(),
            TABLE,
            NOW,
            none
        );
        assertEquals("token_match('os_logs_0', 'message', 'monkey jackal bear', 'or')", filtered.from());
        assertEquals(1, reads.size());
        // The read asks only among the rows the range keeps: the others are no hits.
        assertTrue(reads.get(0), reads.get(0).contains(" AND (\"@timestamp\" >= '2023-01-03T00:00:00Z' AND \"@timestamp\" < '2023-01-03T10:00:00Z') LIMIT 1"));
        // A lone word: ranked by the text column.
        assertEquals(
            "token_match('os_logs_0', 'message', 'monkey', 'or')",
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("monkey"), columns(), TABLE, NOW, none).from()
        );
        // Where a row has the value, the keyword fields stay and the run is their one value.
        String kept = translate(QueryBuilders.queryStringQuery("message: monkey jackal bear")).where();
        assertTrue(kept, kept.contains("\"level\" = 'jackal bear'") && kept.contains("text_match(\"message\", 'monkey', 'and')"));
        // In filter context nothing scores: the fields stay and nothing is read.
        reads.clear();
        String filter = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery().filter(QueryBuilders.queryStringQuery("message: monkey jackal bear")),
            columns(),
            TABLE,
            NOW,
            none
        ).where();
        assertTrue(filter, filter.contains("\"level\" = 'jackal bear'"));
        assertEquals(0, reads.size());
        // Named fields: the same, and a value a field cannot read is still refused unless the query is lenient.
        assertEquals(
            "token_match('os_logs_0', 'message', 'monkey jackal bear', 'or')",
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("message: monkey jackal bear").field("message").field("level"), columns(), TABLE, NOW, none)
                .from()
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("monkey").field("message").field("status"), columns(), TABLE, NOW, none)
        );
        // A run under minimum_should_match stays refused, the fields read or not: stock
        // counts it as one clause over every field, which the tree does not count.
        reads.clear();
        IllegalArgumentException counted = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("message: monkey jackal bear").minimumShouldMatch("2"), columns(), TABLE, NOW, none)
        );
        assertTrue(counted.getMessage(), counted.getMessage().contains("minimum_should_match [2]"));
        assertEquals(0, reads.size());
    }

    /**
     * A query naming no field, one clause over one text column and keyword
     * fields, ranks as stock's dis_max does whether or not a keyword value
     * matches: by the text's BM25, a keyword match competing with it (the
     * better of the two, tie_breaker 0) or adding to it (tie_breaker 1).
     * No row matching, the keyword fields are dropped and the text ranks
     * alone: the same scores.
     */
    public void testAKeywordMatchRanksBesideTheText() {
        InfinoQueryTranslator.TextClause disk = new InfinoQueryTranslator.TextClause("message", "disk", "or");
        String bonus = "CASE WHEN (\"level\" = 'disk' OR \"host.name\" = 'disk') THEN 1.0 ELSE 0.0 END";
        for (QueryBuilder qb : List.of(
            QueryBuilders.queryStringQuery("disk"),
            QueryBuilders.multiMatchQuery("disk"),
            QueryBuilders.multiMatchQuery("disk").type(MultiMatchQueryBuilder.Type.BEST_FIELDS).lenient(true),
            QueryBuilders.boolQuery().must(QueryBuilders.multiMatchQuery("disk")).filter(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24T00:00:00Z"))
        )) {
            Translation t = translate(qb);
            assertNull(qb.toString(), t.principal());
            InfinoQueryTranslator.Scoring scoring = t.scoring();
            assertFalse(qb.toString(), scoring.unrankable());
            assertEquals(qb.toString(), disk, scoring.text());
            assertEquals(qb.toString(), List.of(bonus), scoring.bonuses().stream().map(InfinoQueryTranslator.Bonus::expr).toList());
            assertTrue(qb.toString(), scoring.best());
            String sql = InfinoSearch.scoredStatement(unsortedPlan(t, columns()), "osid", t.where(), 10, false);
            assertTrue(sql, sql.contains("GREATEST(infino_bm25, infino_bonus) AS score"));
        }
        // most_fields sums its fields: each value field that matches adds its own 1, as stock sums them.
        InfinoQueryTranslator.Scoring most = translate(QueryBuilders.multiMatchQuery("disk").type(MultiMatchQueryBuilder.Type.MOST_FIELDS)).scoring();
        assertEquals(disk, most.text());
        assertFalse(most.best());
        assertEquals(
            List.of("CASE WHEN (\"level\" = 'disk') THEN 1.0 ELSE 0.0 END", "CASE WHEN (\"host.name\" = 'disk') THEN 1.0 ELSE 0.0 END"),
            most.bonuses().stream().map(InfinoQueryTranslator.Bonus::expr).toList()
        );
        // A boolean field scores a match by BM25 in stock, not by 1: left unranked.
        Map<String, Column> withFlag = columns();
        withFlag.put("ok", new Column("ok", "bool", false, false));
        assertTrue(
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("true"), withFlag, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches)
                .scoring()
                .unrankable()
        );
        // So does a keyword field with use_similarity.
        Map<String, Column> similar = columns();
        similar.put("host.name", similar.get("host.name").scoredBySimilarity());
        assertTrue(
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk"), similar, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().unrankable()
        );
        Translation mostTranslation = translate(QueryBuilders.multiMatchQuery("disk").type(MultiMatchQueryBuilder.Type.MOST_FIELDS));
        String summed = InfinoSearch.scoredStatement(unsortedPlan(mostTranslation, columns()), "osid", mostTranslation.where(), 10, false);
        assertTrue(summed, summed.contains("infino_bm25 + infino_bonus AS score"));
        // No row has the value: a query string drops the keyword fields, ranked by the text alone.
        Function<String, List<Map<String, Object>>> none = sql -> List.of();
        Translation alone = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk"), columns(), TABLE, NOW, none);
        assertEquals(disk, alone.ranked());
        assertEquals(InfinoQueryTranslator.Scoring.NONE, alone.scoring());
        // A multi_match reads no row: the keyword fields stay, their bonus never taken, the same order.
        assertEquals(disk, InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk"), columns(), TABLE, NOW, none).scoring().text());
        // Left unranked: a tie_breaker between 0 and 1 (no combination the table gives),
        // several clauses (stock sums each clause's dis_max), and a boost.
        assertTrue(translate(QueryBuilders.multiMatchQuery("disk").tieBreaker(0.3f)).scoring().unrankable());
        assertTrue(translate(QueryBuilders.queryStringQuery("disk OR full")).scoring().unrankable());
        assertTrue(translate(QueryBuilders.queryStringQuery("disk").boost(2f)).scoring().unrankable());
        // Beside another scoring clause it no longer scores alone.
        assertTrue(
            translate(QueryBuilders.boolQuery().must(QueryBuilders.queryStringQuery("disk")).should(QueryBuilders.matchQuery("message", "full")))
                .scoring()
                .unrankable()
        );
    }

    /**
     * The read that asks whether a keyword field matches is made only where
     * it could change the answer, and among the rows the query may return:
     * patterns alone score every match the same either way, so are not read;
     * a filter or must clause around the query narrows the read.
     */
    public void testTheKeywordReadIsMadeWhereItMatters() {
        List<String> reads = new java.util.ArrayList<>();
        Function<String, List<Map<String, Object>>> none = sql -> {
            reads.add(sql);
            return List.of();
        };
        for (String patterns : List.of("/pay-[0-9]+/", "pay*", "pay* OR /n.*/")) {
            reads.clear();
            String where = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery(patterns), columns(), TABLE, NOW, none).where();
            assertEquals(patterns, 0, reads.size());
            assertTrue(where, where.contains("\"level\""));
        }
        // Discover's shape with Lucene syntax: a query string and a time filter.
        reads.clear();
        Translation discover = InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.queryStringQuery("disk"))
                .filter(QueryBuilders.rangeQuery("@timestamp").gte("2026-10-24T00:00:00Z").lte("2026-10-24T12:00:00Z"))
                .filter(QueryBuilders.matchAllQuery()),
            columns(),
            TABLE,
            NOW,
            none
        );
        assertEquals(List.of(
            "SELECT 1 AS infino_hit FROM \"os_logs_0\" WHERE (\"level\" = 'disk' OR \"host.name\" = 'disk') "
                + "AND (\"@timestamp\" >= '2026-10-24T00:00:00Z' AND \"@timestamp\" <= '2026-10-24T12:00:00.999Z') LIMIT 1"
        ), reads);
        assertEquals("token_match('os_logs_0', 'message', 'disk', 'or')", discover.from());
        // A clause read by its text, or a nested bool's own filter, narrows as it can: the text clause
        // is left out, the inner filter and the outer one kept.
        reads.clear();
        InfinoQueryTranslator.translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "full"))
                .must(QueryBuilders.boolQuery().must(QueryBuilders.queryStringQuery("disk")).filter(QueryBuilders.termQuery("status", 500)))
                .filter(QueryBuilders.termQuery("host.name", "n1")),
            columns(),
            TABLE,
            NOW,
            none
        );
        assertEquals(1, reads.size());
        assertTrue(reads.get(0), reads.get(0).contains("AND \"host.name\" = 'n1'") && reads.get(0).contains("AND \"status\" = 500"));
        assertFalse(reads.get(0), reads.get(0).contains("text_match"));
    }

    public void testARunIsOneTermWhenAsked() {
        assertEquals(
            new InfinoLuceneQuery.Bool(
                List.of(),
                List.of(new InfinoLuceneQuery.Term("message", "monkey", false, 0, 0), new InfinoLuceneQuery.Term(null, "jackal bear", false, 0, 0, true)),
                List.of()
            ),
            InfinoLuceneQuery.parseTop("message: monkey jackal bear", Operator.OR, true).node()
        );
        // Under AND the run is a required clause; a word before AND or OR, or after one, is a clause of its own.
        assertEquals(
            new InfinoLuceneQuery.Bool(
                List.of(new InfinoLuceneQuery.Term(null, "a b", false, 0, 0, true), new InfinoLuceneQuery.Term(null, "c", false, 0, 0), new InfinoLuceneQuery.Term(null, "d", false, 0, 0)),
                List.of(),
                List.of()
            ),
            InfinoLuceneQuery.parseTop("a b c AND d", Operator.AND, true).node()
        );
        assertEquals(
            new InfinoLuceneQuery.Bool(
                List.of(),
                List.of(new InfinoLuceneQuery.Term(null, "a", false, 0, 0), new InfinoLuceneQuery.Term(null, "b", false, 0, 0), new InfinoLuceneQuery.Term(null, "c d", false, 0, 0, true)),
                List.of()
            ),
            InfinoLuceneQuery.parseTop("a OR b c d", Operator.OR, true).node()
        );
        // In a field's group the run takes the field.
        assertEquals(new InfinoLuceneQuery.Term("level", "disk full", false, 0, 0, true), InfinoLuceneQuery.parseTop("level:(disk full)", Operator.OR, true).node());
        // Without asking, a term per word, as before.
        assertEquals(3, ((InfinoLuceneQuery.Bool) InfinoLuceneQuery.parseTop("message: monkey jackal bear", Operator.OR).node()).should().size());
    }

    public void testRunsAreReadAsLucenesParserReadsThem() {
        assertTrue(InfinoLuceneQuery.hasRun("disk full"));
        assertTrue(InfinoLuceneQuery.hasRun("level:error disk full"));
        assertTrue(InfinoLuceneQuery.hasRun("a OR b c d"));
        assertTrue(InfinoLuceneQuery.hasRun("(disk full) OR x"));
        assertFalse(InfinoLuceneQuery.hasRun("disk"));
        assertFalse(InfinoLuceneQuery.hasRun("disk full OR x"));
        assertFalse(InfinoLuceneQuery.hasRun("disk AND full"));
        assertFalse(InfinoLuceneQuery.hasRun("+disk full"));
        assertFalse(InfinoLuceneQuery.hasRun("disk level:full"));
        assertFalse(InfinoLuceneQuery.hasRun("disk^2 full"));
        assertFalse(InfinoLuceneQuery.hasRun("disk ful*"));
        assertFalse(InfinoLuceneQuery.hasRun("\"disk full\""));
    }

    /**
     * index.query.default_field names the fields a query naming none
     * searches; the query string's own default_field or fields come first.
     */
    public void testTheIndexsDefaultFieldIsSearched() {
        String index = "dflt";
        String table = InfinoNative.tableFor(index);
        org.opensearch.cluster.metadata.IndexMetadata md = org.opensearch.cluster.metadata.IndexMetadata.builder(index)
            .settings(
                org.opensearch.common.settings.Settings.builder()
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_INDEX_UUID, "dflt-uuid")
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
                    .putList(org.opensearch.index.IndexSettings.DEFAULT_FIELD_SETTING.getKey(), "level", "mess*")
            )
            .build();
        InfinoPlugin.tables().observe(org.opensearch.cluster.metadata.Metadata.builder().put(md, false).build());
        try {
            String levelOrMessage = "(\"level\" = 'disk' OR text_match(\"message\", 'disk', 'or'))";
            assertEquals(levelOrMessage, InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk"), columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches).where());
            assertEquals(levelOrMessage, InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk"), columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches).where());
            // Not every field, so not lenient: a field the word is no value of fails, as stock's does.
            Map<String, Column> cols = columns();
            cols.put("level", cols.get("status"));
            expectThrows(IllegalArgumentException.class, () -> InfinoQueryTranslator.translate(QueryBuilders.multiMatchQuery("disk"), cols, table, NOW, InfinoQueryTranslatorTests::aRowMatches));
            // The query's own fields come first.
            assertEquals(
                "\"host.name\" = 'disk'",
                InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk").defaultField("host.name"), columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches).where()
            );
        } finally {
            InfinoPlugin.tables().observe(org.opensearch.cluster.metadata.Metadata.EMPTY_METADATA);
        }
    }

    /**
     * index.query.default_field may weigh a field ({@code level^2}), as
     * stock's parseFieldsAndWeights reads the setting: the field is
     * searched, under its own name. A boost is a weighing the table's
     * ranking does not make, so such a query is left unranked.
     */
    public void testABoostInTheIndexsDefaultFieldIsReadOffTheName() {
        String index = "dflt_boost";
        String table = InfinoNative.tableFor(index);
        org.opensearch.cluster.metadata.IndexMetadata md = org.opensearch.cluster.metadata.IndexMetadata.builder(index)
            .settings(
                org.opensearch.common.settings.Settings.builder()
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(org.opensearch.cluster.metadata.IndexMetadata.SETTING_INDEX_UUID, "dflt-boost-uuid")
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
                    .putList(org.opensearch.index.IndexSettings.DEFAULT_FIELD_SETTING.getKey(), "level^2", "mess*^1.5")
            )
            .build();
        InfinoPlugin.tables().observe(org.opensearch.cluster.metadata.Metadata.builder().put(md, false).build());
        try {
            String levelOrMessage = "(\"level\" = 'disk' OR text_match(\"message\", 'disk', 'or'))";
            for (QueryBuilder qb : List.of(QueryBuilders.multiMatchQuery("disk"), QueryBuilders.queryStringQuery("disk"))) {
                Translation t = InfinoQueryTranslator.translate(qb, columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches);
                assertEquals(qb.toString(), levelOrMessage, t.where());
                assertTrue(qb.toString(), t.scoring().unrankable());
            }
            // Over the text fields alone (no keyword value matches) the boost still leaves it unranked.
            Function<String, List<Map<String, Object>>> none = sql -> List.of();
            Map<String, Column> cols = columns();
            cols.put("title", new Column("title", "str", true, false));
            assertTrue(
                InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk OR full").field("message", 2f).field("title"), cols, table, NOW, none)
                    .scoring()
                    .unrankable()
            );
        } finally {
            InfinoPlugin.tables().observe(org.opensearch.cluster.metadata.Metadata.EMPTY_METADATA);
        }
    }

    /**
     * A date word reads in the query string's time_zone only where stock's
     * parser reads it as a range there: on the one field its default_field
     * names, unquoted. Over several fields (no fields named) stock reads it
     * through the date field's term query, in UTC, time_zone or not.
     */
    public void testADateWordReadsInTheTimeZoneOnlyOnItsDefaultField() {
        String zoned = translate(QueryBuilders.queryStringQuery("2026-10-25").defaultField("@timestamp").timeZone("+05:30")).where();
        assertEquals("(\"@timestamp\" >= '2026-10-24T18:30:00Z' AND \"@timestamp\" <= '2026-10-25T18:29:59.999Z')", zoned);
        String utc = "(\"@timestamp\" >= '2026-10-25T00:00:00Z' AND \"@timestamp\" <= '2026-10-25T23:59:59.999Z')";
        assertEquals(utc, translate(QueryBuilders.queryStringQuery("2026-10-25").defaultField("@timestamp")).where());
        assertEquals(utc, translate(QueryBuilders.queryStringQuery("\"2026-10-25\"").defaultField("@timestamp").timeZone("+05:30")).where());
        for (QueryBuilder qb : List.of(
            QueryBuilders.queryStringQuery("2026-10-25").timeZone("+05:30"),
            QueryBuilders.queryStringQuery("2026-10-25").field("@timestamp").field("level").timeZone("+05:30"),
            QueryBuilders.queryStringQuery("2026-10-25").defaultField("@time*").timeZone("+05:30")
        )) {
            String where = translate(qb).where();
            assertTrue(qb + " " + where, where.contains(utc));
        }
    }

    /**
     * An ip field reads only an address (or a CIDR block), never a word as a
     * keyword field reads one: a query string's words reach it only where
     * one is an address. So no read of the table asks whether it holds a
     * word before the search, and words that reach the text field alone
     * rank there as one clause.
     */
    public void testAnIpFieldIsNoKeywordField() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("message", new Column("message", "str", true, false));
        cols.put("addr", new Column("addr", "str", false, false).typed(new InfinoNative.FieldType("ip", 0)));
        List<String> reads = new java.util.ArrayList<>();
        Function<String, List<Map<String, Object>>> recorded = sql -> {
            reads.add(sql);
            return List.of();
        };
        Translation t = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk full"), cols, TABLE, NOW, recorded);
        assertEquals(List.of(), reads);
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk full", "or"), t.principal());
        // An address is read on it, as before.
        assertEquals(
            "(\"addr\" = '10.0.0.1' OR text_match(\"message\", '10.0.0.1', 'or'))",
            InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("10.0.0.1"), cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).where()
        );
        // Optional words over the text field and the ip field reach the text field alone: one ranked clause.
        t = InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("disk OR full"), cols, TABLE, NOW, recorded);
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk full", "or"), t.principal());
        // In a filter, where no such read narrows the fields, words joined by AND still go to the
        // engine as one query over the text field: the ip field could take none of them.
        t = InfinoQueryTranslator.translate(QueryBuilders.boolQuery().filter(QueryBuilders.queryStringQuery("disk AND full")), cols, TABLE, NOW, recorded);
        assertEquals(new InfinoQueryTranslator.TextClause("message", "+disk +full", "or"), t.principal());
        assertEquals(List.of(), reads);
    }

    public void testQueryStringClausesReadAsLuceneReadsThem() {
        // Terms on the default fields go to the engine as one query with Lucene's occurrences as sigils.
        assertEquals("token_match('os_logs_0', 'message', '+disk +cache', 'or')", translate(QueryBuilders.queryStringQuery("disk AND cache").defaultField("message")).from());
        assertEquals("token_match('os_logs_0', 'message', 'disk cache -full', 'or')", translate(QueryBuilders.queryStringQuery("disk cache -full").defaultField("message")).from());
        assertEquals(
            "token_match('os_logs_0', 'message', '+disk +cache', 'or')",
            translate(QueryBuilders.queryStringQuery("disk cache").defaultField("message").defaultOperator(org.opensearch.index.query.Operator.AND)).from()
        );
        // Field clauses are predicates; AND makes both sides required.
        assertEquals("(\"level\" = 'error' AND \"status\" = 500)", translate(QueryBuilders.queryStringQuery("level:error AND status:500")).where());
        // A group of terms stays one engine query; a prohibited field clause is a NOT.
        Translation t = translate(QueryBuilders.queryStringQuery("(disk OR cache) AND NOT level:info").defaultField("message"));
        assertEquals("token_match('os_logs_0', 'message', 'disk cache', 'or')", t.from());
        assertEquals("(1=1 AND NOT COALESCE((\"level\" = 'info'), FALSE))", t.where());
        // Ranges and comparisons, with date math on a date column.
        assertEquals("(\"status\" >= 200 AND \"status\" <= 299)", translate(QueryBuilders.queryStringQuery("status:[200 TO 299]")).where());
        assertEquals("(\"status\" > 499)", translate(QueryBuilders.queryStringQuery("status:>499")).where());
        assertEquals("(\"@timestamp\" >= '2026-10-24T00:00:00Z')", translate(QueryBuilders.queryStringQuery("@timestamp:[2026-10-24 TO *]")).where());
        assertEquals("\"status\" IS NOT NULL", translate(QueryBuilders.queryStringQuery("status:*")).where());
        // A field's group distributes the field; a lone prohibited clause excludes from everything.
        assertEquals("((\"level\" = 'error' OR \"level\" = 'warn'))", translate(QueryBuilders.queryStringQuery("level:(error OR warn)")).where());
        assertEquals("(NOT COALESCE((\"level\" = 'info'), FALSE))", translate(QueryBuilders.queryStringQuery("-level:info")).where());
        assertEquals("(\"status\" >= -10 AND \"status\" <= 3)", translate(QueryBuilders.queryStringQuery("status:[-10 TO 3]")).where());
        // Wildcards and regular expressions: a term of a text column, the whole value of an exact one.
        assertEquals(translate(QueryBuilders.wildcardQuery("message", "dis*")).where(), translate(QueryBuilders.queryStringQuery("message:dis*")).where());
        assertEquals(translate(QueryBuilders.wildcardQuery("message", "dis*")).where(), translate(QueryBuilders.queryStringQuery("dis*").defaultField("message")).where());
        assertEquals("\"host.name\" LIKE 'n%'", translate(QueryBuilders.queryStringQuery("host.name:n*")).where());
        assertEquals(translate(QueryBuilders.regexpQuery("message", "d.sk")).where(), translate(QueryBuilders.queryStringQuery("message:/d.sk/")).where());
        assertEquals("regexp_like(\"level\", '^(?:err.*)$')", translate(QueryBuilders.queryStringQuery("level:/err.*/")).where());
        // Boosts change nothing; fuzziness on a keyword field is refused with the clause named; so is a bad string.
        assertEquals("token_match('os_logs_0', 'message', '+disk +cache', 'or')", translate(QueryBuilders.queryStringQuery("disk^2 AND cache").defaultField("message")).from());
        assertTrue(expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("level:eror~1"))).getMessage().contains("fuzziness"));
        assertTrue(expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("(disk"))).getMessage().contains("parenthesis"));
    }

    public void testMatchOnAKeywordIsAnEquality() {
        Translation t = translate(QueryBuilders.matchQuery("level", "error"));
        assertNull(t.principal());
        assertEquals("\"level\" = 'error'", t.where());
        // On a numeric column the same: an equality, not a refusal.
        assertEquals("\"status\" = 500", translate(QueryBuilders.matchQuery("status", "500")).where());
    }

    public void testBoolSeams() {
        // should beside must_not with no must or filter: the should still filters.
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "a")).mustNot(QueryBuilders.termQuery("level", "b"));
        assertEquals("((\"level\" = 'a') AND NOT COALESCE((\"level\" = 'b'), FALSE))", translate(b).where());
        // minimum_should_match counts the clauses that hold.
        b = QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("level", "a"))
            .should(QueryBuilders.termQuery("status", 1))
            .should(QueryBuilders.termQuery("host.name", "n"))
            .minimumShouldMatch(2);
        assertEquals(
            "(((CASE WHEN \"level\" = 'a' THEN 1 ELSE 0 END + CASE WHEN \"status\" = 1 THEN 1 ELSE 0 END + CASE WHEN \"host.name\" = 'n' THEN 1 ELSE 0 END) >= 2))",
            translate(b).where()
        );
        // Two required text clauses on one column under all-terms join the ranked query.
        b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk").operator(org.opensearch.index.query.Operator.AND))
            .must(QueryBuilders.matchQuery("message", "full").operator(org.opensearch.index.query.Operator.AND));
        Translation t = translate(b);
        assertEquals("token_match('os_logs_0', 'message', 'disk full', 'and')", t.from());
        assertEquals("(1=1 AND 1=1)", t.where());
    }

    public void testPatternsOnTextColumnsMatchTerms() {
        assertWords(QueryBuilders.prefixQuery("message", "dis"), "a Disk full", true);
        assertWords(QueryBuilders.prefixQuery("message", "dis"), "undisk", false);
        assertWords(QueryBuilders.wildcardQuery("message", "d?sk"), "the desk", true);
        assertWords(QueryBuilders.wildcardQuery("message", "d?sk"), "disks", false);
        assertWords(QueryBuilders.regexpQuery("message", "d.sk"), "the disk", true);
        assertWords(QueryBuilders.regexpQuery("message", "d.sk"), "d-sk", false);
        assertEquals("\"level\" LIKE 'err%'", translate(QueryBuilders.prefixQuery("level", "err")).where());
    }

    /**
     * Stock does not analyze a prefix or wildcard query, and a text column's
     * terms are lowercase: an uppercase letter matches no term (#424), unless
     * the query asks to ignore case. A query_string pattern is lowercased by
     * stock first, so it still ignores case.
     */
    public void testPatternsOnTextColumnsKeepCase() {
        assertEquals("1=0", translate(QueryBuilders.prefixQuery("message", "Dis")).where());
        assertEquals("1=0", translate(QueryBuilders.wildcardQuery("message", "d?SK")).where());
        assertWords(QueryBuilders.prefixQuery("message", "Dis").caseInsensitive(true), "display", true);
        assertWords(QueryBuilders.wildcardQuery("message", "d?SK").caseInsensitive(true), "the DISK", true);
        assertWords(QueryBuilders.queryStringQuery("Dis*").defaultField("message"), "display", true);
        // A prefix is literal, so its * and ? are characters no word holds: stock finds nothing.
        assertEquals("1=0", translate(QueryBuilders.prefixQuery("message", "dis?")).where());
        assertEquals("1=0", translate(QueryBuilders.prefixQuery("message", "dis*")).where());
        // A wildcard whose own characters hold one no word has matches nothing, as on stock.
        assertEquals("1=0", translate(QueryBuilders.wildcardQuery("message", "#ab*")).where());
        assertWords(QueryBuilders.wildcardQuery("message", "ab*"), "x abc", true);
        assertWords(QueryBuilders.wildcardQuery("message", "ab*"), "xab", false);
    }

    /** The value a text column's pattern predicate reads, as in {@code regexp_like("message", '...', 'i')}. */
    private static final Pattern TEXT_PATTERN = Pattern.compile("regexp_like\\((lower\\()?\"message\"\\)?, '((?:[^']|'')*)'(, 'i')?\\)");

    /**
     * Whether the pattern predicate {@code where} on the message column holds
     * for a document whose message is {@code text}, read with Java's regex
     * engine, which reads the engine's expressions alike here.
     */
    private static boolean textMatches(String where, String text) {
        // The predicate is one or more pattern matches under AND.
        Matcher m = TEXT_PATTERN.matcher(where);
        boolean any = false;
        boolean all = true;
        while (m.find()) {
            any = true;
            int flags = Pattern.UNICODE_CHARACTER_CLASS | (m.group(3) != null ? Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE : 0);
            String value = m.group(1) != null ? text.toLowerCase(Locale.ROOT) : text;
            // Java names the engine's Alphabetic property IsAlphabetic.
            String regex = m.group(2).replace("''", "'").replace("\\p{Alphabetic}", "\\p{IsAlphabetic}");
            all &= Pattern.compile(regex, flags).matcher(value).find();
        }
        if (!any) {
            assertEquals(where, "1=0", where);
            return false;
        }
        assertFalse(where, where.contains(" OR "));
        return all;
    }

    private void assertWords(QueryBuilder q, String text, boolean expected) {
        String where = translate(q).where();
        assertEquals(q + " on [" + text + "]: " + where, expected, textMatches(where, text));
    }

    /**
     * term, prefix, wildcard and regexp on a text column match one word of
     * the text, as stock matches them against its indexed terms (#320):
     * {@code web-03} is the words web and 03, {@code example.com} one word,
     * {@code baz:qux} one word, {@code 1,000.5} one word. A pattern whose
     * first and last characters are plain letters or digits starts and ends
     * where a word does.
     */
    public void testTermLevelQueriesOnTextMatchOneWord() {
        String host = "web-03 served /api/orders";
        String url = "web-01.example.com up";
        // term: the value is one term, unanalyzed.
        assertEquals("1=0", translate(QueryBuilders.termQuery("message", "web-03")).where());
        assertEquals("1=0", translate(QueryBuilders.termQuery("message", "Web")).where());
        assertEquals("1=0", translate(QueryBuilders.termQuery("message", "alice smith")).where());
        assertTrue(translate(QueryBuilders.termQuery("message", "example.com")).where().contains("'example.com'"));
        assertTrue(translate(QueryBuilders.termQuery("message", "WEB03").caseInsensitive(true)).where().contains("'WEB03'"));
        // terms: each value is one term.
        assertEquals("1=0", translate(QueryBuilders.termsQuery("message", "web-03", "Web")).where());
        assertTrue(translate(QueryBuilders.termsQuery("message", "web", "web-03")).where().contains("'web'"));
        // prefix
        assertWords(QueryBuilders.prefixQuery("message", "web-0"), host, false);
        assertWords(QueryBuilders.prefixQuery("message", "web"), host, true);
        assertWords(QueryBuilders.prefixQuery("message", "com"), url, false);
        assertWords(QueryBuilders.prefixQuery("message", "example.c"), url, true);
        assertWords(QueryBuilders.prefixQuery("message", "example."), url, true);
        assertWords(QueryBuilders.prefixQuery("message", "example."), "the example.", false);
        assertWords(QueryBuilders.prefixQuery("message", "01.ex"), url, false);
        assertWords(QueryBuilders.prefixQuery("message", "01"), url, true);
        assertWords(QueryBuilders.prefixQuery("message", "qux"), "baz:qux", false);
        assertWords(QueryBuilders.prefixQuery("message", "baz:q"), "baz:qux", true);
        assertWords(QueryBuilders.prefixQuery("message", "000"), "1,000.5", false);
        assertWords(QueryBuilders.prefixQuery("message", "1,0"), "1,000.5", true);
        assertWords(QueryBuilders.prefixQuery("message", "bar"), "foo_bar", false);
        assertWords(QueryBuilders.prefixQuery("message", "alice s"), "alice smith", false);
        // wildcard
        assertWords(QueryBuilders.wildcardQuery("message", "web*3"), host, false);
        assertWords(QueryBuilders.wildcardQuery("message", "web*3"), "WEB03 node", true);
        assertWords(QueryBuilders.wildcardQuery("message", "*com"), url, true);
        assertWords(QueryBuilders.wildcardQuery("message", "*.com"), url, true);
        assertWords(QueryBuilders.wildcardQuery("message", "*.com"), ".com", false);
        assertWords(QueryBuilders.wildcardQuery("message", "goo*"), "www.google.com", false);
        assertWords(QueryBuilders.wildcardQuery("message", "w?b"), host, true);
        assertWords(QueryBuilders.wildcardQuery("message", "end?"), "the end.", false);
        assertWords(QueryBuilders.wildcardQuery("message", "*"), "--", false);
        assertWords(QueryBuilders.wildcardQuery("message", "*"), "a", true);
        // regexp: the whole word, case kept unless asked.
        assertWords(QueryBuilders.regexpQuery("message", "web.0[1-3]"), host, false);
        assertWords(QueryBuilders.regexpQuery("message", "web.0[1-3]"), "web.03", false);
        assertWords(QueryBuilders.regexpQuery("message", "web.0[1-3]"), "web_03", true);
        assertWords(QueryBuilders.regexpQuery("message", "a.c"), "a,c", false);
        assertWords(QueryBuilders.regexpQuery("message", "a.c"), "a.c", true);
        assertWords(QueryBuilders.regexpQuery("message", "a,b"), "a,b", false);
        assertWords(QueryBuilders.regexpQuery("message", "1,000"), "1,000", true);
        assertWords(QueryBuilders.regexpQuery("message", "google"), "www.google.com", false);
        assertWords(QueryBuilders.regexpQuery("message", "ex.*com"), url, true);
        assertWords(QueryBuilders.regexpQuery("message", "01"), url, true);
        assertWords(QueryBuilders.regexpQuery("message", "com"), url, false);
        assertWords(QueryBuilders.regexpQuery("message", "end."), "the end.", false);
        assertWords(QueryBuilders.regexpQuery("message", "[a-z]+:[a-z]+"), "baz:qux", true);
        assertWords(QueryBuilders.regexpQuery("message", "WEB03"), "WEB03 node", false);
        assertWords(QueryBuilders.regexpQuery("message", "WEB03").caseInsensitive(true), "WEB03 node", true);
        assertWords(QueryBuilders.regexpQuery("message", "web03"), "WEB03 node", true);
        // query_string reads its patterns the same way.
        assertWords(QueryBuilders.queryStringQuery("message:goo*"), "www.google.com", false);
        assertWords(QueryBuilders.queryStringQuery("message:/web.0[1-3]/"), host, false);
    }

    /**
     * A pattern on a text column whose first or last character is not known
     * (an alternation, a class, a group, or a wildcard) reads each of
     * {@code . ' : , ;} at that end as a split. Whether one joins two words
     * depends on the characters on both sides, and the bound cannot see the
     * pattern's own, so it may find a word stock does not, but never misses
     * one stock finds. Each of these is a hit on stock.
     */
    public void testATextPatternWithAnUnknownEdgeSplitsAtJoiningCharacters() {
        String kv = "user=bob,role=admin";
        assertWords(QueryBuilders.regexpQuery("message", "(bob|alice)"), kv, true);
        assertWords(QueryBuilders.wildcardQuery("message", "bo?"), kv, true);
        assertWords(QueryBuilders.queryStringQuery("message:/(bob|alice)/"), kv, true);
        assertWords(QueryBuilders.regexpQuery("message", "[0-9]+"), "status:ok,code:200", true);
        assertWords(QueryBuilders.regexpQuery("message", "err(or)?"), "error,timeout", true);
        assertWords(QueryBuilders.wildcardQuery("message", "?imeout"), "error,timeout", true);
        assertWords(QueryBuilders.regexpQuery("message", "b|c"), "a:b;c", true);
        assertWords(QueryBuilders.regexpQuery("message", "[a-z]+"), "step1.done", true);
        assertWords(QueryBuilders.wildcardQuery("message", "?eta"), "v2.beta", true);
        // A known edge still keeps a joined word whole.
        assertWords(QueryBuilders.regexpQuery("message", "com"), "web-01.example.com", false);
    }

    /**
     * A regexp's optional operators are operators only when its flags turn
     * them on, as Lucene reads them: with {@code flags: NONE} each is a
     * literal character, which no word of a text column holds, so the query
     * matches nothing rather than failing. {@code ~} is an operator only
     * under {@code COMPLEMENT}, which the default flags leave off.
     */
    public void testARegexpOnTextReadsAnOperatorItsFlagsTurnOffAsALiteral() {
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.regexpQuery("message", "we@")));
        assertWords(QueryBuilders.regexpQuery("message", "we@").flags(RegexpFlag.NONE), "we@ home", false);
        assertWords(QueryBuilders.regexpQuery("message", "0<0-5>").flags(RegexpFlag.NONE), "0<0-5> 03", false);
        assertWords(QueryBuilders.regexpQuery("message", "we|#").flags(RegexpFlag.NONE), "we", true);
        assertWords(QueryBuilders.regexpQuery("message", "foo~bar"), "foo~bar", false);
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.regexpQuery("message", "foo~bar").flags(RegexpFlag.COMPLEMENT)));
        // A quote is always an operator.
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.regexpQuery("message", "\"we\"").flags(RegexpFlag.NONE)));
    }

    /**
     * On a text field whose analyzer is not {@code standard} the term-level
     * queries read the raw text, as they did before they read the standard
     * analyzer's words: {@code web-03} is one word to {@code whitespace}.
     */
    public void testTermLevelQueriesOnANonStandardTextFieldReadTheRawText() {
        String table = "os_whitespace_text_0";
        InfinoNative.keepMapping(table, "{\"properties\":{\"message\":{\"type\":\"text\",\"analyzer\":\"whitespace\"}}}", true);
        try {
            String term = InfinoQueryTranslator.translate(QueryBuilders.termQuery("message", "web-03"), columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches).where();
            assertNotEquals("1=0", term);
            String regexp = InfinoQueryTranslator.translate(QueryBuilders.regexpQuery("message", "web-03"), columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches)
                .where();
            assertTrue(regexp, textMatches(regexp, "web-03 served"));
            String wildcard = InfinoQueryTranslator.translate(QueryBuilders.wildcardQuery("message", "web*3"), columns(), table, NOW, InfinoQueryTranslatorTests::aRowMatches)
                .where();
            assertTrue(wildcard, textMatches(wildcard, "web-03 served"));
        } finally {
            InfinoNative.forgetMapping(table);
        }
        // The standard field reads words: web-03 is two of them.
        assertEquals("1=0", translate(QueryBuilders.termQuery("message", "web-03")).where());
    }

    /**
     * A text field the kept mapping does not declare names no analyzer of
     * its own, so it reads the index's default and default_search analyzers,
     * as stock resolves them; before, it read none, and minimum_should_match
     * counted it with the standard analyzer whatever the index's default.
     */
    public void testAnUndeclaredTextFieldReadsTheIndexDefaultAnalyzers() {
        Settings stop = Settings.builder().put("index.analysis.analyzer.default.type", "stop").build();
        Settings stopSearch = Settings.builder().put("index.analysis.analyzer.default_search.type", "stop").build();
        String table = "os_undeclared_text_0";
        InfinoNative.keepMapping(table, "{\"properties\":{\"title\":{\"type\":\"text\"}}}", true);
        try {
            assertArrayEquals(new String[] { "default", "default", "default" }, InfinoNative.analyzers(table, "body", stop));
            assertArrayEquals(new String[] { "standard", "default_search", "default_search" }, InfinoNative.analyzers(table, "body", stopSearch));
            assertArrayEquals(new String[] { "standard", "standard", "standard" }, InfinoNative.analyzers(table, "body", Settings.EMPTY));
        } finally {
            InfinoNative.forgetMapping(table);
        }
        // A table with no kept mapping reads them too.
        assertArrayEquals(new String[] { "default", "default", "default" }, InfinoNative.analyzers("os_unmapped_text_0", "body", stop));
    }

    /**
     * simple_query_string reads its own syntax, as Lucene's simple parser
     * does (#425): {@code -x} under OR is an optional clause, the documents
     * without x, and {@code +} and {@code |} join the clauses on either side.
     * Each is checked against the query_string that means the same.
     */
    public void testSimpleQueryStringReadsItsOwnOperators() {
        assertSameTranslation(QueryBuilders.queryStringQuery("disk (-full)").defaultField("message"), simple("disk -full"));
        assertSameTranslation(
            QueryBuilders.queryStringQuery("disk OR (-full)").defaultField("message").defaultOperator(Operator.AND),
            simple("disk | -full").defaultOperator(Operator.AND)
        );
        assertSameTranslation(QueryBuilders.queryStringQuery("+disk -full").defaultField("message"), simple("disk -full").defaultOperator(Operator.AND));
        assertSameTranslation(QueryBuilders.queryStringQuery("disk AND full").defaultField("message"), simple("disk +full"));
        assertSameTranslation(QueryBuilders.queryStringQuery("-full").defaultField("message"), simple("-full"));
        assertSameTranslation(QueryBuilders.queryStringQuery("full").defaultField("message"), simple("--full"));
        // Operators take over the clauses before them: (disk AND full) OR cache.
        assertSameTranslation(QueryBuilders.queryStringQuery("(disk AND full) OR cache").defaultField("message"), simple("disk +full | cache"));
        // A clause the analyzer makes no word of is dropped, as stock drops it; nothing left matches nothing.
        assertSameTranslation(
            QueryBuilders.queryStringQuery("disk").defaultField("message").defaultOperator(Operator.AND),
            simple("disk + !!!").defaultOperator(Operator.AND)
        );
        assertEquals("(NOT COALESCE((1=1), FALSE))", translate(simple("-")).where());
        // Under OR, a -term beside a word leaves no ranked clause: the hits are not ranked (README).
        assertNull(translate(simple("disk -full")).principal());
    }

    /**
     * In simple_query_string syntax brackets, braces, a colon and a caret
     * are text, never a range, a field or a boost (#367), and {@code flags}
     * turns its operators on and off. Each is checked against the
     * query_string that escapes the same text.
     */
    public void testSimpleQueryStringReadsBracketsAsText() {
        assertSameTranslation(QueryBuilders.queryStringQuery("\\[Logs\\] Web*").defaultField("message"), simple("[Logs] Web*"));
        assertSameTranslation(QueryBuilders.queryStringQuery("\\{Logs\\} title\\:web\\^2").defaultField("message"), simple("{Logs} title:web^2"));
        // Without NOT a dash is text; without PREFIX a star is.
        assertSameTranslation(
            QueryBuilders.queryStringQuery("disk \\-full").defaultField("message"),
            simple("disk -full").flags(SimpleQueryStringFlag.OR, SimpleQueryStringFlag.AND, SimpleQueryStringFlag.WHITESPACE)
        );
        String star = String.valueOf(translate(simple("dis*").flags(SimpleQueryStringFlag.OR, SimpleQueryStringFlag.WHITESPACE)));
        assertFalse(star, star.contains("regexp_like"));
        assertTrue(String.valueOf(translate(simple("dis*"))).contains("regexp_like"));
        // With no WHITESPACE the whole text is one clause.
        assertSameTranslation(QueryBuilders.queryStringQuery("disk\\ full").defaultField("message"), simple("disk full").flags(SimpleQueryStringFlag.OR));
    }

    /**
     * A simple_query_string clause with no word in it is dropped only when
     * every field it reaches is a text field. Stock reads it on a keyword
     * field with that field's analyzer, which keeps the whole value.
     */
    public void testSimpleQueryStringKeepsWordlessClausesOnKeywordFields() {
        assertEquals(translate(QueryBuilders.termQuery("level", "#")).where(), translate(onLevel("#")).where());
        assertEquals(translate(QueryBuilders.termQuery("level", "/")).where(), translate(onLevel("/")).where());
        // On a text field alone it still matches nothing.
        assertEquals("(NOT COALESCE((1=1), FALSE))", translate(simple("#")).where());
        // Over a text and a keyword field, # stays a required clause on the keyword one.
        String both = translate(QueryBuilders.simpleQueryStringQuery("disk + #").field("message").field("level").defaultOperator(Operator.AND)).where();
        assertTrue(both, both.contains("\"level\" = '#'"));
        // On the text field alone, # is dropped and disk is all that is left.
        assertSameTranslation(
            QueryBuilders.queryStringQuery("disk").defaultField("message").defaultOperator(Operator.AND),
            simple("disk + #").defaultOperator(Operator.AND)
        );
    }

    /**
     * Beside a keyword field where no row holds it, a clause with no word
     * matches nothing, as stock's clause on that field does: the keyword
     * field is left out (no row matches there), and the text fields left
     * make nothing of the clause. Required, it fails the list; optional or
     * prohibited, it changes nothing. A lone {@code *} still matches every
     * row, and beside other clauses {@code *} is a clause with no word.
     */
    public void testSimpleQueryStringWordlessClauseMatchesNothingWhereNoRowHoldsIt() {
        String nothing = translate(simple("#")).where();
        for (SimpleQueryStringBuilder qb : List.of(
            messageAndLevel("disk + %").defaultOperator(Operator.AND),
            messageAndLevel("disk %").defaultOperator(Operator.AND),
            messageAndLevel("full + %"),
            messageAndLevel("* + disk").defaultOperator(Operator.AND),
            messageAndLevel("% *"),
            QueryBuilders.simpleQueryStringQuery("disk + %").field("message").field("message.keyword").defaultOperator(Operator.AND),
            QueryBuilders.simpleQueryStringQuery("disk + %").defaultOperator(Operator.AND)
        )) {
            assertEquals(qb.toString(), nothing, noRowMatches(qb).where());
        }
        // Optional or prohibited, it leaves the text query as it is without it.
        assertEquals(String.valueOf(noRowMatches(messageAndLevel("disk"))), String.valueOf(noRowMatches(messageAndLevel("disk | %"))));
        String prohibited = String.valueOf(noRowMatches(messageAndLevel("disk -%").defaultOperator(Operator.AND)));
        assertTrue(prohibited, prohibited.contains("column=message, query=+disk, mode=or]"));
        assertFalse(prohibited, prohibited.contains("%"));
        assertEquals("1=1", noRowMatches(messageAndLevel("-%")).where());
        assertEquals("1=1", noRowMatches(messageAndLevel("*")).where());
        // On the text field alone it is still dropped.
        assertSameTranslation(QueryBuilders.queryStringQuery("disk").defaultField("message").defaultOperator(Operator.AND), simple("disk + %").defaultOperator(Operator.AND));
    }

    /**
     * Beside a number field, which cannot read it, a clause with no word
     * matches nothing, as stock's clause there does (a lenient number
     * field adds nothing; {@code _index} is covered by the YAML suite): it
     * is not folded into the text query, where the engine would read it as
     * no word and require nothing. Optional, it adds nothing.
     */
    public void testSimpleQueryStringWordlessClauseBesideFieldsThatCannotReadIt() {
        String nothing = translate(simple("#")).where();
        for (SimpleQueryStringBuilder qb : List.of(
            QueryBuilders.simpleQueryStringQuery("disk + %").field("message").field("status").defaultOperator(Operator.AND).lenient(true),
            QueryBuilders.simpleQueryStringQuery("disk + 5 + %").field("message").field("status").defaultOperator(Operator.AND).lenient(true)
        )) {
            assertEquals(qb.toString(), nothing, translate(qb).where());
        }
        String optional = String.valueOf(translate(QueryBuilders.simpleQueryStringQuery("disk %").field("message").field("status").lenient(true)));
        assertFalse(optional, optional.contains("%"));
    }

    private static SimpleQueryStringBuilder messageAndLevel(String q) {
        return QueryBuilders.simpleQueryStringQuery(q).field("message").field("level");
    }

    /** {@code qb} translated over a table where no row matches what a query string's keyword clauses ask for. */
    private static Translation noRowMatches(QueryBuilder qb) {
        return InfinoQueryTranslator.translate(qb, columns(), TABLE, NOW, sql -> List.of());
    }

    /**
     * A simple_query_string prefix is its text taken literally: simple
     * syntax has no ? operator, and an escaped star is a star.
     */
    public void testSimpleQueryStringPrefixIsLiteral() {
        assertEquals(translate(QueryBuilders.prefixQuery("level", "a?b")).where(), translate(onLevel("a?b*")).where());
        assertEquals(translate(QueryBuilders.prefixQuery("level", "a*b")).where(), translate(onLevel("a\\*b*")).where());
        assertEquals(translate(QueryBuilders.prefixQuery("level", "a\\b")).where(), translate(onLevel("a\\\\b*")).where());
        assertEquals(translate(QueryBuilders.wildcardQuery("message", "dis*")).where(), translate(simple("dis*")).where());
        // A refusal names the prefix as the query wrote it.
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.simpleQueryStringQuery("a?b*").field("message").field("status"))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("the wildcard [a?b*]"));
        // An escaped star stays escaped there, as the query wrote it.
        e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.simpleQueryStringQuery("a\\*b*").field("message").field("status"))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("the wildcard [a\\*b*]"));
    }

    /**
     * On a text field stock matches a prefix or wildcard against the field's
     * words, so one whose own characters hold one the standard analyzer
     * never keeps in a word matches nothing there. On a keyword field it is
     * matched against the whole value. A character a word may hold inside
     * it ({@code .}, {@code '}, {@code _}) still makes a pattern.
     */
    /**
     * Under analyze_wildcard a prefix term on a text field is read as stock
     * reads it: its text split by the standard analyzer, every word but the
     * last a term and the last a prefix. So a character no word holds no
     * longer makes it match nothing: {@code #ab*} is a word starting
     * {@code ab}, and {@code user-ag*} is {@code user} and a word starting
     * {@code ag}.
     */
    public void testAnalyzedPrefixOnATextFieldIsSplitIntoWords() {
        String ab = translate(QueryBuilders.wildcardQuery("message", "ab*")).where();
        assertEquals(ab, translate(QueryBuilders.queryStringQuery("message:#ab*").analyzeWildcard(true)).where());
        assertEquals(ab, translate(simple("#ab*").analyzeWildcard(true)).where());
        for (QueryBuilder qb : List.of(
            QueryBuilders.queryStringQuery("message:user-ag*").analyzeWildcard(true),
            simple("user-ag*").analyzeWildcard(true)
        )) {
            String where = translate(qb).where();
            assertTrue(where, where.contains(translate(QueryBuilders.wildcardQuery("message", "ag*")).where()));
            assertTrue(where, where.contains("user"));
            assertFalse(where, where.contains("user-ag") || where.contains("user\\-ag"));
        }
        // Without the flag no word holds the character, so it matches nothing.
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("message:user-ag*")).where());
    }

    public void testAPatternOnATextFieldMatchesNoWordWithACharacterNoWordHolds() {
        for (String q : List.of("dis?*", "a\\*b*", "#ab*", "a\\\\b*", "a-b*")) {
            assertEquals(q, "1=0", translate(simple(q)).where());
        }
        assertEquals("1=0", translate(QueryBuilders.queryStringQuery("#ab*").defaultField("message")).where());
        assertWords(simple("a.b*"), "an a.bc", true);
        assertWords(simple("it's*"), "it's here", true);
        assertWords(simple("a_b*"), "an a_bc", true);
        // Over a keyword and a text field, only the keyword field's value can match it.
        String both = translate(QueryBuilders.simpleQueryStringQuery("dis\\?*").field("level").field("message")).where();
        assertTrue(both, both.contains(translate(QueryBuilders.prefixQuery("level", "dis?")).where()));
        assertFalse(both, both.contains("regexp_like"));
    }

    /**
     * A blank simple_query_string matches nothing, and its *:* is the
     * prefix *: on each field, as stock reads them. A lone * matches every
     * document in both.
     */
    public void testSimpleQueryStringBlankMatchesNothing() {
        assertEquals("1=0", translate(simple("")).where());
        assertEquals("1=0", translate(simple("   ")).where());
        assertEquals(translate(QueryBuilders.prefixQuery("level", "*:")).where(), translate(onLevel("*:*")).where());
        assertEquals("1=1", translate(simple("*")).where());
        assertEquals("1=1", translate(QueryBuilders.queryStringQuery("*:*").defaultField("message")).where());
    }

    private static SimpleQueryStringBuilder onLevel(String q) {
        return QueryBuilders.simpleQueryStringQuery(q).field("level");
    }

    private static SimpleQueryStringBuilder simple(String q) {
        return QueryBuilders.simpleQueryStringQuery(q).field("message");
    }

    private static void assertSameTranslation(QueryBuilder expected, QueryBuilder actual) {
        assertEquals(actual.toString(), String.valueOf(translate(expected)), String.valueOf(translate(actual)));
    }

    /**
     * A regexp on a pattern field reads token characters only, so it matches
     * a whole term and never the separators between two: {@code .}, a class
     * and a class escape are narrowed to them, and a separator in the
     * expression is a class that holds nothing.
     */
    public void testARegexpOnAPatternFieldReadsTokenCharactersOnly() {
        Pattern crossing = Pattern.compile(InfinoQueryTranslator.tokenRegex("foo.*bar"));
        assertTrue(crossing.matcher("foo_x9bar").matches());
        assertFalse(crossing.matcher("foo.bar").matches());
        assertFalse(Pattern.compile(InfinoQueryTranslator.tokenRegex("foo[^a-z]bar")).matcher("foo.bar").matches());
        assertTrue(Pattern.compile(InfinoQueryTranslator.tokenRegex("foo[^a-z]bar")).matcher("foo1bar").matches());
        assertFalse(Pattern.compile(InfinoQueryTranslator.tokenRegex("foo\\.bar")).matcher("foo.bar").matches());
        assertFalse(Pattern.compile(InfinoQueryTranslator.tokenRegex("foo\\Wbar")).matcher("foo.bar").matches());
        assertTrue(Pattern.compile(InfinoQueryTranslator.tokenRegex("\\d+|ba[r-t]{1,2}")).matcher("bass").matches());
        assertTrue(Pattern.compile(InfinoQueryTranslator.tokenRegex("\\d+|ba[r-t]{1,2}")).matcher("443").matches());
        for (String operator : List.of("foo&bar", "<1-5>", "foo@", "#", "\"foo\"", "(?i)foo", "[ab", "foo\\")) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoQueryTranslator.tokenRegex(operator));
            assertTrue(e.getMessage(), e.getMessage().contains("on a pattern field is not served"));
        }
        // ~ is an operator only under the COMPLEMENT flag, which the default flags leave off: a literal no token holds.
        assertFalse(Pattern.compile(InfinoQueryTranslator.tokenRegex("foo~bar")).matcher("foo~bar").matches());
    }

    /**
     * As in Lucene, a backslash before a letter that names no class escape
     * fails the regexp, in a character class or out of one, while a
     * backslash before any other character is that character.
     */
    public void testARegexpOnAPatternFieldFailsAnUnknownLetterEscape() {
        for (String bad : List.of("\\f+oo", "\\Z", "fo[\\q]", "\\b")) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoQueryTranslator.tokenRegex(bad));
            assertTrue(e.getMessage(), e.getMessage().startsWith("invalid character class \\"));
        }
        assertTrue(Pattern.compile(InfinoQueryTranslator.tokenRegex("\\1[\\_x]")).matcher("1_").matches());
        assertFalse(Pattern.compile(InfinoQueryTranslator.tokenRegex("foo\\.bar")).matcher("foo.bar").matches());
    }

    /** A table whose {@code p} the mapping lists as a pattern field, beside the plain text {@code message}. */
    private static Map<String, Column> patternTable(String table) {
        InfinoNative.keepMapping(table, "{\"_pattern_analyzer\":[\"p\"],\"properties\":{\"p\":{\"type\":\"text\"},\"message\":{\"type\":\"text\"}}}", true);
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("p", new Column("p", "str", true, false));
        cols.put("message", new Column("message", "str", true, false));
        return cols;
    }

    private static String patternWhere(String table, QueryBuilder qb) {
        return InfinoQueryTranslator.translate(qb, patternTable(table), table, NOW, InfinoQueryTranslatorTests::aRowMatches).where();
    }

    /**
     * A prefix or wildcard on a pattern field reads the value's tokens, split
     * at ASCII non-word characters and then lowercased, with no case folding
     * of the expression: under Unicode case folding U+017F and U+212A would
     * read as s and k, where Java's \W splits on them.
     */
    public void testAPrefixOnAPatternFieldFoldsNoCaseOfItsOwn() {
        String table = "os_pattern_fold_0";
        for (QueryBuilder qb : List.of(
            QueryBuilders.prefixQuery("p", "s"),
            QueryBuilders.prefixQuery("p", "S").caseInsensitive(true),
            QueryBuilders.wildcardQuery("p", "s*p"),
            QueryBuilders.queryStringQuery("p:k*")
        )) {
            String where = patternWhere(table, qb);
            assertTrue(where, where.contains("regexp_like(lower(btrim(regexp_replace(\"p\", '[^A-Za-z0-9_]+', ' ', 'g'))), "));
            assertFalse(where, where.contains(", 'i')"));
        }
    }

    /** A table whose {@code b} the mapping lists as a {@code split_by_non_alpha} field, beside the plain text {@code message}. */
    private static String splitWhere(String table, org.opensearch.index.query.QueryBuilder qb) {
        InfinoNative.keepMapping(
            table,
            "{\"_split_by_non_alpha_analyzer\":[\"b\"],\"properties\":{\"b\":{\"type\":\"text\"},\"message\":{\"type\":\"text\"}}}",
            true
        );
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("b", new Column("b", "str", true, false));
        cols.put("message", new Column("message", "str", true, false));
        return InfinoQueryTranslator.translate(qb, cols, table, NOW, InfinoQueryTranslatorTests::aRowMatches).where();
    }

    /**
     * A prefix, wildcard or regexp on a split_by_non_alpha field that is a
     * run of letters and digits, open only at its ends, is a word pattern
     * over the lowercased text, so {@code ord*} finds
     * {@code send_order_confirmation} and {@code *tion} finds
     * {@code transaction_id}: one the engine answers from the field's terms,
     * and one that tells a word's start or end from a character outside
     * ASCII, which is inside a word ({@code caféorder}). {@code ?} and
     * {@code .} take such a character too. Any other reads the value's tokens, split at ASCII characters outside
     * [A-Za-z0-9].
     */
    public void testAPatternOnASplitByNonAlphaFieldReadsItsWords() {
        String table = "os_split_words_0";
        String gap = "[\\x{0}-\\x{2F}\\x{3A}-\\x{40}\\x{5B}-\\x{60}\\x{7B}-\\x{7F}]";
        String any = "[A-Za-z0-9\\x{80}-\\x{10FFFF}]";
        String startsOrd = "(regexp_like(lower(\"b\"), '(^|[^a-z0-9])ord') AND regexp_like(lower(\"b\"), '(^|" + gap + ")ord'))";
        String endsTion = "(regexp_like(lower(\"b\"), 'tion([^a-z0-9]|$)') AND regexp_like(lower(\"b\"), 'tion(" + gap + "|$)'))";
        assertEquals(startsOrd, splitWhere(table, QueryBuilders.regexpQuery("b", "ord.*")));
        assertEquals(startsOrd, splitWhere(table, QueryBuilders.prefixQuery("b", "ord")));
        assertEquals(startsOrd, splitWhere(table, QueryBuilders.wildcardQuery("b", "ord*")));
        assertEquals(startsOrd, splitWhere(table, QueryBuilders.wildcardQuery("b", "ORD*").caseInsensitive(true)));
        assertEquals(endsTion, splitWhere(table, QueryBuilders.wildcardQuery("b", "*tion")));
        assertEquals(endsTion, splitWhere(table, QueryBuilders.regexpQuery("b", ".*tion")));
        assertEquals("regexp_like(lower(\"b\"), 'rde')", splitWhere(table, QueryBuilders.wildcardQuery("b", "*rde*")));
        String anyOne = "regexp_like(lower(\"b\"), '(^|" + gap + ")e" + any + "ail(" + gap + "|$)')";
        assertEquals(anyOne, splitWhere(table, QueryBuilders.wildcardQuery("b", "e?ail")));
        assertEquals(anyOne, splitWhere(table, QueryBuilders.regexpQuery("b", "e.ail")));
        String tokens = "regexp_like(lower(btrim(regexp_replace(\"b\", '" + gap + "+', ' ', 'g'))), ";
        for (org.opensearch.index.query.QueryBuilder qb : List.of(
            QueryBuilders.wildcardQuery("b", "o*d"),
            QueryBuilders.regexpQuery("b", ".*o.*n"),
            QueryBuilders.queryStringQuery("b:o*d")
        )) {
            String where = splitWhere(table, qb);
            assertTrue(where, where.contains(tokens));
        }
        // An upper-case letter is in no term unless the query is case-insensitive.
        assertFalse(splitWhere(table, QueryBuilders.wildcardQuery("b", "*TION")).contains("tion"));
    }

    /**
     * A class escape in a regexp on a split_by_non_alpha field holds the
     * ASCII characters Lucene's does, in a class or out of one, since such a
     * field's words hold others: {@code caf\w} is no match for
     * {@code café}, and {@code caf\W} is one.
     */
    public void testAClassEscapeOnASplitByNonAlphaFieldIsAscii() {
        String table = "os_split_words_2";
        String any = "[A-Za-z0-9\\x{80}-\\x{10FFFF}]";
        for (String[] escape : new String[][] {
            { "caf\\w", "caf[[0-9A-Za-z_]&&" + any + "]" },
            { "caf\\W", "caf[[^0-9A-Za-z_]&&" + any + "]" },
            { "a\\d", "a[[0-9]&&" + any + "]" },
            { "a\\D", "a[[^0-9]&&" + any + "]" },
            { "a\\s", "a[[ \\t\\n\\r]&&" + any + "]" },
            { "a\\S", "a[[^ \\t\\n\\r]&&" + any + "]" },
            { "caf[\\wx]", "caf[[[0-9A-Za-z_]\\x{78}]&&" + any + "]" },
            { "caf[^\\w]", "caf[[^[0-9A-Za-z_]]&&" + any + "]" } }) {
            String where = splitWhere(table, QueryBuilders.regexpQuery("b", escape[0]));
            assertTrue(where, where.contains("(^| )(?:" + escape[1] + ")($| )"));
        }
    }

    /** A split_by_non_alpha field's tokens: `_` and every other ASCII non-alphanumeric part words, as the engine's analyzer parts them. */
    public void testASplitByNonAlphaFieldSplitsAQueryAsItsAnalyzer() {
        String table = "os_split_words_1";
        // A term query names one term: send_email is two words of the field, so no term.
        assertFalse(splitWhere(table, QueryBuilders.termQuery("b", "send_email")).contains("send"));
        assertTrue(splitWhere(table, QueryBuilders.termQuery("b", "email")).contains("email"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> splitWhere(table, QueryBuilders.matchPhrasePrefixQuery("b", "send_em"))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("the field's char_group analyzer splits its words"));
        e = expectThrows(IllegalArgumentException.class, () -> splitWhere(table, QueryBuilders.matchQuery("b", "send_email").analyzer("standard")));
        assertTrue(e.getMessage(), e.getMessage().contains("with its mapping's char_group analyzer"));
    }

    /**
     * A query_string or simple_query_string naming an analyzer of its own
     * over a pattern field is refused, as match is: stock reads the field's
     * words with that analyzer, the table with the field's.
     */
    public void testAQueryStringWithAnAnalyzerOfItsOwnOnAPatternFieldIsRefused() {
        String table = "os_pattern_qs_0";
        for (QueryBuilder qb : List.of(
            QueryBuilders.queryStringQuery("p:www.google.com").analyzer("standard"),
            QueryBuilders.queryStringQuery("p:\"www.google.com\"").quoteAnalyzer("standard"),
            QueryBuilders.queryStringQuery("www.google.com").defaultField("p").analyzer("standard"),
            QueryBuilders.simpleQueryStringQuery("www.google.com").field("p").analyzer("standard")
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> patternWhere(table, qb));
            assertTrue(e.getMessage(), e.getMessage().contains("a query on [p] with analyzer [standard] is not served"));
        }
        // On a plain text field, or naming the built-in pattern analyzer, it is read as before.
        assertNotNull(patternWhere(table, QueryBuilders.queryStringQuery("message:google").analyzer("standard")));
        assertNotNull(patternWhere(table, QueryBuilders.queryStringQuery("p:google").analyzer("pattern")));
    }

    /**
     * Under analyze_wildcard a prefix term on a pattern field is split as
     * stock splits it: every token but the last a term, the last a prefix,
     * joined under the default operator. Without the flag no term holds
     * the dot.
     */
    public void testAnAnalyzedPrefixOnAPatternFieldIsATermAndAPrefix() {
        String table = "os_pattern_aw_0";
        String or = patternWhere(table, QueryBuilders.queryStringQuery("p:www.goo*").analyzeWildcard(true));
        assertTrue(or, or.contains("text_match(\"p\", 'www', 'and') OR regexp_like("));
        assertTrue(or, or.contains("'(^| )goo[A-Za-z0-9_]*($| )'"));
        String and = patternWhere(table, QueryBuilders.queryStringQuery("p:www.goo*").analyzeWildcard(true).defaultOperator(Operator.AND));
        assertTrue(and, and.contains("text_match(\"p\", 'www', 'and') AND regexp_like("));
        String simple = patternWhere(table, QueryBuilders.simpleQueryStringQuery("www.goo*").field("p").analyzeWildcard(true));
        assertTrue(simple, simple.contains("text_match(\"p\", 'www', 'and') OR regexp_like("));
        assertEquals("1=0", patternWhere(table, QueryBuilders.queryStringQuery("p:www.goo*")));
        assertEquals("1=0", patternWhere(table, QueryBuilders.simpleQueryStringQuery("www.goo*").field("p")));
    }

    public void testUnknownFieldMatchesNothingAndUnknownShapeIsNull() {
        assertEquals("1=0", translate(QueryBuilders.termQuery("nope", 1)).where());
        assertNull(translate(QueryBuilders.spanTermQuery("message", "dsk")));
    }

    // ---- scoring ----

    /**
     * A should holding a match beside a term (#68): the match is no ranked
     * source (the term alone may match), so the match is the scored text and
     * the term adds its boost where it matches. The hits are ranked in bands
     * that share the term's share, each by the match's BM25 with the band's
     * bounds as its filter, and the hits the match misses score the term's
     * share alone.
     */
    public void testAShouldTermAddsToTheMatchsScore() {
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("level", "error"));
        Translation t = translate(b);
        assertNull(t.principal());
        InfinoQueryTranslator.Scoring s = t.scoring();
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk", "or"), s.text());
        assertEquals(0.0, s.offset(), 0);
        assertEquals(1, s.bonuses().size());
        assertEquals("CASE WHEN \"level\" = 'error' THEN 1.0 ELSE 0.0 END", s.bonuses().get(0).expr());
        assertTrue(s.reorders());
        String sql = hits(t, null, 10);
        String bonus = "((CASE WHEN \"level\" = 'error' THEN 1.0 ELSE 0.0 END))";
        // A plain word is the engine's text_match, as the translator writes it into the predicate.
        String match = "text_match(\"message\", 'disk', 'or')";
        // The band without the term's share, and the band with it: the match's ten best in each.
        assertTrue(sql, sql.contains("FROM bm25_search('os_logs_0', 'message', 'disk', 10, 'or') WHERE (((1=1 OR \"level\" = 'error'))) AND " + bonus + " < 0.5"));
        assertTrue(sql, sql.contains("FROM bm25_search('os_logs_0', 'message', 'disk', 10, 'or') WHERE (((1=1 OR \"level\" = 'error'))) AND " + bonus + " >= 0.5"));
        // The hits the match misses, by the term's share.
        assertTrue(sql, sql.contains("WHERE (((1=0 OR \"level\" = 'error'))) AND NOT COALESCE((" + match + "), FALSE) ORDER BY infino_bonus DESC, infino_row ASC LIMIT 10"));
        assertTrue(sql, sql.startsWith("SELECT osid, source, infino_bm25 + infino_bonus AS score FROM ("));
        assertTrue(sql, sql.endsWith(") AS infino_scored ORDER BY score DESC, infino_row ASC LIMIT 10"));
    }

    /**
     * A keyword list's membership is answered by the list's index in the
     * scan itself, so a term on a field some documents give several values
     * stays in the score as a direct bonus, with no join by id.
     */
    public void testAShouldTermOnAListStaysInTheScore() {
        Map<String, Column> cols = columns();
        cols.put("level[]", Column.list("level[]", "str"));
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("level", "error"));
        Translation t = InfinoQueryTranslator.translate(b, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        InfinoQueryTranslator.Bonus bonus = t.scoring().bonuses().get(0);
        assertEquals("CASE WHEN ((\"level[]\" IS NULL AND \"level\" = 'error') OR array_has(\"level[]\", 'error')) THEN 1.0 ELSE 0.0 END", bonus.expr());
        assertNull(bonus.join());
        String sql = hits(t, null, 10);
        assertTrue(sql, sql.contains("CASE WHEN ((\"level[]\" IS NULL AND \"level\" = 'error') OR array_has(\"level[]\", 'error')) THEN 1.0 ELSE 0.0 END"));
        assertFalse(sql, sql.contains("infino_match0"));
        assertFalse(sql, sql.contains("LEFT JOIN"));
        // A term on a field no document gives several values stays in the score itself.
        assertNull(translate(b).scoring().bonuses().get(0).join());
        // A list of another type has no index to test membership with: its
        // match stays a subquery by id, which the bonus reads through a join.
        cols.put("status[]", Column.list("status[]", "i64"));
        BoolQueryBuilder numeric = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("status", 500));
        InfinoQueryTranslator.Bonus joined = InfinoQueryTranslator.translate(numeric, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches)
            .scoring()
            .bonuses()
            .get(0);
        assertEquals("CASE WHEN infino_match0.infino_hit IS NOT NULL THEN 1.0 ELSE 0.0 END", joined.expr());
        assertTrue(
            joined.join(),
            joined.join()
                .startsWith(
                    " LEFT JOIN (SELECT osid AS infino_hit FROM \"os_logs_0\" WHERE ((\"status[]\" IS NULL AND \"status\" = 500) OR osid IN (SELECT "
                )
        );
    }

    /** A term in must adds its boost to every hit alike: the ranked search is the match's, as before, and the score shifts. */
    public void testAMustTermShiftsEveryScore() {
        BoolQueryBuilder b = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.termQuery("level", "error"));
        Translation t = translate(b);
        assertEquals(1.0, t.scoring().offset(), 0);
        assertFalse(t.scoring().reorders());
        assertFalse(hits(t, null, 10).contains("infino_bonus"));
        // Must clauses with no text add up; a filter adds nothing.
        b = QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("level", "error"))
            .must(QueryBuilders.rangeQuery("status").gte(500).boost(2))
            .filter(QueryBuilders.existsQuery("host.name"));
        assertEquals(3.0, translate(b).scoring().offset(), 0);
        assertSame(InfinoQueryTranslator.Scoring.ZERO, translate(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error"))).scoring());
    }

    /**
     * A bool whose clauses all score nothing scores its hits 0, as Lucene
     * does: filter and must_not clauses, or must and should clauses that are
     * such bools themselves. A should clause that scores, a must query or an
     * empty bool scores.
     */
    public void testABoolOfFilterAndMustNotClausesScoresZero() {
        for (QueryBuilder zero : List.of(
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error")),
            QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("level", "error")),
            QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("message", "disk")).mustNot(QueryBuilders.termQuery("level", "info")),
            QueryBuilders.boolQuery().must(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error"))),
            QueryBuilders.boolQuery()
                .filter(QueryBuilders.termQuery("level", "error"))
                .should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("status", 200))),
            QueryBuilders.boolQuery().should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("status", 200)))
        )) {
            Translation t = translate(zero);
            assertSame(zero.toString(), InfinoQueryTranslator.Scoring.ZERO, t.scoring());
            assertEquals(zero.toString(), 0.0f, InfinoSearch.constantScore(t.scoring()), 0);
            assertSame(zero.toString(), InfinoQueryTranslator.Scoring.ZERO, t.unscored().scoring());
            assertTrue(zero.toString(), t.ascending().scoring().zero());
        }
        for (QueryBuilder scores : List.of(
            QueryBuilders.boolQuery(),
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.termQuery("level", "fatal")),
            QueryBuilders.boolQuery().must(QueryBuilders.matchAllQuery()).filter(QueryBuilders.termQuery("level", "error")),
            QueryBuilders.matchAllQuery()
        )) {
            assertFalse(scores.toString(), translate(scores).scoring().zero());
            assertEquals(scores.toString(), 1.0f, InfinoSearch.constantScore(translate(scores).scoring()), 0);
        }
    }

    /**
     * A text clause in filter context scores nothing: alone, its rows are
     * read through the token index unranked, and no hit carries its BM25.
     */
    public void testAFilterTextIsReadUnranked() {
        Translation t = translate(QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("message", "disk")));
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk", "or"), t.principal());
        assertNull(t.ranked());
        assertSame(InfinoQueryTranslator.Scoring.ZERO, t.scoring());
        assertEquals("token_match('os_logs_0', 'message', 'disk', 'or')", t.from());
        assertFalse(hits(t, null, 10).contains("bm25_search"));
        // Beside a must that scores every hit alike, the filter still ranks nothing.
        t = translate(QueryBuilders.boolQuery().must(QueryBuilders.matchAllQuery()).filter(QueryBuilders.matchQuery("message", "disk")));
        assertNull(t.ranked());
        assertFalse(t.scoring().zero());
        assertFalse(hits(t, null, 10).contains("bm25_search"));
    }

    /**
     * Beside a text clause that scores, a filter's text is a predicate on the
     * scoring clause's rows: the hits rank by the scoring clause alone, and
     * the two never join into one ranked query, however alike their modes.
     */
    public void testAFilterTextBesideAScoringTextIsAPredicate() {
        Translation t = translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "full").operator(org.opensearch.index.query.Operator.AND))
                .filter(QueryBuilders.matchQuery("message", "disk").operator(org.opensearch.index.query.Operator.AND))
        );
        assertEquals(new InfinoQueryTranslator.TextClause("message", "full", "and"), t.ranked());
        assertTrue(t.where(), t.where().contains("disk"));
        assertTrue(hits(t, null, 10), hits(t, null, 10).contains("bm25_search('os_logs_0', 'message', 'full', "));
        // The filter comes first in the request: the scoring clause is still the ranked one.
        t = translate(
            QueryBuilders.boolQuery()
                .filter(QueryBuilders.matchQuery("message", "disk"))
                .should(QueryBuilders.matchQuery("message", "full"))
        );
        assertNull(t.ranked());
        assertEquals(new InfinoQueryTranslator.TextClause("message", "full", "or"), t.scoring().text());
        assertTrue(t.where(), t.where().contains("disk"));
        // A must clause's text inside a filter scores nothing either.
        t = translate(QueryBuilders.boolQuery().filter(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk"))));
        assertNull(t.ranked());
        assertSame(InfinoQueryTranslator.Scoring.ZERO, t.scoring());
    }

    /**
     * A should clause beside a must match scores where it matches without
     * narrowing the hits: two of them, boosted, cut the hits into a band for
     * each sum their shares can take.
     */
    public void testShouldClausesBesideAMustMatchAreBands() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .should(QueryBuilders.termsQuery("level", "error", "warn").boost(2))
            .should(QueryBuilders.rangeQuery("status").gte(500));
        Translation t = translate(b);
        assertNotNull(t.principal());
        assertNull(t.scoring().text());
        assertEquals(java.util.List.of(0.0, 1.0, 2.0, 3.0), InfinoSearch.bonusSums(t.scoring().bonuses()));
        String sql = hits(t, null, 10);
        // Four bands, split halfway between the sums; no rows the match misses.
        assertEquals(4, sql.split("FROM bm25_search\\(", -1).length - 1);
        assertTrue(sql, sql.contains(" >= 0.5 AND "));
        assertTrue(sql, sql.contains(" >= 2.5"));
        assertFalse(sql, sql.contains("token_match"));
    }

    /** With no text clause, the should clauses' shares are the score: the filtered rows ordered by it. */
    public void testShouldClausesWithNoTextOrderByTheirSum() {
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.rangeQuery("status").gte(500));
        String sql = hits(translate(b), null, 10);
        assertTrue(sql, sql.contains(", 0.0 AS infino_bm25, (CASE WHEN \"level\" = 'error' THEN 1.0 ELSE 0.0 END) + (CASE WHEN (\"status\" >= 500) THEN 1.0 ELSE 0.0 END) AS infino_bonus, \"_id\" AS infino_row FROM \"os_logs_0\" WHERE (("));
        assertFalse(sql, sql.contains("bm25_search"));
    }

    /**
     * Two text clauses in should would each add their BM25, and the table
     * ranks by one: with no ranked clause, the hits keep the one score they
     * all had rather than leave the hits only the texts match at 0. So does a
     * should clause the table cannot score, beside no ranked clause; beside
     * one, it adds nothing and the others add theirs.
     */
    public void testAShouldClauseThatCannotScoreKeepsTheHitsAlike() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("message", "disk"))
            .should(QueryBuilders.matchQuery("message", "full"))
            .should(QueryBuilders.termQuery("level", "error"));
        assertAlikeUnrankable(translate(b).scoring());
        b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.queryStringQuery("level:error OR status:500"));
        assertAlikeUnrankable(translate(b).scoring());
        b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .should(QueryBuilders.queryStringQuery("level:error OR status:500"))
            .should(QueryBuilders.termQuery("level", "error"));
        Translation t = translate(b);
        assertNotNull(t.principal());
        assertEquals(1, t.scoring().bonuses().size());
        // A must clause the table cannot score, with no ranked clause, keeps the hits alike too; what the must terms add stays.
        b = QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("level", "error"))
            .must(QueryBuilders.multiMatchQuery("disk", "message", "host.name"))
            .should(QueryBuilders.termQuery("status", 500));
        InfinoQueryTranslator.Scoring s = translate(b).scoring();
        assertFalse(s.reorders());
        assertEquals(1.0, s.offset(), 0);
    }

    /**
     * Past 64 sums of the scoring clauses' shares, the text clause's best
     * 10,000 are ranked once and scored after, rather than in a band per sum.
     */
    public void testPastSixtyFourSumsTheTextIsRankedOnce() {
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk"));
        for (int i = 0; i < 7; i++) {
            // Boosts 1, 2, 4, ... 64: every subset sums apart, 128 sums.
            b.should(QueryBuilders.termQuery("level", "l" + i).boost(1 << i));
        }
        Translation t = translate(b);
        assertNull(InfinoSearch.bonusSums(t.scoring().bonuses()));
        String sql = hits(t, null, 10);
        assertEquals(1, sql.split("FROM bm25_search\\(", -1).length - 1);
        assertTrue(sql, sql.contains("FROM bm25_search('os_logs_0', 'message', 'disk', 10000, 'or') WHERE "));
        // Six boosts give 64 sums: a band each.
        b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk"));
        for (int i = 0; i < 6; i++) {
            b.should(QueryBuilders.termQuery("level", "l" + i).boost(1 << i));
        }
        assertEquals(64, InfinoSearch.bonusSums(translate(b).scoring().bonuses()).size());
    }

    /** A prefix, wildcard, regexp, ids or match_phrase on a keyword scores its boost, as their constant-score queries do in Lucene. */
    public void testPatternAndIdsClausesScoreTheirBoost() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("message", "disk"))
            .should(QueryBuilders.prefixQuery("level", "err").boost(3))
            .should(QueryBuilders.wildcardQuery("host.name", "n*"))
            .should(QueryBuilders.regexpQuery("host.name", "n.*"))
            .should(QueryBuilders.idsQuery().addIds("a"))
            .should(QueryBuilders.matchPhraseQuery("level", "error"));
        InfinoQueryTranslator.Scoring s = translate(b).scoring();
        assertNotNull(s.text());
        assertEquals(5, s.bonuses().size());
        assertEquals(java.util.List.of(3.0), s.bonuses().get(0).values());
    }

    /** A should clause beside a must that the table cannot read is left unscored, and the query is served as before. */
    public void testAnUnreadableShouldBesideAMustStaysUnscored() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .should(QueryBuilders.nestedQuery("host", QueryBuilders.matchQuery("message", "x"), org.apache.lucene.search.join.ScoreMode.Avg));
        Translation t = translate(b);
        assertNotNull(t);
        assertSame(InfinoQueryTranslator.Scoring.NONE, t.scoring());
    }

    /** The log columns with a boolean field and a keyword field mapped with use_similarity. */
    private static Map<String, Column> bm25TermColumns() {
        Map<String, Column> cols = columns();
        cols.put("flag", new Column("flag", "bool", false, false));
        cols.put("tag", new Column("tag", "str", false, false).scoredBySimilarity());
        return cols;
    }

    /** Answers the count a BM25 term's score reads: {@code docs} holding the field, {@code hits} matching the term. */
    private static Function<String, List<Map<String, Object>>> counts(
        java.util.List<String> statements,
        long docs,
        long hits
    ) {
        return sql -> {
            statements.add(sql);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("infino_docs", docs);
            row.put("infino_hits", hits);
            return java.util.List.of(row);
        };
    }

    /**
     * A term on a boolean field, or on a keyword field with use_similarity,
     * is a plain term query in Lucene, scored by BM25 (the reviewer's point
     * on #83): the field has no norms, so each hit it matches scores
     * {@code idf / 2.2}, 0.245 for 3 of 5 documents, not its boost.
     */
    public void testATermLuceneScoresByBm25ScoresItsIdf() {
        for (QueryBuilder term : List.<QueryBuilder>of(
            QueryBuilders.termQuery("flag", true),
            QueryBuilders.matchQuery("flag", "true"),
            QueryBuilders.termQuery("tag", "x")
        )) {
            java.util.List<String> statements = new ArrayList<>();
            BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(term);
            Translation t = InfinoQueryTranslator.translate(b, bm25TermColumns(), TABLE, NOW, counts(statements, 5, 3));
            InfinoQueryTranslator.Scoring s = t.scoring();
            assertEquals(1, s.bonuses().size());
            assertEquals(1, s.bonuses().get(0).values().size());
            assertEquals(term.toString(), 0.244998, s.bonuses().get(0).values().get(0), 1e-6);
            assertEquals(statements.toString(), 1, statements.size());
            assertTrue(statements.get(0), statements.get(0).startsWith("SELECT COUNT(\"" + (term.toString().contains("tag") ? "tag" : "flag") + "\") AS infino_docs, SUM(CASE WHEN "));
            assertTrue(statements.get(0), statements.get(0).endsWith(" THEN 1 ELSE 0 END) AS infino_hits FROM \"os_logs_0\""));
        }
        // In must it adds the same to every hit; a boost scales it.
        java.util.List<String> statements = new ArrayList<>();
        BoolQueryBuilder b = QueryBuilders.boolQuery().must(QueryBuilders.termQuery("flag", true).boost(2));
        Translation t = InfinoQueryTranslator.translate(b, bm25TermColumns(), TABLE, NOW, counts(statements, 5, 3));
        assertEquals(2 * 0.244998, t.scoring().offset(), 1e-5);
        // A term on a plain keyword or on a number still scores its boost, with nothing counted.
        statements.clear();
        b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("level", "error"));
        t = InfinoQueryTranslator.translate(b, bm25TermColumns(), TABLE, NOW, counts(statements, 5, 3));
        assertEquals(java.util.List.of(1.0), t.scoring().bonuses().get(0).values());
        assertTrue(statements.isEmpty());
        // A keyword multi-field of a use_similarity field is a plain keyword unless its own mapping says otherwise.
        b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("tag.keyword", "x"));
        t = InfinoQueryTranslator.translate(b, bm25TermColumns(), TABLE, NOW, counts(statements, 5, 3));
        assertEquals(java.util.List.of(1.0), t.scoring().bonuses().get(0).values());
        assertTrue(statements.isEmpty());
    }

    /**
     * Under a similarity other than the default BM25 (the index's default or
     * the field's own), a term on a boolean field or a use_similarity keyword
     * keeps its boost as its score, as Lucene's boolean similarity gives it,
     * and nothing is counted for it.
     */
    public void testATermUnderAnotherSimilarityKeepsItsBoost() {
        Map<String, Column> cols = columns();
        cols.put("flag", new Column("flag", "bool", false, false).scoredByOtherSimilarity());
        cols.put("tag", new Column("tag", "str", false, false).scoredBySimilarity().scoredByOtherSimilarity());
        for (QueryBuilder term : List.<QueryBuilder>of(
            QueryBuilders.termQuery("flag", true),
            QueryBuilders.termQuery("tag", "x").boost(2)
        )) {
            java.util.List<String> statements = new ArrayList<>();
            BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(term);
            Translation t = InfinoQueryTranslator.translate(b, cols, TABLE, NOW, counts(statements, 5, 3));
            assertEquals(term.toString(), java.util.List.of((double) term.boost()), t.scoring().bonuses().get(0).values());
            assertTrue(statements.toString(), statements.isEmpty());
        }
    }

    /**
     * A field scores by another similarity when its mapping names one other
     * than BM25, or names none under an index whose default is another; a
     * keyword multi-field by its own mapping's, not its field's.
     */
    public void testAMappingNamesTheFieldsScoredByAnotherSimilarity() {
        String mapping = "{\"properties\":{"
            + "\"f\":{\"type\":\"boolean\"},"
            + "\"b\":{\"type\":\"keyword\",\"similarity\":\"boolean\",\"fields\":{\"raw\":{\"type\":\"keyword\"}}},"
            + "\"m\":{\"type\":\"keyword\",\"similarity\":\"BM25\"}}}";
        InfinoNative.Mapping bm25 = InfinoNative.Mapping.of(mapping, true);
        assertEquals(java.util.Set.of("b"), bm25.otherSimilarityFields());
        InfinoNative.Mapping other = InfinoNative.Mapping.of(mapping, false);
        assertEquals(java.util.Set.of("f", "b", "b.raw"), other.otherSimilarityFields());

        assertTrue(InfinoTables.defaultBm25(org.opensearch.common.settings.Settings.EMPTY));
        assertTrue(InfinoTables.defaultBm25(org.opensearch.common.settings.Settings.builder().put("index.similarity.default.type", "BM25").build()));
        assertFalse(InfinoTables.defaultBm25(org.opensearch.common.settings.Settings.builder().put("index.similarity.default.type", "boolean").build()));
        assertFalse(
            InfinoTables.defaultBm25(
                org.opensearch.common.settings.Settings.builder()
                    .put("index.similarity.default.type", "BM25")
                    .put("index.similarity.default.k1", "2.0")
                    .build()
            )
        );
    }

    /** A bool with no clause is a match_all, as stock reads it: it scores its boost, in must and in should. */
    public void testABoolWithNoClauseScoresAsMatchAll() {
        Translation t = translate(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.boolQuery()));
        assertEquals(1.0, t.scoring().offset(), 1e-9);
        t = translate(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.boolQuery().boost(3)));
        assertEquals(java.util.List.of(3.0), t.scoring().bonuses().get(0).values());
    }

    /**
     * Where documents give the boolean field several values, a term's
     * frequency and the field's average length vary by document: the table
     * cannot score it, and with no ranked clause the hits keep one score.
     * So does a nested query whose entries a BM25-scored term scores.
     */
    public void testABm25TermTheTableCannotScoreKeepsTheHitsAlike() {
        Map<String, Column> cols = bm25TermColumns();
        cols.put("flag[]", Column.list("flag[]", "bool"));
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("flag", true));
        assertAlikeUnrankable(InfinoQueryTranslator.translate(b, cols, TABLE, NOW, counts(new ArrayList<>(), 5, 3)).scoring());

        Map<String, Column> orders = orderColumns();
        orders.put("items.gift", new Column("items.gift", "bool", false, false));
        b = QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("items.sku", "a"))
            .should(QueryBuilders.nestedQuery("items", QueryBuilders.termQuery("items.gift", true), org.apache.lucene.search.join.ScoreMode.Avg));
        assertAlikeUnrankable(InfinoQueryTranslator.translate(b, orders, "os_orders_0", NOW, new Rows(orders(), true)).scoring());
    }

    /** Hits that keep one score although stock scores them apart: nothing reorders them, and the scoring says no ranked read can. */
    private static void assertAlikeUnrankable(InfinoQueryTranslator.Scoring scoring) {
        assertFalse(scoring.reorders());
        assertEquals(0, scoring.offset(), 0);
        assertTrue(scoring.unrankable());
    }

    /** A request sorted by _doc first is ordered by the index, unscored, as stock orders it; one sorted by _score is not. */
    public void testASortByDocFirstIsNotScored() {
        org.opensearch.search.builder.SearchSourceBuilder source = new org.opensearch.search.builder.SearchSourceBuilder();
        assertFalse(InfinoSearch.sortsByDocFirst(source));
        source.sort("_doc");
        assertTrue(InfinoSearch.sortsByDocFirst(source));
        assertFalse(InfinoSearch.sortsByDocFirst(new org.opensearch.search.builder.SearchSourceBuilder().sort(new org.opensearch.search.sort.ScoreSortBuilder()).sort("_doc")));
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.rangeQuery("status").gte(500));
        Translation t = translate(b);
        assertTrue(t.scoring().reorders());
        assertSame(InfinoQueryTranslator.Scoring.NONE, t.unscored().scoring());
        assertEquals(t.where(), t.unscored().where());
        assertFalse(hits(t.unscored(), null, 10).contains("infino_bonus"));
    }

    /**
     * A request sorted by _score ascending reads the least sums first when
     * no text clause scores; with one, whose BM25 ranks only its best hits,
     * it is unscored. A descending _score sort keeps the greatest first.
     */
    public void testAnAscendingScoreSortReadsTheLeastSumsFirst() {
        org.opensearch.search.builder.SearchSourceBuilder source = new org.opensearch.search.builder.SearchSourceBuilder();
        assertFalse(InfinoSearch.sortsByScoreAscending(source));
        assertFalse(InfinoSearch.sortsByScoreAscending(new org.opensearch.search.builder.SearchSourceBuilder().sort(new org.opensearch.search.sort.ScoreSortBuilder())));
        assertFalse(InfinoSearch.sortsByScoreAscending(new org.opensearch.search.builder.SearchSourceBuilder().sort("_doc").sort(new org.opensearch.search.sort.ScoreSortBuilder().order(org.opensearch.search.sort.SortOrder.ASC))));
        assertTrue(InfinoSearch.sortsByScoreAscending(new org.opensearch.search.builder.SearchSourceBuilder().sort(new org.opensearch.search.sort.ScoreSortBuilder().order(org.opensearch.search.sort.SortOrder.ASC))));

        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.rangeQuery("status").gte(500));
        Translation t = translate(b);
        assertTrue(hits(t, null, 10).endsWith(") AS infino_scored ORDER BY score DESC, infino_row ASC LIMIT 10"));
        assertTrue(t.ascending().scoring().ascending());
        assertEquals(t.scoring().bonuses(), t.ascending().scoring().bonuses());
        String sql = hits(t.ascending(), null, 10);
        assertTrue(sql, sql.endsWith(") AS infino_scored ORDER BY score ASC, infino_row ASC LIMIT 10"));

        Translation text = translate(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("level", "error")));
        assertNotNull(text.scoring().text());
        assertSame(InfinoQueryTranslator.Scoring.NONE, text.ascending().scoring());
    }

    /** The plan of a translated query, with no sort, collapse, post_filter or search_after. */
    private static InfinoSearch.Plan plan(Translation t) {
        return new InfinoSearch.Plan(TABLE, columns(), t, java.util.List.of(), null, null, null, null, java.util.List.of(), InfinoAccess.NONE, NOW);
    }

    /**
     * A short page is its own total only where no ranked window narrows it:
     * an optional text clause ranks its matches in one, so a filter keeping
     * a hit past the window would leave the page short of the total.
     */
    public void testAShortPageIsItsTotalOnlyWithoutARankedWindow() {
        assertTrue(InfinoSearch.shortPageIsTotal(plan(translate(QueryBuilders.termQuery("level", "error")))));
        BoolQueryBuilder unranked = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "error")).should(QueryBuilders.rangeQuery("status").gte(500));
        assertTrue(InfinoSearch.shortPageIsTotal(plan(translate(unranked))));
        assertFalse(InfinoSearch.shortPageIsTotal(plan(translate(QueryBuilders.matchQuery("message", "disk")))));
        BoolQueryBuilder optionalText = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.termQuery("level", "error"));
        Translation t = translate(optionalText);
        assertNull(t.principal());
        assertFalse(InfinoSearch.shortPageIsTotal(plan(t)));
    }

    /**
     * A page whose short read is its total counts no total beside it: a
     * short page answers with its rows and starts no count; a ranked page
     * still counts beside its rows.
     */
    public void testAPageCountsBesideOnlyWhenAShortPageCannotBeItsTotal() {
        InfinoSearch.Plan filtered = plan(translate(QueryBuilders.termQuery("level", "error")));
        assertFalse(InfinoSearch.countsBeside(filtered, true, true, 10, false));
        InfinoSearch.Plan ranked = plan(translate(QueryBuilders.matchQuery("message", "disk")));
        assertTrue(InfinoSearch.countsBeside(ranked, true, true, 10, false));
        assertFalse(InfinoSearch.countsBeside(ranked, true, true, 10, true));
        assertFalse(InfinoSearch.countsBeside(ranked, false, true, 10, false));
        assertFalse(InfinoSearch.countsBeside(ranked, true, false, 10, false));
        assertFalse(InfinoSearch.countsBeside(ranked, true, true, 0, false));
    }

    // ---- nested ----

    private static final String KIBANA = "os_kibana_0";

    /** A saved-objects table: references are a nested field, flattened to a column (and a list column) per member. */
    private static Map<String, Column> savedObjectColumns() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("source", new Column("source", "str", false, false));
        cols.put("type", new Column("type", "str", false, false));
        cols.put("namespace", new Column("namespace", "str", false, false));
        cols.put("namespaces", new Column("namespaces", "str", false, false));
        cols.put("title", new Column("title", "str", true, false));
        cols.put("references.name", new Column("references.name", "str", false, false));
        cols.put("references.type", new Column("references.type", "str", false, false));
        cols.put("references.id", new Column("references.id", "str", false, false));
        cols.put("references.weight", new Column("references.weight", "i64", false, false));
        cols.put("references.note", new Column("references.note", "str", true, false));
        cols.put("references.name[]", Column.list("references.name[]", "str"));
        cols.put("references.type[]", Column.list("references.type[]", "str"));
        cols.put("references.id[]", Column.list("references.id[]", "str"));
        cols.put("references.weight[]", Column.list("references.weight[]", "i64"));
        return cols;
    }

    /** Saved objects by id; s2 holds the id and the type has_reference asks for, but in different entries. */
    private static final Map<String, String> SAVED_OBJECTS = savedObjects();

    private static Map<String, String> savedObjects() {
        Map<String, String> docs = new LinkedHashMap<>();
        docs.put("s1", "{\"type\":\"dashboard\",\"references\":[{\"name\":\"panel_0\",\"type\":\"visualization\",\"id\":\"mig-header\",\"weight\":1},{\"name\":\"panel_1\",\"type\":\"visualization\",\"id\":\"other\",\"weight\":5}]}");
        docs.put("s2", "{\"type\":\"dashboard\",\"references\":[{\"name\":\"panel_0\",\"type\":\"index-pattern\",\"id\":\"mig-header\",\"weight\":2},{\"name\":\"panel_1\",\"type\":\"visualization\",\"id\":\"x\",\"weight\":2}]}");
        docs.put("s3", "{\"type\":\"dashboard\",\"references\":[{\"name\":\"panel_0\",\"type\":\"visualization\",\"id\":\"mig-header\",\"weight\":9}]}");
        docs.put("s4", "{\"type\":\"visualization\",\"references\":{\"name\":\"panel_0\",\"type\":\"visualization\",\"id\":\"mig-header\",\"weight\":\"3.7\"}}");
        docs.put("s6", "{\"type\":\"dashboard\",\"references\":[]}");
        docs.put("s7", "{\"type\":\"dashboard\",\"references\":[{\"name\":\"panel_0\",\"type\":\"visualization\",\"id\":\"second\",\"weight\":4},{\"name\":\"panel_1\",\"type\":\"visualization\",\"id\":\"other\",\"weight\":6}]}");
        return docs;
    }

    /**
     * Reads the candidates a nested query asks for: every saved object with a reference, whatever
     * else the narrowing asks, so the entry check alone decides; {@code whole}, every one given.
     */
    private static final class Rows implements Function<String, List<Map<String, Object>>> {
        final java.util.List<String> statements = new ArrayList<>();
        final Map<String, String> docs;
        final boolean whole;

        Rows(Map<String, String> docs) {
            this(docs, false);
        }

        Rows(Map<String, String> docs, boolean whole) {
            this.docs = docs;
            this.whole = whole;
        }

        @Override
        public java.util.List<Map<String, Object>> apply(String sql) {
            statements.add(sql);
            java.util.List<Map<String, Object>> out = new ArrayList<>();
            for (Map.Entry<String, String> doc : docs.entrySet()) {
                if (!whole && (doc.getValue().contains("\"references\":[]") || !doc.getValue().contains("\"references\""))) {
                    continue;
                }
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("osid", doc.getKey());
                row.put("source", doc.getValue());
                out.add(row);
            }
            return out;
        }
    }

    private static Translation translateSaved(QueryBuilder qb, Rows rows) {
        return InfinoQueryTranslator.translate(qb, savedObjectColumns(), KIBANA, NOW, rows);
    }

    /** Dashboards' has_reference clause: a nested query on references, the id and the type on one entry. */
    private static org.opensearch.index.query.NestedQueryBuilder hasReference(String type, String id) {
        return QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.boolQuery().must(QueryBuilders.termQuery("references.id", id)).must(QueryBuilders.termQuery("references.type", type)),
            org.apache.lucene.search.join.ScoreMode.Avg
        );
    }

    /**
     * The query Dashboards 3.9 sends for a saved-objects find with has_reference (the
     * relationships of a visualization, or a dashboard's panels): the nested clause beside
     * the type and namespace filters, as the node received it.
     */
    public void testHasReferenceMatchesWithinOneEntry() {
        BoolQueryBuilder typeAndNamespace = QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("type", "dashboard"))
            .mustNot(QueryBuilders.existsQuery("namespaces"))
            .should(QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("namespace")))
            .minimumShouldMatch(1);
        BoolQueryBuilder find = QueryBuilders.boolQuery()
            .filter(QueryBuilders.boolQuery().must(hasReference("visualization", "mig-header")).should(typeAndNamespace).minimumShouldMatch(1));
        Rows rows = new Rows(SAVED_OBJECTS);
        Translation t = translateSaved(find, rows);
        assertNotNull("the has_reference query is served", t);
        assertEquals("\"os_kibana_0\"", t.from());
        // s2 has mig-header and a visualization, in different entries: not a match. s4's one reference is an object, not an array.
        assertEquals(
            "((osid IN ('s1', 's3', 's4') AND ((\"type\" = 'dashboard' AND ((NOT COALESCE((\"namespace\" IS NOT NULL), FALSE)))"
                + " AND NOT COALESCE((\"namespaces\" IS NOT NULL), FALSE)))))",
            t.where()
        );
        // The columns narrow the candidates to documents holding both values anywhere under references.
        assertEquals(1, rows.statements.size());
        assertEquals(
            "SELECT osid, source FROM \"os_kibana_0\" WHERE ((\"references.name\" IS NOT NULL OR \"references.type\" IS NOT NULL OR \"references.id\" IS NOT NULL"
                + " OR \"references.weight\" IS NOT NULL OR \"references.note\" IS NOT NULL OR \"references.name[]\" IS NOT NULL OR \"references.type[]\" IS NOT NULL"
                + " OR \"references.id[]\" IS NOT NULL OR \"references.weight[]\" IS NOT NULL) AND (((\"references.id[]\" IS NULL AND \"references.id\" = 'mig-header')"
                + " OR array_has(\"references.id[]\", 'mig-header'))"
                + " AND ((\"references.type[]\" IS NULL AND \"references.type\" = 'visualization') OR array_has(\"references.type[]\", 'visualization')))) LIMIT "
                + (InfinoQueryTranslator.NESTED_CANDIDATES_MAX + 1),
            rows.statements.get(0)
        );
    }

    /** has_reference_operator OR and AND over several references: a should or a must of nested clauses, each on an entry of its own. */
    public void testSeveralReferencesAnyOrAll() {
        BoolQueryBuilder any = QueryBuilders.boolQuery()
            .should(hasReference("visualization", "mig-header"))
            .should(hasReference("visualization", "second"))
            .minimumShouldMatch(1);
        assertEquals("((osid IN ('s1', 's3', 's4') OR osid IN ('s7')))", translateSaved(any, new Rows(SAVED_OBJECTS)).where());
        BoolQueryBuilder all = QueryBuilders.boolQuery().must(hasReference("visualization", "mig-header")).must(hasReference("visualization", "other"));
        assertEquals("(osid IN ('s1', 's3', 's4') AND osid IN ('s1', 's7'))", translateSaved(all, new Rows(SAVED_OBJECTS)).where());
        // No entry is a dashboard: nothing, with no rows read past the narrowing.
        assertEquals("1=0", translateSaved(hasReference("dashboard", "mig-header"), new Rows(SAVED_OBJECTS)).where());
    }

    /** Negation, ranges, terms, exists and match within one entry, a long read as the field indexes it. */
    public void testEntryClauses() {
        // A visualization other than mig-header weighing at least 2: s1's "other" (5), s2's "x" (2), s7's two.
        QueryBuilder q = QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.boolQuery()
                .filter(QueryBuilders.termQuery("references.type", "visualization"))
                .filter(QueryBuilders.rangeQuery("references.weight").gte(2))
                .mustNot(QueryBuilders.termQuery("references.id", "mig-header")),
            org.apache.lucene.search.join.ScoreMode.None
        );
        Rows rows = new Rows(SAVED_OBJECTS);
        assertEquals("osid IN ('s1', 's2', 's7')", translateSaved(q, rows).where());
        // The negation narrows nothing: the candidates are those with a visualization and a weight past 2 anywhere.
        assertFalse(rows.statements.get(0), rows.statements.get(0).contains("COALESCE"));
        // s4's weight "3.7" is a long field's 3.
        q = QueryBuilders.nestedQuery("references", QueryBuilders.termQuery("references.weight", 3), org.apache.lucene.search.join.ScoreMode.None);
        assertEquals("osid IN ('s4')", translateSaved(q, new Rows(SAVED_OBJECTS)).where());
        q = QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.boolQuery().must(QueryBuilders.termsQuery("references.id", "x", "second")).must(QueryBuilders.matchQuery("references.name", "panel_0")),
            org.apache.lucene.search.join.ScoreMode.None
        );
        assertEquals("osid IN ('s7')", translateSaved(q, new Rows(SAVED_OBJECTS)).where());
        q = QueryBuilders.nestedQuery("references", QueryBuilders.existsQuery("references.weight"), org.apache.lucene.search.join.ScoreMode.None);
        assertEquals("osid IN ('s1', 's2', 's3', 's4', 's7')", translateSaved(q, new Rows(SAVED_OBJECTS)).where());
        // A field outside the path is no field of an entry, as in stock's nested documents.
        q = QueryBuilders.nestedQuery("references", QueryBuilders.termQuery("type", "dashboard"), org.apache.lucene.search.join.ScoreMode.None);
        assertEquals("1=0", translateSaved(q, new Rows(SAVED_OBJECTS)).where());
        // A path with no field under it is unmapped: nothing.
        q = QueryBuilders.nestedQuery("missing", QueryBuilders.termQuery("missing.id", "a"), org.apache.lucene.search.join.ScoreMode.None);
        Rows none = new Rows(SAVED_OBJECTS);
        assertEquals("1=0", translateSaved(q, none).where());
        assertTrue(none.statements.isEmpty());
    }

    /** What the entry check cannot read is refused with the clause named, never answered over the flattened values. */
    public void testUnservableNestedShapesAreRefused() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translateSaved(
                QueryBuilders.nestedQuery("references", QueryBuilders.wildcardQuery("references.id", "mig-*"), org.apache.lucene.search.join.ScoreMode.None),
                new Rows(SAVED_OBJECTS)
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("[wildcard] inside the nested query on [references] is not served"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> translateSaved(
                QueryBuilders.nestedQuery("references", QueryBuilders.matchQuery("references.note", "disk"), org.apache.lucene.search.join.ScoreMode.None),
                new Rows(SAVED_OBJECTS)
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("[match] on the text field [references.note] inside the nested query on [references]"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> translateSaved(
                hasReference("visualization", "mig-header").innerHit(new org.opensearch.index.query.InnerHitBuilder()),
                new Rows(SAVED_OBJECTS)
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("inner_hits on the nested query on [references] is not served"));
        // Past the candidate cap: refused rather than read whole.
        Map<String, String> many = new LinkedHashMap<>();
        for (int i = 0; i <= InfinoQueryTranslator.NESTED_CANDIDATES_MAX; i++) {
            many.put("d" + i, SAVED_OBJECTS.get("s3"));
        }
        e = expectThrows(IllegalArgumentException.class, () -> translateSaved(hasReference("visualization", "mig-header"), new Rows(many)));
        assertTrue(e.getMessage(), e.getMessage().contains("documents to check entry by entry"));
        // A candidate whose source holds no entries cannot be checked.
        e = expectThrows(
            IllegalArgumentException.class,
            () -> translateSaved(hasReference("visualization", "mig-header"), new Rows(Map.of("s9", "{\"type\":\"dashboard\"}"), true))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("document [s9] has values under [references] its source does not hold"));
    }

    // ---- nested at depth ----

    /** Orders whose items are nested and whose items' tags are nested inside them, flattened to a column per member. */
    private static Map<String, Column> orderColumns() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("source", new Column("source", "str", false, false));
        cols.put("items.sku", new Column("items.sku", "str", false, false));
        cols.put("items.tags.name", new Column("items.tags.name", "str", false, false));
        cols.put("items.tags.color", new Column("items.tags.color", "str", false, false));
        cols.put("items.sku[]", Column.list("items.sku[]", "str"));
        cols.put("items.tags.name[]", Column.list("items.tags.name[]", "str"));
        cols.put("items.tags.color[]", Column.list("items.tags.color[]", "str"));
        return cols;
    }

    /**
     * o1's item a has a tag named size that is red. o2's item a has a size tag and a red tag, but not one
     * tag that is both. o3 has the red size tag, but on item b, not on item a.
     */
    private static Map<String, String> orders() {
        Map<String, String> docs = new LinkedHashMap<>();
        docs.put("o1", "{\"items\":[{\"sku\":\"a\",\"tags\":[{\"name\":\"size\",\"color\":\"red\"},{\"name\":\"fit\",\"color\":\"blue\"}]}]}");
        docs.put("o2", "{\"items\":[{\"sku\":\"a\",\"tags\":[{\"name\":\"size\",\"color\":\"blue\"},{\"name\":\"fit\",\"color\":\"red\"}]}]}");
        docs.put("o3", "{\"items\":[{\"sku\":\"a\",\"tags\":[{\"name\":\"fit\",\"color\":\"blue\"}]},{\"sku\":\"b\",\"tags\":[{\"name\":\"size\",\"color\":\"red\"}]}]}");
        return docs;
    }

    private static org.opensearch.index.query.NestedQueryBuilder redSizeTag() {
        return QueryBuilders.nestedQuery(
            "items.tags",
            QueryBuilders.boolQuery()
                .must(QueryBuilders.termQuery("items.tags.name", "size"))
                .must(QueryBuilders.termQuery("items.tags.color", "red")),
            org.apache.lucene.search.join.ScoreMode.None
        );
    }

    /**
     * A nested query inside a nested query holds every clause on one inner entry, and that entry inside the
     * one outer entry its siblings hold on: not a name and a color from two tags (o2), nor an inner match
     * on an item the outer clause does not hold on (o3).
     */
    public void testNestedUnderNestedMatchesOneEntryAtEachLevel() {
        QueryBuilder q = QueryBuilders.nestedQuery("items", redSizeTag(), ScoreMode.None);
        assertEquals("osid IN ('o1', 'o3')", InfinoQueryTranslator.translate(q, orderColumns(), "os_orders_0", NOW, new Rows(orders(), true)).where());
        q = QueryBuilders.nestedQuery(
            "items",
            QueryBuilders.boolQuery().must(QueryBuilders.termQuery("items.sku", "a")).must(redSizeTag()),
            org.apache.lucene.search.join.ScoreMode.None
        );
        assertEquals("osid IN ('o1')", InfinoQueryTranslator.translate(q, orderColumns(), "os_orders_0", NOW, new Rows(orders(), true)).where());
        // A must_not of the inner nested query holds on every item without a red size tag: o1's has one, o2's does not, o3's item a does not.
        q = QueryBuilders.nestedQuery(
            "items",
            QueryBuilders.boolQuery().must(QueryBuilders.termQuery("items.sku", "a")).mustNot(redSizeTag()),
            org.apache.lucene.search.join.ScoreMode.None
        );
        assertEquals("osid IN ('o2', 'o3')", InfinoQueryTranslator.translate(q, orderColumns(), "os_orders_0", NOW, new Rows(orders(), true)).where());
    }

    /**
     * A path three levels deep is read through objects, arrays and dotted keys alike, an entry at a time:
     * p2 has the rel and the href asked for in two links, and p3 writes its parent as a dotted key.
     */
    public void testNestedPathSeveralLevelsDeep() {
        Map<String, Column> cols = new LinkedHashMap<>();
        cols.put("osid", new Column("osid", "str", false, false));
        cols.put("source", new Column("source", "str", false, false));
        cols.put("site.meta.links.rel", new Column("site.meta.links.rel", "str", false, false));
        cols.put("site.meta.links.href", new Column("site.meta.links.href", "str", false, false));
        cols.put("site.meta.links.rel[]", Column.list("site.meta.links.rel[]", "str"));
        cols.put("site.meta.links.href[]", Column.list("site.meta.links.href[]", "str"));
        Map<String, String> docs = new LinkedHashMap<>();
        docs.put("p1", "{\"site\":{\"meta\":{\"links\":[{\"rel\":\"next\",\"href\":\"a\"},{\"rel\":\"prev\",\"href\":\"b\"}]}}}");
        docs.put("p2", "{\"site\":{\"meta\":{\"links\":[{\"rel\":\"next\",\"href\":\"b\"},{\"rel\":\"prev\",\"href\":\"a\"}]}}}");
        docs.put("p3", "{\"site.meta\":{\"links\":[{\"rel\":\"next\",\"href\":\"a\"}]}}");
        QueryBuilder q = QueryBuilders.nestedQuery(
            "site.meta.links",
            QueryBuilders.boolQuery()
                .must(QueryBuilders.termQuery("site.meta.links.rel", "next"))
                .must(QueryBuilders.termQuery("site.meta.links.href", "a")),
            org.apache.lucene.search.join.ScoreMode.None
        );
        assertEquals("osid IN ('p1', 'p3')", InfinoQueryTranslator.translate(q, cols, "os_pages_0", NOW, new Rows(docs, true)).where());
    }

    /**
     * A nested clause scores its documents by their matching entries, read by
     * its score_mode: has_reference's pair of terms scores 2.0 on the entry
     * that holds both, and a sum over the entries adds each one's. Read once,
     * though the clause both filters and scores.
     */
    public void testANestedClauseScoresItsEntries() {
        Rows rows = new Rows(SAVED_OBJECTS);
        BoolQueryBuilder b = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("title", "panels")).should(hasReference("visualization", "mig-header"));
        Translation t = translateSaved(b, rows);
        assertEquals(1, rows.statements.size());
        assertEquals(new InfinoQueryTranslator.TextClause("title", "panels", "or"), t.scoring().text());
        assertEquals(1, t.scoring().bonuses().size());
        assertEquals("CASE WHEN osid IN ('s1', 's3', 's4') THEN 2.0 ELSE 0.0 END", t.scoring().bonuses().get(0).expr());

        org.opensearch.index.query.NestedQueryBuilder visualizations = QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.termQuery("references.type", "visualization"),
            org.apache.lucene.search.join.ScoreMode.Total
        );
        t = translateSaved(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("title", "panels")).must(visualizations), new Rows(SAVED_OBJECTS));
        assertEquals(
            "CASE WHEN osid IN ('s2', 's3', 's4') THEN 1.0 WHEN osid IN ('s1', 's7') THEN 2.0 ELSE 0.0 END",
            t.scoring().bonuses().get(0).expr()
        );
        // score_mode none: the clause filters and scores nothing.
        visualizations = QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.termQuery("references.type", "visualization"),
            org.apache.lucene.search.join.ScoreMode.None
        );
        t = translateSaved(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("title", "panels")).must(visualizations), new Rows(SAVED_OBJECTS));
        assertSame(InfinoQueryTranslator.Scoring.NONE, t.scoring());
    }

    public void testANestedBoolMinimumShouldMatchAsStockResolvesIt() {
        // More should clauses asked for than an entry holds matches no entry: the count is not cut to the clause count.
        QueryBuilder over = QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.boolQuery()
                .should(QueryBuilders.termQuery("references.type", "visualization"))
                .should(QueryBuilders.termQuery("references.name", "panel_0"))
                .minimumShouldMatch("3"),
            ScoreMode.Total
        );
        assertEquals("1=0", translateSaved(over, new Rows(SAVED_OBJECTS)).where());
        // With no must or filter clause, one should clause is still needed when the value resolves to none.
        QueryBuilder zero = QueryBuilders.nestedQuery(
            "references",
            QueryBuilders.boolQuery()
                .should(QueryBuilders.termQuery("references.id", "mig-header"))
                .minimumShouldMatch("0"),
            ScoreMode.Total
        );
        assertEquals("osid IN ('s1', 's2', 's3', 's4')", translateSaved(zero, new Rows(SAVED_OBJECTS)).where());
    }

    /** Every document has an _id, _index, _seq_no and _version; _routing is the routed ones, kept by a shard-mode table only. */
    public void testExistsOnAMetadataField() {
        for (String field : new String[] { "_id", "_index", "_seq_no", "_version" }) {
            assertEquals("1=1", translate(QueryBuilders.existsQuery(field)).where());
        }
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.existsQuery("_routing")));
        assertEquals("[infino] exists on [_routing] is not served: the table keeps no routing values", e.getMessage());
        Map<String, Column> routed = new LinkedHashMap<>(columns());
        routed.put("osrouting", new Column("osrouting", "str", false, false));
        assertEquals("\"osrouting\" IS NOT NULL", InfinoQueryTranslator.translate(QueryBuilders.existsQuery("_routing"), routed, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).where());
        // _source cannot be searched, as stock says.
        QueryShardException source = expectThrows(QueryShardException.class, () -> translate(QueryBuilders.existsQuery("_source")));
        assertEquals("The _source field is not searchable", source.getMessage());
    }

    /** A match_phrase_prefix's pattern over {@code words} on a column, as the translator writes it. */
    private static String phrasePrefixLike(String column, String... words) {
        String first = "(?i:" + words[0].replace(".", "\\.") + ")";
        return "(regexp_like(" + column + ", '" + first.replace("'", "''") + "') AND regexp_like(" + column + ", '"
            + InfinoQueryTranslator.phrasePrefixPattern(List.of(words)).replace("'", "''") + "'))";
    }

    /**
     * A match_phrase_prefix on a text column: one word is the prefix of a word; several are the
     * leading words as a phrase and the whole run as a pattern, the last word open.
     */
    public void testMatchPhrasePrefixOnATextColumn() {
        // One word, as the start of a token; the standard tokenizer drops the punctuation.
        assertEquals(phrasePrefixLike("\"message\"", "dis"), translate(QueryBuilders.matchPhrasePrefixQuery("message", "dis")).where());
        assertEquals(phrasePrefixLike("\"message\"", "logs"), translate(QueryBuilders.matchPhrasePrefixQuery("message", "logs-")).where());
        // Slop over one word changes nothing, as in stock.
        assertEquals(phrasePrefixLike("\"message\"", "Dis"), translate(QueryBuilders.matchPhrasePrefixQuery("message", "Dis").slop(2)).where());
        Translation t = translate(QueryBuilders.matchPhrasePrefixQuery("message", "disk fu"));
        assertEquals(
            "(osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"disk\"', 'and')) AND " + phrasePrefixLike("\"message\"", "disk", "fu") + ")",
            t.where()
        );
        // It is never the clause the hits rank by: stock scores the words the last one expands to.
        assertNull(t.principal());
        assertTrue(t.scoring().unrankable());
        t = translate(QueryBuilders.matchPhrasePrefixQuery("message", "node 3 dis"));
        assertEquals(
            "(osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"node 3\"', 'and')) AND " + phrasePrefixLike("\"message\"", "node", "3", "dis") + ")",
            t.where()
        );
        // An underscore stays inside a word, to both analyzers and to the pattern.
        assertEquals(phrasePrefixLike("\"message\"", "sample_da"), translate(QueryBuilders.matchPhrasePrefixQuery("message", "sample_da")).where());
        assertEquals(
            "(osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"web_traffic\"', 'and')) AND "
                + phrasePrefixLike("\"message\"", "web_traffic", "sam")
                + ")",
            translate(QueryBuilders.matchPhrasePrefixQuery("message", "web_traffic sam")).where()
        );
        // A word UAX #29 joins with a dot, an apostrophe or a colon is one word, as Dashboards sends
        // `filebeat-7.10` for a search of `filebeat-7.10*`.
        assertEquals(
            "(osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"filebeat\"', 'and')) AND " + phrasePrefixLike("\"message\"", "filebeat", "7.10") + ")",
            translate(QueryBuilders.matchPhrasePrefixQuery("message", "filebeat-7.10")).where()
        );
        assertEquals(phrasePrefixLike("\"message\"", "nginx.access"), translate(QueryBuilders.matchPhrasePrefixQuery("message", "nginx.access")).where());
        assertEquals(
            "(osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"O''Reilly\"', 'and')) AND " + phrasePrefixLike("\"message\"", "O'Reilly", "bo") + ")",
            translate(QueryBuilders.matchPhrasePrefixQuery("message", "O'Reilly bo")).where()
        );
        assertTrue(InfinoQueryTranslator.phrasePrefixPattern(List.of("filebeat", "7.10")).endsWith("(?i:7\\.10)"));
        // Only the words ignore case, and no class spans every word character: the engine compiles
        // the pattern for each batch of rows, and such a class costs several times the rest.
        String pattern = InfinoQueryTranslator.phrasePrefixPattern(List.of("my", "dash"));
        assertFalse(pattern, pattern.contains("\\w") || pattern.contains("\\p{Alphabetic}") || pattern.startsWith("(?i)"));
        // No word: zero_terms_query decides, none by default.
        assertEquals("1=0", translate(QueryBuilders.matchPhrasePrefixQuery("message", "-- !")).where());
        assertEquals(
            "1=1",
            translate(QueryBuilders.matchPhrasePrefixQuery("message", "").zeroTermsQuery(ZeroTermsQuery.ALL)).where()
        );
        // An unmapped field matches nothing; the standard analyzer named is the one read anyway.
        assertEquals("1=0", translate(QueryBuilders.matchPhrasePrefixQuery("nope", "dis")).where());
        assertEquals(phrasePrefixLike("\"message\"", "dis"), translate(QueryBuilders.matchPhrasePrefixQuery("message", "dis").analyzer("standard")).where());
        // Inside a bool should beside a simple_query_string, as Dashboards' saved-object search sends it.
        t = translate(
            QueryBuilders.boolQuery()
                .should(QueryBuilders.simpleQueryStringQuery("disk*").field("message"))
                .should(QueryBuilders.matchPhrasePrefixQuery("message", "disk"))
        );
        assertNotNull(t);
        assertTrue(t.where(), t.where().contains(phrasePrefixLike("\"message\"", "disk")));
    }

    /** Over several words, the run is a pattern on each of a field's values, so the words never span two of them. */
    public void testMatchPhrasePrefixReadsEachValueOfAList() {
        Map<String, Column> cols = columns();
        cols.put("message[]", Column.list("message[]", "str"));
        String where = InfinoQueryTranslator.translate(QueryBuilders.matchPhrasePrefixQuery("message", "disk fu"), cols, TABLE, NOW).where();
        assertTrue(where, where.startsWith("(osid IN (SELECT osid FROM token_match('os_logs_0', 'message', '\"disk\"', 'and')) AND ((\"message[]\" IS NULL AND (regexp_like(\"message\", "));
        assertTrue(where, where.contains("unnest("));
        // One word cannot span two values joined by a space.
        assertEquals(
            phrasePrefixLike("\"message\"", "dis"),
            InfinoQueryTranslator.translate(QueryBuilders.matchPhrasePrefixQuery("message", "dis"), cols, TABLE, NOW).where()
        );
    }

    /** Random texts the pattern is checked on: letters, digits, the joiners, an underscore, spaces, a dash, emoji and a flag. */
    private static final String[] EXACT_PIECES = {
        "a", "b", "d", "a", "b", "1", "0", "1", ".", "'", ":", ",", ";", "_", " ", " ", "-", "·", "’", "😀", "🇮🇳" };

    /** Pieces UAX #29 joins to a word though a pattern reads them otherwise: there the table may only miss a hit, never add one. */
    private static final String[] LOOSE_PIECES = { "­", "‍", "漢", "é", "́", "ไ" };

    /** How many random texts each run of the pattern check reads. */
    private static final int PATTERN_TEXTS = 3000;

    /** The longest random text, in pieces. */
    private static final int PATTERN_TEXT_PIECES = 12;

    /** The most words a query of the pattern check has. */
    private static final int PATTERN_QUERY_WORDS = 3;

    /**
     * The pattern finds the words where Lucene's standard tokenizer makes them adjacent tokens, the
     * last one the start of a token, as stock's match_phrase_prefix reads a value: checked against
     * the tokenizer itself on the cases a reviewer named and on random texts. Over letters, digits,
     * the joiners, an underscore, emoji and a flag the two agree on every text; with a character
     * UAX #29 reads through, or a letter of another script, the pattern never finds a hit stock does not.
     */
    public void testMatchPhrasePrefixPatternFindsWordsAsTheStandardTokenizerDoes() {
        String[][] named = {
            { "my.dashboard", "dash", "false" },
            { "my.dashboard", "my.dash", "true" },
            { "filebeat-7.10.2", "10", "false" },
            { "filebeat-7.10.2", "filebeat-7.10", "true" },
            { "filebeat-7.100", "filebeat-7.10", "true" },
            { "o'reilly", "reilly", "false" },
            { "o’reilly books", "o’rei", "true" },
            { "nginx.access.log", "access", "false" },
            { "nginx.access.log", "nginx.acc", "true" },
            { "my notes on my.dashboard", "my dash", "false" },
            { "my.  dashboard", "my dash", "true" },
            { "dash 🇮🇳 board", "dash bo", "false" },
            { "dash 😀 board", "dash bo", "false" },
            { "dash 🇮🇳 board", "board", "true" },
            { "my _ dashboard", "my dash", "true" },
            { "my__dash", "my dash", "false" },
            { "my_ dash", "my dash", "false" },
            { "1,000 dashboards", "000", "false" },
            { "10:30 dash", "30 da", "true" },
            { "x.10 report", "x.10", "true" },
            { "a·dash", "dash", "false" },
            { "my:dashboard", "dash", "false" } };
        for (String[] c : named) {
            List<String> words = InfinoQueryTranslator.standardWords(c[1]);
            assertEquals(c[0] + " / " + c[1], Boolean.parseBoolean(c[2]), stockPhrasePrefix(c[0], words));
            assertEquals(c[0] + " / " + c[1], Boolean.parseBoolean(c[2]), patternFinds(words, c[0]));
        }
        for (int i = 0; i < PATTERN_TEXTS; i++) {
            boolean loose = rarely();
            String text = randomText(loose);
            List<String> tokens = InfinoQueryTranslator.standardWords(text);
            List<String> query;
            if (tokens.isEmpty() || randomBoolean()) {
                query = InfinoQueryTranslator.standardWords(randomText(false));
            } else {
                // Some of the text's own words, the last cut short, so a hit is likely.
                int from = randomIntBetween(0, tokens.size() - 1);
                int to = randomIntBetween(from + 1, Math.min(tokens.size(), from + PATTERN_QUERY_WORDS));
                List<String> picked = new ArrayList<>(tokens.subList(from, to));
                String last = picked.get(picked.size() - 1);
                picked.set(picked.size() - 1, last.substring(0, randomIntBetween(1, last.length())));
                query = InfinoQueryTranslator.standardWords(String.join(" ", picked));
            }
            if (query.isEmpty() || query.stream().anyMatch(w -> InfinoQueryTranslator.phrasePrefixWord(w) == false)) {
                continue;
            }
            boolean stock = stockPhrasePrefix(text, query);
            boolean table = patternFinds(query, text);
            String what = "text [" + text + "] tokens " + tokens + " query " + query;
            if (loose) {
                assertFalse("extra hit: " + what, table && stock == false);
            } else {
                assertEquals(what, stock, table);
            }
        }
    }

    /** A random text of {@link #EXACT_PIECES}, or with {@link #LOOSE_PIECES} among them when {@code loose}. */
    private static String randomText(boolean loose) {
        StringBuilder out = new StringBuilder();
        int pieces = randomIntBetween(1, PATTERN_TEXT_PIECES);
        for (int i = 0; i < pieces; i++) {
            out.append(loose && randomBoolean() ? randomFrom(LOOSE_PIECES) : randomFrom(EXACT_PIECES));
        }
        return out.toString();
    }

    /** Whether stock's match_phrase_prefix matches {@code text}: the words adjacent tokens of it, in order, the last a token's start. */
    private static boolean stockPhrasePrefix(String text, List<String> words) {
        List<String> tokens = InfinoQueryTranslator.standardWords(text);
        int n = words.size();
        for (int i = 0; i + n <= tokens.size(); i++) {
            boolean match = true;
            for (int j = 0; j < n && match; j++) {
                String token = tokens.get(i + j).toLowerCase(Locale.ROOT);
                String word = words.get(j).toLowerCase(Locale.ROOT);
                match = j == n - 1 ? token.startsWith(word) : token.equals(word);
            }
            if (match) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the translator's pattern for {@code words} finds a match in {@code text}, read by
     * Java's regular expressions as the engine reads it: Unicode classes and word boundaries, and
     * Unicode case where the pattern ignores case. Java names the emoji property with an
     * {@code Is} before it.
     */
    private static boolean patternFinds(List<String> words, String text) {
        String regex = InfinoQueryTranslator.phrasePrefixPattern(words).replace("\\p{Extended_Pictographic}", "\\p{IsExtended_Pictographic}");
        return Pattern.compile(regex, Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS).matcher(text).find();
    }

    /** What stock refuses (a field that is not a text one) or the table would read otherwise is refused, never answered. */
    public void testMatchPhrasePrefixRefusals() {
        for (String field : new String[] { "level", "message.keyword", "status" }) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchPhrasePrefixQuery(field, "err")));
            assertEquals("Can only use phrase prefix queries on text fields - not on [" + field + "]", e.getMessage());
        }
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.matchPhrasePrefixQuery("message", "disk fu").slop(1))
        );
        assertEquals("[infino] match_phrase_prefix with slop over several words is not served: the token index finds the words adjacent only", e.getMessage());
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchPhrasePrefixQuery("message", "disk").analyzer("whitespace")));
        assertEquals(
            "[infino] match_phrase_prefix with analyzer [whitespace] is not served: the table reads the query's words with the standard analyzer",
            e.getMessage()
        );
        for (String word : new String[] { "café", "漢", "a­b" }) {
            e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchPhrasePrefixQuery("message", word)));
            assertEquals(
                "[infino] match_phrase_prefix on [message] is not served for the word ["
                    + word
                    + "]: only words of ASCII letters and digits, with _ . ' : , ; inside, are read as stock reads them",
                e.getMessage()
            );
        }
        // Inside a bool it is refused as well, not left out.
        expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.boolQuery().should(QueryBuilders.matchPhrasePrefixQuery("level", "e")).should(QueryBuilders.termQuery("level", "x")))
        );
    }

    /** A multi_match whose last term is a prefix is refused, as match_bool_prefix is, never answered as a plain match. */
    public void testPrefixMultiMatchIsRefused() {
        for (MultiMatchQueryBuilder.Type type : new MultiMatchQueryBuilder.Type[] { MultiMatchQueryBuilder.Type.BOOL_PREFIX, MultiMatchQueryBuilder.Type.PHRASE_PREFIX }) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> translate(QueryBuilders.boolQuery().should(QueryBuilders.multiMatchQuery("disk fu", "message").type(type)))
            );
            assertEquals("[infino] multi_match of type [" + type.parseField().getPreferredName() + "] is not served", e.getMessage());
        }
        assertNotNull(translate(QueryBuilders.multiMatchQuery("disk full", "message").type(MultiMatchQueryBuilder.Type.BEST_FIELDS)));
    }

    /** case_insensitive compares a string field's values lowercased; on a field that is not a string it is refused. */
    public void testCaseInsensitiveQueriesOnAStringField() {
        assertEquals("lower(\"level\") = lower('ErRor')", translate(QueryBuilders.termQuery("level", "ErRor").caseInsensitive(true)).where());
        assertEquals("lower(\"level\") LIKE lower('Er%')", translate(QueryBuilders.prefixQuery("level", "Er").caseInsensitive(true)).where());
        assertEquals("lower(\"level\") LIKE lower('E_r%')", translate(QueryBuilders.wildcardQuery("level", "E?r*").caseInsensitive(true)).where());
        assertEquals("regexp_like(\"level\", '^(?:Er.*)$', 'i')", translate(QueryBuilders.regexpQuery("level", "Er.*").caseInsensitive(true)).where());
        assertEquals("regexp_like(\"level\", '^(?:Er.*)$')", translate(QueryBuilders.regexpQuery("level", "Er.*")).where());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.termQuery("status", "5").caseInsensitive(true))
        );
        assertEquals("[infino] a case_insensitive term on [status], which is not a string field, is not served", e.getMessage());
    }

    /** A backslash in a wildcard escapes the character after it: {@code \*} is a star, not any run. */
    public void testAnEscapedWildcardCharacterIsLiteral() {
        assertEquals("\"level\" LIKE '*'", translate(QueryBuilders.wildcardQuery("level", "\\*")).where());
        assertEquals("\"level\" LIKE '\\\\*'", translate(QueryBuilders.wildcardQuery("level", "\\\\\\*")).where());
        assertEquals("\"level\" LIKE 'a\\%%'", translate(QueryBuilders.wildcardQuery("level", "a%*")).where());
        assertEquals("a?b%", InfinoQueryTranslator.escapedWildcardToLike("a\\?b*"));
    }

    /** A plan of {@code t} under {@code sorts} and {@code searchAfter} (null for none). */
    private static InfinoSearch.Plan sortedPlan(Translation t, java.util.List<InfinoSearch.SortSpec> sorts, Object[] searchAfter) {
        return new InfinoSearch.Plan(TABLE, columns(), t, sorts, null, null, null, searchAfter, java.util.List.of(), InfinoAccess.NONE, NOW);
    }

    /** {@code _score} beside a field sort is a sort of its own, in its place; alone, or beside {@code _doc}, it orders nothing. */
    public void testAScoreBesideAFieldIsASort() {
        java.util.List<org.opensearch.search.sort.SortBuilder<?>> mixed = java.util.List.of(
            new org.opensearch.search.sort.ScoreSortBuilder(),
            org.opensearch.search.sort.SortBuilders.fieldSort("status")
        );
        java.util.List<InfinoSearch.SortSpec> sorts = InfinoSearch.sorts(mixed, columns(), java.util.Set.of(), NOW, true);
        assertEquals(2, sorts.size());
        assertTrue(sorts.get(0).isScore());
        assertTrue(sorts.get(0).desc());
        assertTrue(sorts.get(0).noneMissing());
        assertEquals("status", sorts.get(1).name());
        // Where no hit carries its score among its sort values, the score is no sort.
        assertEquals(java.util.List.of("status"), InfinoSearch.sorts(mixed, columns(), NOW).stream().map(InfinoSearch.SortSpec::name).toList());
        assertTrue(InfinoSearch.sorts(java.util.List.of(new org.opensearch.search.sort.ScoreSortBuilder()), columns(), java.util.Set.of(), NOW, true).isEmpty());
        assertTrue(
            InfinoSearch.sorts(
                java.util.List.of(new org.opensearch.search.sort.ScoreSortBuilder(), org.opensearch.search.sort.SortBuilders.fieldSort("_doc")),
                columns(),
                java.util.Set.of(),
                NOW,
                true
            ).isEmpty()
        );
        // The score orders no column: the plain sorted statement leaves it out.
        assertEquals(java.util.List.of("\"status\" ASC NULLS LAST"), InfinoSearch.orderBy(sorts));
    }

    /** Each hit hands out a sort value for {@code _score} beside a field, as stock's does, and none for it alone. */
    public void testTheScoreBesideAFieldIsAHandedOutSortValue() {
        org.opensearch.search.builder.SearchSourceBuilder source = new org.opensearch.search.builder.SearchSourceBuilder();
        assertEquals(0, InfinoSearch.requestedSortValues(source.sort(new org.opensearch.search.sort.ScoreSortBuilder())));
        assertEquals(0, InfinoSearch.requestedSortValues(source.sort("_doc")));
        assertEquals(2, InfinoSearch.requestedSortValues(new org.opensearch.search.builder.SearchSourceBuilder().sort(new org.opensearch.search.sort.ScoreSortBuilder()).sort("status")));
        assertEquals(2, InfinoSearch.requestedSortValues(new org.opensearch.search.builder.SearchSourceBuilder().sort("status").sort(new org.opensearch.search.sort.ScoreSortBuilder())));
        // A scroll's later pages keep the score beside the field, and whether the hits carry their scores.
        org.opensearch.search.builder.SearchSourceBuilder scroll = InfinoSearch.scrollSource(
            new org.opensearch.search.builder.SearchSourceBuilder().sort(new org.opensearch.search.sort.ScoreSortBuilder()).sort("status").trackScores(true)
        );
        assertEquals(2, scroll.sorts().size());
        assertTrue(scroll.sorts().get(0) instanceof org.opensearch.search.sort.ScoreSortBuilder);
        assertTrue(scroll.trackScores());
    }

    /**
     * A scored query sorted by the score then a field ranks a window of
     * candidates by its score and orders them by the score, then the field,
     * then the id; each hit carries the score, and the least score a cut
     * window holds.
     */
    public void testAScoredQuerySortedByScoreThenFieldIsRanked() {
        java.util.List<InfinoSearch.SortSpec> sorts = java.util.List.of(
            InfinoSearch.SortSpec.score(true),
            InfinoSearch.SortSpec.of(columns().get("status"), false),
            InfinoSearch.SortSpec.rowId()
        );
        InfinoSearch.Plan plan = sortedPlan(translate(QueryBuilders.matchQuery("message", "disk")), sorts, null);
        assertTrue(plan.ranksByScore());
        String sql = InfinoSearch.hitStatement(plan, 10, false);
        assertTrue(sql, sql.startsWith("SELECT osid, \"status\", \"_id\", score, MAX(infino_band_floor) OVER () AS infino_floor FROM ("));
        assertTrue(sql, sql.contains(", 10000, 'or')"));
        assertTrue(sql, sql.contains(", 0 AS infino_band"));
        assertTrue(sql, sql.contains("COUNT(*) OVER (PARTITION BY infino_band) >= 10000"));
        assertTrue(sql, sql.endsWith(" ORDER BY score DESC, \"status\" ASC NULLS LAST, \"_id\" ASC NULLS LAST LIMIT 10"));
        // The source is read by id once the page is chosen.
        assertFalse(sql, sql.startsWith("SELECT osid, source"));
        String wide = InfinoSearch.hitStatement(plan, 10, false, InfinoSearch.Keyset.WHOLE, 50_000);
        assertTrue(wide, wide.contains(", 50000, 'or')"));
        assertTrue(wide, wide.contains(">= 50000"));
    }

    /** A query whose hits all score alike, sorted by the score beside a field, is ordered by the field alone. */
    public void testAnUnscoredQuerySortedByScoreAndFieldIsOrderedByTheField() {
        java.util.List<InfinoSearch.SortSpec> sorts = java.util.List.of(
            InfinoSearch.SortSpec.score(true),
            InfinoSearch.SortSpec.of(columns().get("status"), false),
            InfinoSearch.SortSpec.rowId()
        );
        InfinoSearch.Plan plan = sortedPlan(translate(QueryBuilders.matchAllQuery()), sorts, null);
        assertFalse(plan.ranksByScore());
        String sql = InfinoSearch.hitStatement(plan, 10, false);
        assertFalse(sql, sql.contains("score"));
        assertTrue(sql, sql.endsWith(" ORDER BY \"status\" ASC NULLS LAST, \"_id\" ASC NULLS LAST LIMIT 10"));
    }

    /**
     * Resuming past a score every hit shares: no hit is past it in the sort's
     * direction unless the value is beyond the constant, and every hit ties
     * with it where it is the constant.
     */
    public void testASearchAfterTheConstantScoreComparesItWithTheConstant() {
        float constant = InfinoSearch.constantScore(0);
        java.util.List<InfinoSearch.SortSpec> asc = java.util.List.of(
            InfinoSearch.SortSpec.score(false),
            InfinoSearch.SortSpec.of(columns().get("status"), false),
            InfinoSearch.SortSpec.rowId()
        );
        String sql = InfinoSearch.hitStatement(sortedPlan(translate(QueryBuilders.matchAllQuery()), asc, new Object[] { constant, 200, "5" }), 10, false);
        assertTrue(sql, sql.contains("((1=0) OR (1=1 AND (\"status\" > 200 OR \"status\" IS NULL))"));
        java.util.List<InfinoSearch.SortSpec> desc = java.util.List.of(
            InfinoSearch.SortSpec.score(true),
            InfinoSearch.SortSpec.of(columns().get("status"), false),
            InfinoSearch.SortSpec.rowId()
        );
        sql = InfinoSearch.hitStatement(sortedPlan(translate(QueryBuilders.matchAllQuery()), desc, new Object[] { constant + 1, 200, "5" }), 10, false);
        assertTrue(sql, sql.contains("((1=1) OR (1=0 AND "));
    }

    public void testEveryRowSortedOnAColumnIsTheEnginesSortedSearch() {
        java.util.List<InfinoSearch.SortSpec> byStatus = java.util.List.of(
            InfinoSearch.SortSpec.of(columns().get("status"), true),
            InfinoSearch.SortSpec.rowId()
        );
        assertTrue(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.matchAllQuery(), byStatus, null, null)));
        assertTrue(
            InfinoSearch.indexSorted(
                sortedPlan(
                    QueryBuilders.matchAllQuery(),
                    java.util.List.of(InfinoSearch.SortSpec.of(columns().get("@timestamp"), false), InfinoSearch.SortSpec.rowId()),
                    null,
                    null
                )
            )
        );
        // A predicate or a post_filter narrows the rows: the hit statement.
        assertFalse(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.termQuery("level", "error"), byStatus, null, null)));
        assertFalse(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.matchAllQuery(), byStatus, "\"level\" = 'error'", null)));
        // So does a text query, a page after given sort values, and a sort on the row id alone.
        assertFalse(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.matchQuery("message", "error"), byStatus, null, null)));
        assertFalse(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.matchAllQuery(), byStatus, null, new Object[] { 404, "7" })));
        assertFalse(
            InfinoSearch.indexSorted(
                sortedPlan(QueryBuilders.matchAllQuery(), java.util.List.of(InfinoSearch.SortSpec.rowId()), null, null)
            )
        );
        // missing: _first puts the rows without a value first, which the engine's sorted search does not.
        java.util.List<InfinoSearch.SortSpec> missingFirst = java.util.List.of(
            InfinoSearch.SortSpec.of(columns().get("status"), true).withMissing("_first", NOW),
            InfinoSearch.SortSpec.rowId()
        );
        assertFalse(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.matchAllQuery(), missingFirst, null, null)));
        // A missing value standing in for the rows without one sorts on an expression: the hit statement.
        java.util.List<InfinoSearch.SortSpec> standIn = java.util.List.of(
            InfinoSearch.SortSpec.of(columns().get("status"), true).withMissing(0, NOW),
            InfinoSearch.SortSpec.rowId()
        );
        assertFalse(InfinoSearch.indexSorted(sortedPlan(QueryBuilders.matchAllQuery(), standIn, null, null)));
    }

    public void testRowsAPredicateKeepsSortedOnAColumnAreTheEnginesFilteredSortedSearch() {
        java.util.List<InfinoSearch.SortSpec> byStatus = java.util.List.of(
            InfinoSearch.SortSpec.of(columns().get("status"), true),
            InfinoSearch.SortSpec.rowId()
        );
        // A predicate or a post_filter on the table: the engine walks the range index and checks it.
        assertTrue(InfinoSearch.indexSortedWhere(sortedPlan(QueryBuilders.termQuery("level", "error"), byStatus, null, null)));
        assertTrue(InfinoSearch.indexSortedWhere(sortedPlan(QueryBuilders.matchAllQuery(), byStatus, "\"level\" = 'error'", null)));
        // Every row sorted with missing: _first: the engine answers when no row lacks the value.
        java.util.List<InfinoSearch.SortSpec> missingFirst = java.util.List.of(
            InfinoSearch.SortSpec.of(columns().get("status"), true).withMissing("_first", NOW),
            InfinoSearch.SortSpec.rowId()
        );
        assertTrue(InfinoSearch.indexSortedWhere(sortedPlan(QueryBuilders.matchAllQuery(), missingFirst, null, null)));
        // Every row with missing last is the unfiltered sorted search; a page after given sort values
        // and a sort on an expression take the hit statement.
        assertFalse(InfinoSearch.indexSortedWhere(sortedPlan(QueryBuilders.matchAllQuery(), byStatus, null, null)));
        assertFalse(
            InfinoSearch.indexSortedWhere(sortedPlan(QueryBuilders.termQuery("level", "error"), byStatus, null, new Object[] { 404, "7" }))
        );
        java.util.List<InfinoSearch.SortSpec> standIn = java.util.List.of(
            InfinoSearch.SortSpec.of(columns().get("status"), true).withMissing(0, NOW),
            InfinoSearch.SortSpec.rowId()
        );
        assertFalse(InfinoSearch.indexSortedWhere(sortedPlan(QueryBuilders.termQuery("level", "error"), standIn, null, null)));
    }

    /** A plan over {@code query} sorted by {@code sorts}, with {@code postWhere} and continuing after {@code after}. */
    private static InfinoSearch.Plan sortedPlan(
        QueryBuilder query,
        java.util.List<InfinoSearch.SortSpec> sorts,
        String postWhere,
        Object[] after
    ) {
        return new InfinoSearch.Plan(
            TABLE,
            columns(),
            translate(query),
            sorts,
            null,
            postWhere,
            null,
            after,
            java.util.List.of(),
            InfinoAccess.NONE,
            NOW
        );
    }

    /** The plan of an unsorted page for {@code t}, over {@code cols}. */
    private static InfinoSearch.Plan unsortedPlan(Translation t, Map<String, Column> cols) {
        return new InfinoSearch.Plan(TABLE, cols, t, List.of(), null, null, null, null, List.of(), InfinoAccess.NONE, NOW);
    }

    private static List<InfinoQueryTranslator.TextClause> clause(String column, String query) {
        return List.of(new InfinoQueryTranslator.TextClause(column, query, "or"));
    }

    public void testEveryMatchClauseOfABoolScores() {
        // Stock sums a bool's scoring clauses: two matches on one field each add their BM25.
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        // On one field the two are one engine search, which requires both and sums their BM25.
        BoolQueryBuilder same = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("message", "full"));
        Translation t = InfinoQueryTranslator.translate(same, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(new InfinoQueryTranslator.TextClause("message", "+disk +full", "or"), t.ranked());
        assertNull(t.scoring().across());
        assertEquals(InfinoQueryTranslator.ALL, t.where());
        assertFalse(hits(t, null, 10), hits(t, null, 10).contains("text_match"));

        // On different fields each clause scores its own column.
        BoolQueryBuilder apart = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("title", "full"));
        Translation a = InfinoQueryTranslator.translate(apart, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(List.of(clause("message", "disk"), clause("title", "full")), a.scoring().across().clauses());
        assertTrue(
            hits(a, null, 10),
            hits(a, null, 10).contains(
                "'[{\"query\":\"disk\",\"fields\":[\"message\"]},{\"query\":\"full\",\"fields\":[\"title\"]}]', 10, 'or')"
                    + " WHERE (text_match(\"message\", 'disk', 'or')) AND ((1=1 AND text_match(\"title\", 'full', 'or')))"
            )
        );

        // A clause repeated scores twice, as stock sums each.
        BoolQueryBuilder twice = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("message", "disk"));
        assertEquals(
            new InfinoQueryTranslator.TextClause("message", "+disk +disk", "or"),
            InfinoQueryTranslator.translate(twice, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).ranked()
        );

        // An all-words clause scores in or: its own predicate, still all-words, keeps only the rows with every word.
        BoolQueryBuilder all = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .must(QueryBuilders.matchQuery("title", "full error").operator(Operator.AND));
        Translation al = InfinoQueryTranslator.translate(all, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(List.of(clause("message", "disk"), clause("title", "full error")), al.scoring().across().clauses());
        assertTrue(hits(al, null, 10), hits(al, null, 10).contains("AND ((1=1 AND text_match(\"title\", 'full error', 'and')))"));

        // An optional match scores where it matches; only the principal keeps the rows.
        BoolQueryBuilder optional = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("title", "full"));
        Translation o = InfinoQueryTranslator.translate(optional, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(List.of(clause("message", "disk"), clause("title", "full")), o.scoring().across().clauses());
        String optionalHits = hits(o, null, 10);
        assertTrue(optionalHits, optionalHits.contains("10, 'or') WHERE (text_match(\"message\", 'disk', 'or')) AND "));
        assertFalse(optionalHits, optionalHits.contains("text_match(\"title\""));

        // A must range adds its constant and filters the ranking.
        BoolQueryBuilder ranged = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .must(QueryBuilders.matchQuery("message", "full"))
            .must(QueryBuilders.rangeQuery("status").gte(500));
        Translation r = InfinoQueryTranslator.translate(ranged, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(1.0, r.scoring().offset(), 0);
        assertEquals(2, r.scoring().across().clauses().size());
        assertTrue(hits(r, null, 10), hits(r, null, 10).contains("(\"status\" >= 500)"));
    }

    public void testMatchClausesScoredOtherwiseLeaveThePrincipalRanking() {
        // A clause the sum would score otherwise than stock leaves the principal's BM25 the score, as before.
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        for (BoolQueryBuilder b : List.of(
            // A phrase, which the summed search does not read.
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchPhraseQuery("title", "full error")),
            // A boost, which the summed search does not weigh.
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("title", "full").boost(2f)),
            // A minimum_should_match, which the summed search does not apply.
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("title", "full error").minimumShouldMatch("2")),
            // An optional all-words clause, which scores only where every word is.
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "disk"))
                .should(QueryBuilders.matchQuery("title", "full error").operator(Operator.AND)),
            // An optional term, a constant the summed search does not add.
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "disk"))
                .must(QueryBuilders.matchQuery("title", "full"))
                .should(QueryBuilders.termQuery("level", "error")),
            // A must query string, which is no one-column clause.
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.queryStringQuery("full").field("title")),
            // A boosted inner bool, which weighs its clause's BM25.
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "disk"))
                .must(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("title", "full")).boost(3f)),
            // A boosted bool, which weighs the whole sum.
            QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("title", "full")).boost(2f)
        )) {
            Translation t = InfinoQueryTranslator.translate(b, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
            assertNull(b.toString(), t.scoring().across());
            assertEquals(b.toString(), new InfinoQueryTranslator.TextClause("message", "disk", "or"), t.ranked());
            assertFalse(b.toString(), InfinoSearch.ranksAcross(unsortedPlan(t, cols)));
        }
        // Two all-words clauses on one column join the principal, whose one search reads both.
        BoolQueryBuilder joined = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk").operator(Operator.AND))
            .must(QueryBuilders.matchQuery("message", "full").operator(Operator.AND));
        Translation j = InfinoQueryTranslator.translate(joined, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        assertEquals(new InfinoQueryTranslator.TextClause("message", "disk full", "and"), j.ranked());
        assertNull(j.scoring().across());
        // A match in filter context scores nothing: the principal ranks alone.
        BoolQueryBuilder filtered = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).filter(QueryBuilders.matchQuery("title", "full"));
        assertNull(InfinoQueryTranslator.translate(filtered, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).scoring().across());
        // A sorted page has no score to sum; an ascending score sort reads the hits unscored.
        BoolQueryBuilder same = QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("message", "disk")).must(QueryBuilders.matchQuery("message", "full"));
        Translation t = InfinoQueryTranslator.translate(same, cols, TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches);
        InfinoSearch.Plan sorted = new InfinoSearch.Plan(
            TABLE,
            cols,
            t,
            List.of(InfinoSearch.SortSpec.of(cols.get("status"), true)),
            null,
            null,
            null,
            null,
            List.of(),
            InfinoAccess.NONE,
            NOW
        );
        assertFalse(InfinoSearch.ranksAcross(sorted));
        assertNull(t.ascending().scoring().across());
    }

    private static Map<String, Column> typedColumns() {
        Map<String, Column> cols = columns();
        cols.put("f", new Column("f", "f64", false, false).typed(new InfinoNative.FieldType("float", 0)));
        cols.put("h", new Column("h", "f64", false, false).typed(new InfinoNative.FieldType("half_float", 0)));
        cols.put("s", new Column("s", "f64", false, false).typed(new InfinoNative.FieldType("scaled_float", 100)));
        cols.put("d", new Column("d", "f64", false, false));
        cols.put("ip", new Column("ip", "str", false, false).typed(new InfinoNative.FieldType("ip", 0)));
        return cols;
    }

    private static String typedWhere(QueryBuilder qb) {
        return InfinoQueryTranslator.translate(qb, typedColumns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches).where();
    }

    /** A half float's value, rounded to the nearest as the field keeps it. */
    private static double half(float v) {
        return (double) org.apache.lucene.sandbox.document.HalfFloatPoint.sortableShortToHalfFloat(
            org.apache.lucene.sandbox.document.HalfFloatPoint.halfFloatToSortableShort(v)
        );
    }

    /**
     * A float field keeps 0.3 as the 32-bit float nearest it, so a term compares that float and
     * a range's bounds are the first floats within it, as stock reads them; a double field's
     * number is its own.
     */
    public void testFloatLiteralsAreReadAtTheFieldsPrecision() {
        assertEquals("\"f\" = " + (double) 0.3f, typedWhere(QueryBuilders.termQuery("f", 0.3)));
        assertEquals("\"f\" = " + (double) 0.3f, typedWhere(QueryBuilders.termQuery("f", "0.3")));
        assertEquals("\"f\" IN (" + (double) 0.3f + ", 1.5)", typedWhere(QueryBuilders.termsQuery("f", List.of(0.3, 1.5))));
        assertEquals("(\"f\" >= " + (double) Math.nextUp(0.3f) + ")", typedWhere(QueryBuilders.rangeQuery("f").gt(0.3)));
        assertEquals("(\"f\" <= " + (double) 2.7f + ")", typedWhere(QueryBuilders.rangeQuery("f").lte(2.7)));
        assertEquals(
            "(\"f\" >= " + (double) 0.3f + " AND \"f\" <= " + (double) 0.3f + ")",
            typedWhere(QueryBuilders.rangeQuery("f").gte(0.3).lte(0.3))
        );
        assertEquals("(\"f\" <= " + (double) Math.nextDown(0.3f) + ")", typedWhere(QueryBuilders.rangeQuery("f").lt(0.3)));
        // Past the greatest float, nothing; below the least, every value.
        assertEquals("1=0", typedWhere(QueryBuilders.rangeQuery("f").gt(Float.MAX_VALUE)));
        assertEquals("(\"f\" >= 1)", typedWhere(QueryBuilders.rangeQuery("f").gte(1)));
        // A value the field cannot hold has no translation, as text on a double field has none.
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.termQuery("f", "1e39"), typedColumns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches));
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.termQuery("f", "abc"), typedColumns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches));
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.termQuery("d", "abc"), typedColumns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches));
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.rangeQuery("f").gte("abc"), typedColumns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches));
        assertNull(InfinoQueryTranslator.translate(QueryBuilders.rangeQuery("s").lt("abc"), typedColumns(), TABLE, NOW, InfinoQueryTranslatorTests::aRowMatches));
        // Text across a text and a float field reads the float field as it reads a double one: a
        // lenient query skips it, another is refused, as stock fails it.
        assertEquals(
            typedWhere(QueryBuilders.multiMatchQuery("disk", "message", "d").lenient(true)).replace("\"d\"", "\"f\""),
            typedWhere(QueryBuilders.multiMatchQuery("disk", "message", "f").lenient(true))
        );
        expectThrows(IllegalArgumentException.class, () -> typedWhere(QueryBuilders.multiMatchQuery("disk", "message", "f")));
        assertEquals("\"d\" = 0.3", typedWhere(QueryBuilders.termQuery("d", 0.3)));
        assertEquals("(\"d\" > 0.3)", typedWhere(QueryBuilders.rangeQuery("d").gt(0.3)));
    }

    /** A half_float field keeps the nearest 16-bit float: a term compares it, a range's bounds are the first halves within it. */
    public void testHalfFloatLiteralsAreReadAtTheFieldsPrecision() {
        assertEquals("\"h\" = " + half(0.3f), typedWhere(QueryBuilders.termQuery("h", 0.3)));
        // 0.3 is kept as its nearest half, which lies above 0.3: gte and gt 0.3 admit it, lte 0.3 does not.
        assertEquals("(\"h\" >= " + half(0.3f) + ")", typedWhere(QueryBuilders.rangeQuery("h").gte(0.3)));
        assertEquals("(\"h\" >= " + half(0.3f) + ")", typedWhere(QueryBuilders.rangeQuery("h").gt(0.3)));
        assertEquals(
            "(\"h\" <= " + (double) org.apache.lucene.sandbox.document.HalfFloatPoint.nextDown(0.3f) + ")",
            typedWhere(QueryBuilders.rangeQuery("h").lte(0.3))
        );
        // 1.5 is a half: gt 1.5 starts at the next one, lte 1.5 ends at it.
        assertEquals(
            "(\"h\" >= " + (double) org.apache.lucene.sandbox.document.HalfFloatPoint.nextUp(1.5f) + ")",
            typedWhere(QueryBuilders.rangeQuery("h").gt(1.5))
        );
        assertEquals("(\"h\" <= 1.5)", typedWhere(QueryBuilders.rangeQuery("h").lte(1.5)));
    }

    /** A scaled_float field keeps multiples of 1/scaling_factor: a term compares the rounded value, a range the first multiples within it. */
    public void testScaledFloatLiteralsAreReadAtTheFieldsPrecision() {
        assertEquals("\"s\" = 1.23", typedWhere(QueryBuilders.termQuery("s", 1.234)));
        assertEquals("\"s\" = 1.24", typedWhere(QueryBuilders.termQuery("s", 1.235)));
        assertEquals("(\"s\" >= 1.24)", typedWhere(QueryBuilders.rangeQuery("s").gt(1.234)));
        assertEquals("(\"s\" >= 1.24)", typedWhere(QueryBuilders.rangeQuery("s").gt(1.23)));
        assertEquals("(\"s\" >= 1.23)", typedWhere(QueryBuilders.rangeQuery("s").gte(1.23)));
        assertEquals("(\"s\" <= 1.24)", typedWhere(QueryBuilders.rangeQuery("s").lt(1.25)));
        // A bound is rounded to the nearest multiple first, so gte 1.234 admits the 1.23 that term 1.234 finds.
        assertEquals("(\"s\" >= 1.23)", typedWhere(QueryBuilders.rangeQuery("s").gte(1.234)));
        assertEquals("(\"s\" >= 1.24)", typedWhere(QueryBuilders.rangeQuery("s").gte(1.235)));
        assertEquals("(\"s\" <= 1.23)", typedWhere(QueryBuilders.rangeQuery("s").lte(1.234)));
        assertEquals("(\"s\" <= 1.26)", typedWhere(QueryBuilders.rangeQuery("s").lte(1.259)));
    }

    /** A CIDR block in a term on an ip field is the addresses it covers: an IPv4 block a prefix of their text, an IPv6 block a range of keys. */
    public void testCidrTermsOnAnIpField() {
        assertEquals("\"ip\" LIKE '10.%'", typedWhere(QueryBuilders.termQuery("ip", "10.0.0.0/8")));
        assertEquals("\"ip\" LIKE '10.%'", typedWhere(QueryBuilders.termQuery("ip", "10.9.8.7/8")));
        assertEquals("\"ip\" LIKE '192.168.%'", typedWhere(QueryBuilders.termQuery("ip", "192.168.0.0/16")));
        assertEquals("\"ip\" = '192.168.1.9'", typedWhere(QueryBuilders.termQuery("ip", "192.168.1.9/32")));
        assertEquals("\"ip\" NOT LIKE '%:%'", typedWhere(QueryBuilders.termQuery("ip", "0.0.0.0/0")));
        StringBuilder sixteen = new StringBuilder();
        for (int i = 0; i < 16; i++) {
            sixteen.append(i == 0 ? "" : "|").append(i);
        }
        assertEquals("regexp_like(\"ip\", '^10\\.(?:" + sixteen + ")\\.')", typedWhere(QueryBuilders.termQuery("ip", "10.1.2.3/12")));
        assertEquals(
            "regexp_like(\"ip\", '^192\\.168\\.1\\.(?:8|9|10|11)$')",
            typedWhere(QueryBuilders.termQuery("ip", "192.168.1.9/30"))
        );
        assertEquals(
            "(\"ip\" = '192.168.1.9' OR \"ip\" LIKE '10.%')",
            typedWhere(QueryBuilders.termsQuery("ip", List.of("10.0.0.0/8", "192.168.1.9")))
        );
        assertEquals("\"ip\" = '10.0.0.1'", typedWhere(QueryBuilders.termQuery("ip", "10.0.0.1")));
        String key = InfinoIp.key("\"ip\"");
        assertEquals(
            "(" + key + " BETWEEN '20010db8000000000000000000000000' AND '20010db8ffffffffffffffffffffffff')",
            typedWhere(QueryBuilders.termQuery("ip", "2001:db8::/32"))
        );
        // The host bits are ignored, and a block over the IPv4-mapped range covers IPv4 addresses.
        assertEquals(
            "(" + key + " BETWEEN '20010000000000000000000000000000' AND '2001ffffffffffffffffffffffffffff')",
            typedWhere(QueryBuilders.termQuery("ip", "2001:6f8::2/16"))
        );
        assertEquals(
            "(" + key + " BETWEEN '" + "0".repeat(32) + "' AND '00" + "f".repeat(30) + "')",
            typedWhere(QueryBuilders.termQuery("ip", "::/8"))
        );
        assertEquals(
            "(" + key + " BETWEEN '00000000000000000000000000000000' AND 'ffffffffffffffffffffffffffffffff')",
            typedWhere(QueryBuilders.termQuery("ip", "::/0"))
        );
        expectThrows(IllegalArgumentException.class, () -> typedWhere(QueryBuilders.termQuery("ip", "10.0.0.0/33")));
        // On a keyword field the text is the value.
        assertEquals("\"level\" = 'a/8'", typedWhere(QueryBuilders.termQuery("level", "a/8")));
    }

    /**
     * A range on an ip field compares each address's key, the hex of its
     * 16-byte form, not its text: as text, 1.0.179.100 sorts before
     * 1.0.6.192, and 100.0.0.0 lies between 10.0.0.0 and 10.255.255.255.
     */
    public void testARangeOnAnIpFieldComparesAddressKeys() {
        String key = InfinoIp.key("\"ip\"");
        assertEquals(
            "(" + key + " BETWEEN '00000000000000000000ffff0a000000' AND '00000000000000000000ffff0affffff')",
            typedWhere(QueryBuilders.rangeQuery("ip").gte("10.0.0.0").lte("10.255.255.255"))
        );
        // An exclusive bound is the next address inclusive, as stock reads it.
        assertEquals("(" + key + " >= '00000000000000000000ffff64000001')", typedWhere(QueryBuilders.rangeQuery("ip").gt("100.0.0.0")));
        assertEquals("(" + key + " <= '20010db8000000000000000000000000')", typedWhere(QueryBuilders.rangeQuery("ip").lt("2001:DB8::1")));
        // Past the greatest address, or before the least, there is none.
        assertEquals(InfinoQueryTranslator.NONE, typedWhere(QueryBuilders.rangeQuery("ip").gt("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")));
        assertEquals(InfinoQueryTranslator.NONE, typedWhere(QueryBuilders.rangeQuery("ip").lt("::")));
        // An IPv4-mapped bound is its IPv4 address.
        assertEquals(
            typedWhere(QueryBuilders.rangeQuery("ip").gte("10.0.0.0")),
            typedWhere(QueryBuilders.rangeQuery("ip").gte("::ffff:10.0.0.0"))
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> typedWhere(QueryBuilders.rangeQuery("ip").gte("10.0.0")));
        assertEquals("'10.0.0' is not an IP string literal.", e.getMessage());
    }

    /** An address's key and back: the hex of its 16-byte form, printed as stock prints it. */
    public void testAddressKeys() {
        assertEquals("00000000000000000000ffff01000692", InfinoIp.keyOf("1.0.6.146"));
        assertEquals(InfinoIp.keyOf("1.2.3.4"), InfinoIp.keyOf("::ffff:1.2.3.4"));
        assertEquals("00000000000000000000000000000001", InfinoIp.keyOf("::1"));
        assertEquals("1.2.3.4", InfinoIp.shown(InfinoIp.keyOf("::FFFF:1.2.3.4")));
        assertEquals("2001:db8::1", InfinoIp.shown(InfinoIp.keyOf("2001:0DB8:0000:0000:0000:0000:0000:0001")));
        assertEquals("2001:db8::1", InfinoIp.shownEncoded(InfinoIp.encoded("2001:db8::1")));
        assertTrue(InfinoIp.keyOf("1.0.6.192").compareTo(InfinoIp.keyOf("1.0.179.100")) < 0);
        assertTrue(InfinoIp.keyOf("255.255.255.255").compareTo(InfinoIp.keyOf("2001:db8::")) < 0);
        assertTrue(InfinoIp.keyOf("::1").compareTo(InfinoIp.keyOf("0.0.0.0")) < 0);
    }

    /**
     * A term, terms or match on an ip field compares the address, not its
     * text: any spelling becomes the one the column keeps the address in,
     * and text that is no address matches nothing.
     */
    public void testAnIpTermComparesTheAddress() {
        for (String spelling : List.of("2001:db8::2", "2001:db8:0:0:0:0:0:2", "2001:0DB8:0000:0000:0000:0000:0000:0002", "2001:DB8::0002")) {
            assertEquals(spelling, "\"ip\" = '2001:db8::2'", typedWhere(QueryBuilders.termQuery("ip", spelling)));
            assertEquals(spelling, "\"ip\" = '2001:db8::2'", typedWhere(QueryBuilders.matchQuery("ip", spelling)));
        }
        assertEquals("\"ip\" = '10.0.0.7'", typedWhere(QueryBuilders.termQuery("ip", "::ffff:10.0.0.7")));
        assertEquals("\"ip\" = '10.0.0.7'", typedWhere(QueryBuilders.termQuery("ip", "::ffff:a00:7")));
        assertEquals(
            "\"ip\" IN ('2001:db8::2', '10.0.0.7')",
            typedWhere(QueryBuilders.termsQuery("ip", List.of("2001:db8:0:0:0:0:0:2", "::ffff:10.0.0.7", "2001:db8::2")))
        );
        assertEquals("\"ip\" = '10.0.0.7'", typedWhere(QueryBuilders.termsQuery("ip", List.of("garbage", "10.0.0.7"))));
        assertEquals("1=0", typedWhere(QueryBuilders.termQuery("ip", "garbage")));
        assertEquals("1=0", typedWhere(QueryBuilders.termsQuery("ip", List.of("garbage"))));
    }

    /** The engine's search of {@code query} on the log table's message column, under {@code mode}: the FROM of a text clause read through it. */
    private static String messageSearch(String query, String mode) {
        return "token_match('os_logs_0', 'message', '" + query + "', '" + mode + "')";
    }

    /** The subquery a text clause other than the principal reads the message column's token index through. */
    private static String messageSubquery(String query, String mode) {
        return "osid IN (SELECT osid FROM " + messageSearch(query, mode) + ")";
    }

    /**
     * A match with fuzziness reads each word within the edits stock gives it,
     * as the engine's fuzzy term {@code word~N}: AUTO is no edit for a word of
     * one or two characters, one for three to five and two for a longer one;
     * {@code AUTO:low,high} moves those bounds; a number is that many edits.
     * A word within no edits is the word itself, and a fuzziness that asks no
     * edits of any word reads the match as it is without one.
     */
    public void testFuzzyMatchReadsEachWordWithinItsEdits() {
        Translation t = translate(QueryBuilders.matchQuery("message", "dsk").fuzziness(Fuzziness.AUTO));
        assertEquals("1=1", t.where());
        assertEquals(messageSearch("dsk~1", "or"), t.from());
        assertEquals("bm25_search('os_logs_0', 'message', 'dsk~1', 10, 'or')", t.rankedFrom(10));
        assertEquals(messageSearch("connexion~2", "or"), translate(QueryBuilders.matchQuery("message", "connexion").fuzziness(Fuzziness.AUTO)).from());
        assertEquals(
            messageSearch("ab dsk~1 connexion~2", "or"),
            translate(QueryBuilders.matchQuery("message", "ab dsk connexion").fuzziness(Fuzziness.AUTO)).from()
        );
        assertEquals(
            messageSearch("x abc~1 disks~2", "or"),
            translate(QueryBuilders.matchQuery("message", "x abc disks").fuzziness(Fuzziness.build("AUTO:2,4"))).from()
        );
        assertEquals(messageSearch("disk~1", "or"), translate(QueryBuilders.matchQuery("message", "disk").fuzziness(Fuzziness.ONE)).from());
        assertEquals(messageSearch("disks~2", "or"), translate(QueryBuilders.matchQuery("message", "disks").fuzziness(Fuzziness.TWO)).from());
        // AUTO asks no edit of a word of one or two characters, and 0 of any: the words as written.
        assertEquals(messageSearch("ab", "or"), translate(QueryBuilders.matchQuery("message", "ab").fuzziness(Fuzziness.AUTO)).from());
        assertEquals(
            translate(QueryBuilders.matchQuery("message", "disk")).where(),
            translate(QueryBuilders.matchQuery("message", "disk").fuzziness(Fuzziness.ZERO)).where()
        );
        assertEquals(translate(QueryBuilders.matchQuery("message", "disk")).from(), translate(QueryBuilders.matchQuery("message", "disk").fuzziness(Fuzziness.ZERO)).from());
        // A ~ in a match's text is no fuzzy term: disk~1 is the words disk and 1, as the analyzer reads it.
        assertEquals(messageSearch("disk 1", "or"), translate(QueryBuilders.matchQuery("message", "disk~1")).from());
        assertFalse(InfinoQueryTranslator.plainQuery("dsk~1"));
        assertTrue(InfinoQueryTranslator.plainQuery("disk 1"));
        // Beside another clause it is a subquery over the token index, not a text_match.
        String where = translate(QueryBuilders.boolQuery().must(QueryBuilders.termQuery("level", "error")).mustNot(QueryBuilders.matchQuery("message", "dsk").fuzziness(Fuzziness.AUTO))).where();
        assertTrue(where, where.contains("NOT COALESCE((" + messageSubquery("dsk~1", "or") + "), FALSE)"));
    }

    /**
     * Under operator and, all of several words one of which is fuzzy is no one
     * search the engine takes (a required fuzzy term beside another clause):
     * each word keeps its rows as a clause of its own, and a search for any of
     * them ranks the hits, which within those rows scores the sum of the
     * words' BM25, as stock sums them. One word alone is one search.
     */
    public void testFuzzyMatchUnderAndRequiresEachWord() {
        Translation t = translate(QueryBuilders.matchQuery("message", "quick brwn").operator(Operator.AND).fuzziness(Fuzziness.AUTO));
        assertEquals(messageSearch("quick~1 brwn~1", "or"), t.from());
        assertEquals("(" + messageSubquery("quick~1", "and") + " AND " + messageSubquery("brwn~1", "and") + ")", t.where());
        assertNull(t.scoring().refused());
        t = translate(QueryBuilders.matchQuery("message", "ab dsk").operator(Operator.AND).fuzziness(Fuzziness.AUTO));
        assertEquals(messageSearch("ab dsk~1", "or"), t.from());
        assertEquals("(text_match(\"message\", 'ab', 'and') AND " + messageSubquery("dsk~1", "and") + ")", t.where());
        t = translate(QueryBuilders.matchQuery("message", "dsk").operator(Operator.AND).fuzziness(Fuzziness.AUTO));
        assertEquals(messageSearch("dsk~1", "and"), t.from());
        assertEquals("1=1", t.where());
    }

    /**
     * A required match that joins the ranked one on the same column: where
     * either holds a fuzzy term, the principal becomes a search for any of
     * both clauses' words, which the engine takes, and each clause keeps its
     * rows. Beside a phrase a fuzzy term is never sent in one search (the
     * engine refuses one that expands to a word of the phrase), so the clause
     * is read apart, and a request read by its score is refused.
     */
    public void testFuzzyMatchMinimumShouldMatch() {
        // A count of every word is operator and; a count of one, or of a single word, changes nothing.
        Translation and = translate(QueryBuilders.matchQuery("message", "quick brwn").operator(Operator.AND).fuzziness(Fuzziness.AUTO));
        Translation every = translate(QueryBuilders.matchQuery("message", "quick brwn").fuzziness(Fuzziness.AUTO).minimumShouldMatch("2"));
        assertEquals(and.from(), every.from());
        assertEquals(and.where(), every.where());
        Translation or = translate(QueryBuilders.matchQuery("message", "quick brwn").fuzziness(Fuzziness.AUTO));
        assertEquals(or.where(), translate(QueryBuilders.matchQuery("message", "quick brwn").fuzziness(Fuzziness.AUTO).minimumShouldMatch("1")).where());
        // Stock counts each word's near terms as one clause; the table would count the words as written.
        for (QueryBuilder qb : List.<QueryBuilder>of(
            QueryBuilders.matchQuery("message", "quick brwn fox").fuzziness(Fuzziness.AUTO).minimumShouldMatch("2"),
            QueryBuilders.multiMatchQuery("quick brwn fox", "message").fuzziness(Fuzziness.AUTO).minimumShouldMatch("2")
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> translate(qb));
            assertTrue(e.getMessage(), e.getMessage().contains("minimum_should_match [2] with fuzziness is not served"));
        }
    }

    public void testFuzzyMatchJoiningTheRankedClause() {
        Translation t = translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchQuery("message", "disk").operator(Operator.AND))
                .must(QueryBuilders.matchQuery("message", "fan").operator(Operator.AND).fuzziness(Fuzziness.ONE))
        );
        assertEquals(messageSearch("disk fan~1", "or"), t.from());
        assertTrue(t.where(), t.where().contains("(text_match(\"message\", 'disk', 'and') AND " + messageSubquery("fan~1", "and") + ")"));
        assertNull(t.scoring().refused());
        t = translate(
            QueryBuilders.boolQuery()
                .must(QueryBuilders.matchPhraseQuery("message", "disk full"))
                .must(QueryBuilders.matchQuery("message", "fan").operator(Operator.AND).fuzziness(Fuzziness.ONE))
        );
        assertEquals(messageSearch("\"disk full\"", "and"), t.from());
        assertTrue(t.where(), t.where().contains(messageSubquery("fan~1", "and")));
        assertTrue(t.scoring().refused(), t.scoring().refused().contains("read by its score"));
        // The engine's limits, as the translator reads them.
        assertNull(InfinoQueryTranslator.unsearchable("disk dsk~1", "or"));
        assertNull(InfinoQueryTranslator.unsearchable("+dsk~1 -disk", "or"));
        assertNull(InfinoQueryTranslator.unsearchable("dsk~1", "and"));
        assertNotNull(InfinoQueryTranslator.unsearchable("+dsk~1 disk", "or"));
        assertNotNull(InfinoQueryTranslator.unsearchable("dsk~1 disk", "and"));
        assertNotNull(InfinoQueryTranslator.unsearchable("\"disk full\" dsk~1", "or"));
        assertNull(InfinoQueryTranslator.unsearchable("\"disk~1 full\"", "or"));
    }

    /**
     * What the engine's fuzzy terms do not read is refused, naming it: an
     * option other than stock's default (a prefix, a cap on the expansions
     * other than 50, no transpositions, a rewrite), and a field other than a
     * text one, where stock finds near terms of a keyword's whole value.
     */
    public void testFuzzyMatchRefusesWhatTheEngineDoesNotRead() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.matchQuery("message", "dsk").fuzziness(Fuzziness.AUTO).prefixLength(1))
        );
        assertEquals("[infino] match on [message] sets prefix_length [1], which is not served: the table's fuzzy terms require no common prefix", e.getMessage());
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("message", "dsk").fuzziness(Fuzziness.AUTO).maxExpansions(10)));
        assertTrue(e.getMessage(), e.getMessage().contains("sets max_expansions [10]"));
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("message", "dsk").fuzziness(Fuzziness.AUTO).fuzzyTranspositions(false)));
        assertTrue(e.getMessage(), e.getMessage().contains("sets fuzzy_transpositions [false]"));
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("message", "dsk").fuzziness(Fuzziness.AUTO).fuzzyRewrite("constant_score")));
        assertTrue(e.getMessage(), e.getMessage().contains("sets fuzzy_rewrite [constant_score]"));
        // The options change nothing where no word asks for an edit.
        assertEquals(messageSearch("ab", "or"), translate(QueryBuilders.matchQuery("message", "ab").fuzziness(Fuzziness.AUTO).prefixLength(1)).from());
        e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("level", "eror").fuzziness(Fuzziness.ONE)))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("match on [level] asks for fuzziness [1] on [level], a field that is not a text field"));
        // A number field cannot read a fuzzy term: refused, unless the match is lenient, where it adds nothing.
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("status", "500").fuzziness(Fuzziness.ONE)));
        assertEquals("1=0", translate(QueryBuilders.matchQuery("status", "500").fuzziness(Fuzziness.ONE).lenient(true)).where());
        // Stock fails it there within 0 edits too: AUTO on a one-character value, or a fuzziness of 0.
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("status", "5").fuzziness(Fuzziness.AUTO)));
        assertTrue(e.getMessage(), e.getMessage().contains("a field that is not a text field"));
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("status", "500").fuzziness(Fuzziness.ZERO)));
        assertEquals("1=0", translate(QueryBuilders.matchQuery("status", "5").fuzziness(Fuzziness.AUTO).lenient(true)).where());
    }

    /**
     * A word whose edits are at least half its length is refused: stock also
     * matches, scoring 0, a term as many edits away as the shorter of the two
     * is long ({@code dk} for {@code disk~2}), which the engine's fuzzy term
     * leaves out. AUTO never asks that many edits.
     */
    public void testFuzzyTermRefusesEditsReachingUnweightedTerms() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.matchQuery("message", "disk").fuzziness(Fuzziness.TWO))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("asks for fuzziness on [disk] within 2 edits, which is not served"));
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.matchQuery("message", "ab").fuzziness(Fuzziness.ONE)));
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("disk~2").defaultField("message")));
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("disk~2 fan").defaultField("message")));
        // simple_query_string's word~ is 2 edits.
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.simpleQueryStringQuery("dsk~").field("message")));
        assertEquals(messageSearch("disks~2", "or"), translate(QueryBuilders.simpleQueryStringQuery("disks~").field("message")).from());
        assertFalse(InfinoQueryTranslator.reachesUnweightedTerms("dsk", 1));
        assertFalse(InfinoQueryTranslator.reachesUnweightedTerms("disks", 2));
        assertTrue(InfinoQueryTranslator.reachesUnweightedTerms("disk", 2));
        assertTrue(InfinoQueryTranslator.reachesUnweightedTerms("ab", 1));
    }

    /** A multi_match with fuzziness reads each text field's words as a match does, any field matching; a keyword field is refused. */
    public void testFuzzyMultiMatch() {
        assertEquals(messageSearch("dsk~1", "or"), translate(QueryBuilders.multiMatchQuery("dsk", "message").fuzziness(Fuzziness.ONE)).from());
        Map<String, Column> cols = columns();
        cols.put("title", new Column("title", "str", true, false));
        Translation t = InfinoQueryTranslator.translate(
            QueryBuilders.multiMatchQuery("dsk", "message", "title").fuzziness(Fuzziness.AUTO),
            cols,
            TABLE,
            NOW,
            InfinoQueryTranslatorTests::aRowMatches
        );
        assertEquals("(" + messageSubquery("dsk~1", "or") + " OR osid IN (SELECT osid FROM token_match('os_logs_0', 'title', 'dsk~1', 'or')))", t.where());
        // One search ranks the fields by the best one, each reading the fuzzy term.
        assertNotNull(t.scoring().across());
        assertTrue(
            t.scoring().across().clauses().toString(),
            t.scoring().across().clauses().get(0).contains(new InfinoQueryTranslator.TextClause("title", "dsk~1", "or"))
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.multiMatchQuery("dsk", "message", "level").fuzziness(Fuzziness.ONE))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("on [level], a field that is not a text field"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> translate(QueryBuilders.multiMatchQuery("dsk", "message").type(MultiMatchQueryBuilder.Type.PHRASE).fuzziness(Fuzziness.ONE))
        );
        assertEquals("Fuzziness not allowed for type [phrase]", e.getMessage());
    }

    /**
     * A fuzzy query is the engine's fuzzy term on a text field, within the
     * edits its fuzziness gives the value, as a match with that fuzziness
     * reads one word. Stock reads the value as written, so a value the
     * field's analyzer would change (capitals, several words) is refused;
     * options the engine's fuzzy terms do not read are refused, naming them.
     */
    public void testFuzzyQuery() {
        Translation t = translate(QueryBuilders.fuzzyQuery("message", "dsk"));
        assertEquals("1=1", t.where());
        assertEquals(messageSearch("dsk~1", "or"), t.from());
        assertEquals(messageSearch("disks~2", "or"), translate(QueryBuilders.fuzzyQuery("message", "disks").fuzziness(Fuzziness.TWO)).from());
        // Within no edits it is the word itself.
        assertEquals(translate(QueryBuilders.matchQuery("message", "ab")).from(), translate(QueryBuilders.fuzzyQuery("message", "ab")).from());
        // On a keyword field it has no counterpart, not even within no edits; a field no document has matches nothing.
        assertNull(translate(QueryBuilders.fuzzyQuery("level", "er")));
        assertNull(translate(QueryBuilders.fuzzyQuery("level", "errr")));
        assertEquals("1=0", translate(QueryBuilders.fuzzyQuery("nope", "dsk")).where());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.fuzzyQuery("message", "Dsk")));
        assertEquals(
            "[infino] fuzzy on [message] for [Dsk] is not served: stock reads the value as written, and the table reads it as the field's analyzer does; a value that is one lowercase word is served",
            e.getMessage()
        );
        expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.fuzzyQuery("message", "disk full")));
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.fuzzyQuery("message", "dsk").boost(2f)));
        assertEquals("[infino] fuzzy on [message] sets boost [2.0], which is not served: the table's score does not weigh it", e.getMessage());
        // In filter and must_not it scores nothing, so the boost changes nothing; in should it would, and is refused.
        assertNotNull(translate(QueryBuilders.boolQuery().filter(QueryBuilders.fuzzyQuery("message", "dsk").boost(2f))));
        assertEquals(
            translate(QueryBuilders.boolQuery().mustNot(QueryBuilders.fuzzyQuery("message", "dsk"))).where(),
            translate(QueryBuilders.boolQuery().mustNot(QueryBuilders.fuzzyQuery("message", "dsk").boost(2f))).where()
        );
        BoolQueryBuilder boosted = QueryBuilders.boolQuery().should(QueryBuilders.fuzzyQuery("message", "dsk").boost(2f));
        assertNotNull(translate(QueryBuilders.boolQuery().mustNot(boosted)));
        expectThrows(IllegalArgumentException.class, () -> translate(boosted));
        // Beside text clauses read as one search too.
        BoolQueryBuilder joined = QueryBuilders.boolQuery()
            .must(QueryBuilders.matchQuery("message", "disk"))
            .mustNot(QueryBuilders.matchQuery("message", "full"))
            .mustNot(QueryBuilders.fuzzyQuery("message", "dsk").boost(2f));
        assertEquals(messageSearch("+disk -full", "or"), translate(joined).from());
        // With boost 0 it keeps its rows and scores 0 on each, as a match does, alone or in a should.
        Translation zero = translate(QueryBuilders.boolQuery().should(QueryBuilders.fuzzyQuery("message", "dsk").boost(0f)));
        assertEquals(translate(QueryBuilders.boolQuery().should(QueryBuilders.fuzzyQuery("message", "dsk"))).where(), zero.where());
        assertNull(zero.ranked());
        assertTrue(zero.scoring().zero());
        assertTrue(translate(QueryBuilders.fuzzyQuery("message", "dsk").boost(0f)).scoring().zero());
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.fuzzyQuery("message", "dsk").prefixLength(1)));
        assertEquals("[infino] fuzzy on [message] sets prefix_length [1], which is not served: the table's fuzzy terms require no common prefix", e.getMessage());
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.fuzzyQuery("message", "dsk").maxExpansions(10)));
        assertTrue(e.getMessage(), e.getMessage().contains("sets max_expansions [10], which is not served"));
    }

    /**
     * match_phrase with a slop is the engine's sloppy phrase: the quoted
     * words, {@code ~} and the slop, which the engine matches and scores as
     * stock's sloppy phrase. The mark after a closing quote is no fuzzy term.
     * On a keyword field a phrase is the value whatever its slop; on a text
     * field some documents give several values, a sloppy phrase is refused,
     * as the table cannot keep its words within one value.
     */
    public void testMatchPhraseSlop() {
        Translation t = translate(QueryBuilders.matchPhraseQuery("message", "failed order").slop(2));
        assertEquals("1=1", t.where());
        assertEquals(messageSearch("\"failed order\"~2", "and"), t.from());
        assertEquals(messageSearch("\"failed order\"", "and"), translate(QueryBuilders.matchPhraseQuery("message", "failed order")).from());
        assertEquals(messageSearch("\"failed order\"~10", "and"), translate(QueryBuilders.matchPhraseQuery("message", "failed order").slop(10)).from());
        assertFalse(InfinoQueryTranslator.fuzzyQuery("\"failed order\"~2"));
        assertTrue(InfinoQueryTranslator.fuzzyQuery("\"failed order\"~2 dsk~1"));
        assertEquals(
            messageSearch("\"failed order\"~3", "or"),
            translate(QueryBuilders.multiMatchQuery("failed order", "message").type(MultiMatchQueryBuilder.Type.PHRASE).slop(3)).from()
        );
        assertEquals("\"level\" = 'error'", translate(QueryBuilders.matchPhraseQuery("level", "error").slop(3)).where());
        Map<String, Column> cols = columns();
        cols.put("message[]", Column.list("message[]", "str"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoQueryTranslator.translate(QueryBuilders.matchPhraseQuery("message", "failed order").slop(2), cols, TABLE, NOW)
        );
        assertEquals(
            "[infino] a phrase with slop on [message] is not served: some documents give the field several values, and the table cannot keep a sloppy phrase's words within one of them",
            e.getMessage()
        );
        // One word is no phrase across values, slop or not.
        assertNotNull(InfinoQueryTranslator.translate(QueryBuilders.matchPhraseQuery("message", "failed").slop(2), cols, TABLE, NOW));
    }

    /**
     * A query string's phrase is read within its own {@code ~N}, or else
     * the query's {@code phrase_slop} ({@code ~} with no number too), on its
     * default fields, on a field it names and beside other clauses. A
     * simple_query_string has no {@code phrase_slop}: its {@code ~N} alone.
     */
    public void testQueryStringPhraseSlop() {
        assertEquals(messageSearch("\"failed order\"~2", "or"), slopped("\"failed order\"", 2).from());
        assertEquals(messageSearch("\"failed order\"~2", "or"), slopped("\"failed order\"~", 2).from());
        assertEquals(messageSearch("\"failed order\"~3", "or"), slopped("\"failed order\"~3", 2).from());
        assertEquals(messageSearch("\"failed order\"", "or"), slopped("\"failed order\"~0", 2).from());
        assertEquals(messageSearch("\"failed order\"", "or"), slopped("\"failed order\"", 0).from());
        assertEquals(messageSearch("+\"failed order\"~2 -disk", "or"), slopped("\"failed order\" AND NOT disk", 2).from());
        String named = slopped("message:\"failed order\" OR level:\"error\"", 2).where();
        assertTrue(named, named.contains(messageSubquery("\"failed order\"~2", "and")) && named.contains("\"level\" = 'error'"));
        assertEquals(
            messageSearch("\"failed order\"~2", "or"),
            translate(QueryBuilders.simpleQueryStringQuery("\"failed order\"~2").field("message")).from()
        );
        Map<String, Column> cols = columns();
        cols.put("message[]", Column.list("message[]", "str"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoQueryTranslator.translate(QueryBuilders.queryStringQuery("\"failed order\"").defaultField("message").phraseSlop(2), cols, TABLE, NOW)
        );
        assertTrue(e.getMessage(), e.getMessage().startsWith("[infino] a phrase with phrase_slop on [message] is not served"));
        e = expectThrows(IllegalArgumentException.class, () -> slopped("\"failed order\"", -1));
        assertEquals("Slop must be >= 0, got -1", e.getMessage());
        // Under these types stock reads unquoted words as a phrase within phrase_slop.
        for (MultiMatchQueryBuilder.Type type : List.of(MultiMatchQueryBuilder.Type.PHRASE, MultiMatchQueryBuilder.Type.PHRASE_PREFIX)) {
            e = expectThrows(
                IllegalArgumentException.class,
                () -> translate(QueryBuilders.queryStringQuery("failed order").defaultField("message").type(type).phraseSlop(2))
            );
            assertEquals("[infino] query_string with phrase_slop [2] and type phrase or phrase_prefix is not served", e.getMessage());
        }
    }

    /** Query string {@code query} on the message field, with {@code phrase_slop} {@code slop}. */
    private static Translation slopped(String query, int slop) {
        return translate(QueryBuilders.queryStringQuery(query).defaultField("message").phraseSlop(slop));
    }

    /**
     * A query string's {@code word~N} is the engine's fuzzy term within N
     * edits (at most 2), {@code word~} within the edits the query's own
     * fuzziness gives it (AUTO unless it sets another), and {@code word~0}
     * the word itself. Beside plain words it goes in one engine query.
     */
    public void testQueryStringFuzzyTerm() {
        Translation t = translate(QueryBuilders.queryStringQuery("dsk~1").defaultField("message"));
        assertEquals(messageSearch("dsk~1", "or"), t.from());
        assertEquals("1=1", t.where());
        assertEquals(messageSearch("dsk~1", "or"), translate(QueryBuilders.queryStringQuery("message:dsk~1")).from());
        assertEquals(messageSearch("dsk~1", "or"), translate(QueryBuilders.queryStringQuery("dsk~").defaultField("message")).from());
        assertEquals(messageSearch("connexion~2", "or"), translate(QueryBuilders.queryStringQuery("connexion~").defaultField("message")).from());
        assertEquals(messageSearch("connexion~2", "or"), translate(QueryBuilders.queryStringQuery("connexion~5").defaultField("message")).from());
        assertEquals(messageSearch("connexion~1", "or"), translate(QueryBuilders.queryStringQuery("connexion~").defaultField("message").fuzziness(Fuzziness.ONE)).from());
        assertEquals(messageSearch("ab", "or"), translate(QueryBuilders.queryStringQuery("ab~").defaultField("message")).from());
        assertEquals(messageSearch("disk", "or"), translate(QueryBuilders.queryStringQuery("disk~0").defaultField("message")).from());
        assertEquals(messageSearch("disk dsk~1", "or"), translate(QueryBuilders.queryStringQuery("disk dsk~1").defaultField("message")).from());
        assertEquals(messageSearch("dsk~1", "or"), translate(QueryBuilders.simpleQueryStringQuery("dsk~1").field("message")).from());
    }

    /**
     * A query string's required fuzzy term beside another clause is no one
     * search the engine takes: its clauses are read one by one. Under AND
     * they join the ranked clause as a match's do (a search for any of their
     * words ranks the hits); under OR, or beside a phrase, they cannot score
     * as stock sums them, and a request read by the score is refused.
     */
    public void testQueryStringFuzzyTermBesideOtherClauses() {
        Translation t = translate(QueryBuilders.queryStringQuery("disk dsk~1").defaultField("message").defaultOperator(Operator.AND));
        assertEquals(messageSearch("disk dsk~1", "or"), t.from());
        assertTrue(t.where(), t.where().contains("(text_match(\"message\", 'disk', 'and') AND " + messageSubquery("dsk~1", "and") + ")"));
        assertNull(t.scoring().refused());
        t = translate(QueryBuilders.queryStringQuery("+disk +dsk~1").defaultField("message"));
        assertEquals(messageSearch("disk", "or"), t.from());
        assertTrue(t.where(), t.where().contains(messageSubquery("dsk~1", "or")));
        assertTrue(t.scoring().refused(), t.scoring().refused().contains("read by its score is not served"));
        // Beside a phrase the fuzzy term is a search of its own, never one query with the phrase.
        t = translate(QueryBuilders.queryStringQuery("\"disk full\" dsk~1").defaultField("message"));
        assertTrue(t.where(), t.where().contains(messageSubquery("dsk~1", "or")));
        assertFalse(t.from() + t.where(), (t.from() + t.where()).contains("dsk~1 \"disk full\"") || (t.from() + t.where()).contains("\"disk full\" dsk~1"));
        assertTrue(t.scoring().refused(), t.scoring().refused().contains("read by its score is not served"));
    }

    /**
     * A query string's fuzzy term is refused where the engine cannot read it
     * as stock does: on a keyword field among the default fields (stock finds
     * near terms of its whole value), with an option other than stock's
     * default, or where the analyzer splits the term (stock reads
     * {@code disk-full~1} as one term).
     */
    public void testQueryStringFuzzyTermRefusals() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("dsk~1")));
        assertTrue(e.getMessage(), e.getMessage().contains("asks for fuzziness on [dsk]") && e.getMessage().contains("a field that is not a text field"));
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("dsk~1").defaultField("message").fuzzyPrefixLength(1)));
        assertEquals(
            "[infino] query_string [dsk~1] sets fuzzy_prefix_length [1], which is not served: the table's fuzzy terms require no common prefix",
            e.getMessage()
        );
        e = expectThrows(IllegalArgumentException.class, () -> translate(QueryBuilders.queryStringQuery("disk-full~1").defaultField("message")));
        assertTrue(e.getMessage(), e.getMessage().contains("makes it more than one word"));
    }

    /** A should of {@code n} bools, each a filter of a term on level and a term on status. */
    private static BoolQueryBuilder pairs(int n, java.util.function.IntFunction<String> level) {
        BoolQueryBuilder b = QueryBuilders.boolQuery();
        for (int i = 0; i < n; i++) {
            b.should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", level.apply(i))).filter(QueryBuilders.termQuery("status", i)));
        }
        return b;
    }

    /** The AND / OR connectives in {@code sql}, as the engine counts them against its limit. */
    private static int connectives(String sql) {
        return sql.split(" (AND|OR) ", -1).length - 1;
    }

    public void testShouldPairsSharingATermRequireItOnce() {
        // 600 pairs under one should: stock serves them, as each bool holds fewer
        // clauses than its limit; the engine would refuse 1,799 connectives.
        String where = translate(pairs(600, i -> "test")).where();
        StringBuilder ids = new StringBuilder();
        for (int i = 0; i < 600; i++) {
            ids.append(i == 0 ? "" : ", ").append(i);
        }
        assertEquals("((\"level\" = 'test' AND \"status\" IN (" + ids + ")))", where);
        assertEquals(1, connectives(where));
    }

    public void testShouldPairsSharingNoTermAreOneTupleList() {
        String where = translate(pairs(600, i -> "n" + i)).where();
        assertEquals(0, connectives(where));
        assertTrue(where, where.startsWith("((\"level\", \"status\") IN (('n0', 0), ('n1', 1), "));
        // The columns in either order are one list, each tuple in the list's order.
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "a")).filter(QueryBuilders.termQuery("status", 1)))
            .should(QueryBuilders.boolQuery().must(QueryBuilders.termQuery("status", 2)).must(QueryBuilders.termQuery("level", "b")));
        assertEquals("((\"level\", \"status\") IN (('a', 1), ('b', 2)))", translate(b).where());
    }

    /**
     * A bool of one should clause under a should is read as its clause, so
     * pairs each wrapped that way (as a multi-cluster viewer writes a
     * file expression) are still one IN list of tuples, with no connective.
     */
    public void testShouldPairsEachWrappedInOneShouldAreOneTupleList() {
        BoolQueryBuilder b = QueryBuilders.boolQuery();
        for (int i = 0; i < 8; i++) {
            b.should(
                QueryBuilders.boolQuery()
                    .should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "test")).filter(QueryBuilders.termQuery("status", i)))
            );
        }
        String where = translate(b).where();
        assertEquals(where, 1, connectives(where));
        assertTrue(where, where.contains("\"level\" = 'test' AND \"status\" IN (0, 1, 2, 3, 4, 5, 6, 7)"));
        // A wrap that asks for more than its one clause can match is not read through.
        BoolQueryBuilder two = QueryBuilders.boolQuery()
            .should(QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "a")).minimumShouldMatch(2))
            .should(QueryBuilders.termQuery("level", "b"));
        assertFalse(translate(two).where(), translate(two).where().contains(" IN ("));
        // Nor is a wrap with a clause beside its should: reading through would
        // lose that clause, which a filter or must requires and must_not excludes.
        String readThrough = translate(QueryBuilders.boolQuery().should(QueryBuilders.termQuery("status", 1))).where();
        for (BoolQueryBuilder wrap : List.of(
            QueryBuilders.boolQuery().should(QueryBuilders.termQuery("status", 1)).filter(QueryBuilders.termQuery("level", "a")),
            QueryBuilders.boolQuery().should(QueryBuilders.termQuery("status", 1)).must(QueryBuilders.termQuery("level", "a")),
            QueryBuilders.boolQuery().should(QueryBuilders.termQuery("status", 1)).mustNot(QueryBuilders.termQuery("level", "a")))) {
            String withClause = translate(QueryBuilders.boolQuery().should(wrap)).where();
            assertNotEquals(readThrough, withClause);
            assertTrue(withClause, withClause.contains("\"level\" = 'a'"));
        }
    }

    public void testShouldTermsOnOneFieldAreOneInList() {
        BoolQueryBuilder b = QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("level", "a"))
            .should(QueryBuilders.termsQuery("level", "b", "a"))
            .should(QueryBuilders.rangeQuery("status").gte(500))
            .should(QueryBuilders.termQuery("level", "c"));
        assertEquals("((\"level\" IN ('a', 'b', 'c') OR (\"status\" >= 500)))", translate(b).where());
        // A clause that is the common one alone holds wherever any does.
        b = QueryBuilders.boolQuery()
            .should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "a")).filter(QueryBuilders.termQuery("status", 1)))
            .should(QueryBuilders.termQuery("level", "a"));
        assertEquals("(\"level\" = 'a')", translate(b).where());
        // Clauses with nothing to share or merge read as written.
        b = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "a")).should(QueryBuilders.rangeQuery("status").gte(500));
        assertEquals("((\"level\" = 'a' OR (\"status\" >= 500)))", translate(b).where());
        // A text column's term is its terms, never an IN list of values.
        b = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("message", "disk")).should(QueryBuilders.termQuery("message", "full"));
        assertFalse(translate(b).where(), translate(b).where().contains(" IN ("));
    }

    public void testShouldMatchPairsOnExactFieldsAreWrittenShortToo() {
        // A match on an exact field is the equality a term is, so pairs of
        // matches are written short as pairs of terms are.
        BoolQueryBuilder shared = QueryBuilders.boolQuery();
        BoolQueryBuilder apart = QueryBuilders.boolQuery();
        for (int i = 0; i < 600; i++) {
            shared.should(QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("level", "test")).filter(QueryBuilders.matchQuery("status", i)));
            apart.should(QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("level", "n" + i)).filter(QueryBuilders.termQuery("status", i)));
        }
        assertEquals(translate(pairs(600, i -> "test")).where(), translate(shared).where());
        assertEquals(translate(pairs(600, i -> "n" + i)).where(), translate(apart).where());
        BoolQueryBuilder single = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("status", 1)).should(QueryBuilders.termQuery("status", 2));
        assertEquals("(\"status\" IN (1, 2))", translate(single).where());
        // A match on a text column is its terms, never an IN list of values.
        BoolQueryBuilder text = QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("message", "disk")).should(QueryBuilders.matchQuery("message", "full"));
        assertFalse(translate(text).where(), translate(text).where().contains(" IN ("));
    }

    public void testShouldPairsOnAListColumnStayApart() {
        // A field some document gives several values is compared through its
        // list column too, which no tuple of column values reads.
        Map<String, Column> cols = columns();
        cols.put("level[]", Column.list("level[]", "str"));
        String where = InfinoQueryTranslator.translate(pairs(3, i -> "n" + i), cols, TABLE, NOW).where();
        assertFalse(where, where.contains("(\"level\", \"status\") IN"));
        assertEquals(3, where.split(Pattern.quote("array_has(\"level[]\""), -1).length - 1);
    }

    public void testABoolPastTheClauseLimitIsRefusedAsStockRefusesIt() {
        int limit = org.apache.lucene.search.IndexSearcher.getMaxClauseCount();
        BoolQueryBuilder at = QueryBuilders.boolQuery();
        BoolQueryBuilder past = QueryBuilders.boolQuery();
        for (int i = 0; i <= limit; i++) {
            if (i < limit) {
                at.should(QueryBuilders.termQuery("status", i));
            }
            past.should(QueryBuilders.termQuery("status", i));
        }
        assertEquals(0, connectives(translate(at).where()));
        QueryShardException e = expectThrows(QueryShardException.class, () -> translate(past));
        assertEquals("failed to create query: maxClauseCount is set to " + limit, e.getMessage());
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertTrue(e.getCause() instanceof org.apache.lucene.search.IndexSearcher.TooManyClauses);
        // Inside a should clause too, where the clause is read as what it requires.
        BoolQueryBuilder nested = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("level", "a")).should(QueryBuilders.boolQuery().filter(past));
        expectThrows(QueryShardException.class, () -> translate(nested));
        // Must_not clauses alone take one more, the match_all stock adds beside them.
        BoolQueryBuilder excluded = QueryBuilders.boolQuery();
        BoolQueryBuilder narrowed = QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("level", "a"));
        for (int i = 0; i < limit; i++) {
            excluded.mustNot(QueryBuilders.termQuery("status", i));
            if (i < limit - 1) {
                narrowed.mustNot(QueryBuilders.termQuery("status", i));
            }
        }
        expectThrows(QueryShardException.class, () -> translate(excluded));
        assertNotNull(translate(narrowed));
    }
}
