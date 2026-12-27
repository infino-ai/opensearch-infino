/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.infino.InfinoAggregationProcessor.Source;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoNative.FieldType;
import org.opensearch.infino.InfinoScriptTranslator.Sql;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.support.ValueType;
import org.opensearch.test.OpenSearchTestCase;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Painless scripts become column expressions; what cannot be read is refused with the script named. */
public class InfinoScriptTranslatorTests extends OpenSearchTestCase {

    private static final Map<String, Column> COLS = Map.of(
        "price",
        new Column("price", "f64", false, false),
        "qty",
        new Column("qty", "i64", false, false),
        "name",
        new Column("name", "str", false, false),
        "active",
        new Column("active", "bool", false, false),
        "@timestamp",
        new Column("@timestamp", "ts", false, false)
    );
    private static final long NOW = 1_700_000_000_000L;

    private static Sql sql(String code) {
        return sql(code, Map.of());
    }

    private static Sql sql(String code, Map<String, Object> params) {
        return InfinoScriptTranslator.translate(new Script(ScriptType.INLINE, "painless", code, params), COLS, null, NOW);
    }

    public void testArithmeticOverDocValues() {
        Sql s = sql("doc['price'].value * doc['qty'].value");
        assertEquals("(\"price\" * \"qty\")", s.expr());
        assertEquals(SqlType.FLOAT, s.type());
        // Integer division stays integer, as in Painless.
        assertEquals(SqlType.INT, sql("doc['qty'].value / 2").type());
        assertEquals(SqlType.FLOAT, sql("doc['qty'].value / 2.0").type());
        assertEquals("(-\"qty\")", sql("-doc['qty'].value").expr());
    }

    public void testComparisonsAndLogic() {
        Sql s = sql("doc['price'].value > 10 && !(doc['qty'].value == 0) || doc['name'].value != null");
        assertEquals(SqlType.BOOL, s.type());
        assertEquals("(((\"price\" > 10) AND (NOT ((\"qty\" = 0)))) OR (\"name\" IS NOT NULL))", s.expr());
        assertEquals("(\"price\" <> 5.5)", sql("doc['price'].value != 5.5").expr());
    }

    public void testParamsAreLiterals() {
        Sql s = sql("doc['price'].value * params.rate > params.min && doc['name'].value == params.who", Map.of("rate", 2, "min", 1.5, "who", "a'b"));
        assertEquals("(((\"price\" * 2) > 1.5) AND (\"name\" = 'a''b'))", s.expr());
        assertEquals("NULL", sql("params.missing").expr());
        assertEquals("'x'", sql("params['who']", Map.of("who", "x")).expr());
    }

    private static Sql values(String code) {
        return InfinoScriptTranslator.translateValues(new Script(ScriptType.INLINE, "painless", code, Map.of()), COLS, null, NOW);
    }

    public void testAListOfValuesIsAnArray() {
        Sql pair = values("if (doc['qty'].size() == 0) { return []; } return [doc['name'].value + '_' + doc['qty'].value];");
        assertEquals(SqlType.LIST, pair.type());
        assertEquals(SqlType.STRING, pair.element());
        String noQty = sql("doc['qty'].size() == 0").expr();
        String pairText = sql("doc['name'].value + '_' + doc['qty'].value").expr();
        // A doc value read stays NULL where a document has none: it keys nothing, as one such value keys nothing.
        assertEquals("CASE WHEN " + noQty + " THEN make_array() ELSE make_array(" + pairText + ") END", pair.expr());
        Sql two = values("doc['qty'].size() == 0 ? [doc['name'].value] : [doc['name'].value, 'x']");
        assertEquals(SqlType.LIST, two.type());
        assertEquals(
            "CASE WHEN " + noQty + " THEN make_array(\"name\") ELSE make_array(\"name\", 'x') END",
            two.expr()
        );
        Sql none = values("return [];");
        assertEquals("make_array()", none.expr());
        assertEquals(SqlType.UNKNOWN, none.element());
        assertEquals(SqlType.FLOAT, values("[doc['qty'].value, doc['price'].value]").element());
        // A null entry of a list of strings is the empty string, as stock keys it; a string literal is as written.
        Sql withNull = values("['x', null]");
        assertEquals("make_array('x', '')", withNull.expr());
        assertEquals(SqlType.STRING, withNull.element());
        assertEquals("make_array('')", values("[params.missing]").expr());
        assertEquals(SqlType.STRING, values("[null]").element());
        // So is a null expression of no known type, a CASE between two nulls.
        Sql nulls = values("def d = doc['qty'].size() == 0 ? null : null; return [d, 'x'];");
        assertEquals("make_array(CAST(COALESCE(CASE WHEN " + noQty + " THEN NULL ELSE NULL END, '') AS VARCHAR), 'x')", nulls.expr());
        assertEquals(SqlType.STRING, nulls.element());
        // A missing _source value is null itself, as Painless reads the source.
        assertEquals("make_array(COALESCE(\"name\", ''))", values("[_source.name]").expr());
        // A list of numbers keeps its nulls; it is refused where it is read.
        assertEquals("make_array(\"qty\", NULL)", values("[doc['qty'].value, null]").expr());
        // One value is read as before.
        assertEquals(sql("doc['qty'].value").expr(), values("doc['qty'].value").expr());
    }

    /**
     * Only an entry that is null itself keys the empty string: a null
     * literal, a missing parameter or _source value, or a variable or a
     * branch holding one, and an ip doc value a document lacks, which stock
     * reads as null. Any other doc value a document does not have, an
     * unmapped field's included, stays NULL and keys nothing, as the same
     * script returning one value keys nothing; stock throws there. A null
     * joined to a string reads "null", as Painless joins it.
     */
    public void testOnlyAnOwnNullKeysTheEmptyString() {
        Map<String, Column> withIp = new LinkedHashMap<>(COLS);
        withIp.put("addr", new Column("addr", "str", false, false).typed(new FieldType(FieldType.IP, 0)));
        Script ipList = new Script(ScriptType.INLINE, "painless", "[doc['addr'].value, doc['addr'].value + 'z']", Map.of());
        assertEquals(
            "make_array(COALESCE(\"addr\", ''), (COALESCE(\"addr\", 'null') || 'z'))",
            InfinoScriptTranslator.translateValues(ipList, withIp, null, NOW).expr()
        );
        assertEquals("make_array(CAST(NULL AS VARCHAR))", values("[doc['nofield'].value]").expr());
        assertEquals("make_array(\"name\")", values("[doc['name'].value]").expr());
        assertEquals("make_array((COALESCE(CAST(NULL AS VARCHAR), 'null') || 'z'))", values("[params.missing + 'z']").expr());
        assertEquals("make_array(('z' || COALESCE(\"name\", 'null')))", values("['z' + _source.name]").expr());
        assertEquals("make_array((\"name\" || 'z'))", values("[doc['name'].value + 'z']").expr());
        // The scalar form reads a null joined to a string alike.
        assertEquals("(COALESCE(CAST(NULL AS VARCHAR), 'null') || 'z')", sql("params.missing + 'z'").expr());
        // A variable holding a null is null itself; cast to a String it still is.
        assertEquals("make_array('', 'x')", values("def d = params.missing; return [d, 'x'];").expr());
        assertEquals("make_array(COALESCE(CAST(NULL AS VARCHAR), ''))", values("[(String) params.missing]").expr());
        // A branch between a null and a doc value keys '' only where the null branch is taken.
        String noQty = sql("doc['qty'].size() == 0").expr();
        assertEquals(
            "make_array(COALESCE(CASE WHEN "
                + noQty
                + " THEN NULL ELSE \"name\" END, CASE WHEN CASE WHEN "
                + noQty
                + " THEN TRUE ELSE FALSE END THEN '' END))",
            values("[doc['qty'].size() == 0 ? null : doc['name'].value]").expr()
        );
    }

    /**
     * A terms script's list is read as text, as stock reads it with no
     * value_type or {@code string}; with another value_type stock reads
     * the values as that type, so the list is refused.
     */
    public void testAListWithAValueTypeOtherThanStringIsRefused() {
        TermsAggregationBuilder terms = AggregationBuilders.terms("t").script(new Script("['1', '2']"));
        InfinoAggregationProcessor.Spec.sourceOf(terms, COLS, "os_logs_0", NOW);
        InfinoAggregationProcessor.Spec.sourceOf(terms.userValueTypeHint(ValueType.STRING), COLS, "os_logs_0", NOW);
        for (ValueType type : List.of(ValueType.LONG, ValueType.DOUBLE, ValueType.DATE, ValueType.IP, ValueType.BOOLEAN)) {
            TermsAggregationBuilder typed = AggregationBuilders.terms("t").script(new Script("['1', '2']")).userValueTypeHint(type);
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> InfinoAggregationProcessor.Spec.sourceOf(typed, COLS, "os_logs_0", NOW)
            );
            assertTrue(e.getMessage(), e.getMessage().contains("returns a list read as value_type [" + type.getPreferredName() + "]"));
        }
        // One value is read as before.
        TermsAggregationBuilder one = AggregationBuilders.terms("t").script(new Script("'1'")).userValueTypeHint(ValueType.LONG);
        InfinoAggregationProcessor.Spec.sourceOf(one, COLS, "os_logs_0", NOW);
    }

    /**
     * A terms script's list takes a name no column of the table has: read
     * beside the row's columns, a field already named as the next one would
     * make the relation's column ambiguous, so that name is passed over. A
     * name no column has is taken as it comes.
     */
    public void testAListOfValuesIsNamedApartFromTheColumns() {
        TermsAggregationBuilder terms = AggregationBuilders.terms("t").script(new Script("['x']"));
        String prefix = "\"_infino_script_values_";
        Source first = InfinoAggregationProcessor.Spec.sourceOf(terms, COLS, "os_logs_0", NOW);
        assertTrue(first.expr(), first.expr().startsWith(prefix));
        long n = Long.parseLong(first.expr().substring(prefix.length(), first.expr().length() - 1));
        assertEquals(prefix + (n + 1) + "\"", InfinoAggregationProcessor.Spec.sourceOf(terms, COLS, "os_logs_0", NOW).expr());
        Map<String, Column> cols = new LinkedHashMap<>(COLS);
        cols.put("_infino_script_values_" + (n + 2), new Column("_infino_script_values_" + (n + 2), "str", false, false));
        cols.put("renamed", new Column("_infino_script_values_" + (n + 3), "str", false, false));
        Source apart = InfinoAggregationProcessor.Spec.sourceOf(terms, cols, "os_logs_0", NOW);
        assertEquals(prefix + (n + 4) + "\"", apart.expr());
    }

    public void testAListIsReadOnlyAsWhatAScriptReturns() {
        // Where one value is read, a list is refused.
        IllegalArgumentException one = expectThrows(IllegalArgumentException.class, () -> sql("return [doc['name'].value];"));
        assertTrue(one.getMessage(), one.getMessage().contains("returns a list where one value is read"));
        for (String code : List.of(
            "[doc['qty'].value] == null",
            "def l = [1]; return l;",
            "doc['qty'].size() == 0 ? [] : doc['name'].value",
            "if (doc['qty'].size() == 0) { return []; } return doc['name'].value;",
            "[doc['name'].value, doc['qty'].value]",
            "String f() { return [1]; } return [f()];"
        )) {
            expectThrows(IllegalArgumentException.class, () -> values(code));
        }
        // A list of strings on one path and of dates on the other is refused in either order:
        // one list type is read for both, so the strings would be read as dates.
        for (String code : List.of(
            "doc['qty'].value == 1 ? ['x'] : [new Date(0)]",
            "doc['qty'].value == 1 ? [new Date(0)] : ['x']",
            "if (doc['qty'].value == 1) { return ['x']; } return [new Date(0)];",
            "if (doc['qty'].value == 1) { return [new Date(0)]; } return ['x'];"
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> values(code));
            assertTrue(e.getMessage(), e.getMessage().matches("(?s).*returns a list of (string and date|date and string) values.*"));
        }
        // Lists alike on both paths, an empty one, a null entry or two kinds of number, are combined.
        assertEquals(SqlType.STRING, values("doc['qty'].value == 1 ? ['x'] : [doc['name'].value]").element());
        assertEquals(SqlType.STRING, values("doc['qty'].value == 1 ? [] : ['x']").element());
        assertEquals(SqlType.STRING, values("doc['qty'].value == 1 ? [null] : ['x']").element());
        assertEquals(SqlType.DATE, values("doc['qty'].value == 1 ? [] : [new Date(0)]").element());
        assertEquals(SqlType.FLOAT, values("doc['qty'].value == 1 ? [doc['qty'].value] : [doc['price'].value]").element());
    }

    public void testDocKeyFromAStringParameter() {
        // The field a script reads may be named in params, as Painless reads the key when it runs.
        Map<String, Object> params = Map.of("f", "qty", "absent", "nope", "n", 3);
        assertEquals(sql("doc['qty'].size() > 0").expr(), sql("doc[params.f].size() > 0", params).expr());
        assertEquals(sql("doc['qty'].value").expr(), sql("doc[params['f']].value", params).expr());
        assertEquals(sql("doc['qty'].value").expr(), sql("doc[params.get('f')].value", params).expr());
        assertEquals("TRUE", sql("doc.containsKey(params.f)", params).expr());
        assertEquals("FALSE", sql("doc.containsKey(params.absent)", params).expr());
        assertEquals(
            sql("doc.containsKey('qty') && doc['qty'].size() > 0 ? 1 : 0").expr(),
            sql("doc.containsKey(params.f) && doc[params.f].size() > 0 ? 1 : 0", params).expr()
        );
        // A parameter that is not a string, or is not given, names no field: refused.
        for (String code : List.of("doc[params.n].value", "doc[params.missing].value")) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> sql(code, params));
            assertTrue(e.getMessage(), e.getMessage().contains("as a key where a string literal is read"));
        }
    }

    public void testDocKeyFromAParameterStockBindsIsRefused() {
        // Stock binds doc, _doc, _source and _fields in params when the script runs, over the request's
        // strings: doc[params._source] reads no field there, so the request's string names none here.
        Map<String, Object> params = Map.of("doc", "qty", "_doc", "qty", "_source", "qty", "_fields", "qty", "f", "qty");
        for (String name : List.of("doc", "_doc", "_source", "_fields")) {
            for (String key : List.of("params." + name, "params['" + name + "']", "params.get('" + name + "')")) {
                for (String code : List.of("doc[" + key + "].value", "doc.containsKey(" + key + ") ? 1 : 0")) {
                    IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> sql(code, params));
                    assertTrue(e.getMessage(), e.getMessage().contains("as a key where a string literal is read"));
                }
            }
        }
        // A name stock leaves to the request still reads as its string.
        assertEquals(sql("doc['qty'].value").expr(), sql("doc[params.f].value", params).expr());
    }

    public void testParamsKeyFromAParameterNamingABindingIsRefused() {
        // Stock binds doc, _doc, _source and _fields in params when the script runs, so a key taken
        // from another parameter that names one of them reads the binding, not the request's map.
        for (String name : List.of("doc", "_doc", "_source", "_fields")) {
            Map<String, Object> params = Map.of("f", name);
            for (String key : List.of("params.f", "params['f']", "params.get('f')")) {
                for (String code : List.of(
                    "params.containsKey(" + key + ") ? 1 : 0",
                    "params[" + key + "] == null ? 1 : 0",
                    "params.get(" + key + ") == null ? 1 : 0"
                )) {
                    IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> sql(code, params));
                    assertTrue(e.getMessage(), e.getMessage().contains("by a key taken from a parameter"));
                }
            }
        }
        // A key naming any other entry still reads the request's map.
        Map<String, Object> params = Map.of("f", "who", "who", "x");
        assertEquals("TRUE", sql("params.containsKey(params.f)", params).expr());
        assertEquals("'x'", sql("params[params.f]", params).expr());
        assertEquals("'x'", sql("params.get(params['f'])", params).expr());
        assertEquals("FALSE", sql("params.containsKey(params.get('f'))", Map.of("f", "nope")).expr());
        // A script query's filter script binds nothing over the request's params.
        assertEquals("FALSE", filter("params.containsKey(params.f)", Map.of("f", "_source")).expr());
        assertEquals("'y'", filter("params[params.f]", Map.of("f", "_source", "_source", "y")).expr());
    }

    public void testDocKeyFromAParameterStockBindsElsewhereReadsInAScriptQuery() {
        // A script query's filter script keeps the request's params as given, with no document
        // bound over them, so doc[params._source] reads the field the request names there.
        Map<String, Object> params = Map.of("doc", "qty", "_doc", "qty", "_source", "qty", "_fields", "qty");
        String literal = filter("doc.containsKey('qty') && doc['qty'].size() > 0", Map.of()).expr();
        for (String name : List.of("doc", "_doc", "_source", "_fields")) {
            for (String key : List.of("params." + name, "params['" + name + "']", "params.get('" + name + "')")) {
                assertEquals(literal, filter("doc.containsKey(" + key + ") && doc[" + key + "].size() > 0", params).expr());
            }
        }
        // A name absent from the request is no key in either context.
        expectThrows(IllegalArgumentException.class, () -> filter("doc.containsKey(params._source)", Map.of()));
    }

    private static Sql filter(String code, Map<String, Object> params) {
        return InfinoScriptTranslator.translateFilter(new Script(ScriptType.INLINE, "painless", code, params), COLS, NOW);
    }

    public void testStringsConcatenateWithPlus() {
        Sql s = sql("doc['name'].value + '-' + doc['qty'].value");
        assertEquals(SqlType.STRING, s.type());
        assertEquals("((\"name\" || '-') || CAST(\"qty\" AS VARCHAR))", s.expr());
        assertEquals("lower(\"name\")", sql("doc['name'].value.toLowerCase()").expr());
        assertEquals("(strpos(\"name\", 'ab') > 0)", sql("doc['name'].value.contains('ab')").expr());
        assertEquals("substr(\"name\", 1 + 1, 3 - 1)", sql("doc['name'].value.substring(1, 3)").expr());
        assertEquals("length(\"name\")", sql("doc['name'].value.length()").expr());
    }

    public void testDocSizeAndEmptyGuardMissingValues() {
        assertEquals("CASE WHEN \"price\" IS NULL THEN 0 ELSE 1 END", sql("doc['price'].size()").expr());
        assertEquals("(\"price\" IS NULL)", sql("doc['price'].empty").expr());
        Sql s = sql("doc['price'].size() > 0 ? doc['price'].value : 0");
        assertEquals("CASE WHEN (CASE WHEN \"price\" IS NULL THEN 0 ELSE 1 END > 0) THEN \"price\" ELSE 0 END", s.expr());
        assertEquals(SqlType.FLOAT, s.type());
        // A field the table lacks is NULL, never an error.
        assertEquals("NULL", sql("doc['nope'].value").expr());
    }

    public void testDocSizeAndEmptyCountAListColumnsValues() {
        // A document that gave the field several values holds them in its list column, its own column null.
        Map<String, Column> cols = Map.of("tags", new Column("tags", "str", false, false), "tags[]", Column.list("tags[]", "str"));
        Script size = new Script(ScriptType.INLINE, "painless", "doc['tags'].size()", Map.of());
        assertEquals(
            "CASE WHEN \"tags[]\" IS NOT NULL THEN CAST(cardinality(\"tags[]\") AS BIGINT) WHEN \"tags\" IS NOT NULL THEN 1 ELSE 0 END",
            InfinoScriptTranslator.translate(size, cols, null, NOW).expr()
        );
        Script empty = new Script(ScriptType.INLINE, "painless", "doc['tags'].empty", Map.of());
        assertEquals("(\"tags\" IS NULL AND \"tags[]\" IS NULL)", InfinoScriptTranslator.translate(empty, cols, null, NOW).expr());
    }

    /**
     * As stock, doc['f'].value is the first of a document's values in
     * doc-values order, its least: from the list column when the document
     * gave several (its own column is then null), else its own value. A
     * keyword compares by its UTF-8 bytes, a number by its value.
     */
    public void testDocValueOfAListColumnIsItsLeastValue() {
        Map<String, Column> cols = Map.of(
            "tags", new Column("tags", "str", false, false),
            "tags[]", Column.list("tags[]", "str"),
            "nums", new Column("nums", "i64", false, false),
            "nums[]", Column.list("nums[]", "i64")
        );
        Sql tags = InfinoScriptTranslator.translate(new Script(ScriptType.INLINE, "painless", "doc['tags'].value", Map.of()), cols, null, NOW);
        assertEquals("CASE WHEN \"tags[]\" IS NULL THEN \"tags\" ELSE array_min(\"tags[]\") END", tags.expr());
        assertEquals(SqlType.STRING, tags.type());
        Sql nums = InfinoScriptTranslator.translate(new Script(ScriptType.INLINE, "painless", "doc['nums'].getValue() > 3", Map.of()), cols, null, NOW);
        assertEquals("(CASE WHEN \"nums[]\" IS NULL THEN \"nums\" ELSE array_min(\"nums[]\") END > 3)", nums.expr());
        // A field no document gives several values reads its own column, as before.
        assertEquals("\"price\"", sql("doc['price'].value").expr());
    }

    public void testStatementsBecomeOneExpression() {
        Sql s = sql("def t = doc['price'].value * params.rate; return t > params.min;", Map.of("rate", 2, "min", 200));
        assertEquals("((\"price\" * 2) > 200)", s.expr());
        s = sql("if (doc['price'].value >= 100) { return 'high'; } else if (doc['price'].value >= 50) { return 'mid'; } return 'low';");
        assertEquals("CASE WHEN (\"price\" >= 100) THEN 'high' ELSE CASE WHEN (\"price\" >= 50) THEN 'mid' ELSE 'low' END END", s.expr());
        assertEquals(SqlType.STRING, s.type());
        s = sql("long x = 42; if (x > 0) return x; return 0");
        assertEquals("CASE WHEN (42 > 0) THEN 42 ELSE 0 END", s.expr());
    }

    public void testDashboardsFilterHelperForm() {
        Sql s = sql(
            "boolean compare(Supplier s, def v) {return s.get() == v;}compare(() -> { return doc['name'].value }, params.value);",
            Map.of("value", "hats")
        );
        assertEquals("(\"name\" = 'hats')", s.expr());
        s = sql(
            "boolean gte(Supplier s, def v) {return s.get() >= v;}boolean lte(Supplier s, def v) {return s.get() <= v;}"
                + "gte(() -> { doc['price'].value * doc['qty'].value }, params.gte) && lte(() -> { doc['price'].value * doc['qty'].value }, params.lte)",
            Map.of("gte", 100, "lte", 150)
        );
        assertEquals("(((\"price\" * \"qty\") >= 100) AND ((\"price\" * \"qty\") <= 150))", s.expr());
        assertEquals(SqlType.BOOL, s.type());
    }

    public void testDatesAndMath() {
        assertEquals("CAST(date_part('hour', \"@timestamp\") AS BIGINT)", sql("doc['@timestamp'].value.getHour()").expr());
        // Painless's getter shortcut, as the Dashboards sample flights' hour_of_day scripted field reads it.
        assertEquals("CAST(date_part('hour', \"@timestamp\") AS BIGINT)", sql("doc['@timestamp'].value.hour").expr());
        assertEquals(sql("doc['@timestamp'].value.getDayOfWeekEnum().getValue()").expr(), sql("doc['@timestamp'].value.dayOfWeekEnum.value").expr());
        assertEquals("CAST(date_part('month', \"@timestamp\") AS BIGINT)", sql("doc['@timestamp'].value.monthValue").expr());
        assertEquals("arrow_cast(\"@timestamp\", 'Int64')", sql("doc['@timestamp'].value.toInstant().toEpochMilli()").expr());
        assertEquals("arrow_cast(\"@timestamp\", 'Int64')", sql("doc['@timestamp'].value.getMillis()").expr());
        assertEquals("arrow_cast(\"@timestamp\", 'Int64')", sql("new Date(doc['@timestamp'].value).getTime()").expr());
        assertEquals("(((CAST(date_part('dow', \"@timestamp\") AS BIGINT) + 6) % 7) + 1)", sql("doc['@timestamp'].value.getDayOfWeekEnum().getValue()").expr());
        Sql days = sql("(doc['@timestamp'].value.toInstant().toEpochMilli() - params.t) / (1000.0 * 60 * 60 * 24)", Map.of("t", 0));
        assertEquals(SqlType.FLOAT, days.type());
        assertEquals("((arrow_cast(\"@timestamp\", 'Int64') - 0) / (((1000.0 * 60) * 60) * 24))", days.expr());
        assertEquals("((" + NOW + " - arrow_cast(\"@timestamp\", 'Int64')) / 86400000)", sql("ChronoUnit.DAYS.between(doc['@timestamp'].value, Instant.ofEpochMilli(System.currentTimeMillis()))").expr());
        assertEquals("(arrow_cast(\"@timestamp\", 'Int64') > 5)", sql("doc['@timestamp'].value > 5").expr());
        assertEquals("CAST(round(\"price\") AS BIGINT)", sql("Math.round(doc['price'].value)").expr());
        assertEquals("greatest(\"price\", 1)", sql("Math.max(doc['price'].value, 1)").expr());
        assertEquals("ln(\"price\")", sql("Math.log(doc['price'].value)").expr());
        assertEquals("CAST(trunc(\"price\") AS BIGINT)", sql("(long) doc['price'].value").expr());
        assertEquals("CAST(\"name\" AS BIGINT)", sql("Integer.parseInt(doc['name'].value)").expr());
    }

    public void testValueScriptReadsTheField() {
        Sql s = InfinoScriptTranslator.translate(new Script(ScriptType.INLINE, "painless", "_value / 10", Map.of()), COLS, COLS.get("price"), NOW);
        assertEquals("(\"price\" / 10)", s.expr());
    }

    public void testWhatIsNotReadIsRefusedWithTheScriptNamed() {
        for (String code : new String[] {
            "for (int i = 0; i < 3; i++) { x += i; }",
            "doc['name'].value.split(',')",
            "new HashMap()",
            "ctx._source.x",
            "doc['price'].values",
            "def x = 1; x = 2; return x;",
            "params._source.nope.deeper",
            "Math.random()" }) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> sql(code));
            assertTrue(code + " -> " + e.getMessage(), e.getMessage().startsWith("[infino] script ["));
        }
        IllegalArgumentException stored = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoScriptTranslator.translate(new Script(ScriptType.STORED, null, "my-script", Map.of()), COLS, null, NOW)
        );
        assertTrue(stored.getMessage().contains("stored"));
    }
}
