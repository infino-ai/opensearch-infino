/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.Aggregation;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.filter.Filter;
import org.opensearch.search.aggregations.bucket.filter.Filters;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.missing.Missing;
import org.opensearch.search.aggregations.bucket.range.Range;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.NumericMetricsAggregation;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.DoubleStream;

/** Random chains of levels against a plain count in Java, over one to three tables, small and past the row bound. */
public class InfinoAggregationLevelsRandomTests extends OpenSearchTestCase {
    private static final String[] TABLES = { "levels_random_a", "levels_random_b", "levels_random_c" };
    private static final ZoneId NY = ZoneId.of("America/New_York");

    /** A document: each field's values. */
    private record Doc(Map<String, List<Object>> values) {
        List<Object> of(String f) {
            return values.getOrDefault(f, List.of());
        }
    }

    /** An aggregation, and how it is checked against the documents under it. */
    private record Case(AggregationBuilder agg, Function<List<Doc>, String> expected, Function<Aggregation, String> shown) {}

    private static String quoted(Object o) {
        return o instanceof String ? "\"" + o + "\"" : o.toString();
    }

    private static String json(Doc d) {
        return d.values().entrySet().stream().map(e -> "\"" + e.getKey() + "\":"
            + (e.getValue().size() == 1 && !e.getKey().equals("multi") ? quoted(e.getValue().get(0)) : e.getValue().stream().map(InfinoAggregationLevelsRandomTests::quoted).collect(Collectors.joining(",", "[", "]")))
        ).collect(Collectors.joining(",", "{", "}"));
    }

    private Doc doc(int i, int table, boolean early) {
        Map<String, List<Object>> v = new HashMap<>();
        if (table != 2 && randomInt(9) > 0) {
            v.put("tag", List.of("t" + randomInt(12)));
        }
        if (randomInt(9) > 0) {
            List<Object> several = new ArrayList<>();
            for (int k = randomInt(3); k >= 0; k--) {
                several.add("m" + randomInt(6));
            }
            v.put("multi", several);
        }
        if (randomInt(9) > 0) {
            v.put("n", List.of(randomIntBetween(-20, 60)));
        }
        if (randomInt(9) > 0) {
            v.put("big", List.of(randomBoolean() ? (Object) (3_000_000_000L + randomInt(5)) : (Object) randomInt(4)));
        }
        if (randomInt(9) > 0) {
            v.put("flag", List.of(randomBoolean()));
        }
        if (randomInt(9) > 0) {
            v.put("ip", List.of("10.0.0." + randomIntBetween(1, 12)));
        }
        if (randomInt(9) > 0) {
            v.put("at", List.of((early ? -86_400_000L * 3 : 1_699_000_000_123L) + randomLongBetween(0, 5 * 86_400_000L)));
        }
        v.put("message", List.of(i % 100 == 0 ? "rare" : "word"));
        v.put("uid", List.of(table * 1_000_000 + i));
        return new Doc(v);
    }

    private static final String FIELDS = "\"multi\":{\"type\":\"keyword\"},\"n\":{\"type\":\"integer\"},\"big\":{\"type\":\"long\"},\"flag\":{\"type\":\"boolean\"},"
        + "\"ip\":{\"type\":\"ip\"},\"at\":{\"type\":\"date\"},\"message\":{\"type\":\"text\"},\"uid\":{\"type\":\"integer\"}";

    private List<Doc> fill(int table, int size, boolean early) {
        InfinoNative.dropTable(TABLES[table]);
        InfinoNative.ensureTable(TABLES[table], "{\"properties\":{" + (table == 2 ? "" : "\"tag\":{\"type\":\"keyword\"},") + FIELDS + "}}");
        List<Doc> docs = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            docs.add(doc(i, table, early));
        }
        String[] ids = new String[size];
        String[] bodies = new String[size];
        for (int i = 0; i < size; i++) {
            ids[i] = table + "-" + i;
            bodies[i] = json(docs.get(i));
        }
        assertEquals(size, InfinoNative.indexBatch(TABLES[table], ids, bodies, size).ok());
        return docs;
    }

    // ---- metrics ----

    private static List<Object> values(List<Doc> docs, String f) {
        return docs.stream().flatMap(d -> d.of(f).stream()).toList();
    }

    private static String number(double d) {
        return Double.isNaN(d) ? "NaN" : Double.toString(Math.rint(d * 1e6) / 1e6);
    }

    private Case metric(String name) {
        String f = randomFrom("n", "big");
        Function<Aggregation, String> shown = a -> name + "=" + number(((NumericMetricsAggregation.SingleValue) a).value());
        return switch (randomInt(6)) {
            case 0 -> new Case(AggregationBuilders.sum(name).field(f), d -> name + "=" + number(numbers(d, f).sum()), shown);
            case 1 -> new Case(AggregationBuilders.max(name).field(f), d -> name + "=" + number(numbers(d, f).max().orElse(Double.NEGATIVE_INFINITY)), shown);
            case 2 -> new Case(AggregationBuilders.min(name).field(f), d -> name + "=" + number(numbers(d, f).min().orElse(Double.POSITIVE_INFINITY)), shown);
            case 3 -> new Case(AggregationBuilders.avg(name).field(f), d -> name + "=" + number(numbers(d, f).average().orElse(Double.NaN)), shown);
            case 4 -> new Case(AggregationBuilders.count(name).field("multi"), d -> name + "=" + number(d.stream().mapToLong(x -> Set.copyOf(x.of("multi")).size()).sum()), shown);
            default -> {
                String c = randomFrom("tag", "n", "big", "ip", "multi", "flag");
                yield new Case(AggregationBuilders.cardinality(name).field(c), d -> name + "=" + number(Set.copyOf(values(d, c)).size()), shown);
            }
        };
    }

    private static DoubleStream numbers(List<Doc> docs, String f) {
        return values(docs, f).stream().mapToDouble(o -> ((Number) o).doubleValue());
    }

    // ---- levels ----

    private static long ipOrder(String ip) {
        return Long.parseLong(ip.substring(ip.lastIndexOf('.') + 1));
    }

    private static final Comparator<Object> KEYS = (a, b) -> {
        if (a instanceof Number x && b instanceof Number y) {
            return Double.compare(x.doubleValue(), y.doubleValue());
        }
        if (a instanceof String x && x.startsWith("10.") && b instanceof String y && y.startsWith("10.")) {
            return Long.compare(ipOrder(x), ipOrder(y));
        }
        return a.toString().compareTo(b.toString());
    };

    private static String key(Object k) {
        if (k instanceof ZonedDateTime z) {
            return Long.toString(z.toInstant().toEpochMilli());
        }
        return k instanceof Double d ? Double.toString(d) : k instanceof Number n ? Long.toString(n.longValue()) : k.toString();
    }

    private Case level(String name, int depth) {
        List<Case> under = new ArrayList<>();
        for (int m = randomInt(2); m > 0; m--) {
            under.add(metric(name + "m" + m));
        }
        for (int l = depth > 0 ? (rarely() ? 2 : randomInt(4) == 0 ? 0 : 1) : 0; l > 0; l--) {
            under.add(level(name + "l" + l, depth - 1));
        }
        int kind = randomInt(12);
        Function<List<Doc>, String> below = docs -> under.stream().map(c -> c.expected().apply(docs)).collect(Collectors.joining(",", "{", "}"));
        Function<Aggregations, String> shownBelow = aggs -> under.stream().map(c -> c.shown().apply(aggs.get(c.agg().getName()))).collect(Collectors.joining(",", "{", "}"));
        if (kind == 0) {
            int least = randomIntBetween(-10, 50);
            AggregationBuilder agg = AggregationBuilders.filter(name, QueryBuilders.rangeQuery("n").gte(least));
            under.forEach(c -> agg.subAggregation(c.agg()));
            return new Case(agg, docs -> {
                List<Doc> in = docs.stream().filter(d -> !d.of("n").isEmpty() && (int) d.of("n").get(0) >= least).toList();
                return name + "[" + in.size() + below.apply(in) + "]";
            }, a -> name + "[" + ((Filter) a).getDocCount() + shownBelow.apply(((Filter) a).getAggregations()) + "]");
        }
        if (kind == 10) {
            int to = randomIntBetween(0, 40);
            int from = randomIntBetween(-10, 20);
            var agg = AggregationBuilders.range(name).field("n").addUnboundedTo("low", to).addRange("mid", from, from + 15).addUnboundedFrom("high", 55);
            under.forEach(c -> agg.subAggregation(c.agg()));
            Function<Predicate<Integer>, Function<List<Doc>, String>> in = keeps -> docs -> {
                List<Doc> kept = docs.stream().filter(d -> !d.of("n").isEmpty() && keeps.test((int) d.of("n").get(0))).toList();
                return kept.size() + below.apply(kept);
            };
            return new Case(agg, docs -> name + new TreeMap<>(Map.of(
                "low", in.apply(n -> n < to).apply(docs), "mid", in.apply(n -> n >= from && n < from + 15).apply(docs), "high", in.apply(n -> n >= 55).apply(docs)
            )), a -> name + ((Range) a).getBuckets().stream().collect(Collectors.toMap(
                Range.Bucket::getKeyAsString, b -> b.getDocCount() + shownBelow.apply((Aggregations) b.getAggregations()), (x, y) -> x, TreeMap::new)));
        }
        if (kind == 11) {
            String member = "m" + randomInt(5);
            var agg = AggregationBuilders.filters(name,
                new FiltersAggregator.KeyedFilter("m", QueryBuilders.termQuery("multi", member)),
                new FiltersAggregator.KeyedFilter("rare", QueryBuilders.matchQuery("message", "rare"))
            ).otherBucket(true).otherBucketKey("other");
            under.forEach(c -> agg.subAggregation(c.agg()));
            Predicate<Doc> m = d -> d.of("multi").contains(member);
            Predicate<Doc> rare = d -> d.of("message").get(0).equals("rare");
            Function<Predicate<Doc>, Function<List<Doc>, String>> in = keeps -> docs -> {
                List<Doc> kept = docs.stream().filter(keeps).toList();
                return kept.size() + below.apply(kept);
            };
            return new Case(agg, docs -> name + new TreeMap<>(Map.of(
                "m", in.apply(m).apply(docs), "rare", in.apply(rare).apply(docs), "other", in.apply(m.or(rare).negate()).apply(docs)
            )), a -> name + ((Filters) a).getBuckets().stream().collect(Collectors.toMap(
                Filters.Bucket::getKeyAsString, b -> b.getDocCount() + shownBelow.apply((Aggregations) b.getAggregations()), (x, y) -> x, TreeMap::new)));
        }
        if (kind == 12) {
            AggregationBuilder agg = AggregationBuilders.missing(name).field("n");
            under.forEach(c -> agg.subAggregation(c.agg()));
            return new Case(agg, docs -> {
                List<Doc> in = docs.stream().filter(d -> d.of("n").isEmpty()).toList();
                return name + "[" + in.size() + below.apply(in) + "]";
            }, a -> name + "[" + ((Missing) a).getDocCount() + shownBelow.apply(((Missing) a).getAggregations()) + "]");
        }
        if (kind <= 5) {
            String f = randomFrom("tag", "multi", "multi", "n", "big", "flag", "ip");
            int size = randomFrom(1, 2, 3, 5, 100);
            int minimum = randomFrom(1, 1, 1, 0, 2);
            int by = randomInt(3);
            BucketOrder order = by == 0 ? BucketOrder.key(true) : by == 1 ? BucketOrder.key(false) : BucketOrder.count(false);
            if (minimum == 0) {
                order = BucketOrder.count(false);
                by = 2;
            }
            TermsAggregationBuilder agg = AggregationBuilders.terms(name).field(f).size(size).shardSize(5_000).order(order).minDocCount(minimum);
            Object missing = randomInt(2) > 0 ? null : switch (f) {
                case "tag" -> randomFrom("none", "t3");
                case "n" -> randomFrom(-99, 7);
                case "big" -> randomFrom(3_000_000_002L, 3L);
                case "ip" -> randomFrom("10.0.0.99", "10.0.0.3");
                case "flag" -> randomBoolean();
                default -> null;
            };
            if (missing != null) {
                agg.missing(missing);
            }
            under.forEach(c -> agg.subAggregation(c.agg()));
            int sorted = by;
            return new Case(agg, docs -> {
                Map<String, List<Doc>> groups = new HashMap<>();
                Map<String, Object> keys = new HashMap<>();
                for (Doc d : docs) {
                    List<Object> vs = d.of(f).isEmpty() && missing != null ? List.of(missing) : d.of(f);
                    for (Object v : new LinkedHashSet<>(vs.stream().map(InfinoAggregationLevelsRandomTests::key).toList())) {
                        groups.computeIfAbsent((String) v, k -> new ArrayList<>()).add(d);
                    }
                    vs.forEach(v -> keys.put(key(v), v));
                }
                List<String> order2 = new ArrayList<>(groups.keySet());
                Comparator<String> byKey = (a, b) -> KEYS.compare(keys.get(a), keys.get(b));
                order2.sort(sorted == 0 ? byKey : sorted == 1 ? byKey.reversed() : Comparator.<String>comparingInt(k -> -groups.get(k).size()).thenComparing(byKey));
                order2.removeIf(k -> groups.get(k).size() < minimum);
                long all = groups.values().stream().mapToLong(List::size).sum();
                List<String> kept = order2.subList(0, Math.min(size, order2.size()));
                long other = all - kept.stream().mapToLong(k -> groups.get(k).size()).sum();
                return name + (minimum > 1 ? "" : "~" + other) + kept.stream().map(k -> k + ":" + groups.get(k).size() + below.apply(groups.get(k))).toList();
            }, a -> name + (minimum > 1 ? "" : "~" + ((Terms) a).getSumOfOtherDocCounts()) + ((Terms) a).getBuckets().stream().filter(b -> b.getDocCount() > 0).map(
                b -> (f.equals("flag") ? b.getKeyAsString() : key(b.getKey())) + ":" + b.getDocCount() + shownBelow.apply(b.getAggregations())).toList());
        }
        boolean dates = kind >= 8;
        AggregationBuilder agg;
        Function<Object, Object> bucket;
        String f = dates ? "at" : randomFrom("n", "n", "big");
        int minimum = randomFrom(1, 1, 0, 2);
        if (dates) {
            int which = randomInt(3);
            var dh = AggregationBuilders.dateHistogram(name).field(f).minDocCount(minimum);
            if (which == 0) {
                dh.calendarInterval(DateHistogramInterval.DAY).timeZone(NY);
                bucket = v -> Instant.ofEpochMilli((long) v).atZone(NY).toLocalDate().atStartOfDay(NY).toInstant().toEpochMilli();
            } else if (which == 1) {
                dh.calendarInterval(DateHistogramInterval.DAY);
                bucket = v -> Math.floorDiv((long) v, 86_400_000L) * 86_400_000L;
            } else {
                long off = randomFrom(0L, 1_800_000L);
                dh.fixedInterval(DateHistogramInterval.hours(7)).offset(off);
                bucket = v -> Math.floorDiv((long) v - off, 7 * 3_600_000L) * 7 * 3_600_000L + off;
            }
            agg = dh;
        } else {
            double interval = f.equals("big") ? 1_000_000_000d : randomFrom(1d, 7d, 2.5d);
            double off = f.equals("big") ? 0 : randomFrom(0d, 0d, 1d);
            agg = AggregationBuilders.histogram(name).field(f).interval(interval).offset(off).minDocCount(minimum);
            bucket = v -> Math.floor((((Number) v).doubleValue() - off) / interval) * interval + off;
        }
        under.forEach(c -> agg.subAggregation(c.agg()));
        return new Case(agg, docs -> {
            TreeMap<Object, List<Doc>> groups = new TreeMap<>(KEYS);
            docs.forEach(d -> d.of(f).forEach(v -> groups.computeIfAbsent(bucket.apply(v), k -> new ArrayList<>()).add(d)));
            groups.values().removeIf(g -> g.size() < minimum);
            return name + groups.entrySet().stream().map(e -> key(e.getKey()) + ":" + e.getValue().size() + below.apply(e.getValue())).toList();
        }, a -> name + ((MultiBucketsAggregation) a).getBuckets().stream().filter(b -> b.getDocCount() > 0).map(
            b -> key(b.getKey()) + ":" + b.getDocCount() + shownBelow.apply((Aggregations) b.getAggregations())).toList());
    }

    private record Query(QueryBuilder query, Predicate<Doc> keeps) {}

    private Query query() {
        return switch (randomInt(8)) {
            case 0, 1, 2 -> new Query(QueryBuilders.matchAllQuery(), d -> true);
            case 3 -> new Query(QueryBuilders.matchQuery("message", "rare"), d -> d.of("message").get(0).equals("rare"));
            case 4 -> new Query(QueryBuilders.matchQuery("message", "word"), d -> d.of("message").get(0).equals("word"));
            case 5 -> new Query(QueryBuilders.termQuery("multi", "m1"), d -> d.of("multi").contains("m1"));
            case 6 -> new Query(QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("multi", "m1")), d -> !d.of("multi").contains("m1"));
            case 7 -> {
                int least = randomIntBetween(-20, 58);
                yield new Query(QueryBuilders.rangeQuery("n").gte(least), d -> !d.of("n").isEmpty() && (int) d.of("n").get(0) >= least);
            }
            default -> new Query(QueryBuilders.rangeQuery("uid").lt(50), d -> (int) d.of("uid").get(0) < 50);
        };
    }

    public void testLevelsAreThePlainCounts() {
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(
            new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()
        ));
        ThreadPool pool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        List<String> wrong = new ArrayList<>();
        Map<String, Integer> refused = new TreeMap<>();
        int answered = 0;
        try {
            boolean early = rarely();
            List<List<Doc>> docs = new ArrayList<>();
            int[] sizes = { randomFrom(200, 1_500, 5_000), randomFrom(100, 1_200, 4_500), randomFrom(0, 30, 300) };
            for (int t = 0; t < 3; t++) {
                docs.add(sizes[t] == 0 ? emptyTable(t) : fill(t, sizes[t], early));
            }
            if (randomBoolean()) {
                InfinoServices.bind(null, pool);
            }
            Map<Index, String> tables = new HashMap<>();
            List<Index> all = new ArrayList<>();
            for (String t : TABLES) {
                all.add(new Index(t, "_na_"));
                tables.put(all.get(all.size() - 1), t);
            }
            for (int run = 0; run < 250; run++) {
                List<Integer> picked = new ArrayList<>(randomFrom(List.of(0), List.of(1), List.of(2), List.of(0, 1), List.of(0, 1, 2), List.of(1, 2)));
                Query q = query();
                List<Case> cases = new ArrayList<>();
                for (int c = randomIntBetween(1, 3); c > 0; c--) {
                    cases.add(rarely() ? metric("a" + c) : level("a" + c, randomInt(2)));
                }
                int size = randomFrom(0, 0, 0, 10, 6_000);
                SearchSourceBuilder source = new SearchSourceBuilder().query(q.query()).size(size).trackTotalHits(true);
                if (size > 0) {
                    source.sort("uid", randomFrom(SortOrder.values())).fetchSource(randomBoolean());
                }
                cases.forEach(c -> source.aggregation(c.agg()));
                List<Doc> under = picked.stream().flatMap(t -> docs.get(t).stream()).filter(q.keeps()).toList();
                String what = picked.stream().map(t -> t + "x" + sizes[t]).toList() + " " + source;
                try {
                    var response = InfinoSearch.search(picked.stream().map(all::get).toList(), tables::get, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
                        .response();
                    if (response.getHits().getTotalHits().value() != under.size() || size > 0 && response.getHits().getHits().length != Math.min(size, under.size())) {
                        wrong.add("HITS " + response.getHits().getTotalHits() + " " + response.getHits().getHits().length + " not " + under.size() + " " + what);
                    }
                    for (Case c : cases) {
                        String expected = c.expected().apply(under);
                        String shown = c.shown().apply(response.getAggregations().get(c.agg().getName()));
                        if (!expected.equals(shown)) {
                            int at = 0;
                            while (at < Math.min(expected.length(), shown.length()) && expected.charAt(at) == shown.charAt(at)) {
                                at++;
                            }
                            at = Math.max(0, at - 60);
                            wrong.add("\n    expected .." + cut(expected, at) + "\n    shown    .." + cut(shown, at) + "\n    in " + c.agg().getName() + " " + what);
                        }
                    }
                    answered++;
                } catch (StackOverflowError e) {
                    wrong.add("StackOverflowError " + what);
                } catch (MultiBucketConsumerService.TooManyBucketsException e) {
                    refused.merge("too many buckets", 1, Integer::sum);
                } catch (InfinoNative.InfinoException e) {
                    // The engine refuses a statement of too many conditions as a bad request.
                    if (e.status() == RestStatus.BAD_REQUEST) {
                        refused.merge("bad request", 1, Integer::sum);
                    } else {
                        wrong.add(e + " " + what);
                    }
                } catch (IllegalArgumentException e) {
                    refused.merge(String.valueOf(e.getMessage()).replaceAll("\\[[^\\]]*\\]|\\d+", "_"), 1, Integer::sum);
                } catch (RuntimeException e) {
                    wrong.add(e + " " + (e.getStackTrace().length > 0 ? e.getStackTrace()[0] : "") + " " + what);
                }
            }
        } finally {
            InfinoServices.bind(null, null);
            terminate(pool);
            for (String t : TABLES) {
                InfinoNative.dropTable(t);
            }
        }
        assertEquals(Collections.emptyList(), wrong.stream().limit(3).toList());
        assertTrue("answered " + answered + ", refused " + refused, answered > 100);
    }

    private static List<Doc> emptyTable(int t) {
        InfinoNative.dropTable(TABLES[t]);
        InfinoNative.ensureTable(TABLES[t], "{\"properties\":{" + (t == 2 ? "" : "\"tag\":{\"type\":\"keyword\"},") + FIELDS + "}}");
        return List.of();
    }

    private static String cut(String s, int at) {
        return s.substring(at, Math.min(s.length(), at + 220));
    }
}
