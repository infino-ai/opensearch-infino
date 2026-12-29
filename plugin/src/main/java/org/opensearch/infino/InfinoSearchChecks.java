/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.regex.Regex;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.BoostingQueryBuilder;
import org.opensearch.index.query.ConstantScoreQueryBuilder;
import org.opensearch.index.query.DisMaxQueryBuilder;
import org.opensearch.index.query.FuzzyQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.PrefixQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.RegexpQueryBuilder;
import org.opensearch.index.query.ScriptQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;
import org.opensearch.index.query.functionscore.FunctionScoreQueryBuilder;
import org.opensearch.index.query.functionscore.ScriptScoreQueryBuilder;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchService;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.FilterAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.aggregations.bucket.terms.SignificantTermsAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.opensearch.search.aggregations.support.ValueType;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.FieldAndFormat;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.rescore.RescorerBuilder;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The checks a shard makes of a search as written, made for the indices the
 * plugin serves, whose shards never see it as written: the index's limits on
 * the rescore window, docvalue and script fields and a terms query's terms,
 * the queries {@code search.allow_expensive_queries: false} refuses,
 * wherever in the search a query sits, {@code stored_fields: _none_}
 * alongside the source or {@code fields}, and a {@code token_count} field
 * without doc values in {@code docvalue_fields}.
 * Each is refused with stock's message, as a bad request.
 */
final class InfinoSearchChecks {
    private InfinoSearchChecks() {}

    /** The mapped types whose prefix, wildcard, regexp, fuzzy and range queries are expensive. */
    private static final Set<String> STRING_TYPES = Set.of("text", "match_only_text", "keyword");

    /** Refuse {@code source} over {@code indices} as a shard of each would. */
    static void check(SearchSourceBuilder source, List<IndexMetadata> indices, boolean allowExpensive) {
        for (IndexMetadata index : indices) {
            Settings settings = index.getSettings();
            // The mapping is read once for an index, for every check that needs its fields.
            Map<String, Object> properties = properties(index.mapping());
            // The one check a search with no source can fail: it lists documents over every time there is.
            InfinoSearchWindow.check(source, index, properties, System::currentTimeMillis);
            if (source == null) {
                continue;
            }
            checkRescores(source, settings);
            checkFields(source, settings);
            if (source.aggregations() != null) {
                checkIncludeExclude(source.aggregations().getAggregatorFactories(), settings, properties);
            }
            checkTokenCountDocValues(source, index.mapping());
            checkRangeFetchFields(source, index.mapping());
            if (source.storedFields() != null) {
                checkNoStoredFields(source);
                String stored = storedField(properties, source.storedFields().fieldNames());
                if (stored != null) {
                    throw storedFieldRefused(stored, index.getIndex().getName());
                }
            }
            int maxTerms = IndexSettings.MAX_TERMS_COUNT_SETTING.get(settings);
            for (QueryBuilder query : queries(source)) {
                checkQuery(query, maxTerms, allowExpensive, properties);
            }
            for (QueryBuilder query : highlightQueries(source)) {
                checkQuery(query, maxTerms, allowExpensive, properties);
            }
        }
    }

    /**
     * Every query the search holds, each of which a shard builds and checks:
     * its query, its post filter, the query of a filter or filters
     * aggregation and a significant terms aggregation's background filter at
     * any depth, and a rescore's query.
     */
    static List<QueryBuilder> queries(SearchSourceBuilder source) {
        List<QueryBuilder> all = new ArrayList<>();
        all.add(source.query());
        all.add(source.postFilter());
        if (source.aggregations() != null) {
            aggregationQueries(source.aggregations().getAggregatorFactories(), all);
        }
        if (source.rescores() != null) {
            for (RescorerBuilder<?> rescore : source.rescores()) {
                if (rescore instanceof QueryRescorerBuilder query) {
                    all.add(query.getRescoreQuery());
                }
            }
        }
        all.removeIf(Objects::isNull);
        return all;
    }

    /** The queries a highlight asks to be built, which a shard checks as it checks the search's own. */
    private static List<QueryBuilder> highlightQueries(SearchSourceBuilder source) {
        HighlightBuilder highlight = source.highlighter();
        if (highlight == null) {
            return List.of();
        }
        List<QueryBuilder> all = new ArrayList<>();
        all.add(highlight.highlightQuery());
        for (HighlightBuilder.Field field : highlight.fields()) {
            all.add(field.highlightQuery());
        }
        all.removeIf(Objects::isNull);
        return all;
    }

    /** The mapped types whose terms are not strings: stock refuses a regular expression include on them with an error of its own. */
    private static final Set<String> NON_STRING_TYPES = Set.of(
        "long",
        "integer",
        "short",
        "byte",
        "double",
        "float",
        "half_float",
        "scaled_float",
        "unsigned_long",
        "boolean",
        "ip",
        "date",
        "date_nanos"
    );

    /**
     * Read every terms aggregation's regular expression include/exclude over
     * strings ({@link #readsStrings}) as each shard of stock reads it, under the index's
     * {@code index.max_regex_length}: a pattern past it, one this release's
     * Lucene cannot parse, or one too complex to determinize fails with
     * stock's own exception. One too large to build is refused before.
     */
    private static void checkIncludeExclude(Collection<AggregationBuilder> aggregations, Settings settings, Map<String, Object> properties) {
        for (AggregationBuilder agg : aggregations) {
            if (agg instanceof TermsAggregationBuilder terms
                && terms.includeExclude() != null
                && terms.includeExclude().isRegexBased()
                && readsStrings(terms, properties)) {
                int maxLength = IndexSettings.MAX_REGEX_LENGTH_SETTING.get(settings);
                Map<String, Object> body = InfinoAggregationProcessor.bodyOf(terms, TermsAggregationBuilder.NAME);
                String include = (String) body.get("include");
                String exclude = (String) body.get("exclude");
                // Stock builds the include before it checks the exclude's length, so the include's size is checked even beside a too long exclude.
                if (include == null || include.length() <= maxLength) {
                    InfinoIncludeExclude.checkPatterns(include, exclude == null || exclude.length() <= maxLength ? exclude : null);
                }
                terms.includeExclude().convertToStringFilter(DocValueFormat.RAW, maxLength);
            }
            checkIncludeExclude(agg.getSubAggregations(), settings, properties);
        }
    }

    /**
     * Whether stock reads a terms aggregation's values as strings, and so
     * builds its regular expression include/exclude under the index's
     * length limit: a field mapped to a string type (a value script
     * included), or else a script or a {@code missing} value of no other
     * value type. A field the index does not map, with no {@code missing},
     * has no values, and stock builds no filter for it.
     */
    private static boolean readsStrings(TermsAggregationBuilder terms, Map<String, Object> properties) {
        if (terms.field() != null) {
            if (field(properties, terms.field()) instanceof Map<String, Object> mapped) {
                return NON_STRING_TYPES.contains(String.valueOf(mapped.get("type"))) == false;
            }
            if (terms.missing() == null) {
                return false;
            }
        }
        return terms.userValueTypeHint() == null || terms.userValueTypeHint() == ValueType.STRING;
    }

    private static void aggregationQueries(Collection<AggregationBuilder> aggregations, List<QueryBuilder> all) {
        for (AggregationBuilder agg : aggregations) {
            if (agg instanceof FilterAggregationBuilder filter) {
                all.add(filter.getFilter());
            } else if (agg instanceof FiltersAggregationBuilder filters) {
                for (FiltersAggregator.KeyedFilter keyed : filters.filters()) {
                    all.add(keyed.filter());
                }
            } else if (agg instanceof SignificantTermsAggregationBuilder significant) {
                all.add(significant.backgroundFilter());
            }
            aggregationQueries(agg.getSubAggregations(), all);
        }
    }

    private static void checkRescores(SearchSourceBuilder source, Settings settings) {
        if (source.rescores() == null) {
            return;
        }
        int max = IndexSettings.MAX_RESCORE_WINDOW_SETTING.get(settings);
        for (RescorerBuilder<?> rescore : source.rescores()) {
            Integer window = rescore.windowSize();
            if (window != null && window > max) {
                throw new IllegalArgumentException(
                    "Rescore window [" + window + "] is too large. It must be less than [" + max + "]. This prevents allocating massive heaps for storing the results "
                        + "to be rescored. This limit can be set by changing the [" + IndexSettings.MAX_RESCORE_WINDOW_SETTING.getKey() + "] index level setting."
                );
            }
        }
    }

    private static void checkFields(SearchSourceBuilder source, Settings settings) {
        if (source.docValueFields() != null) {
            int max = IndexSettings.MAX_DOCVALUE_FIELDS_SEARCH_SETTING.get(settings);
            // A pattern counts the fields it matches; only named fields are counted here.
            long named = source.docValueFields().stream().filter(f -> !Regex.isSimpleMatchPattern(f.field)).count();
            if (named > max) {
                throw new IllegalArgumentException(
                    "Trying to retrieve too many docvalue_fields. Must be less than or equal to: [" + max + "] but was [" + named + "]. This limit can be set by changing the ["
                        + IndexSettings.MAX_DOCVALUE_FIELDS_SEARCH_SETTING.getKey() + "] index level setting."
                );
            }
        }
        if (source.scriptFields() != null && source.size() != 0) {
            int max = IndexSettings.MAX_SCRIPT_FIELDS_SETTING.get(settings);
            if (source.scriptFields().size() > max) {
                throw new IllegalArgumentException(
                    "Trying to retrieve too many script_fields. Must be less than or equal to: [" + max + "] but was [" + source.scriptFields().size()
                        + "]. This limit can be set by changing the [" + IndexSettings.MAX_SCRIPT_FIELDS_SETTING.getKey() + "] index level setting."
                );
            }
        }
    }

    /**
     * A {@code docvalue_fields} entry, by name or pattern, naming a
     * {@code token_count} field without doc values ({@link InfinoTokenCounts}):
     * stock has no field data to read its counts from. Stock keeps a token count as an
     * {@code integer} field, so its message names that type.
     */
    static void checkTokenCountDocValues(SearchSourceBuilder source, MappingMetadata mapping) {
        if (source.docValueFields() == null || source.docValueFields().isEmpty()) {
            return;
        }
        for (Map.Entry<String, Boolean> e : InfinoTokenCounts.fields(mapping).entrySet()) {
            if (!e.getValue() && source.docValueFields().stream().anyMatch(f -> Regex.simpleMatch(f.field, e.getKey()))) {
                throw new IllegalArgumentException(
                    "Can't load fielddata on [" + e.getKey() + "] because fielddata is unsupported on fields of type [integer]. Use doc values instead."
                );
            }
        }
    }

    /**
     * A {@code fields} entry with a {@code format}, by name or pattern,
     * reaching a range field that is not a {@code date_range}, in the
     * request's own {@code fields} or a {@code top_hits} aggregation's at
     * any depth: stock's range fetcher has no date format to apply it to and
     * fails the request. Refused before the search runs ({@link
     * InfinoRangeFetch#requested}), where hits are returned. A range field
     * reached without a format is served.
     */
    static void checkRangeFetchFields(SearchSourceBuilder source, MappingMetadata mapping) {
        List<List<FieldAndFormat>> fetched = new ArrayList<>();
        if (source.size() != 0 && source.fetchFields() != null && !source.fetchFields().isEmpty()) {
            fetched.add(source.fetchFields());
        }
        if (source.aggregations() != null) {
            topHitsFetchFields(source.aggregations().getAggregatorFactories(), fetched);
        }
        // A request with no fields reads nothing of the mapping's range fields.
        if (fetched.isEmpty()) {
            return;
        }
        InfinoRangeFetch ranges = InfinoRangeFetch.of(mapping);
        for (List<FieldAndFormat> fields : fetched) {
            ranges.requested(fields);
        }
    }

    /** Each {@code top_hits} aggregation's {@code fields}, at any depth, where it returns hits. */
    private static void topHitsFetchFields(Collection<AggregationBuilder> aggregations, List<List<FieldAndFormat>> out) {
        for (AggregationBuilder agg : aggregations) {
            if (agg instanceof TopHitsAggregationBuilder topHits && topHits.size() != 0 && topHits.fetchFields() != null && !topHits.fetchFields().isEmpty()) {
                out.add(topHits.fetchFields());
            }
            topHitsFetchFields(agg.getSubAggregations(), out);
        }
    }

    /** {@code stored_fields: _none_} leaves a hit nothing to show, so it cannot ask for the source or for fields. */
    static void checkNoStoredFields(SearchSourceBuilder source) {
        if (source.storedFields() == null || source.storedFields().fetchFields()) {
            return;
        }
        if (source.fetchSource() != null && source.fetchSource().fetchSource()) {
            throw new IllegalArgumentException("[stored_fields] cannot be disabled if [_source] is requested");
        }
        if (source.fetchFields() != null) {
            throw new IllegalArgumentException("[stored_fields] cannot be disabled when using the [fields] option");
        }
    }

    private static void checkQuery(QueryBuilder qb, int maxTerms, boolean allowExpensive, Map<String, Object> properties) {
        if (qb == null) {
            return;
        }
        // A shard answers a terms query on a field its index does not map with nothing, before it counts the terms.
        if (qb instanceof TermsQueryBuilder terms && terms.values() != null && terms.values().size() > maxTerms && mapped(properties, terms.fieldName())) {
            throw new IllegalArgumentException(
                "The number of terms [" + terms.values().size() + "] used in the Terms Query request has exceeded the allowed maximum of [" + maxTerms + "]. "
                    + "This maximum can be set by changing the [" + IndexSettings.MAX_TERMS_COUNT_SETTING.getKey() + "] index level setting."
            );
        }
        if (!allowExpensive) {
            String refused = expensive(qb, properties);
            if (refused != null) {
                throw new IllegalArgumentException(refused + " cannot be executed when '" + SearchService.ALLOW_EXPENSIVE_QUERIES.getKey() + "' is set to false."
                    + (qb instanceof PrefixQueryBuilder ? " For optimised prefix queries on text fields please enable [index_prefixes]." : ""));
            }
        }
        for (QueryBuilder inner : inner(qb)) {
            checkQuery(inner, maxTerms, allowExpensive, properties);
        }
    }

    /** Whether the index maps the field: in its mapping, or one of the metadata fields every index has. */
    private static boolean mapped(Map<String, Object> properties, String name) {
        return name != null && (name.startsWith("_") || field(properties, name) != null);
    }

    /** What stock names a query {@code search.allow_expensive_queries: false} refuses, or null when it does not refuse it. */
    private static String expensive(QueryBuilder qb, Map<String, Object> properties) {
        if (qb instanceof ScriptQueryBuilder) {
            return "[script] queries";
        }
        if (qb instanceof ScriptScoreQueryBuilder) {
            return "[script score] queries";
        }
        if (qb instanceof NestedQueryBuilder) {
            return "[joining] queries";
        }
        if (qb instanceof PrefixQueryBuilder p) {
            Map<String, Object> field = field(properties, p.fieldName());
            return stringField(field) && !field.containsKey("index_prefixes") ? "[prefix] queries" : null;
        }
        if (qb instanceof WildcardQueryBuilder w) {
            return stringField(field(properties, w.fieldName())) ? "[wildcard] queries" : null;
        }
        if (qb instanceof RegexpQueryBuilder r) {
            return stringField(field(properties, r.fieldName())) ? "[regexp] queries" : null;
        }
        if (qb instanceof FuzzyQueryBuilder f) {
            return stringField(field(properties, f.fieldName())) ? "[fuzzy] queries" : null;
        }
        if (qb instanceof RangeQueryBuilder r) {
            return stringField(field(properties, r.fieldName())) ? "[range] queries on [text] or [keyword] fields" : null;
        }
        return null;
    }

    /** The queries a compound query holds. */
    static List<QueryBuilder> inner(QueryBuilder qb) {
        if (qb instanceof BoolQueryBuilder b) {
            List<QueryBuilder> all = new ArrayList<>(b.must());
            all.addAll(b.filter());
            all.addAll(b.should());
            all.addAll(b.mustNot());
            return all;
        }
        if (qb instanceof ConstantScoreQueryBuilder c) {
            return List.of(c.innerQuery());
        }
        if (qb instanceof BoostingQueryBuilder b) {
            return List.of(b.positiveQuery(), b.negativeQuery());
        }
        if (qb instanceof DisMaxQueryBuilder d) {
            return d.innerQueries();
        }
        if (qb instanceof FunctionScoreQueryBuilder f) {
            return List.of(f.query());
        }
        if (qb instanceof ScriptScoreQueryBuilder s) {
            return List.of(s.query());
        }
        if (qb instanceof NestedQueryBuilder n) {
            return List.of(n.query());
        }
        return List.of();
    }

    private static boolean stringField(Map<String, Object> field) {
        return field != null && STRING_TYPES.contains(String.valueOf(field.get("type")));
    }

    /** The mapped types whose per-document values a shard does not read for an aggregation, unless the field maps {@code fielddata: true}. */
    private static final Set<String> TEXT_TYPES = Set.of("text", "match_only_text");

    /** The mapped types a shard reads as strings or addresses, which the aggregations of {@link #NUMERIC_AGGREGATIONS} do not read. */
    private static final Set<String> NOT_NUMERIC_TYPES = Set.of("keyword", "constant_keyword", "wildcard", "version", "ip");

    /** The aggregations a shard builds over numbers, dates and booleans only. */
    private static final Set<String> NUMERIC_AGGREGATIONS = Set.of(
        "avg",
        "sum",
        "min",
        "max",
        "stats",
        "extended_stats",
        "percentiles",
        "percentile_ranks",
        "median_absolute_deviation",
        "histogram",
        "date_histogram",
        "range",
        "date_range"
    );

    /** A field that an aggregation of the type {@code by} reads. */
    record FieldRead(String field, String by) {}

    /** The fields the aggregations of {@code source} read, at any depth, each once in the order they name them. */
    static Set<FieldRead> fieldReads(SearchSourceBuilder source) {
        Set<FieldRead> reads = new LinkedHashSet<>();
        if (source != null && source.aggregations() != null) {
            addFieldReads(source.aggregations().getAggregatorFactories(), reads);
        }
        return reads;
    }

    private static void addFieldReads(Collection<AggregationBuilder> aggregations, Set<FieldRead> reads) {
        for (AggregationBuilder agg : aggregations) {
            if (agg instanceof ValuesSourceAggregationBuilder<?> v && v.field() != null) {
                reads.add(new FieldRead(v.field(), agg.getType()));
            } else if (agg instanceof CompositeAggregationBuilder c) {
                for (CompositeValuesSourceBuilder<?> s : c.sources()) {
                    if (s.field() != null) {
                        reads.add(new FieldRead(s.field(), agg.getType()));
                    }
                }
            }
            addFieldReads(agg.getSubAggregations(), reads);
        }
    }

    /**
     * Why a shard of an index mapped as {@code mapping} fails to build the
     * aggregations that read {@code reads}, with stock's message, or null when
     * it builds them: one of them reads a text field without
     * {@code fielddata: true}, or reads a keyword or ip field where it reads
     * numbers (an avg, a percentiles, a histogram).
     */
    static String unaggregatable(Set<FieldRead> reads, MappingMetadata mapping) {
        Map<FieldRead, Optional<String>> answered = mapping == null ? new HashMap<>() : UNAGGREGATABLE.get(mapping);
        for (FieldRead read : reads) {
            Optional<String> why = answered.get(read);
            if (why == null) {
                why = Optional.ofNullable(refusal(read, properties(mapping)));
                if (answered.size() < MAX_ANSWERED_READS) {
                    answered.put(read, why);
                }
            }
            if (why.isPresent()) {
                return why.get();
            }
        }
        return null;
    }

    /** How many reads each mapping keeps {@link #unaggregatable} answers for: a request may name any field, mapped or not. */
    private static final int MAX_ANSWERED_READS = 1_000;

    /** Why each mapping refuses a read, empty where it does not: a search over many indices asks the same of each on every request. */
    private static final InfinoPerMapping<Map<FieldRead, Optional<String>>> UNAGGREGATABLE = new InfinoPerMapping<>(
        mapping -> new ConcurrentHashMap<>()
    );

    /** {@link #unaggregatable} of one read, by the mapping's {@code properties}. */
    private static String refusal(FieldRead read, Map<String, Object> properties) {
        Map<String, Object> field = lookup(properties, read.field());
        // Stock names the field the shard reads: an alias's target.
        String path = read.field();
        if (field != null && "alias".equals(field.get("type")) && field.get("path") instanceof String target) {
            path = target;
            field = lookup(properties, target);
        }
        if (field == null) {
            return null;
        }
        String type = String.valueOf(field.get("type"));
        if (TEXT_TYPES.contains(type) && Boolean.parseBoolean(String.valueOf(field.get("fielddata"))) == false) {
            return "Text fields are not optimised for operations that require per-document field data like aggregations and sorting, "
                + "so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on ["
                + path
                + "] in order to load field data by uninverting the inverted index. Note that this can use significant memory.";
        }
        if (NOT_NUMERIC_TYPES.contains(type) && NUMERIC_AGGREGATIONS.contains(read.by())) {
            return "Field [" + path + "] of type [" + type + "] is not supported for aggregation [" + read.by() + "]";
        }
        return null;
    }

    /**
     * How many fields ({@link #fieldsIn}) the kept parsed {@code properties}
     * hold together, the least recently read mappings let go first. A parsed
     * mapping of 5,000 strings as dynamic mapping writes them, each a text
     * field with a keyword multi-field, 10,000 fields by that count, holds
     * about 4.4 MiB of heap, so this bounds the cache near 140 MiB however
     * many indices a node serves. Weighed by fields rather than counted by
     * mapping, the indices one search reads stay parsed when there are many
     * of them with smaller mappings: a search over 99 indices in an
     * application's test suite, 57 distinct mappings of 1,590 fields each,
     * read every mapping again on every request when at most 32 mappings
     * were kept.
     */
    static final long MAX_KEPT_FIELDS = 320_000;

    /**
     * Each mapping's {@code properties}, parsed once: a search reads them for
     * its checks, its token counts and its aggregations, and parsing a large
     * mapping's source again for each costs a selective search about as much
     * as the engine call that answers it. Keyed by the mapping, so a changed
     * mapping is read afresh; the ones kept hold at most
     * {@link #MAX_KEPT_FIELDS} fields ({@link #fieldsIn}), so a mapping the
     * cluster state no longer holds falls out in time. One exception: the
     * mapping read last is kept even when it alone holds more.
     */
    private static final InfinoPerMapping<Map<String, Object>> PROPERTIES = new InfinoPerMapping<>(
        mapping -> readOnly(mapping.sourceAsMap().get("properties")),
        InfinoSearchChecks::fieldsIn,
        MAX_KEPT_FIELDS
    );

    /** The fields {@code properties} describes, at any depth, a multi-field among them; at least 1. */
    static long fieldsIn(Map<String, Object> properties) {
        long n = 1;
        for (Object v : properties.values()) {
            n += fieldsUnder(v);
        }
        return n;
    }

    private static long fieldsUnder(Object value) {
        if (!(value instanceof Map<?, ?> m)) {
            return 0;
        }
        long n = 1;
        for (Object v : m.values()) {
            n += v instanceof Map<?, ?> inner ? descendants(inner) : 0;
        }
        return n;
    }

    /** The fields under one of a field's own objects ({@code properties} or {@code fields}): each of its map values. */
    private static long descendants(Map<?, ?> m) {
        long n = 0;
        for (Object v : m.values()) {
            n += fieldsUnder(v);
        }
        return n;
    }

    /**
     * The {@code properties} of {@code mapping}, read only: every caller
     * shares one copy, so none may change it. A caller that needs to change
     * it copies it first, for example {@code new HashMap<>(properties(m))}.
     */
    static Map<String, Object> properties(MappingMetadata mapping) {
        return mapping == null ? Map.of() : PROPERTIES.get(mapping);
    }

    /**
     * The paths of the mapping's {@code nested} objects, at any depth: stock
     * indexes each of their objects as a document of its own, so a top-level
     * hit has no doc value under one.
     */
    static Set<String> nestedPaths(MappingMetadata mapping) {
        return mapping == null ? Set.of() : NESTED_PATHS.get(mapping);
    }

    /**
     * Each mapping's nested paths, found once: a search over many indices
     * otherwise walks every field of each one's mapping on every request.
     */
    private static final InfinoPerMapping<Set<String>> NESTED_PATHS = new InfinoPerMapping<>(mapping -> {
        Set<String> out = new LinkedHashSet<>();
        collectNested("", properties(mapping), out);
        return Collections.unmodifiableSet(out);
    });

    @SuppressWarnings("unchecked")
    private static void collectNested(String prefix, Map<String, Object> properties, Set<String> out) {
        for (Map.Entry<String, Object> e : properties.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> field)) {
                continue;
            }
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            if ("nested".equals(field.get("type"))) {
                out.add(path);
            }
            if (field.get("properties") instanceof Map<?, ?> children) {
                collectNested(path, (Map<String, Object>) children, out);
            }
        }
    }

    /** {@code node}, a mapping's parsed {@code properties}, as a map no caller can change, at any depth. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> readOnly(Object node) {
        return node instanceof Map<?, ?> m ? (Map<String, Object>) readOnlyValue(m) : Map.of();
    }

    private static Object readOnlyValue(Object node) {
        if (node instanceof Map<?, ?> m) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            m.forEach((k, v) -> copy.put(k, readOnlyValue(v)));
            return Collections.unmodifiableMap(copy);
        }
        if (node instanceof List<?> l) {
            List<Object> copy = new ArrayList<>(l.size());
            l.forEach(v -> copy.add(readOnlyValue(v)));
            return Collections.unmodifiableList(copy);
        }
        return node;
    }

    /**
     * The first of {@code names} that {@code properties} maps with {@code store: true},
     * or null when none is. A pattern is not matched: a request for every stored
     * field, as a dashboard's search sends, reads the source as it always has.
     */
    static String storedField(Map<String, Object> properties, List<String> names) {
        if (names == null) {
            return null;
        }
        for (String name : names) {
            Map<String, Object> field = Regex.isSimpleMatchPattern(name) ? null : field(properties, name);
            if (field != null && Boolean.parseBoolean(String.valueOf(field.get("store")))) {
                return name;
            }
        }
        return null;
    }

    /** The refusal of a request for the values of {@code field}, which {@code index} stores apart from the source. */
    static IllegalArgumentException storedFieldRefused(String field, String index) {
        // The table keeps the source, not the values a stored field holds apart from it.
        return new IllegalArgumentException("[infino] the stored field [" + field + "] of [" + index + "] is not served by the table; read it from _source");
    }

    /** A field's mapping by its full name, through objects and multi-fields, an alias followed; null when it is not mapped. */
    static Map<String, Object> field(Map<String, Object> properties, String name) {
        Map<String, Object> field = lookup(properties, name);
        if (field != null && "alias".equals(field.get("type")) && field.get("path") instanceof String path) {
            return lookup(properties, path);
        }
        return field;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> lookup(Map<String, Object> properties, String name) {
        if (properties == null || name == null) {
            return null;
        }
        if (properties.get(name) instanceof Map<?, ?> direct) {
            return (Map<String, Object>) direct;
        }
        for (int dot = name.indexOf('.'); dot > 0; dot = name.indexOf('.', dot + 1)) {
            if (properties.get(name.substring(0, dot)) instanceof Map<?, ?> parent) {
                String rest = name.substring(dot + 1);
                for (String children : List.of("properties", "fields")) {
                    if (parent.get(children) instanceof Map<?, ?> m) {
                        Map<String, Object> found = lookup((Map<String, Object>) m, rest);
                        if (found != null) {
                            return found;
                        }
                    }
                }
            }
        }
        return null;
    }
}
