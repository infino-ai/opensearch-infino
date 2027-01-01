/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchSecurityException;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.WeakIdentityMap;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Rounding;
import org.opensearch.common.cache.Cache;
import org.opensearch.common.cache.CacheBuilder;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.common.time.DateFormatter;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.CachedSupplier;
import org.opensearch.common.util.Comparators;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoQueryTranslator.Translation;
import org.opensearch.infino.InfinoSearch.Plan;
import org.opensearch.infino.InfinoScriptTranslator.Sql;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.infino.InfinoSearch.SortSpec;
import org.opensearch.script.Script;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.InternalOrder;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.BucketUtils;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.DateHistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.HistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.FilterAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.aggregations.bucket.filter.InternalFilters;
import org.opensearch.search.aggregations.bucket.global.GlobalAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.DateIntervalWrapper;
import org.opensearch.search.aggregations.bucket.histogram.DoubleBounds;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.InternalDateHistogram;
import org.opensearch.search.aggregations.bucket.histogram.InternalHistogram;
import org.opensearch.search.aggregations.bucket.histogram.LongBounds;
import org.opensearch.search.aggregations.bucket.missing.MissingAggregationBuilder;
import org.opensearch.search.aggregations.bucket.missing.MissingOrder;
import org.opensearch.search.aggregations.bucket.range.DateRangeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.range.InternalDateRange;
import org.opensearch.search.aggregations.bucket.range.InternalRange;
import org.opensearch.search.aggregations.bucket.range.RangeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.range.RangeAggregator;
import org.opensearch.search.aggregations.bucket.terms.LongTerms;
import org.opensearch.search.aggregations.bucket.terms.SignificantStringTerms;
import org.opensearch.search.aggregations.bucket.terms.SignificantTermsAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.StringTerms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregator;
import org.opensearch.search.aggregations.bucket.terms.UnmappedSignificantTerms;
import org.opensearch.search.aggregations.bucket.terms.UnmappedTerms;
import org.opensearch.search.aggregations.bucket.terms.heuristic.JLHScore;
import org.opensearch.search.aggregations.bucket.terms.heuristic.ScriptHeuristic;
import org.opensearch.search.aggregations.bucket.terms.heuristic.SignificanceHeuristic;
import org.opensearch.search.aggregations.metrics.AvgAggregationBuilder;
import org.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder;
import org.opensearch.search.aggregations.metrics.InternalAvg;
import org.opensearch.search.aggregations.metrics.InternalHDRPercentileRanks;
import org.opensearch.search.aggregations.metrics.InternalHDRPercentiles;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.aggregations.metrics.InternalMin;
import org.opensearch.search.aggregations.metrics.InternalStats;
import org.opensearch.search.aggregations.metrics.InternalSum;
import org.opensearch.search.aggregations.metrics.InternalTDigestPercentiles;
import org.opensearch.search.aggregations.metrics.InternalTopHits;
import org.opensearch.search.aggregations.metrics.InternalValueCount;
import org.opensearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.opensearch.search.aggregations.metrics.MinAggregationBuilder;
import org.opensearch.search.aggregations.metrics.PercentileRanksAggregationBuilder;
import org.opensearch.search.aggregations.metrics.PercentilesAggregationBuilder;
import org.opensearch.search.aggregations.metrics.PercentilesConfig;
import org.opensearch.search.aggregations.metrics.StatsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.SumAggregationBuilder;
import org.opensearch.search.aggregations.metrics.TDigestState;
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.ValueCountAggregationBuilder;
import org.opensearch.search.aggregations.support.ValueType;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.fetch.subphase.FieldAndFormat;
import org.opensearch.search.sort.SortOrder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.HdrHistogram.DoubleHistogram;

import static org.opensearch.infino.InfinoQueryTranslator.literal;
import static org.opensearch.infino.InfinoQueryTranslator.quoteIdent;

/**
 * Serves aggregations from Infino SQL for Infino-backed indices, over the
 * table's typed columns, scoped by the same relation and predicate the hits
 * use (so a full-text query scopes its aggregations through the engine's
 * token index, never through a materialized id list). Where the engine has
 * counted a column's values already they are taken from it, and where the
 * query keeps few rows ({@link #MAX_WALKED_ROWS}) those are read once and
 * grouped here; a statement answers the rest.
 *
 * <p>Four kinds of aggregation are planned:
 * <ul>
 *   <li><b>metrics</b> ({@code value_count}, {@code sum}, {@code avg},
 *       {@code min}, {@code max}, {@code cardinality}, {@code percentiles},
 *       {@code percentile_ranks}): aggregate columns of the query at their
 *       level;</li>
 *   <li><b>grouped buckets</b> ({@code terms}, {@code date_histogram},
 *       {@code histogram}): a chain of consecutive grouped levels is answered
 *       with one {@code GROUP BY} per depth, each level grouping by every key
 *       above it, with the per-parent size of a terms level applied by a
 *       window function, and the rows folded into nested buckets;
 *       {@code composite} is one such level over several keys, paged by a
 *       keyset predicate, and {@code significant_terms} one whose buckets
 *       carry a second, background count over the whole table;</li>
 *   <li><b>explicit buckets</b> ({@code filters}, {@code range},
 *       {@code date_range}): one query per bucket, the bucket's predicate
 *       added to the request's, since buckets may overlap;</li>
 *   <li><b>top hits</b> ({@code top_hits}): the first rows of a bucket in
 *       the requested order, one window statement per grouped level (the
 *       window partitioned by the level's keys) and one statement per
 *       explicit bucket.</li>
 * </ul>
 * Pipeline aggregations need nothing here: the final reduction computes them
 * from the buckets returned. A request with an aggregation outside this
 * surface is refused with the reason, rather than answered empty.
 */
public class InfinoAggregationProcessor {

    private static final Logger log = InfinoLog.getLogger(InfinoAggregationProcessor.class);
    /** Buckets a terms level may return; past this the window is not worth a GROUP BY. */
    private static final int MAX_TERMS_SIZE = 10_000;
    /**
     * Groups a top terms level may have for its buckets to be picked here
     * rather than by a window statement: the bare GROUP BY is answered from
     * the table's statistics, the window over it is not, but every group
     * crosses the bridge to be picked here. Measured on a size 10 level, the
     * picking is ahead up to about a thousand groups and the window from
     * about fifteen hundred.
     */
    private static final int MAX_GROUPS_PICKED_HERE = 1_000;

    /**
     * The most distinct values of a keyword column read across to be kept by
     * a terms level's include/exclude here ({@link #filteredValueCounts});
     * past it the level's statement tests the pattern instead.
     */
    private static final int MAX_VALUES_FILTERED_HERE = 100_000;

    /** The alias the request's total takes when it is read beside the root metrics. */
    private static final String TOTAL_ALIAS = "request_total";
    /** The most buckets a significant_terms level or top hits are read under at once. */
    private static final int MAX_PARENT_TUPLES = 1_000;
    /** Terms a significant_terms background reads in one IN list. */
    private static final int MAX_PREFETCHED_ROWS = MAX_TERMS_SIZE;
    /**
     * Rows the batched significant_terms foreground ({@link #prefetchSignificant})
     * may return, every term of every parent bucket. One response holds them
     * all, where a bucket read on its own holds one bucket's; past this many
     * each bucket reads its own.
     */
    private static final int MAX_BATCHED_FOREGROUND_ROWS = 100_000;

    /** The groups of more rows than this are computed by the engine, never here from the rows. */
    static final int MAX_WALKED_ROWS = 4096;

    /** The most bytes those rows' values may take as they are handed over, a KiB a row. */
    static final int MAX_WALKED_BYTES = MAX_WALKED_ROWS << 10;

    /** The most rows one search keeps of all its tables together, beside those being read, to compute groups over several of them from. */
    static final int MAX_KEPT_ROWS = 16 * MAX_WALKED_ROWS;

    /** The earliest and latest epoch milliseconds a nanosecond timestamp in an i64 holds, which date text is read as. */
    private static final long NANOS_MIN_MILLIS = Long.MIN_VALUE / 1_000_000L;
    private static final long NANOS_MAX_MILLIS = Long.MAX_VALUE / 1_000_000L;
    /** The Arrow type of a date in UTC epoch milliseconds, as a cast names it: what a date key is computed in. */
    private static final String UTC_MILLIS = "'Timestamp(Millisecond, Some(\"UTC\"))'";
    /** The Arrow type a mapped date's column holds, which a date the index does not map is read as. */
    private static final String UNMAPPED_DATE_TYPE = "Timestamp(ms, \"UTC\")";
    /** How bucket keys are printed when the request names no format. */
    private static final String DEFAULT_DATE_FORMAT = "strict_date_optional_time||epoch_millis";

    /** An hour in milliseconds: what a daylight-saving change adds to a date bucket at most. */
    private static final long HOUR_MILLIS = 3_600_000L;
    /** The t-digest compression OpenSearch uses when the request names none. */
    private static final double DEFAULT_TDIGEST_COMPRESSION = 100.0;
    /** A percentiles metric's significant digits when it uses the t-digest method, not HDR. */
    private static final int TDIGEST = -1;
    /** Where a row carries an HDR metric's histogram of its bucket's values, after the metric's alias ({@link #readHistograms}). */
    private static final String HISTOGRAM = "_hdr";
    /** The least exponent of two a double holds (the smallest subnormal): an HDR bucket's width never goes below it. */
    private static final int MIN_DOUBLE_EXPONENT = -1074;
    /** OpenSearch's page size for top hits when the request names none. */
    private static final int DEFAULT_TOP_HITS_SIZE = 3;
    /** Hits one top_hits may ask for per bucket; past this the rows belong in a search. */
    private static final int MAX_TOP_HITS = 100;
    /** Stand-in for a missing key in a tuple's string form. */
    private static final String NULL_KEY = "\u0000";
    /** The column of {@link #unionOf} naming which shard's table a row came from. */
    static final String SHARD_COLUMN = "_infino_shard";
    /** The column of {@link #unionOf} holding the name of the index a row's table backs: its {@code _index}. */
    private static final String INDEX_COLUMN = "_infino_index";
    /** What a terms script's values are named when read one per row ({@link Source#ofList}), before a number of their own. */
    private static final String SCRIPT_VALUES = "_infino_script_values_";
    /**
     * The number the next {@link Source#ofList} names its values by: each
     * level its own, so a level under another on the same script reads every
     * value of the document again rather than its parent's one.
     */
    private static final AtomicLong SCRIPT_VALUES_NAMES = new AtomicLong();
    /** The alias of {@link #unionOf}'s relation. */
    private static final String UNION_ALIAS = "_infino_shards";
    /** How {@link #unionOf}'s relation ends: its alias, which {@link #aliased} swaps for another. */
    private static final String UNION_AS = " AS " + quoteIdent(UNION_ALIAS);
    /**
     * How {@link #unionOf}'s relation starts, before its first branch's shard
     * number: a union of only some shards' branches ({@link #shardUnion})
     * starts at another shard's.
     */
    private static final String UNION_HEAD = "(SELECT ";
    /** What follows the shard number a union starts with ({@link #UNION_HEAD}), which no other text holds. */
    private static final String UNION_SHARD = " AS " + quoteIdent(SHARD_COLUMN) + ", ";
    /** What a statement names each union it reads more than once ({@link #readOnce}), before a number of its own. */
    private static final String SHARED_UNION = "_infino_union_";
    /** The alias of a significant_terms level's background rows. */
    private static final String BACKGROUND_ALIAS = "_infino_background";
    /** What separates a field's name from the name of one of its per-document figures ({@link Values#figure}). */
    private static final String PER_DOCUMENT = "#";
    /** The per-document figures a metric over a field some document gives several values reads. */
    private static final String FIGURE_SUM = "sum";
    private static final String FIGURE_COUNT = "count";
    private static final String FIGURE_MIN = "min";
    private static final String FIGURE_MAX = "max";
    /** The values of a stats metric, by the names a terms order's path reads each by ({@code name.avg}), as stock's {@code InternalStats} names them. */
    private static final String STAT_COUNT = "count";
    private static final String STAT_MIN = "min";
    private static final String STAT_MAX = "max";
    private static final String STAT_AVG = "avg";
    private static final String STAT_SUM = "sum";
    private static final List<String> STATS_VALUES = List.of(STAT_COUNT, STAT_MIN, STAT_MAX, STAT_AVG, STAT_SUM);
    /**
     * The aliases of the relations a statement over several values reads:
     * each layer of values ({@link #valuesRelation}), the rows it ends in,
     * a grouped level's bucket keys per document and the documents joined
     * back to them, and the documents with their per-document figures.
     */
    private static final String VALUE_LAYER = "value_layer_";
    private static final String VALUE_ROWS = "value_rows";
    private static final String VALUE_BESIDE = " value_";
    private static final String BUCKET_KEYS = "bucket_keys";
    private static final String BUCKET_DOC = "bucket_doc";
    private static final String BUCKET_DOCS = "bucket_docs";
    private static final String METRIC_DOCS = "metric_docs";
    /**
     * The aliases a terms level over several shards read as one uses to cut
     * each shard's groups to the level's shard size ({@link #shardDropped}):
     * the groups, their rank within their shard, and the dropped groups a
     * row is checked against.
     */
    private static final String SHARD_GROUPS = "shard_groups";
    private static final String SHARD_RANK = "shard_rank";
    private static final String SHARD_DROPPED = "shard_dropped";
    /**
     * The columns of a group a shard dropped ({@link #shardDropped}): its
     * shard, and its keys, each named by this and its depth. Named unlike any
     * field, as the check of a row against them reads the row's own columns
     * beside them.
     */
    private static final String DROPPED_SHARD = "_infino_dropped_shard";
    private static final String DROPPED_KEY = "_infino_dropped_k";
    /** The keys of the buckets a statement reads, listed beside it ({@link #inBuckets}). */
    private static final String KEPT_KEY = "_infino_kept";
    /**
     * The most connectives a restriction to the parents' buckets may hold to
     * be repeated in a cut. Buckets named by a range each, as dates are, take
     * two apiece, and every later statement repeats the cut: with a few
     * hundred of them it passed {@link InfinoNative#MAX_CONNECTIVES}.
     */
    private static final int MAX_REPEATED_CONNECTIVES = 64;
    /**
     * The most times the default of {@code search.max_buckets} a level reads where terms past the size are kept, to bound the memory
     * it takes: as many as stock's shards keep for each term of a size of 1. The reduce counts the buckets as stock does; a level of
     * more groups than this is refused, though stock may serve it.
     */
    private static final int MAX_SURPLUS = 11;

    /** From this many groups of a level on, their memory is charged to the request breaker; stock looks at its breakers once for as many buckets. */
    private static final int CHARGED_GROUPS = 1_024;
    /** The rows of the groups shards dropped under one parent ({@link #droppedRows}). */
    private static final String DROPPED_ROWS = "dropped_rows";
    private static final String DROPPED_GROUPS = "dropped_groups";
    /** The count of the last group a shard keeps of a terms level, when it keeps the level's full size. */
    private static final String LAST_KEPT = "last_kept";
    private static final String FIGURES = "figures_";
    private static final String FIGURE_DOC = "figure_doc";
    private static final String FIGURE_VALUE = "figure_value";
    /** How {@link #withHits} names each condition's matching documents (by position) and the columns of their key. */
    private static final String HITS = "hits_";
    private static final String HIT_DOC = "hit_doc";
    /** The column of {@link #readValues} holding one value a document gives, and the rows of those values. */
    private static final String VALUE = "value";
    private static final String DOCUMENT_VALUES = "document_values";

    private final Index index;
    /**
     * Whether these aggregations are one part of a search over several (a
     * shard's, or a table's), which are then reduced: a level then drops no
     * group for the request's minimum count, which applies to the groups' sums.
     */
    private final boolean shardOfMany;
    /** The request being evaluated; set by {@link #evaluate}. */
    private Plan plan;
    /** The tables the aggregations read: the plan's, or each reached shard's (see {@link #evaluateOver}); set by {@link #evaluate}. */
    private List<String> tables = List.of();
    /**
     * The branches of the union {@link #evaluateOver} reads, one per shard in
     * shard order ({@link #unionBranches}), so a statement can read only some
     * shards' rows ({@link #shardUnion}); empty over one table.
     */
    private List<String> shardBranches = List.of();
    /** The index of each of those shards, and the columns their branches carry. */
    private List<String> shardIndices = List.of();
    private Set<String> shardColumns = Set.of();
    /** The union those branches make, as {@link #evaluateOver} reads it; null over one table. */
    private String shardsFrom;
    /**
     * The rows each shard of that union holds, in shard order, when the
     * caller counted them: which shards hold enough rows to drop groups of a
     * terms level ({@link #mayDrop}). Null when they were not counted.
     */
    private List<Long> shardRows;
    /**
     * The table whose every row a global bucket and a terms level's zero-count
     * buckets read: the plan's own, or null over a union of several, which
     * holds only the query's rows (see {@link #evaluateOver}); set by
     * {@link #evaluate}.
     */
    private String ownTable;
    /**
     * Which of {@link #ownTable}'s rows the request may see, without its
     * query: read on first use ({@link #globalWhere()}), since only a global
     * bucket or zero-count terms need it, and a document rule reads the
     * table's columns to build it.
     */
    private String globalWhere;
    /**
     * The relation a global bucket reads: every row of {@link #ownTable},
     * not the query's (a text query's relation holds only its matches), with
     * the request's per-document figures joined in as its own relation has
     * them; null when the request has no global aggregation.
     */
    private String globalRelation;
    /**
     * Groups of a top terms level read ahead to count the request, by the
     * statement the level would run for them; a null value marks a level
     * with more groups than are picked here (see {@link #totalFromTopTerms}).
     */
    private final Map<String, List<Map<String, Object>>> readAhead = new HashMap<>();
    /** The levels read together to count the request, by the statement the first of them would run. */
    private final Map<String, LevelsTogether> levelsAhead = new HashMap<>();
    /**
     * The background of each significant_terms level read so far in this
     * request, by its relation ({@link #backgroundRows}): its size and the
     * counts of the terms looked up in it.
     */
    private final Map<String, Background> backgrounds = new HashMap<>();
    /**
     * The foreground rows of a significant_terms level under a chain of
     * terms levels, read for every parent bucket in one statement (see
     * {@link #prefetchSignificant}), by the level and then by the predicate
     * {@link #fold} hands that bucket.
     */
    private final Map<Significant, Map<String, List<Map<String, Object>>>> foregrounds = new HashMap<>();
    /**
     * For a significant_terms level whose foreground {@link #prefetchSignificant}
     * read for every parent bucket, the least background count each term can
     * have, by term: its count over all those buckets (see
     * {@link #backgroundHoldsForegrounds}).
     */
    private final Map<Significant, Map<String, Long>> lowerBackgrounds = new HashMap<>();
    /**
     * The bound-ordered foreground of a significant_terms level read with
     * its parent level's groups ({@link #fusedTopTerms}), by the level, with
     * the relation and predicate it was read over.
     */
    private final Map<Significant, Fused> fused = new HashMap<>();

    /** Rows of {@link #fencedForegroundSql} over every group of a parent level, read over {@code from WHERE where}. */
    private record Fused(String from, String where, List<Map<String, Object>> rows) {}

    /**
     * For a statement of {@link #readAhead} whose groups were read with the
     * foreground ({@link #fusedTopTerms}), picked by the engine
     * ({@link #topValueCounts}) or computed here ({@link #walkedTerms}), the
     * rows of every group with a key: the level picks from those groups
     * however many there are.
     */
    private final Map<String, Long> fusedKeyedTotals = new HashMap<>();

    /** A significant_terms background: its row count, and each term's count once read. */
    private static final class Background {
        final long size;
        final Map<String, Long> counts = new HashMap<>();
        /** Whether {@link #counts} holds every term the background has. */
        boolean complete;

        Background(long size) {
            this.size = size;
        }
    }

    /** Most distinct values a background is read whole for (see {@link #wholeTableBackground}). */
    private static final int MAX_BACKGROUND_VALUES = 10_000;
    /**
     * Columns, by table, column and the most values asked for, whose value
     * counts came back past that many, or too long to carry across, lately
     * ({@link #narrowValueCounts}).
     * The engine counts every value before the bridge sees there are too
     * many, so a read of such a column is left to the statements until the
     * entry expires, rather than paying that count again on every request.
     */
    private static final Cache<String, Boolean> WIDE_COLUMNS = CacheBuilder.<String, Boolean>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /**
     * Hashes of the group statements, and of the columns ({@link #valuesOf}), that lately gave more groups than are
     * picked here ({@link #pickTopTerms}), so the same search does not read
     * them again only to leave them to the window statement. Two statements
     * that share a hash only lose the faster pick: both ways rank alike,
     * whole numbers past 2^53 aside, which are compared as doubles, as stock
     * does, wherever groups are ranked here ({@link #sortTerms}).
     */
    private static final Cache<Integer, Boolean> MANY_GROUPS = CacheBuilder.<Integer, Boolean>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /**
     * The background of {@code s} from its table's value counts, when it is
     * the whole of one table: no background filter, no rule narrowing what
     * the user may see, a string field each document gives one value. The
     * engine reads the counts from the table's statistics when they count
     * every row exactly, and runs one grouped count otherwise, where the
     * statements read the background's size and its terms' counts apart.
     * Every row, those without the field among them, counts toward the
     * size, as the size statement counts them. Null for any other shape, or
     * past {@link #MAX_BACKGROUND_VALUES} values.
     */
    private Background wholeTableBackground(Significant s) {
        if (tables.size() != 1
            || !tables.get(0).equals(s.table)
            || s.keyKind != KeyKind.STR
            || s.source.column() == null
            || s.source.multi()
            // The engine's value counts name their count column so, and refuse a field of that name.
            || InfinoNative.VALUE_COUNT.equals(s.source.column())
            || !InfinoQueryTranslator.ALL.equals(s.backgroundWhere)
            || plan.access().documentsWhere(InfinoNative.columns(s.table), s.table, plan.nowMillis()) != null) {
            return null;
        }
        String column = s.source.column();
        List<Map<String, Object>> rows = narrowValueCounts(s.table, column, MAX_BACKGROUND_VALUES);
        if (rows == null) {
            return null;
        }
        long size = 0;
        Map<String, Long> counts = new HashMap<>();
        for (Map<String, Object> row : rows) {
            long n = asLong(row.get(InfinoNative.VALUE_COUNT));
            size += n;
            Object value = row.get(column);
            if (value != null) {
                counts.put(keyString(value), n);
            }
        }
        Background bg = new Background(size);
        bg.counts.putAll(counts);
        bg.complete = true;
        return bg;
    }

    /**
     * A column's value counts ({@link InfinoNative#valueCounts}) when it has
     * at most {@code maxRows} values; null when it has more (or they are too
     * long to carry across, {@link InfinoNative#valueCounts}), and without
     * asking the engine again while {@link #WIDE_COLUMNS} remembers it so.
     */
    private static List<Map<String, Object>> narrowValueCounts(String table, String column, int maxRows) {
        String wide = table + "\u0000" + column + "\u0000" + maxRows;
        if (WIDE_COLUMNS.get(wide) != null) {
            return null;
        }
        List<Map<String, Object>> rows = InfinoNative.valueCounts(table, column, maxRows);
        if (rows == null) {
            WIDE_COLUMNS.put(wide, Boolean.TRUE);
        }
        return rows;
    }

    /** Columns read together from the rows of a table. */
    private record PageKey(String table, Set<String> columns) {
        PageKey {
            columns = Set.copyOf(columns);
        }
    }

    /** A page's columns under a condition, held as its hash, since a condition can be long: a collision only costs speed. */
    private record ReadKey(PageKey page, int where) {}

    /** The pages that were lately too long to read whole ({@link #page}). */
    private static final Cache<PageKey, Boolean> WIDE_PAGES = CacheBuilder.<PageKey, Boolean>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /** The columns of a table that were lately too long to read even alone ({@link #page}). */
    private static final Cache<String, Set<String>> WIDE_ALONE = CacheBuilder.<String, Set<String>>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /** The largest recent read of each page: how many rows, and the heap they took. */
    private static final Cache<PageKey, RowsRead> ROWS_READ = CacheBuilder.<PageKey, RowsRead>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    private record RowsRead(int rows, long bytes) {
        /** The heap {@code n} rows would take at this read's average. */
        long bytesOf(long n) {
            return Math.ceilDiv(bytes, (long) rows) * n;
        }
    }

    /** Recent searches whose rows, over all their tables, passed what one search may keep ({@link #keptKey}, one entry a table). */
    private static final Cache<ReadKey, Boolean> KEPT_TOO_MUCH = CacheBuilder.<ReadKey, Boolean>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /** The table {@link #evaluate} reads, whose plain relation {@link #explicitCounts} counts directly. */
    private String table;

    /** Whether {@link #walkedRows} may read {@link #table}'s rows; null until a level asks. */
    private Boolean walkable;
    /** How many rows {@link #plan}'s query keeps of its own table, once counted; null over several tables. */
    private Long matched;
    /** The sort of the page the rows are read for too ({@link #readInPageOrder}); none for the aggregations alone. */
    private List<SortSpec> pageSorts = List.of();
    /** The most rows a table may hold for its rows to be read. */
    private int mostRows = MAX_WALKED_ROWS;

    /** The rows of {@link #table} the query keeps, once read; null before. */
    private KeptRows keptRows;

    /** What {@link #keptRows} is for each of {@link #shardsFrom}'s tables, in shard order, null for one not read; itself null where none may be. */
    private List<KeptRows> shardKeptRows;

    /** What the rows read here are charged to. */
    private InfinoRowMemory memory;

    /** The bytes charged for the last rows read for a single level; given back at the next such read, or when the aggregations end. */
    private long levelBytes;

    /** The plan of each of {@link #shardsFrom}'s tables, in shard order. */
    private List<Plan> shardPlans = List.of();

    /** Every aggregation of the search, whose columns are read with the first that reads rows. */
    private InfinoRowReads searched = new InfinoRowReads(List.of());

    /** A processor whose top hits name {@code index}; null for planning only. */
    InfinoAggregationProcessor(Index index) {
        this(index, false);
    }

    /** A processor for one shard or table of a search over several, when {@code shardOfMany}, or for a whole search. */
    InfinoAggregationProcessor(Index index, boolean shardOfMany) {
        this.index = index;
        this.shardOfMany = shardOfMany;
    }

    /**
     * An aggregation's {@code meta} as stock answers it: the request's, or
     * none when the request names none. The builder reads an empty map then,
     * which a response would print as {@code "meta": {}}.
     */
    static Map<String, Object> metadataOf(AggregationBuilder b) {
        Map<String, Object> meta = b.getMetadata();
        return meta.isEmpty() ? null : meta;
    }

    /**
     * A {@code filter} aggregation's query as a predicate, made by
     * {@code predicates}, or an {@link Unsupported} naming it.
     */
    static String filterPredicate(FilterAggregationBuilder f, Function<QueryBuilder, String> predicates) {
        String p = predicates.apply(f.getFilter());
        if (p == null) {
            throw new Unsupported("aggregation [" + f.getName() + "] has a filter the table cannot answer: " + f.getFilter());
        }
        return p;
    }

    /**
     * Refuses an aggregation on a field whose column does not hold the values
     * it aggregates: a keyword whose normalizer changes the indexed terms, which
     * the table keeps as written, so buckets would group the written values; or
     * a multi-field the table keeps no column of.
     */
    static void refuseUnserved(String what, String table, String field) {
        String why = InfinoNative.unservedField(table, field);
        if (why != null) {
            throw new Unsupported(what + " on [" + field + "], " + why + ", is not served");
        }
    }

    /** An aggregation the table cannot serve; the request fails with this reason. */
    static final class Unsupported extends IllegalArgumentException {
        Unsupported(String message) {
            super("[infino] " + message);
        }
    }

    /** The aggregations of a request and its exact match count. */
    record Counted(InternalAggregations aggregations, long total) {}

    /**
     * The requested aggregations over the plan's relation, in request order,
     * as the stock response objects, with the request's exact match count.
     * {@code total} is that count when the hit path already has it; when
     * null it is counted here, beside the root metrics or a counting range's
     * buckets when there are any, so it costs no statement of its own.
     */
    Counted evaluate(Collection<AggregationBuilder> builders, Plan plan, Long total) {
        try (InfinoRowMemory memory = new InfinoRowMemory()) {
            return evaluate(builders, plan, total, null, new InfinoRowReads(builders), memory);
        }
    }

    /**
     * {@link #evaluate(Collection, Plan, Long)}, over the rows {@code kept}
     * already read, if any, where the answer can be computed from them. Rows
     * read here hold the columns of {@code searched}, the search's every
     * aggregation, and are {@link #kept} after, still charged to {@code memory}.
     */
    Counted evaluate(
        Collection<AggregationBuilder> builders,
        Plan plan,
        Long total,
        KeptRows kept,
        InfinoRowReads searched,
        InfinoRowMemory memory
    ) {
        Translation q = plan.query();
        this.memory = memory;
        keptRows = kept;
        this.searched = searched;
        shardKeptRows = null;
        shardPlans = List.of();
        shardBranches = List.of();
        shardsFrom = null;
        shardRows = null;
        this.plan = plan;
        table = plan.table();
        walkable = null;
        matched = total;
        if (total == null && severalStatements(builders)) {
            total = countedByTrying(q.where());
            matched = total;
        }
        List<List<AggregationBuilder>> parts = keptRows == null && !mayWalk(q.where()) ? parts(builders) : List.of();
        if (parts.size() > 1) {
            return evaluateApart(builders, parts, total);
        }
        Counted counted = evaluate(
            builders,
            plan,
            plan.cols(),
            List.of(plan.table()),
            q.from(),
            q.where(),
            predicates(plan),
            () -> InfinoSearch.count(plan.table(), q),
            q,
            shardOfMany,
            total
        );
        releaseLevelRows();
        return counted;
    }

    /** {@code builders} by the statements they share: the top-level metrics together, first as they count the rows too, and each bucket level. */
    private static List<List<AggregationBuilder>> parts(Collection<AggregationBuilder> builders) {
        List<List<AggregationBuilder>> parts = new ArrayList<>();
        List<AggregationBuilder> metrics = builders.stream().filter(b -> isMetric(b) || Metric.filterOfMetrics(b)).toList();
        if (!metrics.isEmpty()) {
            parts.add(metrics);
        }
        builders.stream().filter(b -> !metrics.contains(b)).forEach(b -> parts.add(List.of(b)));
        return parts;
    }

    /**
     * {@link #evaluate} with each of {@code parts} by a processor of its own,
     * several at once ({@link InfinoSearch#eachIndex}), for a query that keeps
     * too many rows to read once for all of them. The first goes alone where
     * the count is not known, as it tells it to the others.
     */
    private Counted evaluateApart(Collection<AggregationBuilder> builders, List<List<AggregationBuilder>> parts, Long total) {
        List<Counted> answers = new ArrayList<>();
        List<List<AggregationBuilder>> left = parts;
        if (total == null) {
            answers.add(evaluatePart(parts.get(0), null));
            left = parts.subList(1, parts.size());
        }
        long counted = total != null ? total : answers.get(0).total();
        matched = counted;
        if (mayWalk(plan.query().where())) {
            // Few enough to be read once for all that is left.
            left = List.of(left.stream().flatMap(List::stream).toList());
        }
        answers.addAll(InfinoSearch.eachIndex(left, part -> evaluatePart(part, counted)));
        Map<String, InternalAggregation> byName = new HashMap<>();
        answers.forEach(answer -> answer.aggregations().copyResults().forEach(a -> byName.put(a.getName(), a)));
        return new Counted(InternalAggregations.from(builders.stream().map(b -> byName.get(b.getName())).toList()), counted);
    }

    private Counted evaluatePart(List<AggregationBuilder> part, Long total) {
        return new InfinoAggregationProcessor(index, shardOfMany).evaluate(part, plan, total, null, new InfinoRowReads(part), memory);
    }

    /** The rows {@link #evaluate} was given or read; null when it has none. */
    KeptRows kept() {
        return keptRows;
    }

    /**
     * The requested aggregations over the rows each of {@code shardPlans}
     * matches, one plan for each table of the reached shards, read as one
     * relation, with the request's exact match count over all of them. A
     * cardinality or percentiles result is built from the engine's exact
     * values, which cannot be merged from the shards' parts; the
     * coordinating node answers such an aggregation once this way (see
     * {@link InfinoExactAggregation}). {@code plan} is the first shard's,
     * whose access and time the aggregations are planned under; they read
     * the columns of every plan ({@link #columnsOver}). {@code shardIndices}
     * names the index of each plan's table, which an aggregation on
     * {@code _index} reads per row. {@code total} is the number of rows the
     * union holds when the caller has counted them already (each plan's own
     * count, added up), else null: each plan then counts its own, when the
     * count is needed. {@code rows} is the rows each plan matches, in plan
     * order, when the caller has counted them, else null. {@code kept} is the
     * rows themselves, in the same order, null for a plan whose rows were not
     * read, which are then read where the answer is computed from them; null
     * itself where none are to be read. Rows are charged to {@code memory}.
     */
    Counted evaluateOver(
        Collection<AggregationBuilder> builders,
        Plan plan,
        List<Plan> shardPlans,
        List<String> shardIndices,
        Long total,
        List<Long> rows,
        List<KeptRows> kept,
        InfinoRowMemory memory
    ) {
        List<Integer> read = InfinoNative.present(IntStream.range(0, shardPlans.size()).boxed().toList(), i -> shardPlans.get(i).table());
        if (read.size() < shardPlans.size()) {
            // A table that does not exist yet has no row to add, and no statement reads it with the others.
            return evaluateOver(
                builders,
                shardPlans.get(read.get(0)),
                read.stream().map(shardPlans::get).toList(),
                read.stream().map(shardIndices::get).toList(),
                total,
                rows == null || rows.size() != shardPlans.size() ? null : read.stream().map(rows::get).toList(),
                kept == null ? null : read.stream().map(kept::get).collect(Collectors.toCollection(ArrayList::new)),
                memory
            );
        }
        this.memory = memory;
        // A global bucket that holds a cardinality or percentiles comes here
        // with it (a global beside one does not): it reads every row of each
        // index, not the query's, and the exact aggregation's union holds only
        // the query's rows, so the two cannot share it.
        for (AggregationBuilder b : builders) {
            if (b instanceof GlobalAggregationBuilder) {
                throw new Unsupported(
                    "aggregation [" + b.getName() + "] of type [global] with a cardinality or percentiles under it, over several indices, is not served"
                );
            }
        }
        if (shardPlans.size() > 1) {
            refuseEmptyTerms(builders, false);
        }
        // The aggregations read every plan's columns, and _index from the
        // union's own column rather than as the first plan's name.
        Map<String, Column> cols = columnsOver(builders, shardPlans, shardIndices);
        this.shardIndices = shardIndices;
        shardColumns = columnsRead(builders, cols, plan.nowMillis());
        shardBranches = unionBranches(shardPlans, shardIndices, shardColumns);
        shardRows = rows == null || rows.size() != shardPlans.size() ? null : List.copyOf(rows);
        String from = unionOf(holdingRows(shardBranches, shardRows));
        shardsFrom = from;
        keptRows = null;
        searched = new InfinoRowReads(builders);
        shardKeptRows = kept;
        this.shardPlans = shardPlans;
        List<String> shardTables = new ArrayList<>();
        for (Plan p : shardPlans) {
            shardTables.add(p.table());
        }
        // Refused whether a statement or the rows read already answer, so an index's size never decides it.
        InfinoNative.databaseOfAll(shardTables);
        Function<QueryBuilder, String> predicates = qb -> perShard(qb, shardPlans);
        // Uncounted, each plan counts its own rows, as a search of each index
        // would: a count over the union would read every branch's columns.
        Supplier<Long> counter = total != null ? () -> total : () -> {
            long sum = 0;
            for (Plan p : shardPlans) {
                sum += InfinoSearch.count(p.table(), p.query());
            }
            return sum;
        };
        cols.put(INDEX_COLUMN, new Column(INDEX_COLUMN, "str", false, false));
        // One answer for the whole index: each terms level at its final size.
        return evaluate(builders, plan, cols, shardTables, from, InfinoQueryTranslator.ALL, predicates, counter, null, false, null);
    }

    /**
     * The {@code branches} of the tables that hold a row the query keeps, by {@code rows}, how many
     * each holds (null when not counted): any other adds nothing to their union but the time to plan it.
     * One branch when no table holds any, as a union needs one.
     */
    private static List<String> holdingRows(List<String> branches, List<Long> rows) {
        if (rows == null) {
            return branches;
        }
        List<String> holding = new ArrayList<>();
        for (int i = 0; i < branches.size(); i++) {
            if (rows.get(i) > 0) {
                holding.add(branches.get(i));
            }
        }
        return holding.isEmpty() ? branches.subList(0, 1) : holding;
    }

    /**
     * Refuses a terms level at {@code min_doc_count} 0 under other buckets ({@code grouped}): stock lists there the terms of the
     * indices holding the bucket only, which the indices read as one do not tell. A filter's bucket is in every index, and a
     * range's only in those mapping its field.
     */
    private static void refuseEmptyTerms(Collection<AggregationBuilder> builders, boolean grouped) {
        for (AggregationBuilder b : builders) {
            if (grouped && b instanceof TermsAggregationBuilder t && t.minDocCount() == 0) {
                throw new Unsupported(
                    "aggregation [" + b.getName() + "] with min_doc_count 0 under another's buckets, with a cardinality or percentiles beside it, over several indices or shards, is not served"
                );
            }
            boolean everywhere = b instanceof FilterAggregationBuilder || b instanceof FiltersAggregationBuilder || b instanceof MissingAggregationBuilder;
            refuseEmptyTerms(b.getSubAggregations(), grouped || !everywhere);
        }
    }

    /**
     * The columns aggregations over several plans' tables read as one
     * ({@link #unionOf}) are planned against: every column any of the plans
     * has. A field one index does not map is then read from the indices that
     * map it, as stock reads a field unmapped in some of the indices it
     * searches; planned against one plan's columns, the field read as
     * unmapped in all of them and the answer came back empty.
     *
     * <p>A field the aggregations read that two of the tables hold as
     * different kinds of value (a keyword in one, a number in the other; a
     * long and a double) is refused: stock answers each index by its own
     * mapping and merges the parts by value type, so a cardinality counts a
     * keyword "5" and a long 5 as two values, while the union holds one type.
     * Integers of any width are one kind, as stock reads them all as longs.
     * Such a column is left out, so a script cannot read it either.
     *
     * <p>A field every table holds as numbers, of different kinds (a long in
     * one, a float or double in another), is read as doubles instead, as
     * stock merges such parts: a terms level's long keys become double keys,
     * and a percentile reads every value as a double. Only an aggregation
     * keyed on the exact value of each kind is refused on it: a cardinality,
     * which counts a long 5 and a double 5.0 as two values, and a composite.
     * A field some document of each table gives several values of, as longs
     * in one and doubles in another, is refused: its list column cannot be
     * read as doubles, and without it a metric would leave out every
     * document that gave the field several values.
     *
     * <p>A field that names different columns in different tables (a field
     * renamed in one index, with an alias under its old name; an alias to
     * one field here and to another there), or that one table maps and
     * another does not while holding the column it reads, is refused
     * whatever its kind. The union carries one column per name, so the
     * field would read one table's values and nothing, or a column that
     * does not exist, for the others; stock reads each index's own column.
     */
    static Map<String, Column> columnsOver(Collection<AggregationBuilder> builders, List<Plan> plans, List<String> indices) {
        InfinoUnionColumns cols = new InfinoUnionColumns(plans.stream().map(Plan::cols).toList());
        refuseMixed(builders, plans, indices, cols);
        return cols;
    }

    /**
     * Whether every table of {@code tables} that has column {@code name}
     * holds numbers in it, one value or several alike: read as doubles, one
     * union column carries them all.
     */
    static boolean numbersOnly(String name, List<Map<String, Column>> tables) {
        Column first = null;
        for (Map<String, Column> cols : tables) {
            Column c = cols.get(name);
            if (c == null) {
                continue;
            }
            if (!c.isNumeric() || c.fts() || c.vector()) {
                return false;
            }
            if (first == null) {
                first = c;
            } else if (!Objects.equals(first.elem(), c.elem())) {
                return false;
            }
        }
        return first != null;
    }

    /** {@code c} read as doubles, of no narrower mapping type. */
    static Column asDouble(Column c) {
        return new Column(
            c.name(),
            "f64",
            c.fts(),
            c.vector(),
            c.mask(),
            c.dateFormat(),
            c.elem(),
            c.similarity(),
            c.otherSimilarity(),
            c.ranged(),
            null,
            c.readAs()
        );
    }

    /** Whether two tables' columns of one field hold the same kind of value, which one union column can carry for both. */
    static boolean sameKind(Column a, Column b) {
        return a.type().equals(b.type())
            && Objects.equals(a.elem(), b.elem())
            && a.fts() == b.fts()
            && Objects.equals(typeBesideText(a), typeBesideText(b));
    }

    /** The field type of {@code c}, null for a point, whose column is text as a keyword's is. */
    private static InfinoNative.FieldType typeBesideText(Column c) {
        return c.fieldType() != null && c.fieldType().isPoint() ? null : c.fieldType();
    }

    /**
     * Refuses an aggregation of {@code builders}, at any depth, whose field
     * the tables hold as different kinds (see {@link #columnsOver}) or is one a
     * plan's table does not serve. Numbers of different kinds, read as doubles,
     * are refused only to an aggregation keyed on each kind's exact value. A
     * field the tables do not map to one column is refused to every
     * aggregation. A range field in every table is left to
     * {@link InfinoRangeField}, which reads each table's ranges; one that
     * some tables map as a range and others do not is refused.
     */
    private static void refuseMixed(
        Collection<AggregationBuilder> builders,
        List<Plan> plans,
        List<String> indices,
        InfinoUnionColumns cols
    ) {
        for (AggregationBuilder b : builders) {
            List<String> fields = new ArrayList<>();
            if (b instanceof ValuesSourceAggregationBuilder<?> v && v.field() != null) {
                fields.add(v.field());
            }
            if (b instanceof CompositeAggregationBuilder c) {
                for (CompositeValuesSourceBuilder<?> s : c.sources()) {
                    if (s.field() != null) {
                        fields.add(s.field());
                    }
                }
            }
            for (String field : fields) {
                if (InfinoIndexField.NAME.equals(field)) {
                    continue;
                }
                int ranged = 0;
                for (Plan p : plans) {
                    if (InfinoNative.rangeField(p.table(), field) != null) {
                        ranged++;
                    }
                }
                if (ranged == plans.size()) {
                    // A range field has no column of its own; InfinoRangeField reads every table's ranges.
                    continue;
                }
                if (ranged > 0) {
                    throw mixedTypes(b, field, indices);
                }
                for (Plan p : plans) {
                    refuseUnserved("aggregation [" + b.getName() + "]", p.table(), field);
                }
                InfinoUnionColumns.Held held = cols.heldBy(field);
                if (held.apart()) {
                    throw new Unsupported(
                        "aggregation [" + b.getName() + "] on [" + field + "] over several indices that do not map it to the same field is not served"
                    );
                }
                boolean asDoubles = held.numbers()
                    && !(b instanceof CardinalityAggregationBuilder)
                    && !(b instanceof CompositeAggregationBuilder);
                if (held.mixed() && !asDoubles) {
                    throw mixedTypes(b, field, indices);
                }
            }
            refuseMixed(b.getSubAggregations(), plans, indices, cols);
        }
    }

    /**
     * The refusal of {@code b} on {@code field}, which {@code indices} map as
     * different types, naming each type and the indices that map it so.
     */
    private static Unsupported mixedTypes(AggregationBuilder b, String field, List<String> indices) {
        Map<String, List<String>> byType = new LinkedHashMap<>();
        ClusterService clusters = InfinoServices.clusterService();
        if (clusters != null) {
            Metadata metadata = clusters.state().metadata();
            // Sorted, so the message names the types in the same order on every run.
            for (String index : new TreeSet<>(indices)) {
                IndexMetadata md = metadata.index(index);
                Map<String, Object> mapped = md == null ? null : InfinoSearchChecks.field(InfinoSearchChecks.properties(md.mapping()), field);
                if (mapped != null) {
                    byType.computeIfAbsent(String.valueOf(mapped.get("type")), t -> new ArrayList<>()).add(index);
                }
            }
        }
        List<String> named = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : byType.entrySet()) {
            named.add("[" + e.getKey() + "] in " + e.getValue());
        }
        return new Unsupported(
            "aggregation [" + b.getName() + "] on [" + field + "] over several indices that map it as different types is not served"
                + (named.size() > 1 ? ": " + String.join(", ", named) : "")
        );
    }

    /**
     * The rows a global aggregation reads of {@code plan}'s index: the document
     * rule and filtering alias without the request's query, which a global
     * bucket ignores, and what the plan requires of every row it reads
     * ({@link Plan#required}): a shard's reader sees no row written after it
     * opened, the global bucket's included.
     */
    private static String visibleRows(Plan plan) {
        InfinoAccess access = plan.access();
        String rule = access == null || !access.restrictsDocuments()
            ? null
            : access.documentsWhere(InfinoNative.columns(plan.table()), plan.table(), plan.nowMillis());
        if (rule == null) {
            return plan.required() == null ? InfinoQueryTranslator.ALL : plan.required();
        }
        return plan.required() == null ? rule : "(" + rule + ") AND (" + plan.required() + ")";
    }

    /** {@link #visibleRows} of the evaluated plan, read once per request. */
    private String globalWhere() {
        if (globalWhere == null) {
            globalWhere = visibleRows(plan);
        }
        return globalWhere;
    }

    /**
     * Every row of the evaluated index as a relation, which a global bucket
     * and zero-count terms read whatever the query keeps. Refused over a union
     * of several indices, which holds only the query's rows ({@link #everyRow} reads the others).
     */
    private String allRows() {
        if (ownTable == null) {
            throw new Unsupported("an aggregation that reads rows the query does not keep, with an exact aggregation over several indices, is not served");
        }
        return InfinoQueryTranslator.quoteIdent(ownTable);
    }

    /**
     * The aggregations over {@code from WHERE where}. When the count is
     * needed it comes from a top terms level's own groups if the relation is
     * the plan's own query ({@code own}, null when it is not; see
     * {@link #totalFromTopTerms}), else from {@code counter}. The
     * aggregations are planned against {@code cols}.
     */
    private Counted evaluate(
        Collection<AggregationBuilder> builders,
        Plan plan,
        Map<String, Column> cols,
        List<String> tables,
        String from,
        String where,
        Function<QueryBuilder, String> predicates,
        Supplier<Long> counter,
        Translation own,
        boolean shardSized,
        Long total
    ) {
        this.plan = plan;
        this.tables = tables;
        this.table = tables.size() == 1 ? tables.get(0) : null;
        this.walkable = null;
        this.matched = own == null ? null : total;
        // Only the plan's own relation is one table; a union holds only the query's rows.
        this.ownTable = own == null ? null : plan.table();
        this.globalWhere = null;
        List<Spec> specs = new ArrayList<>();
        int position = 0;
        for (AggregationBuilder b : builders) {
            specs.add(Spec.of(b, cols, plan.table(), tables, predicates, plan.access(), position++, shardSized, plan.nowMillis()));
        }
        // A metric over a field some document gives several values reads each
        // document's figures over them, joined in once for the whole request.
        List<Source> figured = new ArrayList<>();
        multiMetricSources(specs, figured);
        String relation = figured.isEmpty() ? from : perDocument(from, figured);
        // The rows a joined filter's condition is tested on.
        String filtered = isUnion(from) ? from : InfinoQueryTranslator.quoteIdent(plan.table());
        this.globalRelation = null;
        List<Spec> globals = specs.stream().filter(s -> s instanceof Explicit e && e.kind == ExplicitKind.GLOBAL).toList();
        if (!globals.isEmpty()) {
            String all = allRows();
            this.globalRelation = withHits(figured.isEmpty() ? all : perDocument(all, figured), filtered, joinedFilters(globals));
        }
        Map<String, InternalAggregation> byName = new HashMap<>();
        List<Metric> rootMetrics = new ArrayList<>();
        // Rows that one level reads cost the others less than the index's counts of their values.
        boolean counts = own != null && specs.stream().allMatch(s -> readsCounts(s, own));
        for (Spec spec : specs) {
            if (spec instanceof Metric m) {
                Map<String, Object> none = figuresOfNoValue(m);
                if (none == null) {
                    rootMetrics.add(m);
                } else {
                    byName.put(m.name(), m.build(none));
                }
                continue;
            }
            // A global bucket's statement counts the request's matches too only
            // when its relation is the request's: a text query's is its matches.
            if (total == null && spec instanceof Explicit e && countsOnly(e, from) && (e.kind != ExplicitKind.GLOBAL || from.equals(globalRelation))) {
                // The buckets' statement counts the request's matches too.
                Map<String, Object> counted = explicitCounts(e, from, where, true);
                total = asLong(counted.get(TOTAL_ALIAS));
                byName.put(spec.name(), buildExplicitCounts(e, counted));
                continue;
            }
            if (total == null) {
                total = own == null ? null : totalFromTopTerms(spec, own);
            } else if (own != null) {
                // The total is known; a later filtered level still reads its kept groups so.
                filteredTopTerms(spec, own);
                if (counts || total > MAX_WALKED_ROWS) {
                    countedTopTerms(spec, own);
                }
            }
            if (total == null) {
                total = counter.get();
            }
            matched = own == null ? null : total;
            if (spec instanceof TopHits th) {
                byName.put(spec.name(), th.build(topHitRows(th, relation, where), total, index));
                continue;
            }
            byName.put(spec.name(), evalBucket((BucketSpec) spec, withHits(relation, filtered, joinedFilters(List.of(spec))), where, total));
        }
        if (!rootMetrics.isEmpty()) {
            Map<String, Object> walked = walkedFigures(rootMetrics, relation, where);
            boolean counting = total == null && walked == null;
            String select = (counting ? "COUNT(*) AS " + TOTAL_ALIAS + ", " : "") + metricColumns(rootMetrics);
            String read = withHits(relation, filtered, joinedFilters(rootMetrics));
            Map<String, Object> row = walked != null ? walked : oneRow("SELECT " + select + " FROM " + read + " WHERE " + where);
            readHistograms(rootMetrics, List.of(row), List.of(), read, where, List.of());
            if (counting) {
                total = asLong(row.get(TOTAL_ALIAS));
            }
            for (Metric m : rootMetrics) {
                byName.put(m.name(), m.build(row));
            }
        }
        if (total == null) {
            total = counter.get();
        }
        // Keep the request's order of aggregations.
        List<InternalAggregation> ordered = new ArrayList<>();
        for (AggregationBuilder b : builders) {
            ordered.add(byName.get(b.getName()));
        }
        log.debug("[infino] served {} aggregation(s) from {}", ordered.size(), tables);
        return new Counted(InternalAggregations.from(ordered), total);
    }

    /** Whether {@code builders} hold a metric whose result is built from exact values: cardinality, percentiles, percentile ranks. */
    static boolean needsExactValues(Collection<AggregationBuilder> builders) {
        for (AggregationBuilder b : builders) {
            if (b instanceof CardinalityAggregationBuilder || b instanceof PercentilesAggregationBuilder || b instanceof PercentileRanksAggregationBuilder) {
                return true;
            }
            if (needsExactValues(b.getSubAggregations())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code builders}, over several tables, are answered once over all their rows
     * ({@link InfinoExactAggregation}): the tables' parts cannot be merged into an exact value,
     * nor into counts to hold a minimum against without every group under it.
     */
    static boolean answeredOnce(Collection<AggregationBuilder> builders) {
        return needsExactValues(builders) || asksMinimumCount(builders);
    }

    /** How an aggregation's own query (a filters bucket) becomes a predicate over the plan's relation. */
    private static Function<QueryBuilder, String> predicates(Plan plan) {
        return qb -> InfinoQueryTranslator.predicate(qb, plan.cols(), plan.table(), plan.nowMillis());
    }

    /**
     * The columns of {@link #unionOf} that {@code builders} read, at any
     * depth, planned against {@code cols}: each field's column and, where some
     * document gives the field several values, its list column, with the id
     * column a metric over such a field joins on, and the columns a script
     * names once it is translated at {@code nowMillis}. Null when an
     * aggregation reads what is not told apart here (a script the table
     * cannot read, a query of its own such as a filter or a significant_terms
     * background, several sources): the union then carries every column. Over
     * many indices of many fields the union is otherwise a statement of
     * indices times fields columns to parse and plan: a hundred session
     * indices made it some 8 MB, which took about a minute to plan.
     */
    static Set<String> columnsRead(Collection<AggregationBuilder> builders, Map<String, Column> cols, long nowMillis) {
        Set<String> read = new LinkedHashSet<>();
        read.add(InfinoQueryTranslator.OSID);
        return columnsRead(builders, cols, nowMillis, read) ? read : null;
    }

    /** Adds to {@code read} the columns {@code builders} read; false when one reads what is not told apart. */
    private static boolean columnsRead(Collection<AggregationBuilder> builders, Map<String, Column> cols, long nowMillis, Set<String> read) {
        for (AggregationBuilder b : builders) {
            List<String> fields = new ArrayList<>();
            if (b instanceof SignificantTermsAggregationBuilder st && st.backgroundFilter() != null) {
                return false;
            }
            if (b instanceof ValuesSourceAggregationBuilder<?> v) {
                if (v.script() != null && !scriptColumns(v.script(), v.field(), cols, nowMillis, read)) {
                    return false;
                }
                if (v.field() != null) {
                    fields.add(v.field());
                }
            } else if (b instanceof CompositeAggregationBuilder c) {
                for (CompositeValuesSourceBuilder<?> source : c.sources()) {
                    if (source.script() != null && !scriptColumns(source.script(), source.field(), cols, nowMillis, read)) {
                        return false;
                    }
                    if (source.field() != null) {
                        fields.add(source.field());
                    }
                }
            } else {
                return false;
            }
            for (String field : fields) {
                if (InfinoIndexField.NAME.equals(field)) {
                    continue; // the union's own column
                }
                Column c = InfinoSearch.columnFor(cols, field);
                if (c == null) {
                    // A range field has no column of its own: its bounds' columns are read.
                    Column from = cols.get(field + "." + InfinoRangeField.FROM);
                    Column to = cols.get(field + "." + InfinoRangeField.TO);
                    if (from == null || to == null) {
                        return false; // not told apart here (an alias of a range field, or no table maps it)
                    }
                    for (Column bound : List.of(from, to)) {
                        read.add(bound.name());
                        Column boundList = InfinoQueryTranslator.listOf(cols, bound);
                        if (boundList != null) {
                            read.add(boundList.name());
                        }
                    }
                    continue;
                }
                read.add(c.name());
                Column list = c.isList() ? null : InfinoQueryTranslator.listOf(cols, c);
                if (list != null) {
                    read.add(list.name());
                }
            }
            if (!columnsRead(b.getSubAggregations(), cols, nowMillis, read)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Adds to {@code read} the columns {@code script} reads, beside
     * {@code field} when it is a value script: those its translation names.
     * False when the table cannot read the script (planning the aggregation
     * then refuses it with its own reason) or the translation names anything
     * that is not a column of {@code cols}.
     */
    private static boolean scriptColumns(Script script, String field, Map<String, Column> cols, long nowMillis, Set<String> read) {
        Column valueColumn = field == null ? null : InfinoSearch.columnFor(cols, field);
        String expr;
        try {
            expr = InfinoScriptTranslator.translateValues(script, InfinoAccess.scriptColumns(cols), valueColumn, nowMillis).expr();
        } catch (IllegalArgumentException e) {
            return false;
        }
        Set<String> names = new HashSet<>();
        for (Column c : cols.values()) {
            names.add(c.name());
        }
        return namedColumns(expr, names, read);
    }

    /**
     * The rows of each plan's relation, every column any of the tables has
     * but vectors (which no aggregation reads), as one relation: a column a
     * table lacks is null in its rows, typed as the column ({@link #nullOf}),
     * {@link #SHARD_COLUMN} says which plan a row came from, and
     * {@link #INDEX_COLUMN} holds its index's name, of {@code indices} (one
     * per plan).
     */
    static String unionOf(List<Plan> plans, List<String> indices) {
        return unionOf(plans, indices, null);
    }

    /** {@link #unionOf(List, List)} carrying only the columns of {@code only} (see {@link #columnsRead}); every column when it is null. */
    static String unionOf(List<Plan> plans, List<String> indices, Set<String> only) {
        return unionOf(unionBranches(plans, indices, only));
    }

    /** The branches {@link #unionOf} reads, in shard order: one statement over each plan's rows, its shard number first. */
    static List<String> unionBranches(List<Plan> plans, List<String> indices, Set<String> only) {
        Map<String, Column> all = new LinkedHashMap<>();
        List<Map<String, Column>> each = new ArrayList<>();
        for (Plan p : plans) {
            Map<String, Column> cols = InfinoNative.columns(p.table());
            each.add(cols);
            for (Column c : columnsNamed(cols, only)) {
                if (!c.vector()) {
                    all.putIfAbsent(c.name(), c);
                }
            }
        }
        // A field the tables hold as numbers of different kinds is read as doubles (see columnsOver).
        Set<String> doubles = new HashSet<>();
        for (Map<String, Column> cols : each) {
            for (Column c : columnsNamed(cols, only)) {
                Column seen = all.get(c.name());
                if (seen != null && !sameKind(seen, c) && numbersOnly(InfinoQueryTranslator.keyOf(c.name()), each)) {
                    doubles.add(c.name());
                }
            }
        }
        for (String name : doubles) {
            all.put(name, asDouble(all.get(name)));
        }
        List<Boolean> searched = plans.stream().map(p -> p.query().principal() != null).toList();
        Map<String, String> types = unionTypes(all, each, doubles, searched);
        List<String> branches = new ArrayList<>();
        for (int i = 0; i < plans.size(); i++) {
            List<String> select = new ArrayList<>();
            select.add(i + " AS " + quoteIdent(SHARD_COLUMN));
            select.add(literal(indices.get(i)) + " AS " + quoteIdent(INDEX_COLUMN));
            for (String name : all.keySet()) {
                select.add(readAs(each.get(i).get(InfinoQueryTranslator.keyOf(name)), types.get(name), searched.get(i), all.get(name)) + " AS " + quoteIdent(name));
            }
            Translation q = plans.get(i).query();
            branches.add("SELECT " + String.join(", ", select) + " FROM " + q.from() + " WHERE " + q.where());
        }
        return branches;
    }

    /** The columns of {@code cols} that {@code names} names, each found under its own key; every column when it is null. */
    private static Collection<Column> columnsNamed(Map<String, Column> cols, Set<String> names) {
        if (names == null) {
            return cols.values();
        }
        List<Column> out = new ArrayList<>(names.size());
        for (String name : names) {
            Column c = cols.get(InfinoQueryTranslator.keyOf(name));
            if (c != null && c.name().equals(name)) {
                out.add(c);
            }
        }
        return out;
    }

    /**
     * The one type every branch of a union reads each column as: the tables'
     * own type where they agree, so only a missing column's null takes it.
     * A column of different kinds of value is left out.
     * {@code searched}: whether each branch reads its rows through a search.
     */
    static Map<String, String> unionTypes(
        Map<String, Column> all,
        List<Map<String, Column>> each,
        Set<String> doubles,
        List<Boolean> searched
    ) {
        Map<String, String> out = new HashMap<>();
        for (Map.Entry<String, Column> e : all.entrySet()) {
            String name = e.getKey();
            SqlType kind = InfinoScriptTranslator.typeOf(e.getValue());
            if (kind == SqlType.UNKNOWN) {
                continue;
            }
            boolean oneKind = true;
            Set<String> types = new HashSet<>();
            for (int i = 0; i < each.size(); i++) {
                Column held = each.get(i).get(InfinoQueryTranslator.keyOf(name));
                if (held != null) {
                    oneKind &= held.type().equals(e.getValue().type());
                    // Null, a column whose type is not known, counts as one more type.
                    types.add(readType(held, searched.get(i)));
                }
            }
            if (doubles.contains(name)) {
                out.put(name, Source.arrowType(SqlType.FLOAT));
            } else if (oneKind) {
                String only = types.size() == 1 ? types.iterator().next() : null;
                // The engine reads an unsigned column beside a signed one as this decimal, which holds the values of both.
                out.put(name, only != null ? only : types.contains("UInt64") ? "Decimal128(20, 0)" : Source.arrowType(kind));
            }
        }
        return out;
    }

    /** The type a statement reads {@code c} as, through a search or from its table; null when the bridge does not say. */
    private static String readType(Column c, boolean searched) {
        InfinoNative.ReadAs readAs = c.readAs();
        return readAs == null ? null : searched ? readAs.search() : readAs.table();
    }

    /** What a branch of a union selects for {@code column}: {@code held}, the table's own, as {@code type}, or a null of it where the table lacks it. */
    static String readAs(Column held, String type, boolean searched, Column column) {
        if (held == null) {
            return type == null ? nullOf(column) : Source.typed("NULL", type);
        }
        String value = quoteIdent(held.name());
        if (type == null || type.equals(readType(held, searched))) {
            return value;
        }
        // A cast alone rounds a date before 1970 up.
        return Source.typed(held.isTimestamp() ? "date_trunc('millisecond', " + value + ")" : value, type);
    }

    /** Every row the request may see of the shards read as one, whatever its query keeps. */
    private String everyRow() {
        List<Plan> every = shardPlans.stream().map(p -> p.searching(new Translation(p.table(), visibleRows(p), null))).toList();
        return unionOf(unionBranches(every, shardIndices, shardColumns));
    }

    /** {@code branches} ({@link #unionBranches}) read as one relation. */
    private static String unionOf(List<String> branches) {
        return "(" + String.join(" UNION ALL ", branches) + ")" + UNION_AS;
    }

    /** Where the next union ({@link #unionOf}) {@code sql} names starts at or after {@code from}; -1 when none does. */
    static int unionAt(String sql, int from) {
        int at = sql.indexOf(UNION_SHARD, from);
        while (at >= 0) {
            int number = at;
            while (number > 0 && Character.isDigit(sql.charAt(number - 1))) {
                number--;
            }
            int start = number - UNION_HEAD.length();
            if (number < at && start >= from && sql.startsWith(UNION_HEAD, start)) {
                return start;
            }
            at = sql.indexOf(UNION_SHARD, at + 1);
        }
        return -1;
    }

    /** The rows of {@code sql}, which reads each union ({@link #unionOf}) once however often it names it ({@link #readOnce}). */
    static List<Map<String, Object>> sqlRows(String sql) {
        return InfinoNative.sqlRows(readOnce(sql));
    }

    /**
     * {@code sql} with each union ({@link #unionOf}) it names more than once
     * written once, as a common table expression the statement names in its
     * place. A union holds the request's predicates once in each branch, one
     * branch per table, so a statement naming it twice (a bucket's documents
     * joined back for its metrics, say) holds them twice for every table, and
     * over a hundred indices passes the engine's limit of AND / OR
     * connectives in one statement, which counts the statement's text. The
     * engine plans a common table expression in place, as if written where
     * it is named, so the rows read are the same.
     */
    static String readOnce(String sql) {
        Map<String, Integer> named = new LinkedHashMap<>();
        int at = unionAt(sql, 0);
        while (at >= 0) {
            int end = closingParenthesis(sql, at);
            if (end < 0) {
                return sql;
            }
            named.merge(sql.substring(at, end + 1), 1, Integer::sum);
            at = unionAt(sql, end + 1);
        }
        List<String> shared = new ArrayList<>();
        String out = sql;
        for (Map.Entry<String, Integer> union : named.entrySet()) {
            if (union.getValue() > 1) {
                String name = quoteIdent(SHARED_UNION + shared.size());
                shared.add(name + " AS " + union.getKey());
                out = out.replace(union.getKey(), name);
            }
        }
        return shared.isEmpty() ? sql : "WITH " + String.join(", ", shared) + " " + out;
    }

    /**
     * Where the parenthesis opened at {@code open} of {@code sql} closes,
     * outside quoted literals and identifiers; -1 when it does not.
     */
    static int closingParenthesis(String sql, int open) {
        int depth = 0;
        int i = open;
        while (i < sql.length()) {
            char ch = sql.charAt(i);
            if (ch == '\'' || ch == '"') {
                // A doubled quote inside closes and opens again, which skips the same text.
                int close = sql.indexOf(ch, i + 1);
                if (close < 0) {
                    return -1;
                }
                i = close + 1;
                continue;
            }
            if (ch == '(') {
                depth++;
            } else if (ch == ')' && --depth == 0) {
                return i;
            }
            i++;
        }
        return -1;
    }

    /**
     * A null of {@code c}'s type, which a table without the column gives in
     * {@link #unionOf}. An untyped null in the union's first branch would type
     * the column as null, which a numeric function such as a percentile
     * refuses to read.
     */
    private static String nullOf(Column c) {
        SqlType type = InfinoScriptTranslator.typeOf(c);
        return type == SqlType.UNKNOWN ? "NULL" : Source.unmapped(c.name(), type).expr();
    }

    /**
     * {@code qb} as a predicate over {@link #unionOf} the plans: one
     * predicate when it reads the same over every table, else each row
     * tested by its own table's (a full-text clause names its table).
     */
    private static String perShard(QueryBuilder qb, List<Plan> plans) {
        List<String> each = new ArrayList<>();
        for (Plan p : plans) {
            String predicate = InfinoQueryTranslator.predicate(qb, p.cols(), p.table(), p.nowMillis());
            if (predicate == null) {
                return null;
            }
            each.add(predicate);
        }
        if (each.stream().distinct().count() == 1) {
            return each.get(0);
        }
        StringBuilder out = new StringBuilder("(CASE ").append(quoteIdent(SHARD_COLUMN));
        for (int i = 0; i < each.size(); i++) {
            out.append(" WHEN ").append(i).append(" THEN (").append(each.get(i)).append(")");
        }
        return out.append(" END)").toString();
    }

    /** The sources the metrics of {@code specs} read, at any depth, that some document gives several values, onto {@code out}. */
    private static void multiMetricSources(Collection<? extends Spec> specs, List<Source> out) {
        eachMetric(specs, m -> m.multiSources(out));
    }

    /** The conditions of the filters among the metrics of {@code specs}, at any depth, that {@link #withHits} joins in. */
    private static Set<String> joinedFilters(Collection<? extends Spec> specs) {
        Set<String> out = new LinkedHashSet<>();
        eachMetric(specs, m -> m.joinedFilters(out));
        return out;
    }

    /** Calls {@code to} with each metric of {@code specs}, at any depth. */
    private static void eachMetric(Collection<? extends Spec> specs, Consumer<Metric> to) {
        for (Spec s : specs) {
            if (s instanceof Metric m) {
                to.accept(m);
            } else if (s instanceof BucketSpec b) {
                eachMetric(b.metrics, to);
                if (b.child instanceof Siblings siblings) {
                    eachMetric(siblings.children, to);
                } else if (b.child != null) {
                    eachMetric(List.of(b.child), to);
                }
            }
        }
    }

    /**
     * {@code from} with a column for each of {@code filters}, named by {@link #hitColumn}, that says
     * whether the condition keeps the document. The matching ids are read from {@code source} once
     * per statement, however many buckets it counts. The engine cannot plan a subquery inside an aggregate's expression.
     */
    private static String withHits(String from, String source, Set<String> filters) {
        if (filters.isEmpty()) {
            return from;
        }
        List<String> key = documentKey(from);
        List<String> docs = documentNames(key, HIT_DOC);
        StringBuilder select = new StringBuilder("SELECT " + METRIC_DOCS + ".*");
        StringBuilder joins = new StringBuilder();
        int i = 0;
        for (String filter : filters) {
            String alias = HITS + i++;
            select.append(", ").append(alias).append('.').append(docs.get(0)).append(" IS NOT NULL AS ").append(hitColumn(filter));
            joins.append(" LEFT JOIN (SELECT " + String.join(", ", documentColumns(key, HIT_DOC)) + " FROM " + source + " WHERE " + filter + ") " + alias)
                .append(" ON " + sameDocument(alias, docs, METRIC_DOCS, key));
        }
        return "(" + select + " FROM " + aliased(from, METRIC_DOCS) + joins + ")" + (isUnion(from) ? UNION_AS : "");
    }

    /** The name of the column {@link #withHits} adds for {@code filter}: the same condition always gets the same name. */
    private static String hitColumn(String filter) {
        return "filter_hit_" + UUID.nameUUIDFromBytes(filter.getBytes(StandardCharsets.UTF_8)).toString().replace('-', '_');
    }

    /**
     * {@code from} with each document's figures over the values of every
     * field of {@code fields} joined in (their count, a keyword's distinct
     * ones; for numbers and dates their least, greatest and sum), named by
     * {@link Values#figure}: what a metric over such a field reads, each
     * document once wherever it is counted, as stock reads a multi-valued
     * field's values per document.
     */
    static String perDocument(String from, Collection<Source> fields) {
        List<String> key = documentKey(from);
        List<String> docs = documentNames(key, FIGURE_DOC);
        List<String> docsAs = documentColumns(key, FIGURE_DOC);
        StringBuilder select = new StringBuilder("SELECT " + METRIC_DOCS + ".*");
        StringBuilder joins = new StringBuilder();
        List<String> done = new ArrayList<>();
        for (Source s : fields) {
            Values v = s.values();
            if (done.contains(v.field())) {
                continue;
            }
            String alias = FIGURES + done.size();
            done.add(v.field());
            // Each figure's name and how it is computed over the document's values.
            Map<String, String> figures = new LinkedHashMap<>();
            figures.put(FIGURE_COUNT, (s.isString() ? "COUNT(DISTINCT " : "COUNT(") + FIGURE_VALUE + ")");
            if (s.isNumeric() || s.isTimestamp()) {
                figures.put(FIGURE_SUM, "SUM(" + Metric.summand(s, FIGURE_VALUE) + ")");
                figures.put(FIGURE_MIN, "MIN(" + FIGURE_VALUE + ")");
                figures.put(FIGURE_MAX, "MAX(" + FIGURE_VALUE + ")");
            }
            List<String> computed = new ArrayList<>();
            for (Map.Entry<String, String> figure : figures.entrySet()) {
                computed.add(figure.getValue() + " AS " + v.figure(figure.getKey()));
                select.append(", ").append(alias).append('.').append(v.figure(figure.getKey()));
            }
            // Over one table its every row; over several read as one, the union's rows, each table's own.
            String values = "SELECT " + String.join(", ", docsAs) + ", unnest(" + v.each() + ") AS " + FIGURE_VALUE + " FROM "
                + (v.table() == null ? from : quoteIdent(v.table()));
            joins.append(
                " LEFT JOIN (SELECT " + String.join(", ", docs) + ", " + String.join(", ", computed) + " FROM (" + values + ") GROUP BY "
                    + String.join(", ", docs) + ") " + alias
            ).append(" ON " + sameDocument(alias, docs, METRIC_DOCS, key));
        }
        // Still the union's rows, under its alias, so what reads them tells its documents apart the same way.
        return "(" + select + " FROM " + aliased(from, METRIC_DOCS) + joins + ")" + (isUnion(from) ? UNION_AS : "");
    }

    /**
     * The columns naming one document of {@code from}: its id, and over
     * several tables read as one ({@link #unionOf}) the table it came from
     * too, as one id can name a document of each index.
     */
    static List<String> documentKey(String from) {
        return isUnion(from) ? List.of(quoteIdent(SHARD_COLUMN), InfinoQueryTranslator.OSID) : List.of(InfinoQueryTranslator.OSID);
    }

    /** {@code left.leftCols[j] = right.rightCols[j]} for every j: the same document on both sides. */
    private static String sameDocument(String left, List<String> leftCols, String right, List<String> rightCols) {
        List<String> eq = new ArrayList<>(leftCols.size());
        for (int j = 0; j < leftCols.size(); j++) {
            eq.add(left + "." + leftCols.get(j) + " = " + right + "." + rightCols.get(j));
        }
        return String.join(" AND ", eq);
    }

    /** Whether {@code from} is several tables read as one ({@link #unionOf}). */
    static boolean isUnion(String from) {
        return from.endsWith(UNION_AS);
    }

    /** {@code from} read under {@code alias}: a table's name, or the union under that alias in place of its own. */
    static String aliased(String from, String alias) {
        return (isUnion(from) ? from.substring(0, from.length() - UNION_AS.length()) : from) + " " + alias;
    }

    /**
     * {@code from} read as one row per value of each source of {@code multi}
     * (fields some document gives several values): each such field's column
     * holds one of the document's values, its own or one of its list's, and a
     * document with several stands on a row per combination, so a GROUP BY
     * over the rows keys every value a document has.
     */
    static String valuesRelation(String from, Collection<Source> multi) {
        return valuesRelation(from, multi, false);
    }

    /** {@link #valuesRelation}, a value a document's list repeats on one row when {@code distinct}. */
    private static String valuesRelation(String from, Collection<Source> multi, boolean distinct) {
        String relation = aliasable(from);
        Set<String> done = new HashSet<>();
        // Values read beside the row's columns come first: one that takes its field's name hides the document's own.
        List<Source> ordered = new ArrayList<>(multi);
        ordered.sort(Comparator.comparing(s -> s.values().replacesItsColumn(s.expr())));
        for (Source s : ordered) {
            if (!done.add(s.expr())) {
                continue;
            }
            Values v = s.values();
            String layer = VALUE_LAYER + (done.size() - 1);
            if (v.samples() != null) {
                // A range field has no column of its own: its values are read beside the row's columns.
                relation = v.samples().relation(relation, s.expr(), layer);
                continue;
            }
            String kept = v.replacesItsColumn(s.expr()) ? "* EXCLUDE (" + s.expr() + ")" : "*";
            relation = "(SELECT " + kept + ", unnest(" + (distinct ? v.eachDistinct() : v.each()) + ") AS " + s.expr() + " FROM " + relation + " " + layer + ")";
        }
        return relation;
    }

    /**
     * The GROUP BY of {@code keyCols} ({@code expression AS kN}, in order),
     * with each group's row count and {@code metrics} (empty for none), over
     * {@code from WHERE where}, then {@code having}. When a key reads a field
     * some document gives several values ({@code multi}), the keys are read
     * per value ({@link #valuesRelation}) and kept once per document, so a
     * document counts once in each bucket one of its values falls in, and the
     * metrics are read from the documents themselves, joined back to them by
     * id, each once per bucket, as stock counts a multi-valued field.
     */
    static String groupStatement(List<String> keyCols, String metrics, String from, String where, List<Source> multi, String having) {
        return groupStatement(keyCols, metrics, from, where, multi, having, multi.isEmpty() ? null : tableColumns(from, InfinoNative::cachedColumns));
    }

    /**
     * {@link #groupStatement} over a table whose columns are {@code columns}
     * (null when they are not known): the values layer then reads only the
     * columns the statement names ({@link #readColumns}).
     */
    static String groupStatement(
        List<String> keyCols,
        String metrics,
        String from,
        String where,
        List<Source> multi,
        String having,
        Set<String> columns
    ) {
        StringBuilder positions = new StringBuilder();
        for (int j = 1; j <= keyCols.size(); j++) {
            positions.append(j == 1 ? "" : ", ").append(j);
        }
        String tail = metrics.isEmpty() ? "" : ", " + metrics;
        if (multi.isEmpty()) {
            return "SELECT " + String.join(", ", keyCols) + ", COUNT(*) AS doc_count" + tail + " FROM " + from + " WHERE " + where + " GROUP BY " + positions + having;
        }
        List<String> keys = new ArrayList<>();
        for (int j = 0; j < keyCols.size(); j++) {
            keys.add(BUCKET_KEYS + ".k" + j + " AS k" + j);
        }
        if (keysAreValues(keyCols, multi)) {
            List<String> named = new ArrayList<>(keyCols);
            named.add(metrics);
            List<String> read = readColumns(from, named, where, multi, columns);
            return "SELECT " + String.join(", ", keyCols) + ", COUNT(*) AS doc_count" + tail + " FROM "
                + valuesRelation(read == null ? from : narrowed(from, read), multi, true) + " " + VALUE_ROWS + " WHERE " + where + " GROUP BY " + positions + having;
        }
        // A document is its id, and over several tables read as one its table too.
        List<String> key = documentKey(from);
        List<String> docs = documentNames(key, BUCKET_DOC);
        List<String> read = readColumns(from, keyCols, where, multi, columns);
        String perDocument = bucketDocuments(key, keyCols, valuesRelation(read == null ? from : narrowed(from, read), multi) + " " + VALUE_ROWS, where);
        String documents = metrics.isEmpty() ? "" : " JOIN " + aliased(from, BUCKET_DOCS) + " ON " + sameDocument(BUCKET_DOCS, key, BUCKET_KEYS, docs);
        return "SELECT " + String.join(", ", keys) + ", COUNT(*) AS doc_count" + tail + " FROM (" + perDocument + ") " + BUCKET_KEYS + documents + " GROUP BY "
            + positions + having;
    }

    /**
     * Whether a document stands once in each group of its value rows
     * ({@link #valuesRelation}) when its lists repeat no value: every key is
     * one of its values as they are, or reads none of them. A key made from a
     * value (a date's hour) may be the same for two of them.
     */
    private static boolean keysAreValues(List<String> keyCols, List<Source> multi) {
        for (Source s : multi) {
            if (s.values().samples() != null) {
                return false;
            }
            for (int j = 0; j < keyCols.size(); j++) {
                if (keyCols.get(j).contains(s.expr()) && !keyCols.get(j).equals(s.expr() + " AS k" + j)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static String distinctValues(String list) {
        return "array_distinct(" + list + ")";
    }

    /**
     * The names {@link #documentColumns} gives a document's key columns
     * ({@link #documentKey}): {@code prefix} and each column's position.
     */
    private static List<String> documentNames(List<String> key, String prefix) {
        List<String> names = new ArrayList<>(key.size());
        for (int j = 0; j < key.size(); j++) {
            names.add(prefix + j);
        }
        return names;
    }

    /** A document's key columns ({@link #documentKey}) as a select list names them, each {@code column AS prefixN}. */
    private static List<String> documentColumns(List<String> key, String prefix) {
        List<String> columns = new ArrayList<>(key.size());
        for (int j = 0; j < key.size(); j++) {
            columns.add(key.get(j) + " AS " + prefix + j);
        }
        return columns;
    }

    /**
     * Each document of {@code relation} that {@code where} keeps once per
     * bucket it falls in: its key ({@code key}, named by
     * {@link #documentNames} under {@link #BUCKET_DOC}) beside the bucket's
     * keys ({@code keyCols}, none for one bucket).
     */
    private static String bucketDocuments(List<String> key, List<String> keyCols, String relation, String where) {
        List<String> select = new ArrayList<>(documentColumns(key, BUCKET_DOC));
        select.addAll(keyCols);
        return "SELECT DISTINCT " + String.join(", ", select) + " FROM " + relation + " WHERE " + where;
    }

    /** Words the translator writes metadata columns by, unquoted. */
    private static final List<String> BARE_COLUMNS = List.of(
        InfinoQueryTranslator.OSID,
        InfinoQueryTranslator.SOURCE,
        InfinoQueryTranslator.ROUTING,
        InfinoQueryTranslator.SEQ,
        InfinoQueryTranslator.VER,
        InfinoQueryTranslator.OP,
        InfinoQueryTranslator.GEN,
        InfinoQueryTranslator.IGNORED
    );
    /**
     * A correlated subquery's keyword, outside quotes: it reads each row of
     * the relation around it, so the values layer it stands in reads every
     * column ({@link #readColumns}).
     */
    private static final Pattern CORRELATED = Pattern.compile("\\bEXISTS\\b", Pattern.CASE_INSENSITIVE);
    /** A quoted identifier: its name, with a doubled quote standing for one. */
    private static final Pattern QUOTED = Pattern.compile("\"((?:[^\"]|\"\")*)\"");

    /**
     * The columns of the table {@code from} names, as {@code cached} holds
     * them ({@link InfinoNative#cachedColumns}: as the node last read them);
     * null for anything else, or a table not read yet.
     */
    static Set<String> tableColumns(String from, Function<String, Map<String, Column>> cached) {
        if (!from.startsWith("\"") || !from.endsWith("\"") || isUnion(from)) {
            return null;
        }
        Map<String, Column> cols = cached.apply(from.substring(1, from.length() - 1).replace("\"\"", "\""));
        if (cols == null || cols.isEmpty()) {
            return null;
        }
        return InfinoNative.names(cols);
    }

    /**
     * The columns of the table {@code from} that the values layer of a
     * grouped statement must carry: those its keys, its condition and its
     * value sources name, and the document's id. A session table holds
     * hundreds of columns, and reading every one of them to unnest one
     * cost about 0.4 s a table where the columns named cost a few
     * milliseconds. A range field's values are read from the ends of its
     * ranges ({@link InfinoRangeField.Samples#columns}), and the layer writes
     * them under the field's name, which the keys then read: that name is no
     * column of the table. A script's values are read the same way: the
     * layer reads the columns the script's list names and writes its values
     * under a name of their own ({@link Source#ofList}). A subquery in the condition (one matching a
     * field's list, say) reads the table again under its own alias, apart
     * from the layer: the columns it names are read too, and the table's own
     * name may stand in it. This rests on a rule every condition the
     * translator writes keeps: a subquery refers to the outer row only by
     * quoted column names or the bare metadata words of
     * {@link #BARE_COLUMNS}, so every column the outer row gives it is read.
     * A subquery naming an outer column unquoted would find no such column
     * in the narrowed layer, or bind to its own. A correlated
     * {@code EXISTS} (a terms query on a range field with
     * more than 16 values, or a list of kept buckets) reads
     * the outer row by design, so it reads every column, whatever it names.
     * Null, for the layer to read every column as before, when {@code from}
     * is not one table with known {@code columns}, when a script's list reads
     * a subquery or names anything that is not a column of the table
     * ({@link #namedColumns}), when the condition holds an {@code EXISTS}, or when any part
     * quotes a name that is not a column of the table, the table itself or
     * a range field's values (another table a subquery reads by a quoted
     * name, say; one it reads unquoted is not seen).
     */
    static List<String> readColumns(String from, List<String> keyCols, String where, Collection<Source> multi, Set<String> columns) {
        if (columns == null || !from.startsWith("\"") || isUnion(from)) {
            return null;
        }
        List<String> parts = new ArrayList<>(keyCols);
        parts.add(where);
        // The names the layer itself writes: a range field's values.
        Set<String> written = new HashSet<>();
        // The table's own name, which a subquery in the condition may read it by.
        String table = from.substring(1, from.length() - 1).replace("\"\"", "\"");
        // The columns a script's values read, which the layer then writes under a name of its own.
        Set<String> scripted = new LinkedHashSet<>();
        for (Source s : multi) {
            if (s.values().derived()) {
                Matcher name = QUOTED.matcher(s.expr());
                if (!name.matches() || !namedColumns(s.values().list(), columns, scripted)) {
                    return null;
                }
                written.add(name.group(1).replace("\"\"", "\""));
                continue;
            }
            InfinoRangeField.Samples samples = s.values().samples();
            if (samples == null) {
                parts.add(s.values().each());
                if (s.values().replacesItsColumn(s.expr())) {
                    continue;
                }
            }
            Matcher name = QUOTED.matcher(s.expr());
            if (!name.matches()) {
                return null;
            }
            written.add(name.group(1).replace("\"\"", "\""));
            if (samples == null) {
                continue;
            }
            for (String c : samples.columns()) {
                parts.add(quoteIdent(c));
            }
        }
        Set<String> read = new LinkedHashSet<>();
        read.add(InfinoQueryTranslator.OSID);
        read.addAll(scripted);
        for (String part : parts) {
            StringBuilder outside = new StringBuilder();
            List<String> names = identifiers(part, outside);
            String bare = outside.toString();
            if (names == null || CORRELATED.matcher(bare).find()) {
                return null;
            }
            for (String name : names) {
                // A column is read even when its name is the table's or a range field's.
                if (columns.contains(name)) {
                    read.add(name);
                } else if (!written.contains(name) && !name.equals(table)) {
                    return null;
                }
            }
            bareColumns(bare, columns, read);
        }
        if (!columns.contains(InfinoQueryTranslator.OSID)) {
            return null;
        }
        return new ArrayList<>(read);
    }

    /**
     * Adds to {@code read} the columns the SQL text {@code sql} names: each
     * quoted identifier, and each metadata column the translator writes bare.
     * False when it reads a subquery, leaves a quote open, or names anything
     * that is not one of {@code columns}.
     */
    private static boolean namedColumns(String sql, Set<String> columns, Set<String> read) {
        StringBuilder outside = new StringBuilder();
        List<String> names = identifiers(sql, outside);
        String bare = outside.toString();
        if (names == null || bare.toUpperCase(Locale.ROOT).contains("SELECT")) {
            return false;
        }
        for (String name : names) {
            if (!columns.contains(name)) {
                return false;
            }
            read.add(name);
        }
        bareColumns(bare, columns, read);
        return true;
    }

    /** Adds to {@code read} each metadata column of {@code columns} the translator writes bare in {@code bare}. */
    private static void bareColumns(String bare, Set<String> columns, Set<String> read) {
        for (String word : BARE_COLUMNS) {
            if (columns.contains(word) && Pattern.compile("\\b" + word + "\\b").matcher(bare).find()) {
                read.add(word);
            }
        }
    }

    /**
     * The quoted identifiers of {@code sql}, each unquoted, in order, with the
     * text outside them and outside its string literals added to
     * {@code bare}. It is read from the left, so a double quote inside a
     * literal (a timestamp type's {@code Some("UTC")}) is no identifier, and
     * a doubled quote inside either stands for one. Null when a quote is left
     * open.
     */
    static List<String> identifiers(String sql, StringBuilder bare) {
        List<String> names = new ArrayList<>();
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c != '\'' && c != '"') {
                bare.append(c);
                i++;
                continue;
            }
            StringBuilder quoted = new StringBuilder();
            int j = i + 1;
            boolean closed = false;
            while (j < sql.length()) {
                char d = sql.charAt(j);
                if (d == c && j + 1 < sql.length() && sql.charAt(j + 1) == c) {
                    quoted.append(c);
                    j += 2;
                } else if (d == c) {
                    closed = true;
                    break;
                } else {
                    quoted.append(d);
                    j++;
                }
            }
            if (!closed) {
                return null;
            }
            if (c == '"') {
                names.add(quoted.toString());
            }
            bare.append(' ');
            i = j + 1;
        }
        return names;
    }

    /** The table {@code from} read as only {@code read}, under its own name. */
    private static String narrowed(String from, List<String> read) {
        List<String> quoted = new ArrayList<>(read.size());
        for (String c : read) {
            quoted.add(quoteIdent(c));
        }
        return "(SELECT " + String.join(", ", quoted) + " FROM " + from + ")";
    }

    /**
     * {@code from} as a relation an alias may follow: a table as it is, and
     * anything else, such as {@link #unionOf}'s relation, which carries an
     * alias of its own, read through a subquery.
     */
    static String aliasable(String from) {
        return from.startsWith("\"") ? from : "(SELECT * FROM " + from + ")";
    }

    // ---- servability (shared with the hit path's plan) ----

    /**
     * The aggregation types whose answer over an index none of whose rows a
     * search's query keeps adds nothing to the answer reduced over several
     * indices: each builds its buckets and values from the rows the query
     * keeps alone, so an index holding none of them gives no bucket, and its
     * empty values merge into the others' as nothing. Not among them:
     * {@code global} (it reads every row, whatever the query), a
     * {@code significant_terms} or {@code significant_text} (their
     * background is every row of the index), a {@code scripted_metric}
     * (its reduce script sees one state per index), and any type not named
     * here. A {@code terms} with {@code min_doc_count} 0 is not among them
     * either: it lists the index's terms no matching row holds.
     */
    private static final Set<String> EMPTY_ADDS_NOTHING = Set.of(
        "terms",
        "date_histogram",
        "histogram",
        "range",
        "date_range",
        "ip_range",
        "filter",
        "filters",
        "missing",
        "composite",
        "cardinality",
        "avg",
        "sum",
        "min",
        "max",
        "value_count",
        "stats",
        "extended_stats",
        "percentiles",
        "percentile_ranks",
        "top_hits"
    );

    /**
     * Whether {@code builders}, and every aggregation under them, answer
     * nothing over an index none of whose rows the query keeps
     * ({@link #EMPTY_ADDS_NOTHING}), so such an index need not be read for
     * them: the answer reduced over the others is the same.
     */
    static boolean emptyAddsNothing(Collection<AggregationBuilder> builders) {
        for (AggregationBuilder b : builders) {
            if (!EMPTY_ADDS_NOTHING.contains(b.getType())) {
                return false;
            }
            if (b instanceof TermsAggregationBuilder t && t.minDocCount() == 0) {
                return false;
            }
            if (!emptyAddsNothing(b.getSubAggregations())) {
                return false;
            }
        }
        return true;
    }

    /** Whether {@code builders}, or an aggregation under them, ask for more than one document in a histogram's or a terms level's bucket. */
    static boolean asksMinimumCount(Collection<AggregationBuilder> builders) {
        for (AggregationBuilder b : builders) {
            long least = b instanceof TermsAggregationBuilder t ? t.minDocCount()
                : b instanceof DateHistogramAggregationBuilder dh ? dh.minDocCount()
                : b instanceof HistogramAggregationBuilder h ? h.minDocCount()
                : 0;
            if (least > 1 || asksMinimumCount(b.getSubAggregations())) {
                return true;
            }
        }
        return false;
    }

    /** Plans every requested aggregation; throws {@link Unsupported} naming the first that cannot be served. */
    static void check(Collection<AggregationBuilder> builders, Plan plan) {
        int position = 0;
        for (AggregationBuilder b : builders) {
            Spec.of(b, plan.cols(), plan.table(), List.of(plan.table()), predicates(plan), plan.access(), position++, false, plan.nowMillis());
        }
    }

    /** An aggregation refused because it would read a field the user sees only masked. */
    static OpenSearchSecurityException masked(AggregationBuilder b, Source c) {
        return InfinoAccess.refused(
            "aggregation [" + b.getName() + "] reads " + c.label() + ", a field masked for this user; only terms over it are served, keyed by its hash"
        );
    }

    /**
     * The body of {@code b} as its own JSON form writes it,
     * {@code {name: {type: {...}}}}, for a setting the builder keeps without a
     * getter; empty when it writes none.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> bodyOf(AggregationBuilder b, String type) {
        try (XContentBuilder xb = XContentFactory.jsonBuilder()) {
            xb.startObject();
            b.toXContent(xb, ToXContent.EMPTY_PARAMS);
            xb.endObject();
            Map<String, Object> map = XContentHelper.convertToMap(BytesReference.bytes(xb), false, MediaTypeRegistry.JSON).v2();
            Map<String, Object> agg = (Map<String, Object>) map.get(b.getName());
            Map<String, Object> body = agg == null ? null : (Map<String, Object>) agg.get(type);
            return body == null ? Map.of() : body;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ---- specs ----

    /** One aggregation the table can serve. */
    abstract static class Spec {
        final AggregationBuilder builder;

        Spec(AggregationBuilder builder) {
            this.builder = builder;
        }

        String name() {
            return builder.getName();
        }

        /**
         * The spec for a builder at {@code index} among its siblings, or an
         * {@link Unsupported} reason; {@code shardOfMany} as the processor's,
         * {@code now} the time {@code now} means in the request;
         * {@code predicates} turns an aggregation's own query into a
         * predicate over the relation the aggregations read; {@code tables}
         * are the tables that relation reads, {@code table} first.
         */
        static Spec of(
            AggregationBuilder b,
            Map<String, Column> cols,
            String table,
            List<String> tables,
            Function<QueryBuilder, String> predicates,
            InfinoAccess access,
            int index,
            boolean shardOfMany,
            long now
        ) {
            if (Metric.handles(b)) {
                if (!b.getSubAggregations().isEmpty()) {
                    throw new Unsupported("metric aggregation [" + b.getName() + "] cannot have sub-aggregations");
                }
                return Metric.of(b, cols, table, index, now);
            }
            if (Metric.filterOfMetrics(b)) {
                Metric folded = Metric.filter((FilterAggregationBuilder) b, cols, table, predicates, "m" + index, null, now);
                if (folded.foldable()) {
                    return folded;
                }
                // Otherwise the filter is a level of its own, its predicate a WHERE.
            }
            if (b instanceof TopHitsAggregationBuilder th) {
                return TopHits.of(th, cols, table, access, now);
            }
            List<Metric> metrics = new ArrayList<>();
            List<TopHits> hits = new ArrayList<>();
            List<BucketSpec> children = new ArrayList<>();
            int i = 0;
            for (AggregationBuilder sub : b.getSubAggregations()) {
                if (sub instanceof GlobalAggregationBuilder) {
                    // Stock's own refusal: a global bucket is every document, which no parent can narrow.
                    throw new Unsupported("Aggregation [" + b.getName() + "] cannot have a global sub-aggregation [" + sub.getName() + "]");
                }
                Spec s = of(sub, cols, table, tables, predicates, access, i++, shardOfMany, now);
                if (s instanceof Metric m) {
                    metrics.add(m);
                } else if (s instanceof TopHits t) {
                    hits.add(t);
                } else {
                    children.add((BucketSpec) s);
                }
            }
            BucketSpec child = children.isEmpty() ? null : children.size() == 1 ? children.get(0) : new Siblings(children);
            Leaves leaves = new Leaves(metrics, hits);
            if (b instanceof TermsAggregationBuilder t) {
                return Grouped.terms(t, cols, table, leaves, child, shardOfMany, now);
            }
            if (b instanceof DateHistogramAggregationBuilder dh) {
                return Grouped.dateHistogram(dh, cols, table, tables, leaves, child, shardOfMany, now);
            }
            if (b instanceof HistogramAggregationBuilder h) {
                return Grouped.histogram(h, cols, table, tables, leaves, child, shardOfMany, now);
            }
            if (b instanceof FilterAggregationBuilder f) {
                return Explicit.filter(f, predicates, leaves, child);
            }
            if (b instanceof FiltersAggregationBuilder f) {
                return Explicit.filters(f, predicates, leaves, child);
            }
            if (b instanceof RangeAggregationBuilder r) {
                return Explicit.range(r, cols, table, leaves, child, now);
            }
            if (b instanceof DateRangeAggregationBuilder dr) {
                return Explicit.dateRange(dr, cols, table, leaves, child, now);
            }
            if (b instanceof SignificantTermsAggregationBuilder st) {
                return Significant.of(st, cols, table, leaves, child, now);
            }
            if (b instanceof CompositeAggregationBuilder c) {
                return Composite.of(c, cols, table, leaves, child, now);
            }
            if (b instanceof MissingAggregationBuilder m) {
                return Explicit.missing(m, sourceOf(m, cols, table, now).noValue(), leaves, child);
            }
            if (b instanceof GlobalAggregationBuilder g) {
                return Explicit.global(g, leaves, child);
            }
            throw new Unsupported("aggregation [" + b.getName() + "] of type [" + b.getType() + "] is not served");
        }

        /**
         * What the aggregation reads: its field's column, or its script as a
         * column expression (a value script, one given beside a field, reads
         * that field as {@code _value}); a script's clock reads {@code now}. A
         * field the index does not map is read as no value in every document,
         * as OpenSearch reads an unmapped field, so a search over several
         * indices answers from the ones that map it; a field the index maps and
         * the table has no column for is refused, since its values exist and
         * cannot be read.
         */
        static Source sourceOf(ValuesSourceAggregationBuilder<?> b, Map<String, Column> cols, String table, long now) {
            if (InfinoIndexField.NAME.equals(b.field())) {
                if (b.script() != null) {
                    throw new Unsupported("aggregation [" + b.getName() + "] has a script beside [" + b.field() + "], which is not served");
                }
                if (!(b instanceof TermsAggregationBuilder || b instanceof ValueCountAggregationBuilder || b instanceof CardinalityAggregationBuilder)) {
                    throw new Unsupported("aggregation [" + b.getName() + "] of type [" + b.getType() + "] on [" + b.field() + "] is not served");
                }
                // Every document has one, so a missing value never stands in.
                return indexSource(cols, table);
            }
            Column c = null;
            if (b.field() != null) {
                refuseUnserved("aggregation [" + b.getName() + "]", table, b.field());
                c = InfinoSearch.columnFor(cols, b.field());
                if (c == null) {
                    if (!InfinoNative.maps(table, b.field())) {
                        return withMissing(b, Source.unmapped(b.field(), unmappedType(b)), now);
                    }
                    throw new Unsupported("aggregation [" + b.getName() + "] names field [" + b.field() + "], which the table has no column for");
                }
            }
            if (b.script() != null) {
                // A script reads values themselves, so it sees no masked column, the value script's included.
                Column valueColumn = c != null && c.masked() ? null : c;
                String label = "script [" + b.script().getIdOrCode() + "]";
                if (b instanceof TermsAggregationBuilder) {
                    // A terms script may return a list of values, each a key of its own.
                    Sql sql = InfinoScriptTranslator.translateValues(b.script(), InfinoAccess.scriptColumns(cols), valueColumn, now);
                    if (sql.type() == SqlType.LIST && b.field() != null) {
                        // Stock keys a value script's list as its text, one key per field value, not each entry.
                        throw new Unsupported(label + " beside [" + b.field() + "] returns a list; a value script's list is not served");
                    }
                    ValueType hint = b.userValueTypeHint();
                    if (sql.type() == SqlType.LIST && hint != null && hint != ValueType.STRING) {
                        // Stock reads the values as the value_type names (a number for long), not as text.
                        throw new Unsupported(
                            label + " returns a list read as value_type [" + hint.getPreferredName() + "]; a list is served as strings only"
                        );
                    }
                    Source source = sql.type() == SqlType.LIST ? Source.ofList(sql, label, cols, table) : new Source(sql.expr(), sql.type(), label, null);
                    return withMissing(b, whereFieldHasValue(b.getName(), source, readsRepeatOnce(b), c, cols, table), now);
                }
                Sql sql = InfinoScriptTranslator.translate(b.script(), InfinoAccess.scriptColumns(cols), valueColumn, now);
                return withMissing(b, whereFieldHasValue(b.getName(), new Source(sql.expr(), sql.type(), label, null), readsRepeatOnce(b), c, cols, table), now);
            }
            if (c == null) {
                throw new Unsupported("aggregation [" + b.getName() + "] needs a field or a script");
            }
            return withMissing(b, Source.of(c, cols, table), InfinoQueryTranslator.isIp(c), now);
        }

        /**
         * {@code script} as stock runs one beside the field {@code c}: once for each value the field has, so never on a document
         * without one. A field of several values gives the script's value as many times, which only an aggregation that reads a
         * repeat as one value ({@code repeatOnce}) can take from a single run, and only of a script that reads no {@code _value}.
         */
        private static Source whereFieldHasValue(String aggregation, Source script, boolean repeatOnce, Column c, Map<String, Column> cols, String table) {
            if (c == null) {
                return script;
            }
            Source field = Source.of(c, cols, table);
            if (field.multi() && (!repeatOnce || script.label().matches("(?s).*\\b_value\\b.*"))) {
                throw new Unsupported("aggregation [" + aggregation + "] with a script beside " + field.label() + ", which documents give several values, is not served");
            }
            return script.where("NOT " + field.noValue());
        }

        /** Whether {@code b} answers alike when a document gives it one value several times. */
        private static boolean readsRepeatOnce(ValuesSourceAggregationBuilder<?> b) {
            return b instanceof MinAggregationBuilder
                || b instanceof MaxAggregationBuilder
                || b instanceof CardinalityAggregationBuilder
                || b instanceof MissingAggregationBuilder
                || b instanceof TermsAggregationBuilder
                || b instanceof SignificantTermsAggregationBuilder
                || b instanceof HistogramAggregationBuilder
                || b instanceof RangeAggregationBuilder;
        }

        /**
         * What an aggregation on the {@code _index} metadata field reads, as
         * stock reads it: the name of the index each row belongs to. Over one
         * table that is one value ({@link InfinoIndexField}), so a terms level
         * keys one bucket holding every row, a value_count counts every row
         * and a cardinality is 1 where any row is. Over several shards' tables
         * read as one ({@link #unionOf}) each row's own index's, from the
         * column the relation carries it in.
         */
        static Source indexSource(Map<String, Column> cols, String table) {
            String label = "[" + InfinoIndexField.NAME + "]";
            Column perRow = cols.get(INDEX_COLUMN);
            if (perRow != null) {
                return new Source(quoteIdent(perRow.name()), SqlType.STRING, label, null);
            }
            return new Source(literal(InfinoIndexField.indexOf(table)), SqlType.STRING, label, null);
        }

        /**
         * {@code source} with the aggregation's {@code missing} value standing
         * in for a document that gives none, as OpenSearch reads it: a terms
         * bucket of its own, a value a metric counts. A field some document
         * gives several values, or one masked for the user, is refused with it.
         */
        static Source withMissing(ValuesSourceAggregationBuilder<?> b, Source source, long now) {
            return withMissing(b, source, false, now);
        }

        /**
         * {@link #withMissing(ValuesSourceAggregationBuilder, Source, long)}, where {@code ip}
         * says {@code source} is an ip field's column: the stand-in is then written in the one
         * spelling the column keeps an address in ({@link InfinoIp#canonical}), so a comparison
         * of spellings (an include or exclude list) reads it as the address it is; one that is
         * not an address is refused with stock's message.
         */
        static Source withMissing(ValuesSourceAggregationBuilder<?> b, Source source, boolean ip, long now) {
            if (b.missing() == null) {
                return source;
            }
            if (source.multi()) {
                throw new Unsupported("aggregation [" + b.getName() + "] has [missing] over " + source.label() + ", which documents give several values");
            }
            if (source.masked()) {
                throw new Unsupported("aggregation [" + b.getName() + "] has [missing] over " + source.label() + ", a field masked for this user");
            }
            String literal = source.type() == SqlType.DATE
                ? missingDate(b, source, now)
                : ip ? literal(InfinoIp.shown(InfinoIp.keyOf(b.missing())))
                : InfinoQueryTranslator.literalForType(source.type(), b.missing(), now);
            if (literal == null) {
                throw new Unsupported("aggregation [" + b.getName() + "] has [missing: " + b.missing() + "], which " + source.label() + " cannot hold");
            }
            Object key = switch (source.type()) {
                case STRING -> ip ? InfinoIp.shown(InfinoIp.keyOf(b.missing())) : b.missing().toString();
                case BOOL -> Boolean.valueOf(literal);
                case INT -> wholeNumber(literal);
                default -> null;
            };
            // No column: the fast paths that read a column's own values would skip the stand-in.
            return new Source(
                "COALESCE(" + source.expr() + ", " + literal + ")",
                source.type(),
                source.label(),
                null,
                null,
                source.dateFormat(),
                null,
                source.onlyWhere(),
                key == null || !plainColumn(source) ? null : new WalkedKey(source.column(), key),
                false
            );
        }

        /** The whole number {@code literal} writes, as a row gives one ({@link InfinoRow}); null when it writes a fraction or passes a long. */
        private static Number wholeNumber(String literal) {
            try {
                long value = Long.parseLong(literal);
                if (value == (int) value) {
                    return (int) value;
                }
                return value;
            } catch (NumberFormatException e) {
                return null;
            }
        }

        /**
         * The aggregation's {@code missing} date as a value of a date column's type, read as
         * stock reads it: as text in the aggregation's format (else the field's) and time zone,
         * with date math, so an {@code epoch_second} field's {@code 0} is the epoch. Null when
         * it is not a date. A typed value, not text: {@code COALESCE} does not cast text to a
         * timestamp as a comparison does.
         */
        static String missingDate(ValuesSourceAggregationBuilder<?> b, Source source, long now) {
            ZoneId tz = b.timeZone() == null ? ZoneOffset.UTC : b.timeZone();
            Long ms = InfinoQueryTranslator.dateMathMillis(b.missing().toString(), Grouped.dateFormatName(b.format(), source), false, tz, now);
            return ms == null ? null : "arrow_cast(" + ms + ", " + UTC_MILLIS + ")";
        }

        /** The type an aggregation reads an unmapped field as: what its values would have been, or what the request says they are. */
        static SqlType unmappedType(AggregationBuilder b) {
            if (b instanceof DateHistogramAggregationBuilder || b instanceof DateRangeAggregationBuilder) {
                return SqlType.DATE;
            }
            if (b instanceof TermsAggregationBuilder || b instanceof SignificantTermsAggregationBuilder) {
                return SqlType.STRING;
            }
            // A range's bounds are numbers, whatever the request says its field holds.
            boolean date = b instanceof ValuesSourceAggregationBuilder<?> v && !(b instanceof RangeAggregationBuilder) && v.userValueTypeHint() == ValueType.DATE;
            return date ? SqlType.DATE : SqlType.FLOAT;
        }
    }

    /**
     * What an aggregation reads, as a column expression with its type;
     * {@code label} names it in a refusal, {@code mask} is how a key of it
     * leaves the node when the field is masked for the user (null when not),
     * {@code column} the column it reads as is (null for a script, or for a
     * field read under a filter), {@code dateFormat} is the format a date
     * field's mapping declares (null for the default one, and for anything
     * but a mapped field). {@code values} is where a field keeps its values
     * for the documents that give it several (null when none does), and
     * {@code onlyWhere} the predicate a metric under a filter reads such a
     * field's values where. {@code rowKey} is how a row gives the key
     * when it is not the column's own value: a {@code missing} value stands in
     * for an absent one, or an include/exclude drops some (null for any other source). {@code inMillis} is whether every value is
     * known to be a timestamp in milliseconds.
     */
    record Source(
        String expr,
        SqlType type,
        String label,
        UnaryOperator<String> mask,
        String column,
        String dateFormat,
        Values values,
        String onlyWhere,
        WalkedKey rowKey,
        boolean inMillis
    ) {
        Source(String expr, SqlType type, String label, UnaryOperator<String> mask) {
            this(expr, type, label, mask, null, null, null, null);
        }

        Source(
            String expr,
            SqlType type,
            String label,
            UnaryOperator<String> mask,
            String column,
            String dateFormat,
            Values values,
            String onlyWhere
        ) {
            this(expr, type, label, mask, column, dateFormat, values, onlyWhere, null, false);
        }

        /** A field's column, and the list column it keeps several values in when a document gives it some. */
        static Source of(Column c, Map<String, Column> cols, String table) {
            Column list = c.isList() ? c : InfinoQueryTranslator.listOf(cols, c);
            // Over several tables read as one (which carries the index column) no one table holds the values.
            String valuesTable = cols.containsKey(INDEX_COLUMN) ? null : table;
            Values values = list == null ? null : new Values(c.name(), quoteIdent(list.name()), c.isList() ? null : quoteIdent(c.name()), valuesTable);
            return new Source(
                quoteIdent(c.name()),
                InfinoScriptTranslator.typeOf(c.element()),
                "[" + c.name() + "]",
                c.mask(),
                c.name(),
                c.dateFormat(),
                values,
                null,
                null,
                list == null && heldInMillis(c)
            );
        }

        /**
         * A script's values, {@code list} a list expression over each row
         * (a {@link SqlType#LIST}): read as a field some document gives
         * several values, under a name of its own ({@link Values#derived}),
         * which no other level shares, even on the same script.
         * Its values are strings, as stock keys a script's values when no
         * value_type, or {@code string}, is given; a list of anything else is
         * refused, as is one read with another value_type
         * ({@code sourceOf}). A script that only ever returns no value
         * reads as strings.
         */
        static Source ofList(Sql list, String label, Map<String, Column> cols, String table) {
            String name = scriptValuesName(cols);
            String valuesTable = cols.containsKey(INDEX_COLUMN) ? null : table;
            SqlType type = list.element() == SqlType.UNKNOWN ? SqlType.STRING : list.element();
            if (type != SqlType.STRING) {
                // Stock keys a script's values as their text; a number or date would key here as itself.
                throw new Unsupported(label + " returns a list of " + type.name().toLowerCase(Locale.ROOT) + " values; a list of strings is served");
            }
            Values values = new Values(name, list.expr(), null, valuesTable, null, true);
            return new Source(quoteIdent(name), type, label, null, null, null, values, null);
        }

        /**
         * A name for a script's values that no column of {@code cols} has:
         * read beside the row's columns, one named alike would make the
         * relation's column ambiguous.
         */
        private static String scriptValuesName(Map<String, Column> cols) {
            while (true) {
                String name = SCRIPT_VALUES + SCRIPT_VALUES_NAMES.incrementAndGet();
                if (!cols.containsKey(name) && cols.values().stream().noneMatch(c -> c.name().equals(name))) {
                    return name;
                }
            }
        }

        /**
         * This source for a level over {@code child}: read under a name of its
         * own where levels under it read the same field's several values, so a
         * row holds a value for each level, not one for all of them. A field
         * whose only column is its list always has one: conditions read the list.
         */
        Source above(BucketSpec child, Map<String, Column> cols) {
            int others = 0;
            for (BucketSpec b = child; b instanceof Grouped g; b = g.child) {
                others += readsValuesOf(g.source) ? 1 : 0;
            }
            boolean onlyList = multi() && values.own() == null && values.samples() == null && !values.derived();
            return apart(onlyList ? others + 1 : others, cols);
        }

        /** Whether this and {@code other} read the several values of one field. */
        boolean readsValuesOf(Source other) {
            return multi() && other.multi() && values.field().equals(other.values.field());
        }

        /** This source under a name no column has, the {@code nth} beside the field's own; itself for none. */
        Source apart(int nth, Map<String, Column> cols) {
            if (nth == 0) {
                return this;
            }
            String name = values.field() + VALUE_BESIDE + nth;
            while (cols.containsKey(name)) {
                name += "_";
            }
            return new Source(quoteIdent(name), type, label, mask, null, dateFormat, values, onlyWhere);
        }

        /** Whether some document gives the field several values. */
        boolean multi() {
            return values != null;
        }

        /**
         * Where any value of this source passes {@code test}, a predicate over
         * an expression of its type: the column's own value, or, for a document
         * that gives the field several, any of them. For a source no script's
         * values make ({@link #anyValue(Function, String, String)} reads those).
         */
        String anyValue(Function<String, String> test) {
            return anyValue(test, null, null);
        }

        /**
         * {@link #anyValue(Function)} over the documents of {@code from} that
         * {@code where} keeps, the documents the request reads: a script's
         * values are evaluated on those alone, as stock runs the script on the
         * documents the query matches.
         */
        String anyValue(Function<String, String> test, String from, String where) {
            if (values == null) {
                return test.apply(expr);
            }
            if (values.table() == null) {
                // The subquery reads one table's lists by id; over several read as one an id names a document of each.
                throw new Unsupported(
                    "a bucket over " + label + ", which documents give several values, read per document over several indices read as one is not served"
                );
            }
            if (values.derived()) {
                if (from == null) {
                    throw new IllegalStateException("the values of " + label + " are read over the request's documents, which were not given");
                }
                // A script's values are an expression of the row's own columns, not a list column of the table.
                return InfinoQueryTranslator.anyDerivedValue(from, where, values.list(), test);
            }
            return InfinoQueryTranslator.anyValue(values.table(), values.own(), values.list(), test);
        }

        /** The documents with no value of this source: neither the field's own column nor its list holds one. */
        String noValue() {
            if (values == null) {
                return expr + " IS NULL";
            }
            return "(" + (values.own() == null ? "" : values.own() + " IS NULL AND ") + values.list() + " IS NULL)";
        }

        /** A field the index does not map: no value in any document, of the type the aggregation reads. */
        static Source unmapped(String field, SqlType type) {
            return new Source(nothing(type), type, "[" + field + "]" + UNMAPPED, null);
        }

        /** No value, of {@code type}: what an unmapped field reads. */
        private static String nothing(SqlType type) {
            return typed("NULL", arrowType(type));
        }

        /** The engine's type for a value of {@code type}. */
        static String arrowType(SqlType type) {
            return switch (type) {
                case DATE -> UNMAPPED_DATE_TYPE;
                case STRING -> "Utf8View";
                case BOOL -> "Boolean";
                case INT -> "Int64";
                default -> "Float64";
            };
        }

        /** {@code value} as the engine's {@code type}. */
        static String typed(String value, String type) {
            return "arrow_cast(" + value + ", '" + type + "')";
        }

        private static final String UNMAPPED = " (unmapped)";

        /**
         * Whether this is a field the index does not map, with no {@code missing}
         * value standing in: it reads no value at all, as no other source does
         * (one with a stand-in, under a filter or not, reads the stand-in).
         */
        boolean unmappedField() {
            return label.endsWith(UNMAPPED) && expr.equals(nothing(type));
        }

        /** This source where {@code predicate} holds and no value elsewhere: what a metric under a filter reads. */
        Source where(String predicate) {
            if (values != null) {
                // Its values are read from each document's own figures ({@link Values}), under the predicate.
                String both = onlyWhere == null ? predicate : "(" + onlyWhere + ") AND (" + predicate + ")";
                return new Source(expr, type, label, mask, null, dateFormat, values, both);
            }
            return new Source("CASE WHEN " + predicate + " THEN (" + expr + ") END", type, label, mask, null, dateFormat, null, null);
        }

        /** This source where {@code filter} keeps its value and no value elsewhere, as a row gives it too when {@link WalkedKey} can. */
        Source keeping(InfinoIncludeExclude.KeyFilter filter) {
            WalkedKey key = filter.keeps() == null ? null : walkedKey(this);
            Source kept = where(filter.test().apply(expr));
            return key == null
                ? kept
                : new Source(kept.expr, type, label, mask, null, dateFormat, null, null, new WalkedKey(key.column(), key.standIn(), null, null, filter.keeps()), false);
        }

        boolean masked() {
            return mask != null;
        }

        /** A key of this source as the user may see it. */
        String shown(Object key) {
            return mask == null ? key.toString() : mask.apply(key.toString());
        }

        boolean isNumeric() {
            return type.isNumeric();
        }

        boolean isTimestamp() {
            return type == SqlType.DATE;
        }

        boolean isString() {
            return type == SqlType.STRING;
        }

        boolean isBoolean() {
            return type == SqlType.BOOL;
        }

        /** The type's name for a refusal. */
        String typeName() {
            return type.name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Where a field keeps its values for the documents that give it several:
     * {@code field} its name, {@code list} its list column (quoted),
     * {@code own} its own column (quoted; null where it has none, as one the
     * mapping does not name, which the engine made a list), and the
     * {@code table} a subquery over the list reads (null over several
     * tables read as one, {@link #unionOf}, whose rows are read in place of
     * it). {@code derived} says the values are no column of the table but an
     * expression's ({@code list}, a script's), read under {@code field}. A metric reads such a
     * field from each document's own figures over its values, which
     * {@link #perDocument} joins in under {@link #figure}.
     */
    record Values(String field, String list, String own, String table, InfinoRangeField.Samples samples, boolean derived) {
        Values(String field, String list, String own, String table) {
            this(field, list, own, table, null, false);
        }

        /** A range field's values as a histogram reads them ({@link InfinoRangeField#samples}): no list of its own. */
        static Values ofRanges(InfinoRangeField.Samples samples) {
            return new Values(samples.range().field, null, null, samples.range().table, samples, false);
        }

        /** A document's figure over its values, as the column {@link #perDocument} names it. */
        String figure(String what) {
            return quoteIdent(field + PER_DOCUMENT + what);
        }

        /** Every value of a document, its own or its list's, as one list. */
        String each() {
            return each(list);
        }

        /** Whether values read under {@code name} stand in the place of the field's own column or list, rather than beside them. */
        boolean replacesItsColumn(String name) {
            return samples == null && !derived && name.equals(quoteIdent(field));
        }

        /** {@link #each}, a value the list repeats only once. */
        String eachDistinct() {
            return each(distinctValues(list));
        }

        private String each(String values) {
            return own == null ? values : "CASE WHEN " + list + " IS NULL THEN make_array(" + own + ") ELSE " + values + " END";
        }
    }

    /** What a metric computes. */
    enum MetricKind {
        VALUE_COUNT,
        SUM,
        AVG,
        MIN,
        MAX,
        /**
         * Count, least, greatest, sum and average at once, as stock's
         * {@code stats} answers them: the columns of a value_count, a sum, a
         * min and a max beside each other, the average read from the sum and
         * the count as an avg reads it.
         */
        STATS,
        CARDINALITY,
        PERCENTILES,
        PERCENTILE_RANKS,
        /** A filter whose sub-aggregations are all metrics: its count and theirs, where its predicate holds. */
        FILTER
    }

    /**
     * A metric over one column: the SQL aggregate columns it needs and the
     * result it builds. A {@code filter} aggregation whose sub-aggregations
     * are all metrics is one too: it needs no level of its own, since its
     * count and its metrics are conditional aggregates in its parent's
     * statement, so any number of them sit beside each other under one
     * bucket (as TSVB's filter ratios do).
     */
    static final class Metric extends Spec {
        final Source source;
        final String alias;
        final MetricKind kind;
        final double[] percents;
        final boolean keyed;
        final double compression;
        /** For percentiles and percentile ranks by the HDR method, its significant digits; {@link #TDIGEST} otherwise. */
        final int digits;
        /** For a filter: where it holds, and the metrics under it. */
        final String predicate;
        /** For a filter: its own condition when {@link #withHits} joins it in, else null. */
        final String joined;
        final List<Metric> inner;
        /** How its values print as text: in the request's format, or a date in its field's; plain numbers have no text of their own. */
        final DocValueFormat format;

        private Metric(AggregationBuilder b, Source source, String alias, MetricKind kind, DocValueFormat format) {
            this(b, source, alias, kind, null, false, 0, TDIGEST, null, null, List.of(), format);
        }

        private Metric(
            AggregationBuilder b,
            Source source,
            String alias,
            MetricKind kind,
            double[] percents,
            boolean keyed,
            double compression,
            int digits,
            String predicate,
            String joined,
            List<Metric> inner,
            DocValueFormat format
        ) {
            super(b);
            this.source = source;
            this.alias = alias;
            this.kind = kind;
            this.percents = percents;
            this.keyed = keyed;
            this.compression = compression;
            this.digits = digits;
            this.predicate = predicate;
            this.joined = joined;
            this.inner = inner;
            this.format = format;
        }

        /** Whether {@code b} is a filter served as a metric: every aggregation under it a metric, or such a filter. */
        static boolean filterOfMetrics(AggregationBuilder b) {
            if (!(b instanceof FilterAggregationBuilder)) {
                return false;
            }
            for (AggregationBuilder sub : b.getSubAggregations()) {
                if (!(handles(sub) && sub.getSubAggregations().isEmpty()) && !filterOfMetrics(sub)) {
                    return false;
                }
            }
            return true;
        }

        /**
         * A filter of metrics ({@link #filterOfMetrics}) under {@code where}
         * (null at the top): its predicate joins {@code where}, and each
         * metric under it reads its value only where both hold.
         */
        static Metric filter(
            FilterAggregationBuilder f,
            Map<String, Column> cols,
            String table,
            Function<QueryBuilder, String> predicates,
            String alias,
            String where,
            long now
        ) {
            String condition = filterPredicate(f, predicates);
            boolean joined = InfinoQueryTranslator.joinsById(condition);
            String p = joined ? hitColumn(condition) : condition;
            String holds = where == null ? "(" + p + ")" : "(" + where + " AND (" + p + "))";
            List<Metric> inner = new ArrayList<>();
            int i = 0;
            for (AggregationBuilder sub : f.getSubAggregations()) {
                String subAlias = alias + "_" + i++;
                inner.add(
                    sub instanceof FilterAggregationBuilder g
                        ? filter(g, cols, table, predicates, subAlias, holds, now)
                        : of(sub, cols, table, subAlias, holds, now)
                );
            }
            return new Metric(f, null, alias, MetricKind.FILTER, null, false, 0, TDIGEST, holds, joined ? condition : null, inner, DocValueFormat.RAW);
        }

        /**
         * Whether this filter's predicates can sit inside its parent's
         * aggregate expressions: none reads the token index, whose subquery
         * the engine plans only in a WHERE clause.
         */
        boolean foldable() {
            if (predicate != null && InfinoQueryTranslator.readsTextIndex(predicate)) {
                return false;
            }
            if (hdr()) {
                return false; // its histogram is a statement of its own over the filter's rows (see readHistograms)
            }
            for (Metric m : inner) {
                if (!m.foldable()) {
                    return false;
                }
            }
            return true;
        }

        static boolean handles(AggregationBuilder b) {
            return b instanceof ValueCountAggregationBuilder
                || b instanceof SumAggregationBuilder
                || b instanceof AvgAggregationBuilder
                || b instanceof MinAggregationBuilder
                || b instanceof MaxAggregationBuilder
                || b instanceof StatsAggregationBuilder
                || b instanceof CardinalityAggregationBuilder
                || b instanceof PercentilesAggregationBuilder
                || b instanceof PercentileRanksAggregationBuilder;
        }

        static Metric of(AggregationBuilder b, Map<String, Column> cols, String table, int index, long now) {
            return of(b, cols, table, "m" + index, null, now);
        }

        /**
         * The metric {@code b}, its columns named after {@code alias}, reading
         * its value only where {@code where} holds (null: everywhere); a
         * script's clock reads {@code now}.
         */
        static Metric of(AggregationBuilder b, Map<String, Column> cols, String table, String alias, String where, long now) {
            ValuesSourceAggregationBuilder<?> values = (ValuesSourceAggregationBuilder<?>) b;
            Source source = sourceOf(values, cols, table, now);
            DocValueFormat format = Grouped.valueFormat(values, source, cols, table);
            if (source.masked()) {
                throw masked(b, source); // a count, sum or bound would read the values themselves
            }
            Source c = where == null ? source : source.where(where);
            // Over a field some document gives several values, a metric reads each document's
            // figures over them (its sum, count, least, greatest), which serve these kinds alone.
            boolean figured = b instanceof ValueCountAggregationBuilder
                || b instanceof SumAggregationBuilder
                || b instanceof AvgAggregationBuilder
                || b instanceof MinAggregationBuilder
                || b instanceof MaxAggregationBuilder
                || b instanceof StatsAggregationBuilder;
            // Percentiles and percentile ranks read the values themselves, each one
            // (readValues): a field's own list, not a range's or a script's, and not
            // under a filter, whose predicate the values' statement does not carry.
            boolean perValue = (b instanceof PercentilesAggregationBuilder || b instanceof PercentileRanksAggregationBuilder)
                && where == null
                && c.multi()
                && c.values().samples() == null
                && !c.values().derived();
            if (c.multi() && !figured && !perValue) {
                throw new Unsupported("aggregation [" + b.getName() + "] of type [" + b.getType() + "] over " + c.label() + ", which documents give several values, is not served");
            }
            boolean numeric = c.isNumeric() || c.isTimestamp();
            if (b instanceof ValueCountAggregationBuilder) {
                return new Metric(b, c, alias, MetricKind.VALUE_COUNT, format);
            }
            if (b instanceof CardinalityAggregationBuilder) {
                return new Metric(b, c, alias, MetricKind.CARDINALITY, format);
            }
            if (!numeric) {
                throw new Unsupported("aggregation [" + b.getName() + "] needs a numeric or date value, " + c.label() + " is " + c.typeName());
            }
            if (b instanceof SumAggregationBuilder || b instanceof AvgAggregationBuilder || b instanceof StatsAggregationBuilder) {
                MetricKind kind = b instanceof SumAggregationBuilder ? MetricKind.SUM
                    : b instanceof AvgAggregationBuilder ? MetricKind.AVG
                    : MetricKind.STATS;
                return new Metric(b, c, alias, kind, format);
            }
            if (b instanceof MinAggregationBuilder) {
                return new Metric(b, c, alias, MetricKind.MIN, format);
            }
            if (b instanceof MaxAggregationBuilder) {
                return new Metric(b, c, alias, MetricKind.MAX, format);
            }
            if (b instanceof PercentileRanksAggregationBuilder pr) {
                PercentilesConfig config = pr.percentilesConfig();
                double[] ranked = pr.values();
                if (ranked == null || ranked.length == 0) {
                    throw new Unsupported("aggregation [" + b.getName() + "] names no values");
                }
                return new Metric(b, c, alias, MetricKind.PERCENTILE_RANKS, ranked, pr.keyed(), compressionOf(config), digitsOf(config), null, null, List.of(), format);
            }
            PercentilesAggregationBuilder p = (PercentilesAggregationBuilder) b;
            PercentilesConfig config = p.percentilesConfig();
            double[] percents = p.percentiles();
            if (percents == null || percents.length == 0) {
                throw new Unsupported("aggregation [" + b.getName() + "] names no percents");
            }
            return new Metric(b, c, alias, MetricKind.PERCENTILES, percents, p.keyed(), compressionOf(config), digitsOf(config), null, null, List.of(), format);
        }

        /** A t-digest's compression, as the request names it or OpenSearch's default. */
        private static double compressionOf(PercentilesConfig config) {
            return config instanceof PercentilesConfig.TDigest td ? td.getCompression() : DEFAULT_TDIGEST_COMPRESSION;
        }

        /** The significant digits of the HDR method, or {@link #TDIGEST} for the t-digest one. */
        private static int digitsOf(PercentilesConfig config) {
            return config instanceof PercentilesConfig.Hdr hdr ? hdr.getNumberOfSignificantValueDigits() : TDIGEST;
        }

        /** Whether this is percentiles or percentile ranks by the HDR method, built from a histogram of its bucket's values. */
        boolean hdr() {
            return digits != TDIGEST;
        }

        /** The metric's value as a double: a date as its epoch milliseconds, as stock reads a date's values. */
        String doubleValue() {
            return doubleValue(source.expr());
        }

        /**
         * What a sum of {@code s} adds for its value {@code at}. A date's epoch
         * milliseconds are a decimal: their sums can pass a long's range, and
         * soon pass what a double holds exactly.
         */
        static String summand(Source s, String at) {
            return s.isTimestamp() ? "CAST(" + Grouped.histNumber(s, at) + " AS DECIMAL(20, 0))" : at;
        }

        /** The sum of {@code of}, each a {@link #summand} or a document's sum of them. */
        private String sum(String of) {
            return source.isTimestamp() ? "CAST(SUM(" + of + ") AS DOUBLE)" : "SUM(" + of + ")";
        }

        /** {@link #doubleValue()} of the value {@code at}, one of the source's. */
        String doubleValue(String at) {
            return "CAST(" + Grouped.histNumber(source, "(" + at + ")") + " AS DOUBLE)";
        }

        /**
         * Whether this metric reads every value of its bucket's documents
         * itself ({@link #readValues}), rather than its bucket's statement
         * reading them: percentiles or percentile ranks over a field some
         * document gives several values, each of which stock records.
         */
        boolean perValue() {
            return (kind == MetricKind.PERCENTILES || kind == MetricKind.PERCENTILE_RANKS) && source.multi();
        }

        /**
         * The value an HDR metric records, cut to a value in the same bucket
         * of stock's histogram, so the engine counts each bucket's values in
         * a GROUP BY rather than shipping every value. The histogram buckets
         * a positive value by its leading {@link #hdrBits} binary digits,
         * whatever range it has adjusted to (its ranges differ by powers of
         * two), so the value with every lower digit cleared lands where the
         * value does. The digits kept are counted from the exponent
         * {@code log2} gives, which can be one off at a power of two: one
         * more digit is kept than the histogram reads, so a cut is never
         * coarser than its bucket, only, at worst, finer. Zero and a negative
         * value stay as they are: zero has a bucket of its own, and stock's
         * histogram refuses a negative value, as this one then does.
         */
        String hdrBucket() {
            return hdrBucket(source.expr());
        }

        /** {@link #hdrBucket()} of the value {@code at}, one of the source's. */
        String hdrBucket(String at) {
            String v = doubleValue(at);
            String width = "power(CAST(2 AS DOUBLE), GREATEST(floor(log2(" + v + ")) - " + hdrBits() + ", " + MIN_DOUBLE_EXPONENT + "))";
            return "CASE WHEN " + v + " > 0 THEN floor(" + v + " / " + width + ") * " + width + " ELSE " + v + " END";
        }

        /**
         * The leading binary digits stock's histogram tells a value's bucket
         * by: {@code log2} of its sub-bucket count, the least power of two
         * holding {@code 2 * 10^digits} (at least 2), as the HdrHistogram
         * library sizes it.
         */
        int hdrBits() {
            long singleUnitResolution = 2 * (long) Math.pow(10, digits);
            int bits = 64 - Long.numberOfLeadingZeros(singleUnitResolution - 1);
            return Math.max(bits, 1);
        }

        /** An empty histogram as stock starts each bucket's: auto-resizing, at the request's significant digits. */
        DoubleHistogram newHistogram() {
            DoubleHistogram histogram = new DoubleHistogram(digits);
            histogram.setAutoResize(true);
            return histogram;
        }

        /** The histogram {@link #readHistograms} attached to {@code row}, or an empty one for a bucket with no value. */
        private DoubleHistogram histogramOf(Map<String, Object> row) {
            return row.get(alias + HISTOGRAM) instanceof DoubleHistogram h ? h : newHistogram();
        }

        /** The SELECT list entries for this metric. */
        String columns() {
            if (kind == MetricKind.FILTER) {
                List<String> cols = new ArrayList<>();
                cols.add("SUM(CASE WHEN " + predicate + " THEN 1 ELSE 0 END) AS " + alias + "_fc");
                for (Metric m : inner) {
                    cols.add(m.columns());
                }
                return String.join(", ", cols);
            }
            if (source.multi()) {
                return switch (kind) {
                    case VALUE_COUNT -> "SUM(" + figure(FIGURE_COUNT) + ") AS " + alias + "_c";
                    case SUM -> sum(figure(FIGURE_SUM)) + " AS " + alias + "_s";
                    case AVG -> sum(figure(FIGURE_SUM)) + " AS " + alias + "_s, SUM(" + figure(FIGURE_COUNT) + ") AS " + alias + "_c";
                    case MIN -> "MIN(" + figure(FIGURE_MIN) + ") AS " + alias + "_v";
                    case MAX -> "MAX(" + figure(FIGURE_MAX) + ") AS " + alias + "_v";
                    case STATS -> sum(figure(FIGURE_SUM)) + " AS " + alias + "_s, SUM(" + figure(FIGURE_COUNT) + ") AS " + alias + "_c, MIN("
                        + figure(FIGURE_MIN) + ") AS " + alias + "_mn, MAX(" + figure(FIGURE_MAX) + ") AS " + alias + "_mx";
                    // Read by readValues, which counts the values again with the rest.
                    case PERCENTILES, PERCENTILE_RANKS -> "SUM(" + figure(FIGURE_COUNT) + ") AS " + alias + "_c";
                    default -> throw new IllegalStateException("a " + kind + " metric is not read from figures");
                };
            }
            boolean digest = (kind == MetricKind.PERCENTILES || kind == MetricKind.PERCENTILE_RANKS) && !hdr();
            String f = digest && source.isTimestamp() ? doubleValue() : "(" + source.expr() + ")";
            if (hdr()) {
                // Its histogram is read on its own (see readHistograms); the bucket's statement counts its values.
                return "COUNT(" + f + ") AS " + alias + "_c";
            }
            return switch (kind) {
                case FILTER -> throw new IllegalStateException("a filter's columns are its count's and its metrics'");
                case VALUE_COUNT -> "COUNT(" + f + ") AS " + alias + "_c";
                case SUM -> sum(summand(source, f)) + " AS " + alias + "_s";
                case AVG -> sum(summand(source, f)) + " AS " + alias + "_s, COUNT(" + f + ") AS " + alias + "_c";
                case MIN -> "MIN(" + f + ") AS " + alias + "_v";
                case MAX -> "MAX(" + f + ") AS " + alias + "_v";
                // An avg's columns and a min's and a max's, the bounds named apart as a percentiles' are.
                case STATS -> sum(summand(source, f)) + " AS " + alias + "_s, COUNT(" + f + ") AS " + alias + "_c, MIN(" + f + ") AS " + alias + "_mn, MAX(" + f
                    + ") AS " + alias + "_mx";
                case CARDINALITY -> "COUNT(DISTINCT " + f + ") AS " + alias + "_d";
                case PERCENTILES -> {
                    List<String> cols = new ArrayList<>();
                    for (int i = 0; i < percents.length; i++) {
                        cols.add("approx_percentile_cont(" + f + ", " + (percents[i] / 100.0) + ") AS " + alias + "_p" + i);
                    }
                    cols.add("MIN(" + f + ") AS " + alias + "_mn");
                    cols.add("MAX(" + f + ") AS " + alias + "_mx");
                    cols.add("COUNT(" + f + ") AS " + alias + "_c");
                    yield String.join(", ", cols);
                }
                case PERCENTILE_RANKS -> {
                    List<String> cols = new ArrayList<>();
                    for (int i = 0; i < percents.length; i++) {
                        cols.add(rankCounts(f, i));
                    }
                    cols.add("MIN(" + f + ") AS " + alias + "_mn");
                    cols.add("MAX(" + f + ") AS " + alias + "_mx");
                    cols.add("COUNT(" + f + ") AS " + alias + "_c");
                    yield String.join(", ", cols);
                }
            };
        }

        /** The rows whose {@code value} is below the {@code i}th value asked about, and those where it equals it; adding 0.0 makes the two zeros one. */
        String rankCounts(String value, int i) {
            String number = "(" + value + " + 0.0)";
            double asked = percents[i] + 0.0;
            return "SUM(CASE WHEN " + number + " < " + asked + " THEN 1 ELSE 0 END) AS " + alias + "_r" + i + ", SUM(CASE WHEN " + number + " = " + asked
                + " THEN 1 ELSE 0 END) AS " + alias + "_e" + i;
        }

        /** A document's figure {@code what} over this metric's values, where its filter holds when it is under one. */
        private String figure(String what) {
            String figure = source.values().figure(what);
            return source.onlyWhere() == null ? figure : "CASE WHEN " + source.onlyWhere() + " THEN " + figure + " END";
        }

        /** The conditions of this filter and any under it that {@link #withHits} joins in, onto {@code out}. */
        void joinedFilters(Set<String> out) {
            if (joined != null) {
                out.add(joined);
            }
            for (Metric m : inner) {
                m.joinedFilters(out);
            }
        }

        /** The sources this metric (or any under it) reads that some document gives several values, onto {@code out}. */
        void multiSources(List<Source> out) {
            if (kind == MetricKind.FILTER) {
                for (Metric m : inner) {
                    m.multiSources(out);
                }
            } else if (source != null && source.multi()) {
                out.add(source);
            }
        }

        /**
         * What a terms order by this metric sorts on, over the grouped row's
         * columns, or null when the metric is no single value of them. An
         * average is its sum over its count, null for a bucket with no values,
         * which must sort last in either direction, as stock's NaN does
         * ({@link #emptyPlace}). An empty sum is stock's 0.
         * A stats is several values, each sorted on by its own path
         * ({@link #statOrderExpr}), so none stands for it alone, as stock
         * refuses an order by its name alone.
         */
        String orderExpr() {
            return switch (kind) {
                case VALUE_COUNT -> alias + "_c";
                case SUM -> sumOrder();
                case MIN, MAX -> alias + "_v";
                case CARDINALITY -> alias + "_d";
                case AVG -> average();
                case STATS, PERCENTILES, PERCENTILE_RANKS, FILTER -> null;
            };
        }

        /**
         * What a terms order by the value {@code stat} of this stats metric
         * sorts on (the order's path is the metric's name, a dot, and one of
         * {@link #STATS_VALUES}), read from the same columns as the value
         * count's, sum's, min's, max's and avg's own; null for any other
         * metric or value. A bucket with no values sorts as under
         * {@link #orderExpr}.
         */
        String statOrderExpr(String stat) {
            if (kind != MetricKind.STATS) {
                return null;
            }
            return switch (stat) {
                case STAT_COUNT -> alias + "_c";
                case STAT_SUM -> sumOrder();
                case STAT_MIN -> alias + "_mn";
                case STAT_MAX -> alias + "_mx";
                case STAT_AVG -> average();
                default -> null;
            };
        }

        /**
         * Where a bucket with no values, whose value by the path {@code stat}
         * (null: the metric's own name) is SQL NULL, sorts as stock sorts it:
         * an average, NaN there, last in either direction, and a max,
         * -Infinity there, below every value. Empty for a min, +Infinity
         * there: SQL puts a NULL above every value by default. Placed, not
         * coalesced, as a max may be a date.
         */
        String emptyPlace(String stat, boolean asc) {
            if (kind == MetricKind.AVG || STAT_AVG.equals(stat)) {
                return " NULLS LAST";
            }
            if (kind == MetricKind.MAX || STAT_MAX.equals(stat)) {
                return asc ? " NULLS FIRST" : " NULLS LAST";
            }
            return "";
        }

        /**
         * The value an order by the path {@code stat} (null: the metric's own
         * name) sorts {@code row}'s bucket on, stock's own for a bucket with
         * no values. Read from the columns, as a cardinality is costly to
         * {@link #build}.
         */
        double orderValue(String stat, Map<String, Object> row) {
            double sum = asDouble(row.get(alias + "_s"), 0.0);
            long count = asLong(row.get(alias + "_c"));
            return switch (kind) {
                case VALUE_COUNT -> count;
                case SUM -> sum;
                case AVG -> sum / count;
                case MIN -> asDouble(row.get(alias + "_v"), Double.POSITIVE_INFINITY);
                case MAX -> asDouble(row.get(alias + "_v"), Double.NEGATIVE_INFINITY);
                case CARDINALITY -> asLong(row.get(alias + "_d"));
                case STATS -> switch (stat) {
                    case STAT_COUNT -> count;
                    case STAT_SUM -> sum;
                    case STAT_AVG -> sum / count;
                    case STAT_MIN -> asDouble(row.get(alias + "_mn"), Double.POSITIVE_INFINITY);
                    case STAT_MAX -> asDouble(row.get(alias + "_mx"), Double.NEGATIVE_INFINITY);
                    default -> throw new IllegalStateException("a stats has no value " + stat);
                };
                case PERCENTILES, PERCENTILE_RANKS, FILTER -> throw new IllegalStateException("no order reads a " + kind);
            };
        }

        /** The sum as an order reads it: 0 for a bucket with no values, as stock has it. */
        private String sumOrder() {
            return "COALESCE(" + alias + "_s, 0)";
        }

        /** The average over the grouped row's sum and count columns: null for a bucket with no values, as an avg's order reads it. */
        private String average() {
            return "(CAST(" + alias + "_s AS DOUBLE) / NULLIF(" + alias + "_c, 0))";
        }

        InternalAggregation build(Map<String, Object> row) {
            String name = builder.getName();
            Map<String, Object> meta = metadataOf(builder);
            return switch (kind) {
                case VALUE_COUNT -> new InternalValueCount(name, asLong(row.get(alias + "_c")), meta);
                case SUM -> new InternalSum(name, asDouble(row.get(alias + "_s"), 0.0), format, meta);
                case AVG -> new InternalAvg(name, asDouble(row.get(alias + "_s"), 0.0), asLong(row.get(alias + "_c")), format, meta);
                case MIN -> new InternalMin(name, asDouble(row.get(alias + "_v"), Double.POSITIVE_INFINITY), format, meta);
                case MAX -> new InternalMax(name, asDouble(row.get(alias + "_v"), Double.NEGATIVE_INFINITY), format, meta);
                // A bucket with no values has a count and sum of 0 and stock's empty bounds, which read back as null.
                case STATS -> new InternalStats(
                    name,
                    asLong(row.get(alias + "_c")),
                    asDouble(row.get(alias + "_s"), 0.0),
                    asDouble(row.get(alias + "_mn"), Double.POSITIVE_INFINITY),
                    asDouble(row.get(alias + "_mx"), Double.NEGATIVE_INFINITY),
                    format,
                    meta
                );
                case CARDINALITY -> InfinoAggregationWire.cardinality(name, meta, asLong(row.get(alias + "_d")));
                case PERCENTILES -> hdr()
                    ? new InternalHDRPercentiles(name, percents, histogramOf(row), keyed, format, meta)
                    : percentiles(row);
                case PERCENTILE_RANKS -> hdr()
                    ? new InternalHDRPercentileRanks(name, percents, histogramOf(row), keyed, format, meta)
                    : percentileRanks(row);
                case FILTER -> {
                    List<InternalAggregation> subs = new ArrayList<>();
                    for (Metric m : inner) {
                        subs.add(m.build(row));
                    }
                    yield InfinoAggregationWire.filter(name, meta, asLong(row.get(alias + "_fc")), InternalAggregations.from(subs));
                }
            };
        }

        /**
         * A t-digest that answers the requested percents with the engine's
         * values. The digest reads quantile {@code q} at position {@code q * count}
         * and returns a single-row centroid's value when the position falls on
         * it, so each engine value goes in as a single-row centroid at the
         * position its percent names, with filler centroids carrying the rows
         * between them. The minimum and maximum are the single-row end
         * centroids the digest requires; everything else stays strictly inside.
         */
        private InternalAggregation percentiles(Map<String, Object> row) {
            double[] values = new double[percents.length];
            for (int i = 0; i < percents.length; i++) {
                values[i] = asDouble(row.get(alias + "_p" + i), Double.NaN);
            }
            TDigestState state = digest(row, percents, values);
            return new InternalTDigestPercentiles(builder.getName(), percents, state, keyed, format, metadataOf(builder));
        }

        /** The inverse: the engine's counts of the rows below and at each value asked about, and a digest of those ranks. */
        private InternalAggregation percentileRanks(Map<String, Object> row) {
            long count = asLong(row.get(alias + "_c"));
            double[] ranks = new double[percents.length];
            long[] halfRows = new long[percents.length];
            for (int i = 0; i < percents.length; i++) {
                long below = asLong(row.get(alias + "_r" + i));
                halfRows[i] = 2 * below + asLong(row.get(alias + "_e" + i));
                ranks[i] = count == 0 ? 0.0 : 100.0 * below / count;
            }
            return new InfinoPercentileRanks(builder.getName(), percents, digest(row, ranks, percents), halfRows, count, keyed, format, metadataOf(builder));
        }

        /**
         * The digest over {@code count} rows whose quantile at each of
         * {@code percents} is the matching entry of {@code values}, built
         * from the row's count and bounds. A value outside the bounds is
         * clamped to them: the digest's ends are the minimum and maximum.
         */
        private TDigestState digest(Map<String, Object> row, double[] percents, double[] values) {
            TDigestState state = new TDigestState(compression);
            long count = asLong(row.get(alias + "_c"));
            if (count > 0) {
                double min = asDouble(row.get(alias + "_mn"), 0.0);
                double max = asDouble(row.get(alias + "_mx"), min);
                state.add(min, 1);
                if (count > 1) {
                    state.add(max, 1);
                }
                double innerMin = Math.nextUp(min);
                double innerMax = Math.nextDown(max);
                long interior = count - 2;
                if (interior > 0 && innerMin <= innerMax) {
                    placeInterior(state, percents, values, count, innerMin, innerMax);
                }
            }
            return state;
        }

        /** The percent centroids in percent order, each at its position, fillers between; the end rows stay with the caller. */
        private static void placeInterior(TDigestState state, double[] percents, double[] values, long count, double innerMin, double innerMax) {
            int n = percents.length;
            Integer[] order = new Integer[n];
            for (int i = 0; i < n; i++) {
                order[i] = i;
            }
            Arrays.sort(order, Comparator.comparingDouble(i -> percents[i]));
            double[] value = new double[n];
            for (int i = 0; i < n; i++) {
                double v = Double.isNaN(values[i]) ? innerMin : values[i];
                value[i] = Math.min(innerMax, Math.max(innerMin, v));
            }
            // Rows placed so far: the minimum is row 0, so the interior starts at 1
            // and must end before the maximum at count - 1.
            long placed = 1;
            double previous = innerMin;
            for (int k = 0; k < n; k++) {
                int i = order[k];
                long remaining = n - k;
                long position = Math.round(percents[i] / 100.0 * count);
                long at = Math.max(placed, Math.min(position, count - 1 - remaining));
                long filler = at - placed;
                if (filler > 0) {
                    state.add((previous + value[i]) / 2, (int) Math.min(Integer.MAX_VALUE, filler));
                }
                state.add(value[i], 1);
                placed = at + 1;
                previous = value[i];
            }
            long filler = count - 1 - placed;
            if (filler > 0) {
                state.add((previous + innerMax) / 2, (int) Math.min(Integer.MAX_VALUE, filler));
            }
        }
    }

    /**
     * The first rows of a bucket: {@code top_hits}. Ordered by the request's
     * field sorts when it has any, else by id so the page is stable; a
     * text-ranked order is not served here (the aggregation relation is the
     * match set, which carries no score), so hits score alike, as filtered
     * hits do.
     */
    static final class TopHits extends Spec {
        final int from;
        final int size;
        final List<SortSpec> sorts;
        final FetchSourceContext source;
        final List<FieldAndFormat> docValueFields;
        final List<FieldAndFormat> fetchFields;
        final Map<String, Column> cols;
        final InfinoAccess access;
        /** The {@code copy_to} targets its hits read: the doc values a hit shows of a target hold the copies. */
        final InfinoSearch.CopyTargets copies;
        /** The table its hits are read from; null over several. */
        final String table;

        private TopHits(
            TopHitsAggregationBuilder b,
            List<SortSpec> sorts,
            FetchSourceContext source,
            List<FieldAndFormat> docValueFields,
            List<FieldAndFormat> fetchFields,
            Map<String, Column> cols,
            InfinoAccess access,
            InfinoSearch.CopyTargets copies,
            String table
        ) {
            super(b);
            this.from = Math.max(0, b.from());
            this.size = b.size() < 0 ? DEFAULT_TOP_HITS_SIZE : b.size();
            this.sorts = sorts;
            this.source = source;
            this.docValueFields = docValueFields;
            this.fetchFields = fetchFields;
            this.cols = cols;
            this.access = access;
            this.copies = copies;
            this.table = table;
        }

        static TopHits of(TopHitsAggregationBuilder b, Map<String, Column> cols, String table, InfinoAccess access, long now) {
            if (b.size() > MAX_TOP_HITS) {
                throw new Unsupported("aggregation [" + b.getName() + "] asks for " + b.size() + " hits per bucket; at most " + MAX_TOP_HITS + " are served");
            }
            // The builder's collections are null until the request names them.
            boolean scripts = b.scriptFields() != null && !b.scriptFields().isEmpty();
            if (b.highlighter() != null || b.explain() || b.version() || scripts) {
                throw new Unsupported("aggregation [" + b.getName() + "] asks for highlight, explain, version or script fields, which the table does not serve");
            }
            List<SortSpec> sorts;
            try {
                // An integer, short or byte field's missing value stands in as a 32-bit int, as on the page.
                sorts = InfinoSearch.sorts(b.sorts(), cols, Set.of(), InfinoNative.intFields(table), now, false, table);
            } catch (IllegalArgumentException e) {
                throw new Unsupported("aggregation [" + b.getName() + "] " + e.getMessage());
            }
            // docvalue_fields and fields are read from the hit's source (see InfinoSearch.fillRequested);
            // stored_fields adds nothing the source lacks.
            List<FieldAndFormat> docValueFields = InfinoSearch.requestedFields(b.docValueFields(), null);
            List<FieldAndFormat> fetchFields = InfinoSearch.requestedFields(null, b.fetchFields());
            return new TopHits(
                b,
                sorts,
                b.fetchSource(),
                docValueFields,
                fetchFields,
                cols,
                access,
                InfinoSearch.CopyTargets.of(table, docValueFields, fetchFields, cols),
                table
            );
        }

        /**
         * The columns a hit row carries beyond the id and the source: its sort
         * values, its ignored fields, and the columns of each {@code copy_to}
         * target its docvalue_fields name (what the table indexed there).
         */
        List<String> rowColumns() {
            List<String> out = new ArrayList<>();
            for (SortSpec s : sorts) {
                if (s.name().equals(InfinoQueryTranslator.OSID)) {
                    continue; // the id is selected already
                }
                out.add(s.expr() + " AS " + quoteIdent(s.name()));
            }
            if (InfinoQueryTranslator.ignoredColumn(cols) != null) {
                out.add(InfinoQueryTranslator.ignoredPaths());
            }
            for (String c : InfinoSearch.targetColumns(copies.docValues(), cols)) {
                // A sort selected under a column's name is the plain column: one with a stand-in has a name of its own.
                if (sorts.stream().noneMatch(s -> s.name().equals(c))) {
                    out.add(quoteIdent(c));
                }
            }
            return out;
        }

        /** ORDER BY within a bucket. */
        String order() {
            return sorts.isEmpty() ? InfinoQueryTranslator.OSID + " ASC" : String.join(", ", InfinoSearch.orderBy(sorts));
        }

        int fetch() {
            return from + size;
        }

        /** This aggregation over the bucket's rows (in order, at most {@link #fetch()} of them) and its row count; the hits name {@code index}. */
        InternalAggregation build(List<Map<String, Object>> rows, long bucketCount, Index index) {
            return InfinoSearch.topHits(
                (TopHitsAggregationBuilder) builder,
                from,
                size,
                sorts,
                source,
                docValueFields,
                fetchFields,
                cols,
                access,
                copies,
                rows,
                bucketCount,
                index,
                table
            );
        }

        InternalAggregation empty() {
            return build(List.of(), 0, null);
        }
    }

    /** What sits under a bucket besides a nested bucket aggregation: its metrics and its top hits. */
    record Leaves(List<Metric> metrics, List<TopHits> hits) {
        static final Leaves NONE = new Leaves(List.of(), List.of());
    }

    /**
     * A bucket aggregation: the metrics and top hits under it and its nested
     * bucket aggregation, if any; several nested ones are one {@link Siblings}.
     */
    abstract static class BucketSpec extends Spec {
        final List<Metric> metrics;
        final List<TopHits> hits;
        final BucketSpec child;

        BucketSpec(AggregationBuilder b, Leaves leaves, BucketSpec child) {
            super(b);
            this.metrics = leaves.metrics();
            this.hits = leaves.hits();
            this.child = child;
        }

        /**
         * The sub-aggregations of a bucket: its metrics from the row, its top
         * hits (one per top_hits spec, in order) and the nested aggregations given.
         */
        InternalAggregations subs(Map<String, Object> row, List<InternalAggregation> topHits, List<InternalAggregation> nested) {
            List<InternalAggregation> out = new ArrayList<>();
            for (Metric m : metrics) {
                out.add(m.build(row));
            }
            out.addAll(topHits);
            out.addAll(nested);
            return out.isEmpty() ? InternalAggregations.EMPTY : InternalAggregations.from(out);
        }

        /** The sub-aggregations of an empty bucket. */
        InternalAggregations emptySubs() {
            return subs(Map.of(), emptyHits(), emptyChildren(child));
        }

        /** The nested aggregations of an empty bucket under {@code child}. */
        static List<InternalAggregation> emptyChildren(BucketSpec child) {
            if (child == null) {
                return List.of();
            }
            if (child instanceof Siblings s) {
                List<InternalAggregation> out = new ArrayList<>();
                for (BucketSpec c : s.children) {
                    out.add(c.empty());
                }
                return out;
            }
            return List.of(child.empty());
        }

        /** One empty top_hits per spec. */
        List<InternalAggregation> emptyHits() {
            List<InternalAggregation> out = new ArrayList<>();
            for (TopHits th : hits) {
                out.add(th.empty());
            }
            return out;
        }

        /** This aggregation with no buckets. */
        abstract InternalAggregation empty();
    }

    /**
     * Several bucket aggregations under one bucket (TSVB's table puts one
     * filter per series under its pivot): no aggregation of its own, but
     * where a bucket's nested aggregation goes, each of them evaluated over
     * that bucket's rows ({@link #evalChildren}) and placed beside the others.
     */
    static final class Siblings extends BucketSpec {
        final List<BucketSpec> children;

        Siblings(List<BucketSpec> children) {
            super(children.get(0).builder, Leaves.NONE, null);
            this.children = List.copyOf(children);
        }

        @Override
        InternalAggregation empty() {
            throw new IllegalStateException("siblings have no aggregation of their own; see emptyChildren");
        }
    }

    /** The type of a grouped level's key. */
    enum KeyKind {
        STR,
        BOOL,
        LONG,
        DOUBLE,
        DATE,
        /**
         * An ip field's address: a terms bucket groups by the text the table
         * holds and orders by its key ({@link InfinoIp#key}), a composite
         * source groups by the key itself, and either carries the address's
         * 16-byte form, as stock orders and prints addresses.
         */
        IP
    }

    /** How a date histogram keys its buckets. */
    record DateKey(Rounding rounding, LongBounds bounds, boolean keyed, long offset) {}

    /**
     * How a numeric histogram keys its buckets: {@code min} and {@code max}
     * are its extended bounds, or infinities where none is given.
     */
    record HistKey(double interval, double offset, boolean keyed, double min, double max) {}

    /**
     * A terms level's include/exclude ({@code filter}, which keeps some keys
     * only). {@code column} is the keyword column whose value counts may be
     * filtered in place of a statement ({@link #filteredValueCounts}): no document
     * gives the field several values and no missing value stands in; null otherwise.
     */
    record Filtering(InfinoIncludeExclude.KeyFilter filter, String column) {}

    /** A grouped bucket level: terms, date_histogram or histogram. */
    static final class Grouped extends BucketSpec {
        final Source source;
        final String keyExpr;
        final KeyKind keyKind;
        final boolean terms;
        final int size;
        /** The count a group read here needs: for one part of a search over several, only what a shard asks ({@link #shardOfMany}). */
        final long minDocCount;
        final String orderTemplate;
        /** How a number or a date that is a key prints. */
        final DocValueFormat format;
        final DateKey date;
        final HistKey hist;
        /** A terms level's include/exclude; null for none, or for one that keeps every key. */
        final Filtering filtering;
        /**
         * A condition on the rows this level buckets at all, added to its
         * statement's WHERE so the rows outside it are not grouped and the
         * engine can skip the files that hold none: the rows a histogram's or
         * date histogram's hard bounds keep ({@link #hardBoundsWhere}); null
         * for every row.
         */
        final String within;

        private Grouped(
            AggregationBuilder b,
            Leaves leaves,
            BucketSpec child,
            Source source,
            String keyExpr,
            KeyKind keyKind,
            boolean terms,
            int size,
            long minDocCount,
            String orderTemplate,
            DocValueFormat format,
            DateKey date,
            HistKey hist,
            Filtering filtering,
            String within
        ) {
            super(b, leaves, child);
            this.source = source;
            this.keyExpr = keyExpr;
            this.keyKind = keyKind;
            this.terms = terms;
            this.size = size;
            this.minDocCount = minDocCount;
            this.orderTemplate = orderTemplate;
            this.format = format;
            this.date = date;
            this.hist = hist;
            this.filtering = filtering;
            this.within = within;
        }

        /**
         * A terms level. It keeps its shard size of groups ({@link #shardSize}),
         * and on one shard of several its groups at the shard minimum count, as
         * a stock shard does, so the reduce ranks from more than each index's
         * or shard's final top.
         */
        static Grouped terms(
            TermsAggregationBuilder t,
            Map<String, Column> cols,
            String table,
            Leaves leaves,
            BucketSpec child,
            boolean shardOfMany,
            long now
        ) {
            Source c = sourceOf(t, cols, table, now).above(child, cols);
            if (t.size() > MAX_TERMS_SIZE) {
                throw new Unsupported("aggregation [" + t.getName() + "] asks for " + t.size() + " buckets; at most " + MAX_TERMS_SIZE + " are served");
            }
            KeyKind kind = ipField(t, cols) && !c.masked() ? KeyKind.IP : kindOf(c);
            if (c.masked() && kind != KeyKind.STR && kind != KeyKind.BOOL) {
                throw masked(t, c); // a numeric or date key would be the value itself
            }
            if (kind == KeyKind.IP && t.missing() != null) {
                // The stand-in is ordered as an address, so it must be one; refused with stock's message.
                InfinoIp.keyOf(t.missing());
            }
            String keyExpr = c.expr();
            Filtering filtering = null;
            // On a field the index does not map, stock reads no values and builds no filter, so it is no test.
            if (t.includeExclude() != null && !c.unmappedField()) {
                // A key the include/exclude drops is no key: the level sees no
                // value there, so it takes no bucket and counts as other to no
                // one, as stock never collects the term.
                if (c.masked()) {
                    throw new Unsupported("aggregation [" + t.getName() + "] has include/exclude over " + c.label() + ", a field masked for this user, which is not served");
                }
                if (t.format() != null) {
                    throw new Unsupported("aggregation [" + t.getName() + "] has include/exclude with a format, which is not served");
                }
                InfinoIncludeExclude.KeyFilter f = InfinoIncludeExclude.keyTest(t.getName(), bodyOf(t, TermsAggregationBuilder.NAME), keyType(t, cols, kind));
                if (f.test() != null) {
                    if (c.multi()) {
                        // The key is read per value, under the field's own name (groupStatement).
                        keyExpr = "CASE WHEN " + f.test().apply(c.expr()) + " THEN " + c.expr() + " END";
                        filtering = new Filtering(f, null);
                    } else {
                        boolean bare = c.column() != null && c.expr().equals(quoteIdent(c.column()));
                        filtering = new Filtering(f, bare && kind == KeyKind.STR ? c.column() : null);
                        c = c.keeping(f);
                        keyExpr = c.expr();
                    }
                }
            }
            String order = orderClause(t.order(), leaves.metrics());
            if (order == null) {
                throw new Unsupported("aggregation [" + t.getName() + "] has an order the table cannot sort by: " + t.order());
            }
            long minDocCount = shardOfMany ? shardMinDocCount(t) : t.minDocCount();
            // Stock reads a script's keys as text unless the request says otherwise, and text takes no format.
            boolean text = t.field() == null && (t.userValueTypeHint() == null || t.userValueTypeHint() == ValueType.STRING);
            DocValueFormat format = text ? DocValueFormat.RAW : valueFormat(t, c, cols, table);
            return new Grouped(t, leaves, child, c, keyExpr, kind, true, shardSize(t), minDocCount, order, format, null, null, filtering, null);
        }

        /** How a terms level's include/exclude values are read against its key of {@code kind}: an ip field's as addresses. */
        private static InfinoIncludeExclude.KeyType keyType(TermsAggregationBuilder t, Map<String, Column> cols, KeyKind kind) {
            return switch (kind) {
                case STR -> {
                    Column col = t.field() == null || t.script() != null ? null : InfinoSearch.columnFor(cols, t.field());
                    InfinoNative.FieldType type = col == null ? null : col.element().fieldType();
                    yield type != null && type.isIp() ? InfinoIncludeExclude.KeyType.IP : InfinoIncludeExclude.KeyType.KEYWORD;
                }
                case IP -> InfinoIncludeExclude.KeyType.IP;
                case BOOL -> InfinoIncludeExclude.KeyType.BOOLEAN;
                case LONG -> InfinoIncludeExclude.KeyType.LONG;
                case DOUBLE -> InfinoIncludeExclude.KeyType.DOUBLE;
                case DATE -> InfinoIncludeExclude.KeyType.DATE;
            };
        }

        /**
         * The buckets a terms level takes from each index or shard, as a stock
         * shard does: the request's shard size, else past the requested size by
         * stock's heuristic unless the order is by key (a key order merges
         * exactly), never fewer than the requested size nor more than are
         * served. The reduce keeps the requested size, and the buckets it drops
         * are what {@code sum_other_doc_count} and
         * {@code doc_count_error_upper_bound} are counted from, as they are over
         * stock's shards.
         */
        static int shardSize(TermsAggregationBuilder t) {
            int shard = t.shardSize();
            if (shard < 0) {
                shard = InternalOrder.isKeyOrder(t.order()) ? t.size() : BucketUtils.suggestShardSideQueueSize(t.size());
            }
            return Math.min(MAX_TERMS_SIZE, Math.max(shard, t.size()));
        }

        static Grouped dateHistogram(
            DateHistogramAggregationBuilder dh,
            Map<String, Column> cols,
            String table,
            List<String> tables,
            Leaves leaves,
            BucketSpec child,
            boolean shardOfMany,
            long now
        ) {
            ZoneId tz = dh.timeZone() == null ? ZoneOffset.UTC : dh.timeZone();
            // The hard bounds as epoch milliseconds, read by the request's format, else the field's.
            InfinoRangeField.Declared declared = dh.field() == null || dh.script() != null ? null : InfinoNative.rangeField(table, dh.field());
            Column column = dh.field() == null ? null : InfinoSearch.columnFor(cols, dh.field());
            String boundsFormat = dh.format() != null ? dh.format()
                : declared != null ? declared.format()
                : column == null ? null
                : column.dateFormat();
            Long hardMin = dateBound(dh, "min", boundsFormat, tz, now);
            Long hardMax = dateBound(dh, "max", boundsFormat, tz, now);
            Source c = rangeSource(dh, cols, table, tables, now, (ranges, maxBuckets) -> {
                if (ranges.kind != InfinoRangeField.Kind.DATE) {
                    throw new Unsupported("aggregation [" + dh.getName() + "] needs a date value, [" + dh.field() + "] is of type [" + ranges.type + "]");
                }
                double step = narrowestBucketMillis(dh.getFixedInterval(), dh.getCalendarInterval(), tz);
                // As stock: each range is cut to the hard bounds, both kept, and counts in every bucket what is left reaches.
                Double low = hardMin == null ? null : (double) hardMin;
                Double high = hardMax == null ? null : (double) hardMax;
                long perBucket = (long) Math.ceil(widestBucketMillis(dh.getFixedInterval(), dh.getCalendarInterval()) / step);
                return ranges.samples(dh.getName(), step, low, high, (maxBuckets + 1) * perBucket, maxBuckets);
            }).above(child, cols);
            if (c.masked()) {
                throw masked(dh, c);
            }
            // Bounds in epoch milliseconds (what dashboards send) say where the request's dates fall.
            LongBounds span = dh.extendedBounds();
            DateExpr expr = dateExpr(
                dh.getName(),
                c,
                tz,
                dh.getFixedInterval(),
                dh.getCalendarInterval(),
                dh.offset(),
                span == null ? null : span.getMin(),
                span == null ? null : span.getMax()
            );
            String within = null;
            if ((hardMin != null || hardMax != null) && declared == null) {
                // As stock: a row is bucketed when its key is at the lower hard bound or after,
                // and before the upper one. A range field's ranges are cut to the bounds instead.
                List<String> inside = new ArrayList<>();
                // Over a plain column, a range of the column itself comes first, so the engine can
                // skip the files that hold no value inside it: a key is never above its value, and
                // a value is below the bucket after its key's, so every row the bounds keep passes it.
                boolean plain = c.column() != null && c.isTimestamp() && !c.multi() && dh.missing() == null;
                if (hardMin != null) {
                    if (plain) {
                        inside.add(c.expr() + " >= " + timestampLiteral(hardMin));
                    }
                    inside.add(expr.keyExpr() + " >= " + timestampLiteral(hardMin));
                }
                if (hardMax != null) {
                    if (plain) {
                        inside.add(c.expr() + " < " + timestampLiteral(expr.rounding().prepareForUnknown().nextRoundingValue(expr.rounding().round(hardMax - 1))));
                    }
                    inside.add(expr.keyExpr() + " < " + timestampLiteral(hardMax));
                }
                within = "(" + String.join(" AND ", inside) + ")";
            }
            DocValueFormat format = dateFormat(dh.format(), c, tz);
            LongBounds bounds = null;
            if (dh.extendedBounds() != null) {
                // Bounds given as epoch milliseconds (what dashboards send) are rounded to the
                // histogram's grid; bounds given as date strings are not readable from here.
                Long min = dh.extendedBounds().getMin();
                Long max = dh.extendedBounds().getMax();
                if (min == null && max == null) {
                    throw new Unsupported("aggregation [" + dh.getName() + "] gives extended_bounds as dates; epoch milliseconds are served");
                }
                // The reduce adds the offset.
                Rounding grid = expr.rounding().withoutOffset();
                bounds = new LongBounds(min == null ? null : grid.round(min), max == null ? null : grid.round(max));
            }
            if (dh.order() != null && !reduceSorts(dh.order(), dh)) {
                throw new Unsupported("aggregation [" + dh.getName() + "] has an order other than by count, key or one of its sub-aggregations");
            }
            DateKey date = new DateKey(expr.rounding(), bounds, dh.keyed(), dh.offset());
            return new Grouped(dh, leaves, child, c, expr.keyExpr(), KeyKind.DATE, false, Integer.MAX_VALUE, shardOfMany ? 0 : dh.minDocCount(), "{key} ASC", format, date, null, null, within);
        }

        static Grouped histogram(
            HistogramAggregationBuilder h,
            Map<String, Column> cols,
            String table,
            List<String> tables,
            Leaves leaves,
            BucketSpec child,
            boolean shardOfMany,
            long now
        ) {
            DoubleBounds hardBounds = hardBounds(h);
            Source c = rangeSource(h, cols, table, tables, now, (ranges, maxBuckets) -> {
                // Every bucket is the interval wide: one value per interval reaches each.
                // As stock: each range is cut to the hard bounds, both kept.
                double interval = h.interval();
                Double low = hardBounds == null ? null : hardBounds.getMin();
                Double high = hardBounds == null ? null : hardBounds.getMax();
                return ranges.samples(h.getName(), interval, low, high, maxBuckets + 1, maxBuckets);
            }).above(child, cols);
            if (c.masked()) {
                throw masked(h, c);
            }
            String keyExpr = histExpr(h.getName(), c, h.interval(), h.offset());
            if (h.order() != null && !reduceSorts(h.order(), h)) {
                throw new Unsupported("aggregation [" + h.getName() + "] has an order other than by count, key or one of its sub-aggregations");
            }
            String within = null;
            if (hardBounds != null) {
                checkInside(hardBounds, histBounds(bodyOf(h, HistogramAggregationBuilder.NAME), Histogram.EXTENDED_BOUNDS_FIELD.getPreferredName()));
                // A range field's ranges are cut to the bounds instead, as stock cuts them.
                boolean ranged = c.values() != null && c.values().samples() != null;
                within = ranged ? null : hardBoundsWhere(c, h.interval(), h.offset(), hardBounds);
            }
            // As a stock shard sends them: by key, ascending. The reduce fills the empty buckets
            // between the keys, then sorts every bucket by the requested order.
            String order = "{key} ASC";
            HistKey hist = new HistKey(h.interval(), h.offset(), h.keyed(), h.minBound(), h.maxBound());
            return new Grouped(h, leaves, child, c, keyExpr, KeyKind.DOUBLE, false, Integer.MAX_VALUE, shardOfMany ? 0 : h.minDocCount(), order, valueFormat(h, c, cols, table), null, hist, null, within);
        }

        /** Whether {@code order} reads only bucket counts and keys, which the reduce sorts the buckets by as stock does. */
        static boolean byCountOrKey(BucketOrder order) {
            // With no metrics to sort by, the terms order accepts exactly the count and key orders.
            return orderClause(order, List.of()) != null;
        }

        /**
         * Whether the reduce can sort the buckets of {@code histogram} by
         * {@code order}, as stock's does: each element by count, by key, or by
         * a path that starts at one of the histogram's own sub-aggregations,
         * which every bucket carries. A histogram keeps every bucket, so
         * nothing is cut by the order: a shard sends its buckets by key, and
         * the reduce sorts them once merged, reading the path in each bucket's
         * sub-aggregations. A path past that first name is checked there, as
         * stock checks it.
         */
        static boolean reduceSorts(BucketOrder order, AggregationBuilder histogram) {
            List<BucketOrder> elements = order instanceof InternalOrder.CompoundOrder compound ? compound.orderElements() : List.of(order);
            for (BucketOrder element : elements) {
                if (byCountOrKey(element)) {
                    continue;
                }
                if (!(element instanceof InternalOrder.Aggregation by)) {
                    return false;
                }
                String first = by.path().getPathElements().get(0).name;
                if (histogram.getSubAggregations().stream().noneMatch(sub -> sub.getName().equals(first))) {
                    return false;
                }
            }
            return true;
        }

        /**
         * The format the values {@code b} reads print in, as stock picks it
         * from what they are read from. A date field's, with or without a
         * value script, is the field's format (or the request's), in the
         * request's zone or UTC. A script's with no field are what the
         * request says they are. A number field's, or any other script's
         * (stock reads its values as numbers, a date's as its epoch
         * milliseconds), prints only in a format the request gives.
         */
        static DocValueFormat valueFormat(ValuesSourceAggregationBuilder<?> b, Source c, Map<String, Column> cols, String table) {
            Column column = b.field() == null ? null : InfinoSearch.columnFor(cols, b.field());
            Source field = b.script() == null ? c : column == null ? null : Source.of(column, cols, table);
            if (column == null && b.userValueTypeHint() == ValueType.BOOLEAN) {
                return DocValueFormat.BOOLEAN;
            }
            if (field == null ? b.userValueTypeHint() == ValueType.DATE : field.isTimestamp()) {
                return dateFormat(b.format(), field == null ? c : field, b.timeZone() == null ? ZoneOffset.UTC : b.timeZone());
            }
            return b.format() == null ? DocValueFormat.RAW : new DocValueFormat.Decimal(b.format());
        }

        /**
         * The rows a histogram's hard bounds keep, as a condition for the
         * level's WHERE: as stock, a row is bucketed when its bucket's start,
         * before the offset is added back, is inside them. The rows outside are
         * then not grouped at all, so the cost follows the bounds rather than
         * the table. Over a plain column (a field each document gives one
         * value) a range of the column itself, wider by a bucket on each side
         * so that rounding cannot cut a row the bounds keep, comes first: the
         * engine can skip the files that hold no value inside it.
         */
        static String hardBoundsWhere(Source c, double interval, double offset, DoubleBounds hard) {
            String start = histStart(c, interval, offset);
            boolean plain = c.column() != null && !c.multi();
            List<String> inside = new ArrayList<>();
            if (hard.getMin() != null) {
                if (plain) {
                    inside.add(c.expr() + " >= " + Explicit.bound(c, Math.floor(hard.getMin() + offset - interval)));
                }
                inside.add(start + " >= " + hard.getMin());
            }
            if (hard.getMax() != null) {
                if (plain) {
                    inside.add(c.expr() + " < " + Explicit.bound(c, Math.ceil(hard.getMax() + offset + interval)));
                }
                inside.add(start + " <= " + hard.getMax());
            }
            return inside.isEmpty() ? null : "(" + String.join(" AND ", inside) + ")";
        }

        /** How a histogram reads a range field's values, given the field and the most buckets one request may build. */
        @FunctionalInterface
        interface RangeSampling {
            InfinoRangeField.Samples of(InfinoRangeField ranges, long maxBuckets);
        }

        /**
         * What a histogram reads ({@link #sourceOf}), or for a range field
         * ({@link InfinoRangeField}) the values {@code sampling} reads from
         * each document's ranges, so the document counts once in each bucket
         * a range of it reaches, as stock counts it. Over several
         * {@code tables} read as one relation, every table's ranges are read.
         */
        static Source rangeSource(
            ValuesSourceAggregationBuilder<?> b,
            Map<String, Column> cols,
            String table,
            List<String> tables,
            long now,
            RangeSampling sampling
        ) {
            InfinoRangeField ranges = b.field() == null || b.script() != null ? null : InfinoRangeField.of(table, cols, b.field());
            if (ranges == null) {
                return sourceOf(b, cols, table, now);
            }
            ranges = ranges.over(tables, InfinoNative::columns);
            if (b.missing() != null) {
                throw new Unsupported("aggregation [" + b.getName() + "] has [missing] over the range field [" + b.field() + "], which is not served");
            }
            InfinoRangeField.Samples samples = sampling.of(ranges, InfinoSearch.maxBuckets());
            SqlType type = ranges.kind == InfinoRangeField.Kind.DATE ? SqlType.DATE : SqlType.FLOAT;
            return new Source(quoteIdent(b.field()), type, "[" + b.field() + "]", null, null, ranges.format, Values.ofRanges(samples), null);
        }

        /**
         * A date histogram's hard bound {@code end} ({@code min} or
         * {@code max}) as epoch milliseconds, a date read by {@code format};
         * null when none is given. The builder keeps its bounds without a
         * getter for one given as a date, so they are read back from its own
         * JSON form.
         */
        private static Long dateBound(DateHistogramAggregationBuilder dh, String end, String format, ZoneId tz, long now) {
            if (dh.hardBounds() == null) {
                return null;
            }
            Object bounds = bodyOf(dh, DateHistogramAggregationBuilder.NAME).get(Histogram.HARD_BOUNDS_FIELD.getPreferredName());
            if (!(bounds instanceof Map<?, ?> m) || m.get(end) == null) {
                return null;
            }
            Object v = m.get(end);
            if (v instanceof Number n) {
                return n.longValue();
            }
            DocValueFormat read = new DocValueFormat.DateTime(
                DateFormatter.forPattern(format != null ? format : DEFAULT_DATE_FORMAT),
                tz,
                DateFieldMapper.Resolution.MILLISECONDS
            );
            return read.parseLong(v.toString(), false, () -> now);
        }

        /**
         * The narrowest bucket a date histogram makes at its interval, in
         * milliseconds: a fixed interval is its length and a calendar one
         * its shortest unit (a month of 28 days), halved in a zone other
         * than UTC, where a daylight-saving change shortens a bucket by up to
         * half its unit.
         */
        static double narrowestBucketMillis(DateHistogramInterval fixed, DateHistogramInterval calendar, ZoneId tz) {
            double ms = fixed != null ? fixed.estimateMillis() : calendarMillis(calendar, true);
            boolean zoned = !ZoneOffset.UTC.equals(tz) && !"UTC".equals(tz.getId());
            return zoned ? ms / 2 : ms;
        }

        /** The widest bucket a date histogram makes at its interval, in milliseconds, a daylight-saving change's hour included. */
        static double widestBucketMillis(DateHistogramInterval fixed, DateHistogramInterval calendar) {
            double ms = fixed != null ? fixed.estimateMillis() : calendarMillis(calendar, false);
            return ms + HOUR_MILLIS;
        }

        /** A calendar interval's shortest ({@code shortest}) or longest unit in milliseconds. */
        private static double calendarMillis(DateHistogramInterval calendar, boolean shortest) {
            String unit = calendar == null ? null : calendarUnit(calendar);
            if (unit == null) {
                throw new Unsupported("date_histogram names no interval served over a range field");
            }
            long day = 86_400_000L;
            return switch (unit) {
                case "minute" -> 60_000L;
                case "hour" -> HOUR_MILLIS;
                case "day" -> day;
                case "week" -> 7 * day;
                case "month" -> (shortest ? 28 : 31) * day;
                case "quarter" -> (shortest ? 90 : 92) * day;
                default -> (shortest ? 365 : 366) * day;
            };
        }

        /** The hard bounds of the histograms being served: each index of a search asks for them, more than once. */
        private static final WeakIdentityMap<HistogramAggregationBuilder, Optional<DoubleBounds>> HARD_BOUNDS = WeakIdentityMap
            .newConcurrentHashMap(false);

        /** A histogram's hard bounds, which its builder keeps without a getter: read back from its own JSON form. */
        private static DoubleBounds hardBounds(HistogramAggregationBuilder h) {
            Optional<DoubleBounds> known = HARD_BOUNDS.get(h);
            if (known == null) {
                known = Optional.ofNullable(histBounds(bodyOf(h, HistogramAggregationBuilder.NAME), Histogram.HARD_BOUNDS_FIELD.getPreferredName()));
                HARD_BOUNDS.put(h, known);
            }
            return known.orElse(null);
        }

        /**
         * The histogram's bounds named {@code field} ({@code hard_bounds} or
         * {@code extended_bounds}) in its {@code body} ({@link #bodyOf}), or null.
         */
        private static DoubleBounds histBounds(Map<String, Object> body, String field) {
            Object bounds = body.get(field);
            if (!(bounds instanceof Map<?, ?> m)) {
                return null;
            }
            return new DoubleBounds(boundOf(m.get("min")), boundOf(m.get("max")));
        }

        private static Double boundOf(Object v) {
            return v instanceof Number n ? n.doubleValue() : null;
        }

        /** Stock's refusal of {@code extended_bounds} that reach outside {@code hard_bounds}. */
        private static void checkInside(DoubleBounds hard, DoubleBounds extended) {
            if (extended == null) {
                return;
            }
            boolean above = hard.getMax() != null && extended.getMax() != null && hard.getMax() < extended.getMax();
            boolean below = hard.getMin() != null && extended.getMin() != null && hard.getMin() > extended.getMin();
            if (above || below) {
                throw new IllegalArgumentException(
                    "Extended bounds have to be inside hard bounds, hard bounds: ["
                        + hard
                        + "], extended bounds: ["
                        + extended.getMin()
                        + "--"
                        + extended.getMax()
                        + "]"
                );
            }
        }

        /** The SQL expression of a date bucket's key and the rounding it stands for. */
        record DateExpr(String keyExpr, Rounding rounding) {}

        /** The date bucket of {@code c} at the interval given, in the request's zone; the aggregation's name is for the refusal. */
        static DateExpr dateExpr(String agg, Source c, ZoneId tz, DateHistogramInterval fixed, DateHistogramInterval calendar, long offset) {
            return dateExpr(agg, c, tz, fixed, calendar, offset, null, null);
        }

        /**
         * As {@link #dateExpr(String, Source, ZoneId, DateHistogramInterval, DateHistogramInterval, long)},
         * with the span of time the request says its dates fall in
         * ({@code from} to {@code to}, epoch milliseconds, either null for
         * unknown). The span only chooses which dates take the cheaper
         * arithmetic of {@link #steadyBin}; a date outside it is bucketed all
         * the same.
         */
        static DateExpr dateExpr(
            String agg,
            Source c,
            ZoneId tz,
            DateHistogramInterval fixed,
            DateHistogramInterval calendar,
            long offset,
            Long from,
            Long to
        ) {
            if (!c.isTimestamp()) {
                throw new Unsupported("aggregation [" + agg + "] needs a date value, " + c.label() + " is " + c.typeName());
            }
            String plain = "(" + c.expr() + ")";
            String source = plain;
            String millis = inMillis(c, plain);
            boolean zoned = !ZoneOffset.UTC.equals(tz) && !"UTC".equals(tz.getId());
            String zone = "'Timestamp(Millisecond, Some(\"" + tz.getId() + "\"))'";
            if (zoned) {
                // Bucket boundaries fall on local time in the request's zone; the
                // epoch value of each boundary is unchanged. The date is read as
                // UTC first: a table written elsewhere may keep its dates with no
                // zone, and a cast straight to the zone would take such a date for
                // local time there, and move every bucket by the zone's offset.
                source = "arrow_cast(arrow_cast(" + source + ", " + UTC_MILLIS + "), " + zone + ")";
            }
            String keyExpr;
            DateIntervalWrapper wrapper = new DateIntervalWrapper();
            if (fixed != null) {
                long ms = fixed.estimateMillis();
                if (ms <= 0) {
                    throw new Unsupported("aggregation [" + agg + "] has an interval of no length");
                }
                if (zoned) {
                    keyExpr = steadyBin(millis, tz, zone, ms, offset, from, to, zonedBin(source, zone, ms, offset));
                } else {
                    keyExpr = utcBin(millis, ms, offset);
                }
                wrapper.fixedInterval(fixed);
            } else if (calendar != null) {
                String unit = calendarUnit(calendar);
                if (unit == null) {
                    throw new Unsupported("aggregation [" + agg + "] has calendar interval [" + calendar + "]; one unit at a time is served");
                }
                long unitMillis = fixedUnitMillis(unit);
                if (offset == 0 && !zoned && unitMillis > 0) {
                    // In UTC a minute, hour or day is a fixed length from the epoch.
                    keyExpr = utcBin(millis, unitMillis, 0);
                } else if (offset == 0) {
                    keyExpr = "date_trunc('" + unit + "', " + source + ")";
                    if (zoned && HOUR.equals(unit) && partHourGaps(tz)) {
                        keyExpr = outOfGap(keyExpr);
                    }
                } else {
                    // As stock's offset rounding: the unit's start, shifted by the offset, holds the date.
                    String shift = "INTERVAL '" + offset + " milliseconds'";
                    String trunc = "date_trunc('" + unit + "', " + source + " - " + shift + ")";
                    if (zoned && HOUR.equals(unit) && partHourGaps(tz)) {
                        trunc = outOfGap(trunc);
                    }
                    keyExpr = "(" + trunc + " + " + shift + ")";
                }
                wrapper.calendarInterval(calendar);
                if (zoned && unitMillis > 0) {
                    // Around a clock change in the span, an hour takes stock's own key.
                    Rounding exact = HOUR.equals(unit) ? wrapper.createRounding(tz, offset) : null;
                    keyExpr = steadyBin(millis, tz, zone, unitMillis, offset, from, to, keyExpr, exact);
                }
            } else {
                throw new Unsupported("aggregation [" + agg + "] names no interval");
            }
            return new DateExpr(keyExpr, wrapper.createRounding(tz, offset));
        }

        /** The calendar unit whose buckets a clock change of part of an hour can split ({@link #outOfGap}). */
        private static final String HOUR = "hour";

        /** The earliest clock change {@link #partHourGaps} reads: the zone changes before it are older than any date a log holds. */
        private static final Instant GAPS_SINCE = Instant.EPOCH;

        /** A year a zone's recurring rule is read in, to find the local time its clocks change at; any year gives the same. */
        private static final int RULE_YEAR = 2026;

        /** Seconds in an hour: a clock change of a whole number of them, at the start of an hour, skips whole hours only. */
        private static final int HOUR_SECONDS = 3600;

        /**
         * Whether {@code tz} has, since {@link #GAPS_SINCE} or in a rule it
         * still follows, moved its clocks forward by part of an hour
         * (Australia/Lord_Howe skips 02:00 to 02:30): there an hour truncated
         * in local time can fall in the skipped stretch and come back off the
         * hour, which {@link #outOfGap} sees. A zone that skips a whole hour
         * from a time off the hour (Pacific/Chatham, 02:45 to 03:45) is not
         * one: its truncated hour comes back on the hour, which outOfGap
         * cannot tell from a right key, so it would only cost a CASE per
         * row. Such a change takes stock's key where the request has a time
         * span ({@link #steadyBin}).
         */
        static boolean partHourGaps(ZoneId tz) {
            ZoneRules rules = tz.getRules();
            for (ZoneOffsetTransition t : rules.getTransitions()) {
                if (!t.getInstant().isBefore(GAPS_SINCE) && partHourGap(t)) {
                    return true;
                }
            }
            for (ZoneOffsetTransitionRule r : rules.getTransitionRules()) {
                if (partHourGap(r.createTransition(RULE_YEAR))) {
                    return true;
                }
            }
            return false;
        }

        /** Whether {@code t} skips local time that is not a whole number of hours. */
        private static boolean partHourGap(ZoneOffsetTransition t) {
            return t.isGap() && t.getDuration().getSeconds() % HOUR_SECONDS != 0;
        }

        /**
         * A calendar hour's key, {@code key} (a local hour truncated in the
         * request's zone), moved out of a stretch of local time the zone's
         * clocks skipped, as stock's rounding moves it. A truncated hour that
         * the clocks skipped (02:00 in Australia/Lord_Howe, where they jump
         * from 02:00 to 02:30) comes back off the hour (02:30); stock gives
         * such a date the bucket of the last local hour before the change,
         * read in the offset before it: the hour of the instant just before
         * the key, which is the instant the clocks moved.
         */
        static String outOfGap(String key) {
            return "CASE WHEN date_part('minute', " + key + ") <> 0 OR date_part('second', " + key + ") <> 0 THEN date_trunc('hour', "
                + key + " - INTERVAL '1 millisecond') ELSE " + key + " END";
        }

        /** The most stretches of a zone's time one key spells out; a date in none of them takes the zone's own reading. */
        private static final int MAX_STEADY = 4;

        /** The longest a zone's clocks have moved at one change, with room to spare. */
        private static final long DAY_MILLIS = 86_400_000L;

        /**
         * A stretch of a zone's time over which its offset from UTC does not
         * change: from {@code from} up to {@code until} (epoch milliseconds,
         * null for no end on that side), at {@code offsetMillis}.
         */
        record Steady(Long from, Long until, long offsetMillis) {
            /**
             * The earliest date (epoch milliseconds) whose bucket of length
             * {@code ms} surely starts in this stretch, the request's
             * {@code offset} allowed for; null for no limit.
             */
            Long first(long ms, long offset) {
                if (from == null) {
                    return null;
                }
                try {
                    return Math.addExact(from, Math.addExact(ms, Math.addExact(DAY_MILLIS, offset < 0 ? Math.negateExact(offset) : offset)));
                } catch (ArithmeticException tooFar) {
                    // An interval or offset longer than time itself: no date qualifies.
                    return Long.MAX_VALUE;
                }
            }

            /** The latest date (epoch milliseconds) that is in this stretch once moved by the request's {@code offset}; null for no limit. */
            Long last(long offset) {
                if (until == null) {
                    return null;
                }
                try {
                    return Math.subtractExact(until, Math.addExact(offset < 0 ? Math.negateExact(offset) : offset, 1L));
                } catch (ArithmeticException tooFar) {
                    return Long.MIN_VALUE;
                }
            }
        }

        /**
         * The stretches of {@code tz} that {@link #steadyBin} spells out.
         * With a span given, the ones it touches, earliest first: the newest
         * {@link #MAX_STEADY} when it touches more, since a span that ends
         * now (Dashboards' "last N days") has its dates next to the newest
         * change. With none, the stretch that runs on from the
         * zone's last change, for a zone that no longer changes its clocks;
         * a zone that still does has no such stretch, and gets none.
         */
        static List<Steady> steady(ZoneId tz, Long from, Long to) {
            ZoneRules rules = tz.getRules();
            List<Steady> out = new ArrayList<>();
            if (from != null && to != null && from <= to) {
                // From the span's end back, so the newest are kept, and a span
                // over centuries reads no more than MAX_STEADY of them.
                Instant at = Instant.ofEpochMilli(to);
                while (out.size() < MAX_STEADY) {
                    // previousTransition reads strictly before, so a change at this very instant is found from a millisecond on.
                    ZoneOffsetTransition before = rules.previousTransition(at.plusMillis(1));
                    ZoneOffsetTransition after = rules.nextTransition(at);
                    Long start = before == null ? null : before.getInstant().toEpochMilli();
                    Long end = after == null ? null : after.getInstant().toEpochMilli();
                    out.add(0, new Steady(start, end, rules.getOffset(at).getTotalSeconds() * 1000L));
                    if (start == null || start <= from) {
                        break;
                    }
                    at = before.getInstant().minusMillis(1);
                }
                return out;
            }
            if (rules.getTransitionRules().isEmpty()) {
                List<ZoneOffsetTransition> changes = rules.getTransitions();
                if (changes.isEmpty()) {
                    out.add(new Steady(null, null, rules.getOffset(Instant.EPOCH).getTotalSeconds() * 1000L));
                } else {
                    ZoneOffsetTransition last = changes.get(changes.size() - 1);
                    out.add(new Steady(last.getInstant().toEpochMilli(), null, last.getOffsetAfter().getTotalSeconds() * 1000L));
                }
            }
            return out;
        }

        /**
         * The bucket of {@code millis}, a date in milliseconds
         * ({@link #inMillis}) not yet read in any zone, at a
         * length of {@code ms} that is the same everywhere (a fixed interval,
         * or a calendar minute, hour or day) with its boundaries on local
         * time in {@code tz}: {@code zonedKey}, the key worked out through
         * the zone, with a shortcut for the dates that need no zone.
         *
         * <p>Over a stretch where the zone keeps one offset from UTC, local
         * time is the instant plus that offset, and the bucket's start is a
         * floor in UTC with the origin moved by it: {@link #utcBin}, which
         * reads no zone for any row. Reading each row's local time is by far
         * the larger cost of a zoned histogram, so the dates inside such a
         * stretch take the floor and only the rest go through the zone. The
         * key is the same either way, and of the same type.
         *
         * <p>A date takes the floor only when its bucket's start falls in
         * the stretch with it: an interval after the stretch begins, and a
         * day more, which is longer than any zone's clocks have moved at one
         * change, so that a local time that happened twice across the change
         * is never the start. The request's offset moves the instant before
         * it is floored, so it narrows both ends by its size.
         */
        static String steadyBin(String millis, ZoneId tz, String zone, long ms, long offset, Long from, Long to, String zonedKey) {
            return steadyBin(millis, tz, zone, ms, offset, from, to, zonedKey, null);
        }

        /**
         * As {@link #steadyBin(String, ZoneId, String, long, long, Long, Long, String)};
         * with {@code exact}, stock's rounding of the request, the dates near
         * each change of the zone's offset between the stretches come first
         * and take the key that rounding gives, spelled out ({@link #exactNear}).
         * Truncating local time cannot always give it there: where the
         * clocks skip a whole hour from a time off the hour (Pacific/Chatham
         * moves from 02:45 to 03:45), the hour truncated after the change is
         * one the clocks skipped, and stock's rule that a key is not before
         * the change before its date moves the key back.
         */
        static String steadyBin(String millis, ZoneId tz, String zone, long ms, long offset, Long from, Long to, String zonedKey, Rounding exact) {
            String epoch = "arrow_cast(" + millis + ", 'Int64')";
            StringBuilder cases = new StringBuilder();
            List<Steady> stretches = steady(tz, from, to);
            if (exact != null) {
                for (Exact e : exactNear(stretches, exact, ms, offset)) {
                    cases.append(" WHEN ")
                        .append(epoch)
                        .append(" BETWEEN ")
                        .append(e.from())
                        .append(" AND ")
                        .append(e.to())
                        .append(" THEN arrow_cast(")
                        .append(e.key())
                        .append(", ")
                        .append(zone)
                        .append(")");
                }
            }
            for (Steady s : stretches) {
                String floor = "arrow_cast(" + utcBin(millis, ms, offset - s.offsetMillis()) + ", " + zone + ")";
                Long lo = s.first(ms, offset);
                Long hi = s.last(offset);
                if (lo == null && hi == null) {
                    return floor;
                }
                if (lo != null && hi != null && lo > hi) {
                    continue;
                }
                String inside = lo == null ? epoch + " <= " + hi : hi == null ? epoch + " >= " + lo : epoch + " BETWEEN " + lo + " AND " + hi;
                cases.append(" WHEN ").append(inside).append(" THEN ").append(floor);
            }
            return cases.length() == 0 ? zonedKey : "CASE" + cases + " ELSE " + zonedKey + " END";
        }

        /** Dates {@code from} to {@code to} (epoch milliseconds, both in) that all take the bucket {@code key}. */
        record Exact(long from, long to, long key) {}

        /**
         * The dates around each change of offset between {@code stretches}
         * (each change where one stretch ends), with the key stock's
         * {@code rounding} gives them: from two intervals before the change
         * to two intervals and the size of the change after it, moved by the
         * request's {@code offset}, as stock rounds the date less the offset.
         * A date truncated across the change lies in there.
         * Stock's keys never go down as the date goes up, so each run of one
         * key is found by halving.
         *
         * <p>A change that starts on a local hour and moves the clocks a whole
         * number of hours (America/New_York's) is left out: there a local hour
         * truncated on either side is one the clocks showed, and is stock's
         * key, so spelling it out would only add arms to every row's CASE.
         */
        static List<Exact> exactNear(List<Steady> stretches, Rounding rounding, long ms, long offset) {
            List<Exact> out = new ArrayList<>();
            for (int i = 0; i + 1 < stretches.size(); i++) {
                Long at = stretches.get(i).until();
                if (at == null) {
                    continue;
                }
                long change = stretches.get(i + 1).offsetMillis() - stretches.get(i).offsetMillis();
                if (change % HOUR_MILLIS == 0 && Math.floorMod(at + stretches.get(i).offsetMillis(), HOUR_MILLIS) == 0) {
                    continue;
                }
                long moved = change < 0 ? -change : change;
                long lo = at + offset - 2 * ms;
                long hi = at + offset + 2 * ms + moved;
                Rounding.Prepared r = rounding.prepare(lo, hi);
                long t = lo;
                while (t <= hi) {
                    long key = r.round(t);
                    long same = t;
                    long next = hi + 1;
                    if (r.round(hi) != key) {
                        next = hi;
                        while (next - same > 1) {
                            long mid = same + (next - same) / 2;
                            if (r.round(mid) == key) {
                                same = mid;
                            } else {
                                next = mid;
                            }
                        }
                    } else {
                        same = hi;
                    }
                    out.add(new Exact(t, same, key));
                    t = next;
                }
            }
            return out;
        }

        /**
         * The UTC bucket of {@code millis}, a date in milliseconds
         * ({@link #inMillis}), at a fixed interval of {@code ms} counted from
         * the epoch shifted by {@code offset}: a floor of its Int64, which
         * holds any date the field can. date_bin costs more a row, and its
         * nanoseconds hold only the dates from 1677-09-21 to 2262-04-11.
         */
        static String utcBin(String millis, long ms, long offset) {
            String epoch = "arrow_cast(" + millis + ", 'Int64')";
            String shifted = offset == 0 ? epoch : "(" + epoch + " - (" + offset + "))";
            String start = shifted + " - ((" + shifted + " % " + ms + ") + " + ms + ") % " + ms;
            return "arrow_cast(" + start + (offset == 0 ? "" : " + (" + offset + ")") + ", " + UTC_MILLIS + ")";
        }

        /**
         * The bucket of {@code source}, already read in the request's
         * {@code zone}, at a fixed interval of {@code ms} counted from the
         * epoch shifted by {@code offset}, with its boundaries on local time,
         * as stock's rounding puts them.
         *
         * <p>All in epoch milliseconds (Int64), so no date is out of range as
         * date_bin's nanoseconds can be. As stock's offset rounding, the
         * instant is moved back by the offset, its local time floored to the
         * interval, and the offset added back to the bucket's start. The
         * floored local time is turned back into an instant with the offset
         * the date itself has, unless the start falls before that offset
         * began; then with the offset at that earlier instant. A local time
         * that happens twice (clocks go back) thus starts two buckets, one
         * per offset, and a day that starts before the change keeps the
         * offset it started with, as stock's buckets do. Reading the floored
         * local time back with a cast from wall-clock time fails for a time
         * that happens twice.
         *
         * <p>With {@code v} the date less the offset, {@code L} its local
         * time and {@code m} how far {@code L} is past its floor, the start
         * read with the date's own offset is {@code c = v - m}, and the key is
         * the floor {@code L - m} less the offset at {@code c}:
         * {@code (L - m) - (local(c) - c)}, plus the offset.
         */
        static String zonedBin(String source, String zone, long ms, long offset) {
            String shifted = "(" + epochMillis(source) + " - (" + offset + "))";
            String local = localMillis(shifted, zone);
            String past = "(((" + local + " % " + ms + ") + " + ms + ") % " + ms + ")";
            String start = "(" + shifted + " - " + past + ")";
            String key = start + " + (" + local + " - " + past + ") - " + localMillis(start, zone) + " + (" + offset + ")";
            return "arrow_cast(" + key + ", " + zone + ")";
        }

        /** The local wall-clock time in {@code zone} of {@code epoch}, an Int64 of UTC milliseconds, as an Int64 of milliseconds. */
        private static String localMillis(String epoch, String zone) {
            return "arrow_cast(to_local_time(arrow_cast(" + epoch + ", " + zone + ")), 'Int64')";
        }

        /** How a date of {@code c} reads and prints: the request's format, else the one its field's mapping declares, else the default. */
        static String dateFormatName(String format, Source c) {
            return format != null ? format : c.dateFormat() != null ? c.dateFormat() : DEFAULT_DATE_FORMAT;
        }

        /** How a date key of {@code c} prints ({@link #dateFormatName}). */
        static DocValueFormat dateFormat(String format, Source c, ZoneId tz) {
            return new DocValueFormat.DateTime(DateFormatter.forPattern(dateFormatName(format, c)), tz, DateFieldMapper.Resolution.MILLISECONDS);
        }

        /**
         * The numeric bucket of {@code c} at the interval and offset given. A
         * date is bucketed by its epoch milliseconds, as stock's histogram
         * reads a date field (a date_nanos one too, whose values its
         * aggregations read in milliseconds).
         */
        static String histExpr(String agg, Source c, double interval, double offset) {
            if (!c.isNumeric() && !c.isTimestamp()) {
                throw new Unsupported("aggregation [" + agg + "] needs a numeric value, " + c.label() + " is " + c.typeName());
            }
            if (interval <= 0) {
                throw new Unsupported("aggregation [" + agg + "] has an interval of no length");
            }
            return histStart(c, interval, offset) + " + " + offset;
        }

        /** The start of {@code c}'s bucket at the interval and offset given, before the offset is added back: stock's {@code key * interval}. */
        private static String histStart(Source c, double interval, double offset) {
            String f = "(" + histNumber(c, c.expr()) + ")";
            return "floor((" + f + " - " + offset + ") / " + interval + ") * " + interval;
        }

        /** {@code value}, an expression of {@code c}'s type, as the number a histogram buckets: a date as its epoch milliseconds. */
        static String histNumber(Source c, String value) {
            return c.isTimestamp() ? "arrow_cast(" + inMillis(c, value) + ", 'Int64')" : value;
        }

        /** {@code date} as an Int64 of UTC epoch milliseconds, floored ({@link #flooredMillis}). */
        private static String epochMillis(String date) {
            return "arrow_cast(" + flooredMillis(date) + ", 'Int64')";
        }

        /** {@code value}, a date of {@code c}'s, in milliseconds: as it is where {@code c} is known to hold them. */
        private static String inMillis(Source c, String value) {
            return c.inMillis() ? value : flooredMillis(value);
        }

        /**
         * {@code date} in UTC milliseconds. A table written elsewhere may keep
         * micro- or nanoseconds, and a cast alone would round a date before
         * 1970 with a fraction of a millisecond toward zero.
         */
        private static String flooredMillis(String date) {
            return "arrow_cast(date_trunc('millisecond', " + date + "), " + UTC_MILLIS + ")";
        }

        static KeyKind kindOf(Source c) {
            return switch (c.type()) {
                case STRING -> KeyKind.STR;
                case BOOL -> KeyKind.BOOL;
                case DATE -> KeyKind.DATE;
                case INT -> KeyKind.LONG;
                case FLOAT -> KeyKind.DOUBLE;
                default -> throw new Unsupported(c.label() + " of type " + c.typeName() + " cannot key buckets");
            };
        }

        /** The length of a calendar {@code unit} that is the same everywhere in UTC (minute, hour, day), or 0 for one that varies. */
        private static long fixedUnitMillis(String unit) {
            return switch (unit) {
                case "minute" -> 60_000L;
                case "hour" -> 3_600_000L;
                case "day" -> 86_400_000L;
                default -> 0L;
            };
        }

        /** The calendar unit `date_trunc` takes, or null for one it has no name for. */
        private static String calendarUnit(DateHistogramInterval interval) {
            return switch (interval.toString()) {
                case "1m", "minute" -> "minute";
                case "1h", "hour" -> "hour";
                case "1d", "day" -> "day";
                case "1w", "week" -> "week";
                case "1M", "month" -> "month";
                case "1q", "quarter" -> "quarter";
                case "1y", "year" -> "year";
                default -> null;
            };
        }

        /** ORDER BY for this level's buckets, {@code keyAlias} standing in for its key: an address by its key. */
        String order(String keyAlias) {
            return orderTemplate.replace("{key}", keyKind == KeyKind.IP ? InfinoIp.key(keyAlias) : keyAlias);
        }

        /** Whether the aggregation reads an ip field itself, not through a script. */
        static boolean ipField(ValuesSourceAggregationBuilder<?> b, Map<String, Column> cols) {
            if (b.field() == null || b.script() != null) {
                return false;
            }
            Column c = InfinoSearch.columnFor(cols, b.field());
            return c != null && InfinoQueryTranslator.isIp(c);
        }

        /**
         * The rows of this level's bucket keyed {@code key}, as a row returned
         * it, for restricting a nested level to a parent's bucket. A date
         * bucket is its rounding's range over the date itself, from its key
         * to the next: a zoned histogram's key ends in a cast from wall-clock
         * time that the engine's planner rewrites wrongly inside a
         * comparison, and a range on the column is one it prunes files by.
         */
        String rowPredicate(Object key) {
            if (key == null) {
                return keyExpr + " IS NULL";
            }
            if (date != null) {
                return rowsBetween(key, key);
            }
            return keyExpr + " = " + keyLiteral(keyKind, key);
        }

        /** The rows of a histogram's buckets from the one keyed {@code first} to the one keyed {@code last}, read as {@link #rowPredicate} does. */
        String rowsBetween(Object first, Object last) {
            if (date != null) {
                return dateBuckets(asLong(first), asLong(last), "(" + source.expr() + ")");
            }
            return "(" + keyExpr + " >= " + keyLiteral(keyKind, first) + " AND " + keyExpr + " <= " + keyLiteral(keyKind, last) + ")";
        }

        /**
         * A condition that every row in the buckets keyed {@code keys} meets, from the least key to the most, and maybe rows of
         * buckets between them.
         */
        String rowsAround(List<Object> keys) {
            List<Object> present = keys.stream().filter(Objects::nonNull).sorted(Comparator.comparing(key -> sortKey(keyKind, key))).toList();
            if (present.isEmpty()) {
                return rowPredicate(null);
            }
            String around = rowsBetween(present.get(0), present.get(present.size() - 1));
            return present.size() == keys.size() ? around : "(" + rowPredicate(null) + " OR " + around + ")";
        }

        /**
         * Whether a bucket of this level is the rows whose key equals the
         * bucket's, as {@link #rowPredicate} reads it (or, over the documents,
         * {@link #docPredicate} for a field each document gives one value), so
         * a list of keys may stand for a list of buckets: not a date bucket,
         * which is a range of dates, nor a double or date key, which a list
         * of keys would compare as another type.
         */
        boolean keyedByEquality(boolean perValue) {
            return date == null && keyKind != KeyKind.DOUBLE && keyKind != KeyKind.DATE && (perValue || !source.multi());
        }

        /**
         * Whether this level's key is its field's column itself, so it may lead
         * a row value, {@code (k0, k1) IN (..)}: the engine's planner takes only
         * a column or a literal first there, so not a computed key such as a
         * {@code missing} stand-in, a script or a filtered include.
         */
        boolean keyIsColumn() {
            // A field's several values are opened as a column of the rows the level groups.
            String column = source.multi() ? source.expr() : source.column() == null ? null : quoteIdent(source.column());
            return keyExpr.equals(column);
        }

        /**
         * The documents in this level's bucket keyed {@code key}: as
         * {@link #rowPredicate} for a field each document gives one value,
         * and a document any of whose values falls in the bucket for a field
         * some give several; for the aggregations nested under the bucket,
         * which read the documents themselves: those of {@code from} that
         * {@code where} keeps, over which a script's values are read.
         */
        String docPredicate(Object key, String from, String where) {
            if (!source.multi()) {
                return rowPredicate(key);
            }
            InfinoRangeField.Samples samples = source.values().samples();
            if (samples != null) {
                // A document's range reaches the bucket.
                if (key == null) {
                    return samples.noValue();
                }
                if (date != null) {
                    long start = asLong(key);
                    return samples.reaching(start, date.rounding().prepareForUnknown().nextRoundingValue(start));
                }
                double low = asDouble(key, 0.0);
                return samples.reaching(low, low + hist.interval());
            }
            if (key == null) {
                return source.noValue();
            }
            if (date != null) {
                long start = asLong(key);
                return source.anyValue(value -> dateBuckets(start, start, value), from, where);
            }
            if (hist != null) {
                double low = asDouble(key, 0.0);
                return source.anyValue(value -> {
                    String number = histNumber(source, value);
                    return "(" + number + " >= " + low + " AND " + number + " < " + (low + hist.interval()) + ")";
                }, from, where);
            }
            String literal = keyLiteral(keyKind, key);
            // A composite keys an address by its order, so each value is keyed before the comparison.
            boolean ordered = keyExpr.equals("(" + InfinoIp.key(source.expr()) + ")");
            return source.anyValue(value -> (ordered ? InfinoIp.key(value) : value) + " = " + literal, from, where);
        }

        /** The date buckets from {@code first} to the rounding's next value after {@code last}, over the date {@code at}. */
        private String dateBuckets(long first, long last, String at) {
            long end = date.rounding().prepareForUnknown().nextRoundingValue(last);
            return "(" + at + " >= " + keyLiteral(KeyKind.DATE, first) + " AND " + at + " < " + keyLiteral(KeyKind.DATE, end) + ")";
        }

        /** A key of {@code kind}, as a row returned it, as an SQL literal. */
        static String keyLiteral(KeyKind kind, Object key) {
            return switch (kind) {
                case STR, IP -> literal(key.toString());
                case BOOL -> String.valueOf(asBoolean(key));
                case LONG -> Long.toString(asLong(key));
                case DOUBLE -> Double.toString(asDouble(key, 0.0));
                case DATE -> dateLiteral(asLong(key));
            };
        }

        /** Build this level's aggregation from its rows; {@code subsOf} gives each row's sub-aggregations. */
        InternalAggregation build(
            List<Map<String, Object>> rows,
            String keyAlias,
            Function<Map<String, Object>, InternalAggregations> subsOf,
            long parentTotal,
            long otherWithNone,
            long error
        ) {
            if (terms) {
                return buildTerms(rows, keyAlias, subsOf, parentTotal, otherWithNone, error);
            }
            if (date != null) {
                return buildDateHistogram(rows, keyAlias, subsOf);
            }
            return buildHistogram(rows, keyAlias, subsOf);
        }

        @Override
        InternalAggregation empty() {
            return build(List.of(), "k0", row -> emptySubs(), 0, 0, 0);
        }

        /**
         * {@code otherWithNone} is the rows counted as other when {@code rows} holds no bucket to
         * say, {@code error} the most rows a bucket may miss of the shards read as one, or {@link #UNKNOWN_ERROR}.
         */
        private InternalAggregation buildTerms(
            List<Map<String, Object>> rows,
            String keyAlias,
            Function<Map<String, Object>, InternalAggregations> subsOf,
            long parentTotal,
            long otherWithNone,
            long error
        ) {
            TermsAggregationBuilder t = (TermsAggregationBuilder) builder;
            long sumTop = 0;
            List<StringTerms.Bucket> sBuckets = new ArrayList<>();
            List<LongTerms.Bucket> lBuckets = new ArrayList<>();
            List<InfinoAggregationWire.DoubleBucket> dBuckets = new ArrayList<>();
            // As stock keys a boolean field: 1 and 0, printed true and false. A
            // masked one is keyed by its hash, as any masked field.
            boolean booleanKeys = keyKind == KeyKind.BOOL && !source.masked();
            for (Map<String, Object> row : rows) {
                Object key = row.get(keyAlias);
                if (key == null) {
                    continue; // a terms aggregation has no bucket for the missing value
                }
                long docCount = asLong(row.get("doc_count"));
                sumTop += docCount;
                InternalAggregations subs = subsOf.apply(row);
                if (booleanKeys) {
                    lBuckets.add(new LongTerms.Bucket(asBoolean(key) ? 1 : 0, docCount, subs, false, 0L, DocValueFormat.BOOLEAN));
                    continue;
                }
                switch (keyKind) {
                    case STR, BOOL -> sBuckets.add(new StringTerms.Bucket(new BytesRef(source.shown(key)), docCount, subs, false, 0L, DocValueFormat.RAW));
                    case IP -> sBuckets.add(new StringTerms.Bucket(InfinoIp.encoded(key), docCount, subs, false, 0L, DocValueFormat.IP));
                    case LONG, DATE -> lBuckets.add(new LongTerms.Bucket(asLong(key), docCount, subs, false, 0L, format));
                    case DOUBLE -> dBuckets.add(new InfinoAggregationWire.DoubleBucket(asDouble(key, 0.0), docCount, subs));
                }
            }
            // The rows with a value under this parent (the window statement counts
            // them as keyed_total), less those in the buckets returned; the rows
            // without the field are in no bucket, as stock counts it. The rows
            // without one never reach this level, so none here means no row has
            // a value (a field no document holds, or one the index does not map),
            // or none in a group that reaches the minimum count (otherWithNone).
            long keyed = rows.isEmpty() ? otherWithNone : rows.get(0).get("keyed_total") == null ? parentTotal : asLong(rows.get(0).get("keyed_total"));
            long otherDocCount = Math.max(0, keyed - sumTop);
            // This level took `size` buckets from the index or shard, its shard
            // size (see shardSize): the reduce reads a result with fewer buckets
            // than this as holding every group, so with no error in its counts.
            // With an error, the buckets there are count as its full size, for the reduce to keep it;
            // with none, as fewer, since the groups of several shards may fill it only once merged.
            int size = error > 0 ? Math.min(this.size, rows.size()) : error == 0 ? Math.max(this.size, rows.size() + 1) : this.size;
            long missed = Math.max(0, error);
            TermsAggregator.BucketCountThresholds thresholds = new TermsAggregator.BucketCountThresholds(t.minDocCount(), t.shardMinDocCount(), t.size(), size);
            if (source.unmappedField()) {
                // As stock: an unmapped result, which reduces with any other index's key type.
                return new UnmappedTerms(t.getName(), t.order(), thresholds, metadataOf(t));
            }
            if (booleanKeys) {
                return new LongTerms(t.getName(), t.order(), t.order(), metadataOf(t), DocValueFormat.BOOLEAN, size, false, otherDocCount, lBuckets, missed, thresholds);
            }
            return switch (keyKind) {
                case STR, BOOL -> new StringTerms(t.getName(), t.order(), t.order(), metadataOf(t), DocValueFormat.RAW, size, false, otherDocCount, sBuckets, missed, thresholds);
                // As stock buckets an ip field: by the 16-byte form, which the reduce orders and the format prints.
                case IP -> new StringTerms(t.getName(), t.order(), t.order(), metadataOf(t), DocValueFormat.IP, size, false, otherDocCount, sBuckets, missed, thresholds);
                case LONG, DATE -> new LongTerms(t.getName(), t.order(), t.order(), metadataOf(t), format, size, false, otherDocCount, lBuckets, missed, thresholds);
                // The double bucket class is not public in every release built against; the object comes through its stream form.
                case DOUBLE -> InfinoAggregationWire.doubleTerms(t.getName(), metadataOf(t), format, t.order(), t.size(), size, t.minDocCount(), otherDocCount, dBuckets, missed);
            };
        }

        private InternalAggregation buildDateHistogram(List<Map<String, Object>> rows, String keyAlias, Function<Map<String, Object>, InternalAggregations> subsOf) {
            List<InternalDateHistogram.Bucket> buckets = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                Object key = row.get(keyAlias);
                if (key == null) {
                    continue;
                }
                buckets.add(new InternalDateHistogram.Bucket(asLong(key), asLong(row.get("doc_count")), date.keyed(), format, subsOf.apply(row)));
            }
            DateHistogramAggregationBuilder dh = (DateHistogramAggregationBuilder) builder;
            InternalAggregations empty = dh.minDocCount() == 0 ? emptySubs() : null;
            return InfinoAggregationWire.dateHistogram(
                builder.getName(),
                metadataOf(builder),
                dh.order(),
                buckets,
                dh.minDocCount(),
                date.offset(),
                // The reduce adds the offset to each empty bucket itself, as stock's aggregator expects.
                date.rounding().withoutOffset(),
                empty,
                date.bounds(),
                format,
                date.keyed()
            );
        }

        private InternalAggregation buildHistogram(List<Map<String, Object>> rows, String keyAlias, Function<Map<String, Object>, InternalAggregations> subsOf) {
            List<InternalHistogram.Bucket> buckets = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                Object key = row.get(keyAlias);
                if (key == null) {
                    continue;
                }
                buckets.add(new InternalHistogram.Bucket(asDouble(key, 0.0), asLong(row.get("doc_count")), hist.keyed(), format, subsOf.apply(row)));
            }
            HistogramAggregationBuilder h = (HistogramAggregationBuilder) builder;
            InternalHistogram.EmptyBucketInfo empty = h.minDocCount() == 0
                ? new InternalHistogram.EmptyBucketInfo(hist.interval(), hist.offset(), hist.min(), hist.max(), emptySubs())
                : null;
            return new InternalHistogram(h.getName(), buckets, h.order(), h.minDocCount(), empty, format, hist.keyed(), metadataOf(h));
        }
    }

    /** One explicit bucket: its key, its predicate, and its bounds for a range. */
    record ExplicitBucket(String key, String predicate, double from, double to) {}

    /** What an explicit level is. */
    enum ExplicitKind {
        /** One bucket, the documents a filter matches, answered as a single-bucket aggregation. */
        FILTER,
        FILTERS,
        RANGE,
        DATE_RANGE,
        /** The documents with no value of its field. */
        MISSING,
        /** Every document of the index, whatever the query. */
        GLOBAL
    }

    /** An explicit bucket level: filter, filters, range, date_range, missing or global, each bucket its own predicate. */
    static final class Explicit extends BucketSpec {
        final ExplicitKind kind;
        final List<ExplicitBucket> buckets;
        final boolean keyed;
        final DocValueFormat format;

        private Explicit(AggregationBuilder b, Leaves leaves, BucketSpec child, ExplicitKind kind, List<ExplicitBucket> buckets, boolean keyed, DocValueFormat format) {
            super(b, leaves, child);
            this.kind = kind;
            this.buckets = buckets;
            this.keyed = keyed;
            this.format = format;
        }

        /** A {@code filter} aggregation: the one bucket of the documents its query matches. */
        static Explicit filter(FilterAggregationBuilder f, Function<QueryBuilder, String> predicates, Leaves leaves, BucketSpec child) {
            String p = filterPredicate(f, predicates);
            List<ExplicitBucket> buckets = List.of(new ExplicitBucket(f.getName(), p, Double.NaN, Double.NaN));
            return new Explicit(f, leaves, child, ExplicitKind.FILTER, buckets, false, DocValueFormat.RAW);
        }

        /** A {@code missing} aggregation: the one bucket of the documents with no value of its field. */
        static Explicit missing(MissingAggregationBuilder m, String noValue, Leaves leaves, BucketSpec child) {
            List<ExplicitBucket> buckets = List.of(new ExplicitBucket(m.getName(), noValue, Double.NaN, Double.NaN));
            return new Explicit(m, leaves, child, ExplicitKind.MISSING, buckets, false, DocValueFormat.RAW);
        }

        /** A {@code global} aggregation: the one bucket of every document, whatever the query keeps. */
        static Explicit global(GlobalAggregationBuilder g, Leaves leaves, BucketSpec child) {
            List<ExplicitBucket> buckets = List.of(new ExplicitBucket(g.getName(), InfinoQueryTranslator.ALL, Double.NaN, Double.NaN));
            return new Explicit(g, leaves, child, ExplicitKind.GLOBAL, buckets, false, DocValueFormat.RAW);
        }

        static Explicit filters(FiltersAggregationBuilder f, Function<QueryBuilder, String> predicates, Leaves leaves, BucketSpec child) {
            List<ExplicitBucket> buckets = new ArrayList<>();
            List<String> all = new ArrayList<>();
            for (FiltersAggregator.KeyedFilter kf : f.filters()) {
                String p = predicates.apply(kf.filter());
                if (p == null) {
                    throw new Unsupported("aggregation [" + f.getName() + "] has a filter the table cannot answer: " + kf.filter());
                }
                buckets.add(new ExplicitBucket(kf.key(), p, Double.NaN, Double.NaN));
                all.add("(" + p + ")");
            }
            if (f.otherBucket()) {
                // A document a filter cannot judge (its field missing) is in no named
                // bucket, so it is in the other one: unknown counts as false here.
                String other = all.isEmpty() ? InfinoQueryTranslator.ALL : "NOT COALESCE((" + String.join(" OR ", all) + "), FALSE)";
                buckets.add(new ExplicitBucket(f.otherBucketKey(), other, Double.NaN, Double.NaN));
            }
            return new Explicit(f, leaves, child, ExplicitKind.FILTERS, buckets, f.isKeyed(), DocValueFormat.RAW);
        }

        /** Range buckets in stock's order: by {@code from}, then {@code to}, ties as requested (the sort is stable). */
        static final Comparator<ExplicitBucket> BY_BOUNDS = Comparator.comparingDouble(ExplicitBucket::from).thenComparingDouble(ExplicitBucket::to);

        static Explicit range(RangeAggregationBuilder r, Map<String, Column> cols, String table, Leaves leaves, BucketSpec child, long now) {
            Source c = sourceOf(r, cols, table, now);
            if (!c.isNumeric()) {
                throw new Unsupported("aggregation [" + r.getName() + "] needs a numeric value, " + c.label() + " is " + c.typeName());
            }
            DocValueFormat format = Grouped.valueFormat(r, c, cols, table);
            List<ExplicitBucket> buckets = new ArrayList<>();
            for (RangeAggregator.Range range : r.ranges()) {
                double from = number(range.getFromAsString(), range.getFrom(), format, now, r.getName());
                double to = number(range.getToAsString(), range.getTo(), format, now, r.getName());
                buckets.add(new ExplicitBucket(range.getKey(), between(c, from, to), from, to));
            }
            buckets.sort(BY_BOUNDS);
            return new Explicit(r, leaves, child, ExplicitKind.RANGE, buckets, r.keyed(), format);
        }

        /** A range bound as stock reads it: the string, in the aggregation's format, when given, else the number. */
        private static double number(String asString, double asNumber, DocValueFormat format, long now, String agg) {
            if (asString == null) {
                return asNumber;
            }
            try {
                return format.parseDouble(asString, false, () -> now);
            } catch (RuntimeException e) {
                throw new Unsupported("aggregation [" + agg + "] has a bound [" + asString + "] that is not a number");
            }
        }

        static Explicit dateRange(DateRangeAggregationBuilder r, Map<String, Column> cols, String table, Leaves leaves, BucketSpec child, long now) {
            Source c = sourceOf(r, cols, table, now);
            if (!c.isTimestamp()) {
                throw new Unsupported("aggregation [" + r.getName() + "] needs a date value, " + c.label() + " is " + c.typeName());
            }
            ZoneId tz = r.timeZone() == null ? ZoneOffset.UTC : r.timeZone();
            String fmt = Grouped.dateFormatName(r.format(), c);
            DocValueFormat format = Grouped.dateFormat(r.format(), c, tz);
            List<ExplicitBucket> buckets = new ArrayList<>();
            for (RangeAggregator.Range range : r.ranges()) {
                // Range bounds are read as given: `to` is exclusive, so it is not rounded up.
                double from = bound(range.getFromAsString(), range.getFrom(), fmt, false, tz, now, r.getName());
                double to = bound(range.getToAsString(), range.getTo(), fmt, false, tz, now, r.getName());
                buckets.add(new ExplicitBucket(range.getKey(), between(c, from, to), from, to));
            }
            buckets.sort(BY_BOUNDS);
            return new Explicit(r, leaves, child, ExplicitKind.DATE_RANGE, buckets, r.keyed(), format);
        }

        /**
         * A date-range bound as epoch milliseconds: the string with date math when given, else the
         * number read in the field's format as stock reads it (an {@code epoch_second} field's
         * {@code 1000} is a thousand seconds), else open.
         */
        private static double bound(String asString, double asNumber, String format, boolean roundUp, ZoneId tz, long now, String agg) {
            if (asString == null && Double.isFinite(asNumber)) {
                asString = Long.toString((long) asNumber);
            }
            if (asString != null) {
                Long ms = InfinoQueryTranslator.dateMathMillis(asString, format, roundUp, tz, now);
                if (ms == null) {
                    throw new Unsupported("aggregation [" + agg + "] has a bound [" + asString + "] that is not a date");
                }
                return ms;
            }
            return asNumber;
        }

        /** {@code from <= f < to}, each side only when bounded; a document any of whose values is in range, for a field some give several. */
        private static String between(Source c, double from, double to) {
            List<String> bounds = new ArrayList<>();
            if (!Double.isInfinite(from) && !Double.isNaN(from)) {
                bounds.add(" >= " + bound(c, from));
            }
            if (!Double.isInfinite(to) && !Double.isNaN(to)) {
                bounds.add(" < " + bound(c, to));
            }
            if (bounds.isEmpty()) {
                return InfinoQueryTranslator.ALL;
            }
            return c.anyValue(value -> {
                List<String> parts = new ArrayList<>(bounds.size());
                for (String b : bounds) {
                    parts.add("(" + value + ")" + b);
                }
                return "(" + String.join(" AND ", parts) + ")";
            });
        }

        static String bound(Source c, double v) {
            if (c.isTimestamp()) {
                return dateLiteral((long) v);
            }
            return v == Math.rint(v) && Math.abs(v) < 9.0e15 ? Long.toString((long) v) : Double.toString(v);
        }

        /** Build from one row per bucket (doc_count and metrics), each bucket's top hits and its nested aggregations. */
        InternalAggregation build(List<Map<String, Object>> rows, List<List<InternalAggregation>> topHits, List<List<InternalAggregation>> nested) {
            String name = builder.getName();
            Map<String, Object> meta = metadataOf(builder);
            switch (kind) {
                case FILTER -> {
                    return InfinoAggregationWire.filter(name, meta, asLong(rows.get(0).get("doc_count")), subs(rows.get(0), topHits.get(0), nested.get(0)));
                }
                case MISSING -> {
                    return InfinoAggregationWire.missing(name, meta, asLong(rows.get(0).get("doc_count")), subs(rows.get(0), topHits.get(0), nested.get(0)));
                }
                case GLOBAL -> {
                    return InfinoAggregationWire.global(name, meta, asLong(rows.get(0).get("doc_count")), subs(rows.get(0), topHits.get(0), nested.get(0)));
                }
                case FILTERS -> {
                    List<InternalFilters.InternalBucket> out = new ArrayList<>();
                    for (int i = 0; i < buckets.size(); i++) {
                        out.add(new InternalFilters.InternalBucket(buckets.get(i).key(), asLong(rows.get(i).get("doc_count")), subs(rows.get(i), topHits.get(i), nested.get(i)), keyed));
                    }
                    return new InternalFilters(name, out, keyed, meta);
                }
                case RANGE -> {
                    InternalRange.Factory<InternalRange.Bucket, ?> factory = new InternalRange.Factory<>();
                    List<InternalRange.Bucket> out = new ArrayList<>();
                    for (int i = 0; i < buckets.size(); i++) {
                        ExplicitBucket b = buckets.get(i);
                        out.add(factory.createBucket(b.key(), b.from(), b.to(), asLong(rows.get(i).get("doc_count")), subs(rows.get(i), topHits.get(i), nested.get(i)), keyed, format));
                    }
                    return factory.create(name, out, format, keyed, meta);
                }
                default -> {
                    List<InternalDateRange.Bucket> out = new ArrayList<>();
                    for (int i = 0; i < buckets.size(); i++) {
                        ExplicitBucket b = buckets.get(i);
                        out.add(InternalDateRange.FACTORY.createBucket(b.key(), b.from(), b.to(), asLong(rows.get(i).get("doc_count")), subs(rows.get(i), topHits.get(i), nested.get(i)), keyed, format));
                    }
                    return InternalDateRange.FACTORY.create(name, out, format, keyed, meta);
                }
            }
        }

        @Override
        InternalAggregation empty() {
            List<Map<String, Object>> rows = new ArrayList<>();
            List<List<InternalAggregation>> topHits = new ArrayList<>();
            List<List<InternalAggregation>> nested = new ArrayList<>();
            for (int i = 0; i < buckets.size(); i++) {
                rows.add(Map.of());
                topHits.add(emptyHits());
                nested.add(emptyChildren(child));
            }
            return build(rows, topHits, nested);
        }
    }

    /**
     * {@code significant_terms}: the terms of the query's rows whose share
     * there stands out against their share of the whole table (or of the
     * background filter's rows). The level is a terms GROUP BY over the query
     * relation for the foreground counts, and a second over the table for the
     * background counts of the same terms; the scoring and the cut to size
     * are the stock reduction's, from those four counts.
     */
    static final class Significant extends BucketSpec {
        final String table;
        final Source source;
        final KeyKind keyKind;
        /** How a number or a date that is a key prints. */
        final DocValueFormat format;
        final String backgroundWhere;
        final int candidates;
        final long minDocCount;
        /** The count a term the shard keeps needs in its bucket; {@link #minDocCount} is the reduction's. */
        final long shardMinDocCount;
        final SignificanceHeuristic heuristic;
        final TermsAggregator.BucketCountThresholds thresholds;

        private Significant(
            SignificantTermsAggregationBuilder b,
            Leaves leaves,
            BucketSpec child,
            String table,
            Source source,
            KeyKind keyKind,
            DocValueFormat format,
            String backgroundWhere,
            int candidates,
            long minDocCount,
            SignificanceHeuristic heuristic,
            TermsAggregator.BucketCountThresholds thresholds
        ) {
            super(b, leaves, child);
            this.table = table;
            this.source = source;
            this.keyKind = keyKind;
            this.format = format;
            this.backgroundWhere = backgroundWhere;
            this.candidates = candidates;
            this.minDocCount = minDocCount;
            this.shardMinDocCount = thresholds.getShardMinDocCount();
            this.heuristic = heuristic;
            this.thresholds = thresholds;
        }

        static Significant of(SignificantTermsAggregationBuilder st, Map<String, Column> cols, String table, Leaves leaves, BucketSpec child, long now) {
            Source c = sourceOf(st, cols, table, now);
            if (c.multi()) {
                throw new Unsupported("aggregation [" + st.getName() + "] over " + c.label() + ", which documents give several values, is not served");
            }
            KeyKind kind = Grouped.kindOf(c);
            if (kind == KeyKind.DOUBLE) {
                throw new Unsupported("aggregation [" + st.getName() + "] needs a keyword, boolean, integer or date value, " + c.label() + " is " + c.typeName());
            }
            if (c.masked() && kind != KeyKind.STR && kind != KeyKind.BOOL) {
                throw masked(st, c);
            }
            if (st.includeExclude() != null) {
                throw new Unsupported("aggregation [" + st.getName() + "] has include/exclude, which is not served");
            }
            TermsAggregator.BucketCountThresholds thresholds = new TermsAggregator.BucketCountThresholds(st.bucketCountThresholds());
            if (thresholds.getRequiredSize() > MAX_TERMS_SIZE) {
                throw new Unsupported("aggregation [" + st.getName() + "] asks for " + thresholds.getRequiredSize() + " buckets; at most " + MAX_TERMS_SIZE + " are served");
            }
            if (thresholds.getShardSize() < 0) {
                // As stock: a shard looks past the requested size, since the score reorders.
                thresholds.setShardSize(BucketUtils.suggestShardSideQueueSize(thresholds.getRequiredSize()));
            }
            int candidates = Math.min(MAX_TERMS_SIZE, Math.max(thresholds.getShardSize(), thresholds.getRequiredSize()));
            String background = backgroundWhere(st, cols, table, now);
            SignificanceHeuristic heuristic = st.significanceHeuristic() == null ? new JLHScore() : st.significanceHeuristic();
            return new Significant(st, leaves, child, table, c, kind, Grouped.valueFormat(st, c, cols, table), background, candidates, thresholds.getMinDocCount(), heuristic, thresholds);
        }

        /** The background filter of {@code st} over {@code table} as a predicate; every row when it names none. */
        static String backgroundWhere(SignificantTermsAggregationBuilder st, Map<String, Column> cols, String table, long now) {
            if (st.backgroundFilter() == null) {
                return InfinoQueryTranslator.ALL;
            }
            String background = InfinoQueryTranslator.predicate(st.backgroundFilter(), cols, table, now);
            if (background == null) {
                throw new Unsupported("aggregation [" + st.getName() + "] has a background filter the table cannot answer: " + st.backgroundFilter());
            }
            return background;
        }

        String keyExpr() {
            return "(" + source.expr() + ")";
        }

        /** One candidate term with both of its counts. */
        record Candidate(Object key, long subsetDf, long supersetDf, Map<String, Object> row) {}

        /**
         * Whether {@code heuristic}'s score of a term never rises as the
         * term's background count rises, its other counts fixed. Then the
         * score at a lower bound of the background count is at least the
         * term's score, and a term whose bound is below the scores a bucket
         * already keeps needs no background read. JLH is {@code (p - q) * (p / q)}
         * with {@code p} the subset share and {@code q} the background share,
         * and 0 once {@code p <= q}: as {@code q} grows each step stays or
         * falls, in floating point too, as each operation rounds monotonically.
         * No other heuristic is relied on so: every term's count is read.
         */
        static boolean scoreFallsWithBackground(SignificanceHeuristic heuristic) {
            return heuristic != null && heuristic.getClass() == JLHScore.class;
        }

        /**
         * The {@code keep} best of a bucket's terms by score, as a stock
         * shard keeps them: every term is scored by {@code heuristic} from
         * its four counts, the highest first, and among equal scores the
         * term that sorts first (a shard visits terms in order and keeps
         * the one it met first). Then, as a stock shard under concurrent
         * segment search (the default) does, a kept term with fewer than
         * {@code shardMinDocCount} documents is dropped; it still took its
         * slot. A script heuristic cannot be run here, so every term goes
         * on to the reduction, which scores them all.
         */
        static List<Candidate> bestByScore(
            List<Candidate> terms,
            int keep,
            long shardMinDocCount,
            long subsetSize,
            long supersetSize,
            SignificanceHeuristic heuristic
        ) {
            if (heuristic instanceof ScriptHeuristic) {
                List<Candidate> out = new ArrayList<>(terms);
                out.removeIf(c -> c.subsetDf() < shardMinDocCount);
                return out;
            }
            if (keep <= 0) {
                return new ArrayList<>();
            }
            Comparator<Map.Entry<Double, Candidate>> best = (a, b) -> {
                int byScore = Double.compare(b.getKey(), a.getKey());
                return byScore != 0 ? byScore : compareKeys(a.getValue().key(), b.getValue().key());
            };
            // The best keep, the worst of them on top: a bucket's terms are
            // distinct keys, so the order is total and the heap keeps what a
            // full sort's first keep would be.
            PriorityQueue<Map.Entry<Double, Candidate>> worstFirst = new PriorityQueue<>(Math.min(keep, terms.size()) + 1, best.reversed());
            for (Candidate c : terms) {
                worstFirst.add(Map.entry(heuristic.getScore(c.subsetDf(), subsetSize, c.supersetDf(), supersetSize), c));
                if (worstFirst.size() > keep) {
                    worstFirst.poll();
                }
            }
            List<Map.Entry<Double, Candidate>> scored = new ArrayList<>(worstFirst);
            scored.sort(best);
            List<Candidate> out = new ArrayList<>(scored.size());
            for (Map.Entry<Double, Candidate> e : scored) {
                if (e.getValue().subsetDf() >= shardMinDocCount) {
                    out.add(e.getValue());
                }
            }
            return out;
        }

        /** Two term keys in the shard's order: numbers by value, any other key by its UTF-8 bytes. */
        static int compareKeys(Object a, Object b) {
            if (a instanceof Number x && b instanceof Number y) {
                if (isIntegral(x) && isIntegral(y)) {
                    return Long.compare(x.longValue(), y.longValue());
                }
                return Double.compare(x.doubleValue(), y.doubleValue());
            }
            return new BytesRef(String.valueOf(a)).compareTo(new BytesRef(String.valueOf(b)));
        }

        private static boolean isIntegral(Number n) {
            return n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte;
        }

        /** Build from the candidates, each with its top hits and nested aggregations, and the two population sizes. */
        InternalAggregation build(
            List<Candidate> candidates,
            List<List<InternalAggregation>> topHits,
            List<List<InternalAggregation>> nested,
            long subsetSize,
            long supersetSize
        ) {
            String name = builder.getName();
            Map<String, Object> meta = metadataOf(builder);
            if (source.unmappedField()) {
                return new UnmappedSignificantTerms(name, thresholds, meta);
            }
            // The score is left for the reduction, which computes it from the four counts.
            if (keyKind == KeyKind.STR || keyKind == KeyKind.BOOL) {
                List<SignificantStringTerms.Bucket> out = new ArrayList<>();
                for (int i = 0; i < candidates.size(); i++) {
                    Candidate c = candidates.get(i);
                    InternalAggregations subs = subs(c.row(), topHits.get(i), nested.get(i));
                    out.add(new SignificantStringTerms.Bucket(new BytesRef(source.shown(c.key())), c.subsetDf(), subsetSize, c.supersetDf(), supersetSize, subs, DocValueFormat.RAW, 0.0));
                }
                return new SignificantStringTerms(name, meta, DocValueFormat.RAW, subsetSize, supersetSize, heuristic, out, thresholds);
            }
            List<InfinoAggregationWire.SignificantLongBucket> out = new ArrayList<>();
            for (int i = 0; i < candidates.size(); i++) {
                Candidate c = candidates.get(i);
                InternalAggregations subs = subs(c.row(), topHits.get(i), nested.get(i));
                out.add(new InfinoAggregationWire.SignificantLongBucket(asLong(c.key()), c.subsetDf(), c.supersetDf(), subs));
            }
            return InfinoAggregationWire.significantLongTerms(name, meta, thresholds.getRequiredSize(), minDocCount, format, subsetSize, supersetSize, heuristic, out);
        }

        @Override
        InternalAggregation empty() {
            return build(List.of(), List.of(), List.of(), 0, 0);
        }
    }

    /**
     * One source of a composite aggregation: a key expression and how its
     * values order, print and read back as an after key. {@code rounding} is
     * a date histogram source's buckets, null for any other.
     */
    record CompositeSource(
        String name,
        Source source,
        String keyExpr,
        KeyKind keyKind,
        DocValueFormat format,
        boolean desc,
        boolean missingBucket,
        MissingOrder missingOrder,
        Rounding rounding
    ) {
        /** Whether a missing key sorts before the present ones. */
        boolean nullsFirst() {
            return missingOrder == MissingOrder.FIRST || (missingOrder == MissingOrder.DEFAULT && !desc);
        }

        /**
         * This source as a level of {@code composite}, for what is under its buckets to be read together. A bucket is named by its
         * key, but dates and doubles are read by the range they span, as a histogram's are.
         */
        Grouped level(AggregationBuilder composite) {
            boolean named = keyKind != KeyKind.DATE && keyKind != KeyKind.DOUBLE;
            DateKey date = rounding == null ? null : new DateKey(rounding, null, false, 0);
            return new Grouped(composite, Leaves.NONE, null, source, keyExpr, keyKind, named, Integer.MAX_VALUE, 1, "{key} ASC", format, date, null, null, null);
        }
    }

    /**
     * {@code composite}: one GROUP BY over every source's key, the buckets in
     * key order, the page after the request's {@code after} key by a keyset
     * predicate over the grouped keys (so no earlier page is scanned), cut
     * to {@code size}.
     */
    static final class Composite extends BucketSpec {
        final List<CompositeSource> sources;
        final int size;
        final Object[] after;

        private Composite(CompositeAggregationBuilder b, Leaves leaves, BucketSpec child, List<CompositeSource> sources, int size, Object[] after) {
            super(b, leaves, child);
            this.sources = sources;
            this.size = size;
            this.after = after;
        }

        static Composite of(CompositeAggregationBuilder c, Map<String, Column> cols, String table, Leaves leaves, BucketSpec child, long now) {
            if (c.size() > MAX_TERMS_SIZE) {
                throw new Unsupported("aggregation [" + c.getName() + "] asks for " + c.size() + " buckets; at most " + MAX_TERMS_SIZE + " are served");
            }
            List<CompositeSource> sources = new ArrayList<>();
            for (CompositeValuesSourceBuilder<?> s : c.sources()) {
                sources.add(source(c.getName(), s, sources, cols, table, now));
            }
            Object[] after = null;
            Map<String, Object> afterKey = afterOf(c);
            if (afterKey != null) {
                after = new Object[sources.size()];
                for (int i = 0; i < sources.size(); i++) {
                    CompositeSource s = sources.get(i);
                    if (!afterKey.containsKey(s.name())) {
                        throw new Unsupported("aggregation [" + c.getName() + "] has an after key without [" + s.name() + "]");
                    }
                    Object v = afterKey.get(s.name());
                    if (v == null && !s.missingBucket()) {
                        throw new Unsupported("aggregation [" + c.getName() + "] has a null after key for [" + s.name() + "], which has no missing bucket");
                    }
                    after[i] = v == null ? null : afterLiteral(c.getName(), s, v);
                }
            }
            return new Composite(c, leaves, child, sources, c.size(), after);
        }

        /**
         * The request's {@code after} key, or null. The builder keeps it
         * without a getter, so it is read back from the builder's own JSON
         * form ({@link #bodyOf}).
         */
        @SuppressWarnings("unchecked")
        private static Map<String, Object> afterOf(CompositeAggregationBuilder c) {
            return (Map<String, Object>) bodyOf(c, CompositeAggregationBuilder.NAME).get(CompositeAggregationBuilder.AFTER_FIELD_NAME.getPreferredName());
        }

        /** A source of composite {@code agg}, after those {@code before} it. */
        private static CompositeSource source(
            String agg,
            CompositeValuesSourceBuilder<?> s,
            List<CompositeSource> before,
            Map<String, Column> cols,
            String table,
            long now
        ) {
            Column column = null;
            Source unmapped = null;
            Source onIndex = null;
            if (InfinoIndexField.NAME.equals(s.field())) {
                if (s.script() != null || !(s instanceof TermsValuesSourceBuilder)) {
                    throw new Unsupported("aggregation [" + agg + "] source [" + s.name() + "] on [" + s.field() + "] is not served; a terms source without a script is");
                }
                onIndex = Spec.indexSource(cols, table);
            } else if (s.field() != null) {
                refuseUnserved("aggregation [" + agg + "] source [" + s.name() + "]", table, s.field());
                column = InfinoSearch.columnFor(cols, s.field());
                if (column == null && !InfinoNative.maps(table, s.field())) {
                    // As for any aggregation: a field the index does not map has no value here.
                    SqlType type = s instanceof DateHistogramValuesSourceBuilder ? SqlType.DATE
                        : s instanceof HistogramValuesSourceBuilder ? SqlType.FLOAT : SqlType.STRING;
                    unmapped = Source.unmapped(s.field(), type);
                } else if (column == null) {
                    throw new Unsupported("aggregation [" + agg + "] source [" + s.name() + "] names field [" + s.field() + "], which the table has no column for");
                }
            }
            Source c;
            if (onIndex != null) {
                c = onIndex;
            } else if (unmapped != null) {
                c = unmapped;
            } else if (s.script() != null) {
                // A script reads values themselves, so it sees no masked column, the value script's included.
                Column valueColumn = column != null && column.masked() ? null : column;
                Sql sql = InfinoScriptTranslator.translate(s.script(), InfinoAccess.scriptColumns(cols), valueColumn, now);
                c = Spec.whereFieldHasValue(agg, new Source(sql.expr(), sql.type(), "script [" + s.script().getIdOrCode() + "]", null), false, column, cols, table);
            } else if (column != null) {
                Source of = Source.of(column, cols, table);
                c = of.apart((int) before.stream().filter(b -> b.source().readsValuesOf(of)).count(), cols);
            } else {
                throw new Unsupported("aggregation [" + agg + "] source [" + s.name() + "] names no field or script");
            }
            if (c.masked()) {
                // The after key would be the value itself, and the page after a hash cannot be found.
                throw InfinoAccess.refused("aggregation [" + agg + "] source [" + s.name() + "] reads " + c.label() + ", a field masked for this user; composite pages by the value and is not served over it");
            }
            boolean desc = s.order() == SortOrder.DESC;
            MissingOrder missing = s.missingOrder() == null ? MissingOrder.DEFAULT : s.missingOrder();
            if (c.multi() && !(s instanceof TermsValuesSourceBuilder)) {
                throw new Unsupported(
                    "aggregation [" + agg + "] source [" + s.name() + "] buckets " + c.label() + ", which documents give several values, by interval; only terms over it are served"
                );
            }
            if (s instanceof TermsValuesSourceBuilder) {
                if (column != null && s.script() == null && InfinoQueryTranslator.isIp(column)) {
                    // Keyed by the address's key, so the buckets and the pages after a key run in
                    // address order; a bucket carries the 16-byte form, which the format prints.
                    String keyExpr = "(" + InfinoIp.key(c.expr()) + ")";
                    return new CompositeSource(s.name(), c, keyExpr, KeyKind.IP, DocValueFormat.IP, desc, s.missingBucket(), missing, null);
                }
                KeyKind kind = Grouped.kindOf(c);
                // As stock: a date's key is its epoch milliseconds unless the source names a format.
                DocValueFormat format = kind == KeyKind.DATE && s.format() != null
                    ? Grouped.dateFormat(s.format(), c, ZoneOffset.UTC)
                    : kind == KeyKind.BOOL ? DocValueFormat.BOOLEAN : DocValueFormat.RAW;
                return new CompositeSource(s.name(), c, c.expr(), kind, format, desc, s.missingBucket(), missing, null);
            }
            if (s instanceof DateHistogramValuesSourceBuilder dh) {
                ZoneId tz = dh.timeZone() == null ? ZoneOffset.UTC : dh.timeZone();
                DateHistogramInterval calendar = calendarOf(dh);
                DateHistogramInterval fixed = calendar == null ? dh.getIntervalAsFixed() : null;
                Grouped.DateExpr expr = Grouped.dateExpr(agg, c, tz, fixed, calendar, dh.offset());
                // As stock: the key is epoch milliseconds unless the source names a format,
                // and then it is a date in that format and the source's zone.
                DocValueFormat format = s.format() == null ? DocValueFormat.RAW : Grouped.dateFormat(s.format(), c, tz);
                return new CompositeSource(s.name(), c, expr.keyExpr(), KeyKind.DATE, format, desc, s.missingBucket(), missing, expr.rounding());
            }
            if (s instanceof HistogramValuesSourceBuilder h) {
                if (!c.isNumeric()) {
                    // Stock keys such a source by the date's text in the field's format, which this does not build.
                    throw new Unsupported("aggregation [" + agg + "] source [" + s.name() + "] needs a numeric value, " + c.label() + " is " + c.typeName());
                }
                String keyExpr = Grouped.histExpr(agg, c, h.interval(), 0);
                return new CompositeSource(s.name(), c, keyExpr, KeyKind.DOUBLE, DocValueFormat.RAW, desc, s.missingBucket(), missing, null);
            }
            throw new Unsupported("aggregation [" + agg + "] source [" + s.name() + "] of type [" + s.getClass().getSimpleName() + "] is not served");
        }

        /**
         * The calendar interval of a composite date source, or null when its interval is fixed.
         * The source does not say which kind the request wrote, and each getter throws for the
         * other kind; the calendar getter answers only for a calendar interval, so trying it first
         * picks the kind in the order stock's rounding does.
         */
        private static DateHistogramInterval calendarOf(DateHistogramValuesSourceBuilder dh) {
            try {
                return dh.getIntervalAsCalendar();
            } catch (IllegalStateException fixed) {
                return null;
            }
        }

        /** The after value of a source as an SQL literal, read as the source's key kind. */
        private static String afterLiteral(String agg, CompositeSource s, Object v) {
            if (s.keyKind() == KeyKind.IP) {
                // An address, as stock reads one; text that is not one is refused with stock's message.
                return InfinoIp.keyLiteral(v);
            }
            if (s.keyKind() == KeyKind.DATE && v instanceof String text) {
                // As stock: the source's format reads the key, so a date with no offset of
                // its own is local time in the source's zone, a date histogram source with
                // no format reads epoch milliseconds only, and date math may not use now.
                long ms;
                try {
                    ms = s.format().parseLong(text, false, () -> {
                        throw new IllegalArgumentException("now() is not supported in [after] key");
                    });
                } catch (RuntimeException e) {
                    throw new Unsupported(
                        "aggregation [" + agg + "] has an after key [" + text + "] for [" + s.name() + "] that its format does not read: " + e.getMessage()
                    );
                }
                return Grouped.keyLiteral(KeyKind.DATE, ms);
            }
            if ((s.keyKind() == KeyKind.LONG || s.keyKind() == KeyKind.DOUBLE || s.keyKind() == KeyKind.DATE) && !(v instanceof Number)) {
                throw new Unsupported("aggregation [" + agg + "] has an after key [" + v + "] for [" + s.name() + "] that is not a number");
            }
            if (s.keyKind() == KeyKind.BOOL && !(v instanceof Boolean || "true".equals(v) || "false".equals(v))) {
                throw new Unsupported("aggregation [" + agg + "] has an after key [" + v + "] for [" + s.name() + "] that is not a boolean");
            }
            return Grouped.keyLiteral(s.keyKind(), v);
        }

        /** ORDER BY over the key aliases: each source's direction, missing keys where the source puts them. */
        String order() {
            List<String> parts = new ArrayList<>();
            for (int i = 0; i < sources.size(); i++) {
                CompositeSource s = sources.get(i);
                parts.add("k" + i + (s.desc() ? " DESC" : " ASC") + (s.nullsFirst() ? " NULLS FIRST" : " NULLS LAST"));
            }
            return String.join(", ", parts);
        }

        /**
         * The buckets past the after key, in this order: {@code (k0 > a0) OR
         * (k0 = a0 AND k1 > a1) ...}, each comparison turned for a descending
         * source and a missing key placed where its source orders it.
         */
        String keysetPredicate() {
            List<String> alternatives = new ArrayList<>();
            List<String> equal = new ArrayList<>();
            for (int i = 0; i < sources.size(); i++) {
                CompositeSource s = sources.get(i);
                String k = "k" + i;
                String lit = (String) after[i];
                String strict;
                if (lit == null) {
                    // After the missing bucket: everything present when missing sorts first, nothing otherwise.
                    strict = s.nullsFirst() ? k + " IS NOT NULL" : InfinoQueryTranslator.NONE;
                } else {
                    strict = k + (s.desc() ? " < " : " > ") + lit;
                    if (!s.nullsFirst()) {
                        strict = "(" + strict + " OR " + k + " IS NULL)";
                    }
                }
                List<String> conj = new ArrayList<>(equal);
                conj.add(strict);
                alternatives.add("(" + String.join(" AND ", conj) + ")");
                equal.add(lit == null ? k + " IS NULL" : k + " = " + lit);
            }
            return "(" + String.join(" OR ", alternatives) + ")";
        }

        /** The key values of a row, typed as the stock object carries them. */
        Comparable<?>[] keyOf(Map<String, Object> row) {
            Comparable<?>[] key = new Comparable<?>[sources.size()];
            for (int i = 0; i < sources.size(); i++) {
                Object v = row.get("k" + i);
                if (v == null) {
                    continue;
                }
                key[i] = switch (sources.get(i).keyKind()) {
                    case STR -> new BytesRef(v.toString());
                    case IP -> InfinoIp.encodedKey(v);
                    case BOOL -> asBoolean(v) ? 1L : 0L;
                    case LONG, DATE -> asLong(v);
                    case DOUBLE -> asDouble(v, 0.0);
                };
            }
            return key;
        }

        /** Build from the page's rows in order, each with its top hits and nested aggregations. */
        InternalAggregation build(List<Map<String, Object>> rows, List<List<InternalAggregation>> topHits, List<List<InternalAggregation>> nested) {
            List<String> names = new ArrayList<>();
            List<DocValueFormat> formats = new ArrayList<>();
            int[] reverseMuls = new int[sources.size()];
            MissingOrder[] missingOrders = new MissingOrder[sources.size()];
            for (int i = 0; i < sources.size(); i++) {
                CompositeSource s = sources.get(i);
                names.add(s.name());
                formats.add(s.format());
                reverseMuls[i] = s.desc() ? -1 : 1;
                missingOrders[i] = s.missingOrder();
            }
            List<InfinoAggregationWire.CompositeBucket> buckets = new ArrayList<>();
            for (int i = 0; i < rows.size(); i++) {
                Map<String, Object> row = rows.get(i);
                buckets.add(new InfinoAggregationWire.CompositeBucket(keyOf(row), asLong(row.get("doc_count")), subs(row, topHits.get(i), nested.get(i))));
            }
            Comparable<?>[] afterKey = rows.isEmpty() ? null : keyOf(rows.get(rows.size() - 1));
            return InfinoAggregationWire.composite(builder.getName(), metadataOf(builder), size, names, formats, reverseMuls, missingOrders, buckets, afterKey);
        }

        @Override
        InternalAggregation empty() {
            return build(List.of(), List.of(), List.of());
        }
    }

    /**
     * The ORDER BY a terms order maps to ({@code {key}} stands for the key
     * alias), or null if unsupported. A metric order arrives as a compound
     * with a {@code _key asc} tiebreaker appended by the builder; each element
     * is translated in turn, and the key closes the clause so ties are stable.
     */
    private static String orderClause(BucketOrder order, List<Metric> metrics) {
        if (order == null) {
            return "doc_count DESC, {key} ASC";
        }
        List<BucketOrder> elements = order instanceof InternalOrder.CompoundOrder compound ? compound.orderElements() : List.of(order);
        List<String> terms = new ArrayList<>();
        boolean keyed = false;
        for (BucketOrder element : elements) {
            String term = orderTerm(element, metrics);
            if (term == null) {
                return null;
            }
            keyed |= term.startsWith("{key}");
            terms.add(term);
        }
        if (!keyed) {
            terms.add("{key} ASC");
        }
        return String.join(", ", terms);
    }

    /** One element of a terms order as a sort term, or null if the table cannot sort by it. */
    private static String orderTerm(BucketOrder order, List<Metric> metrics) {
        if (InternalOrder.isCountDesc(order)) {
            return "doc_count DESC";
        }
        if (order.equals(BucketOrder.count(true))) {
            return "doc_count ASC";
        }
        if (InternalOrder.isKeyAsc(order)) {
            return "{key} ASC";
        }
        if (InternalOrder.isKeyDesc(order)) {
            return "{key} DESC";
        }
        for (MetricPath p : metricPaths(metrics)) {
            String term = sortedBy(order, p);
            if (term != null) {
                return term;
            }
        }
        return null;
    }

    /**
     * An aggregation path a terms order can sort by: {@code metric}'s own name
     * ({@code stat} null) or one of its stats values, with the expression the
     * window statement sorts it on.
     */
    record MetricPath(Metric metric, String stat, String expr) {
        String path() {
            String name = metric.builder.getName();
            return stat == null ? name : name + "." + stat;
        }
    }

    /**
     * The paths a terms order can sort {@code metrics} by, in the order
     * {@link #orderTerm} tries them. {@link #sortTermsOf} reads an order back
     * over the same paths, so the two cannot fall out of step.
     */
    private static List<MetricPath> metricPaths(List<Metric> metrics) {
        List<MetricPath> out = new ArrayList<>();
        for (Metric m : metrics) {
            out.add(new MetricPath(m, null, m.orderExpr()));
            for (String stat : STATS_VALUES) {
                out.add(new MetricPath(m, stat, m.statOrderExpr(stat)));
            }
        }
        out.removeIf(p -> p.expr() == null);
        return out;
    }

    /** The sort term of {@code order} when it sorts by {@code p}, else null. */
    private static String sortedBy(BucketOrder order, MetricPath p) {
        for (boolean asc : new boolean[] { true, false }) {
            if (order.equals(BucketOrder.aggregation(p.path(), asc))) {
                return sortTerm(p, asc);
            }
        }
        return null;
    }

    /** {@code p} as a sort term of the window statement. */
    private static String sortTerm(MetricPath p, boolean asc) {
        return p.expr() + (asc ? " ASC" : " DESC") + p.metric().emptyPlace(p.stat(), asc);
    }

    // ---- evaluation ----

    private static String metricColumns(List<Metric> metrics) {
        List<String> cols = new ArrayList<>();
        for (Metric m : metrics) {
            cols.add(m.columns());
        }
        return cols.isEmpty() ? "COUNT(*) AS n" : String.join(", ", cols);
    }

    /**
     * Attach to each of {@code rows} the histogram of each HDR metric of
     * {@code metrics} over its bucket's values, as stock builds it: one
     * statement per metric over {@code from WHERE where}, grouped by the
     * buckets' keys ({@code keyCols}, {@code expression AS kN} in order, as
     * the rows name them; none for one bucket) and by the metric's
     * {@link Metric#hdrBucket}, so the engine sends a count per histogram
     * bucket rather than every value. Each count goes into the bucket's
     * histogram at a value in its histogram bucket, which leaves the
     * histogram as recording each value would: the range it settles on
     * follows from the least value alone, and a bucket's place from the
     * value's leading binary digits. That is also why the histogram over
     * several shards' rows read as one relation is the one stock's reduce
     * merges from each shard's. A key over a field some document gives
     * several values ({@code multi}) counts each document once per bucket
     * ({@link #groupStatement}), as the bucket's own count does.
     */
    private static void readHistograms(
        List<Metric> metrics,
        List<Map<String, Object>> rows,
        List<String> keyCols,
        String from,
        String where,
        List<Source> multi
    ) {
        if (rows.isEmpty()) {
            return;
        }
        readValues(metrics, rows, keyCols, from, where, multi);
        int n = keyCols.size();
        String bucket = "k" + n;
        for (Metric m : metrics) {
            if (!m.hdr() || m.perValue()) {
                continue;
            }
            List<String> cols = new ArrayList<>(keyCols);
            cols.add(m.hdrBucket() + " AS " + bucket);
            // The value is read only in the GROUP BY, over the rows the WHERE
            // keeps, and a row without one is a group with no histogram bucket,
            // skipped here. A condition on the value would run a metric script
            // on every row of the table, as the engine evaluates both sides of
            // an AND, and stock never runs it on a row in no bucket.
            attachHistograms(m, rows, sqlRows(groupStatement(cols, "", from, where, multi, "")), n);
        }
    }

    /**
     * Attach to each of {@code rows} the histogram of {@code m} that
     * {@code counts} holds for the row's bucket: a row of {@code counts} per
     * bucket ({@code k0} to {@code k(n-1)}) and histogram bucket
     * ({@code kN}, a value in it; a row without one, or of another bucket, is
     * skipped), with the count of values in it ({@code doc_count}).
     */
    private static void attachHistograms(Metric m, List<Map<String, Object>> rows, List<Map<String, Object>> counts, int n) {
        String bucket = "k" + n;
        Map<List<String>, DoubleHistogram> byKeys = new HashMap<>();
        Set<List<String>> asked = new HashSet<>();
        rows.forEach(row -> asked.add(tupleKey(keysOf(row, n))));
        for (Map<String, Object> r : counts) {
            List<String> keys = tupleKey(keysOf(r, n));
            if (r.get(bucket) == null || !asked.contains(keys)) {
                continue;
            }
            byKeys.computeIfAbsent(keys, k -> m.newHistogram())
                .recordValueWithCount(asDouble(r.get(bucket), Double.NaN), asLong(r.get("doc_count")));
        }
        for (Map<String, Object> row : rows) {
            DoubleHistogram h = byKeys.get(tupleKey(keysOf(row, n)));
            if (h != null) {
                row.put(m.alias + HISTOGRAM, h);
            }
        }
    }

    /**
     * Attach to each of {@code rows} what each {@link Metric#perValue} metric
     * of {@code metrics} reads from every value of its bucket's documents, a
     * value a document repeats as often as it repeats it, as stock records
     * them: one statement per metric over the documents of {@code from} that
     * {@code where} keeps, each once per bucket (keyed as {@code keyCols}
     * name, and per value of the keys over fields of {@code multi}, as
     * {@link #groupStatement} keys them), joined to a row per value of each
     * document. A t-digest reads its percents, least, greatest and count; an
     * HDR histogram the count of values in each of its buckets
     * ({@link Metric#hdrBucket}).
     */
    private static void readValues(
        List<Metric> metrics,
        List<Map<String, Object>> rows,
        List<String> keyCols,
        String from,
        String where,
        List<Source> multi
    ) {
        int n = keyCols.size();
        List<String> key = documentKey(from);
        List<String> docs = documentNames(key, BUCKET_DOC);
        List<String> valueDocs = documentNames(key, FIGURE_DOC);
        List<String> valueDocsAs = documentColumns(key, FIGURE_DOC);
        List<String> keys = new ArrayList<>(n);
        StringBuilder positions = new StringBuilder();
        for (int j = 0; j < n; j++) {
            keys.add(BUCKET_KEYS + ".k" + j + " AS k" + j);
            positions.append(j == 0 ? "" : ", ").append(j + 1);
        }
        String documents = bucketDocuments(key, keyCols, multi.isEmpty() ? from : valuesRelation(from, multi) + " " + VALUE_ROWS, where);
        for (Metric m : metrics) {
            if (!m.perValue()) {
                continue;
            }
            Values v = m.source.values();
            String own = v.table() == null ? from : quoteIdent(v.table());
            // A row per value, a value the document repeats on a row each time.
            String each = "SELECT " + String.join(", ", valueDocsAs) + ", unnest(" + v.each() + ") AS " + VALUE + " FROM " + own;
            String values = "SELECT * FROM (" + each + ") WHERE " + VALUE + " IS NOT NULL";
            String joined = " FROM (" + documents + ") " + BUCKET_KEYS + " JOIN (" + values + ") " + DOCUMENT_VALUES + " ON "
                + sameDocument(DOCUMENT_VALUES, valueDocs, BUCKET_KEYS, docs);
            // The value as a double, a date's as its epoch milliseconds, as stock records it.
            String raw = DOCUMENT_VALUES + "." + VALUE;
            String at = m.doubleValue(raw);
            List<String> cols = new ArrayList<>(keys);
            if (m.hdr()) {
                cols.add(m.hdrBucket(raw) + " AS k" + n);
                cols.add("COUNT(*) AS doc_count");
                attachHistograms(m, rows, sqlRows("SELECT " + String.join(", ", cols) + joined + " GROUP BY " + positions + (n == 0 ? "" : ", ") + (n + 1)), n);
                continue;
            }
            for (int i = 0; i < m.percents.length; i++) {
                cols.add(
                    m.kind == MetricKind.PERCENTILES
                        ? "approx_percentile_cont(" + at + ", " + (m.percents[i] / 100.0) + ") AS " + m.alias + "_p" + i
                        : m.rankCounts(at, i)
                );
            }
            cols.add("MIN(" + at + ") AS " + m.alias + "_mn");
            cols.add("MAX(" + at + ") AS " + m.alias + "_mx");
            cols.add("COUNT(*) AS " + m.alias + "_c");
            Map<List<String>, Map<String, Object>> byKeys = new HashMap<>();
            for (Map<String, Object> r : sqlRows("SELECT " + String.join(", ", cols) + joined + (n == 0 ? "" : " GROUP BY " + positions))) {
                byKeys.put(tupleKey(keysOf(r, n)), r);
            }
            for (Map<String, Object> row : rows) {
                Map<String, Object> figures = byKeys.get(tupleKey(keysOf(row, n)));
                if (figures != null) {
                    for (Map.Entry<String, Object> e : figures.entrySet()) {
                        if (e.getKey().startsWith(m.alias + "_")) {
                            row.put(e.getKey(), e.getValue());
                        }
                    }
                }
            }
        }
    }

    /** The first {@code n} keys of a grouped row, {@code k0} on. */
    private static List<Object> keysOf(Map<String, Object> row, int n) {
        List<Object> keys = new ArrayList<>(n);
        for (int j = 0; j < n; j++) {
            keys.add(row.get("k" + j));
        }
        return keys;
    }

    private static Map<String, Object> oneRow(String sql) {
        List<Map<String, Object>> rows = sqlRows(sql);
        return rows.isEmpty() ? Map.of() : rows.get(0);
    }

    /** Evaluate a bucket aggregation over {@code from WHERE where}; {@code total} is that relation's row count. */
    private InternalAggregation evalBucket(BucketSpec spec, String from, String where, long total) {
        if (spec instanceof Explicit e) {
            return evalExplicit(e, from, where);
        }
        if (spec instanceof Significant s) {
            return evalSignificant(s, from, where, total);
        }
        if (spec instanceof Composite c) {
            return evalComposite(c, from, where);
        }
        return evalChain((Grouped) spec, from, where, total);
    }

    private InternalAggregation evalExplicit(Explicit e, String from, String where) {
        if (e.kind == ExplicitKind.GLOBAL) {
            // Every row of the index, not the query's relation.
            from = globalRelation;
        }
        if (countsOnly(e, from)) {
            return buildExplicitCounts(e, explicitCounts(e, from, where, false));
        }
        String base = e.kind == ExplicitKind.GLOBAL ? globalWhere() : where;
        List<Map<String, Object>> rows = new ArrayList<>();
        List<List<InternalAggregation>> topHits = new ArrayList<>();
        List<List<InternalAggregation>> nested = new ArrayList<>();
        for (ExplicitBucket b : e.buckets) {
            String w = "(" + base + ") AND (" + b.predicate() + ")";
            String select = "COUNT(*) AS doc_count" + (e.metrics.isEmpty() ? "" : ", " + metricColumns(e.metrics));
            Map<String, Object> row = oneRow("SELECT " + select + " FROM " + from + " WHERE " + w);
            readHistograms(e.metrics, List.of(row), List.of(), from, w, List.of());
            long docCount = asLong(row.get("doc_count"));
            rows.add(row);
            topHits.add(bucketHits(e, from, w, docCount));
            nested.add(evalChildren(e.child, from, w, docCount));
        }
        return e.build(rows, topHits, nested);
    }

    /**
     * Whether an aggregate's FILTER clause can carry the predicates of {@code e}. It cannot carry a subquery, which a filters
     * bucket's query may be and a range's is over a field documents give several values.
     */
    private static boolean countedByFilter(Explicit e) {
        return e.kind != ExplicitKind.FILTERS && e.buckets.stream().noneMatch(b -> InfinoQueryTranslator.joinsById(b.predicate()));
    }

    /** Whether {@code e} is range or date_range buckets that only count, over {@code from}, which counts them all in one call ({@link #explicitCounts}). */
    private boolean countsOnly(Explicit e, String from) {
        return e.kind != ExplicitKind.FILTERS
            && e.metrics.isEmpty()
            && e.hits.isEmpty()
            && e.child == null
            && !e.buckets.isEmpty()
            && (isTable(from) || countedByFilter(e));
    }

    /** Whether {@code from} is the plain table, whose counts the engine takes without a statement. */
    private boolean isTable(String from) {
        return table != null && from.equals(InfinoQueryTranslator.quoteIdent(table));
    }

    /**
     * The counts of {@link #countsOnly} buckets, all in one call: each bucket's, and the
     * relation's own as {@link #TOTAL_ALIAS} when {@code withTotal}. Over the plain table
     * the engine counts a range-indexed field's buckets from its range index, with no
     * statement; over any other relation they are one statement of a
     * {@code COUNT(*) FILTER (WHERE ...)} per bucket, which reads the relation once.
     */
    private Map<String, Object> explicitCounts(Explicit e, String from, String where, boolean withTotal) {
        if (isTable(from)) {
            List<String> predicates = new ArrayList<>();
            String base = e.kind == ExplicitKind.GLOBAL ? globalWhere() : where;
            if (withTotal) {
                predicates.add(where);
            }
            for (ExplicitBucket b : e.buckets) {
                predicates.add("(" + base + ") AND (" + b.predicate() + ")");
            }
            long[] counted = InfinoNative.countWhere(table, predicates);
            Map<String, Object> row = new HashMap<>();
            int next = 0;
            if (withTotal) {
                row.put(TOTAL_ALIAS, counted[next++]);
            }
            for (int i = 0; i < e.buckets.size(); i++) {
                row.put(bucketCount(i), counted[next++]);
            }
            return row;
        }
        String counts = bucketCounts(e);
        if (withTotal) {
            counts = (e.kind == ExplicitKind.GLOBAL ? "COUNT(*) FILTER (WHERE " + where + ") AS " + TOTAL_ALIAS : "COUNT(*) AS " + TOTAL_ALIAS) + ", " + counts;
        }
        String base = e.kind == ExplicitKind.GLOBAL ? globalWhere() : where;
        return oneRow("SELECT " + counts + " FROM " + from + " WHERE " + base);
    }

    /** The response of {@link #countsOnly} buckets from their {@link #explicitCounts} row. */
    private InternalAggregation buildExplicitCounts(Explicit e, Map<String, Object> counted) {
        List<Map<String, Object>> rows = new ArrayList<>();
        List<List<InternalAggregation>> topHits = new ArrayList<>();
        List<List<InternalAggregation>> nested = new ArrayList<>();
        for (int i = 0; i < e.buckets.size(); i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("doc_count", counted.get(bucketCount(i)));
            rows.add(row);
            topHits.add(List.of());
            nested.add(List.of());
        }
        return e.build(rows, topHits, nested);
    }

    /** A count of each bucket of {@code e}, as {@link #bucketCount} names it. */
    private static String bucketCounts(Explicit e) {
        List<String> counts = new ArrayList<>();
        for (int i = 0; i < e.buckets.size(); i++) {
            counts.add("COUNT(*) FILTER (WHERE " + e.buckets.get(i).predicate() + ") AS " + bucketCount(i));
        }
        return String.join(", ", counts);
    }

    /** The column a bucket's count comes back in from {@link #bucketCounts}. */
    private static String bucketCount(int bucket) {
        return "bucket_" + bucket;
    }

    /** The nested aggregations of one bucket, {@code child} (or each of its {@link Siblings}) over the bucket's rows. */
    private List<InternalAggregation> evalChildren(BucketSpec child, String from, String where, long docCount) {
        if (child == null) {
            return List.of();
        }
        if (child instanceof Siblings s) {
            List<InternalAggregation> out = new ArrayList<>();
            for (BucketSpec c : s.children) {
                out.add(evalBucket(c, from, where, docCount));
            }
            return out;
        }
        return List.of(evalBucket(child, from, where, docCount));
    }

    /** The top hits of one bucket of {@code spec}, one statement per top_hits over {@code from WHERE where}. */
    private List<InternalAggregation> bucketHits(BucketSpec spec, String from, String where, long docCount) {
        List<InternalAggregation> out = new ArrayList<>();
        for (TopHits th : spec.hits) {
            out.add(th.build(topHitRows(th, from, where), docCount, index));
        }
        return out;
    }

    /** The first rows of {@code from WHERE where} in the top_hits' order, each with its id, source and sort values. */
    private static List<Map<String, Object>> topHitRows(TopHits th, String from, String where) {
        List<String> cols = new ArrayList<>(List.of(InfinoQueryTranslator.OSID, InfinoQueryTranslator.SOURCE));
        cols.addAll(th.rowColumns());
        return sqlRows("SELECT " + String.join(", ", cols) + " FROM " + from + " WHERE " + where + " ORDER BY " + th.order() + " LIMIT " + th.fetch());
    }

    /**
     * {@code significant_terms}: the foreground counts are a terms GROUP BY
     * over the query relation, every term of the bucket; the background
     * counts of those terms are a second GROUP BY over the background rows
     * (see {@link #backgroundRows}), and their number is the superset size.
     * Every term is scored and the best {@code shard_size} by score are
     * kept ({@link Significant#bestByScore}), as a stock shard keeps them:
     * the most significant terms are seldom the most frequent.
     */
    private InternalAggregation evalSignificant(Significant s, String from, String where, long subsetSize) {
        String key = s.keyExpr();
        String select = key + " AS k0, COUNT(*) AS doc_count" + (s.metrics.isEmpty() ? "" : ", " + metricColumns(s.metrics));
        Map<String, List<Map<String, Object>>> prefetched = foregrounds.get(s);
        List<Map<String, Object>> foreground = prefetched == null ? null : prefetched.get(where);
        if (foreground == null) {
            foreground = sqlRows(
                "SELECT " + select + " FROM " + from + " WHERE (" + where + ") AND " + key + " IS NOT NULL GROUP BY 1"
            );
        }
        // The background does not depend on the bucket this level sits under:
        // under a parent terms level every bucket would count the same rows
        // again, so its size and each term's count are read once per request.
        // A bucket whose foreground was read ahead had the counts its best
        // terms need read with it (see prefetchSignificant).
        Background bg = prefetched != null && prefetched.get(where) != null
            ? backgroundOf(s, backgroundRows(s))
            : background(s, List.of(new ForegroundBucket(foreground, subsetSize)), lowerBackgrounds.getOrDefault(s, Map.of()));
        long supersetSize = bg.size;
        Map<String, Long> background = bg.counts;
        List<Significant.Candidate> scored = new ArrayList<>(foreground.size());
        for (Map<String, Object> row : foreground) {
            Object k = row.get("k0");
            Long supersetDf = background.get(keyString(k));
            if (supersetDf == null) {
                // Not read: its score is below the scores of shard_size terms read.
                continue;
            }
            long subsetDf = asLong(row.get("doc_count"));
            scored.add(new Significant.Candidate(k, subsetDf, Math.max(subsetDf, supersetDf), row));
        }
        List<Significant.Candidate> candidates = Significant.bestByScore(scored, s.candidates, s.shardMinDocCount, subsetSize, supersetSize, s.heuristic);
        List<List<InternalAggregation>> topHits = new ArrayList<>();
        List<List<InternalAggregation>> nested = new ArrayList<>();
        for (Significant.Candidate c : candidates) {
            Object k = c.key();
            long subsetDf = c.subsetDf();
            String w = "(" + where + ") AND " + key + " = " + Grouped.keyLiteral(s.keyKind, k);
            readHistograms(s.metrics, List.of(c.row()), List.of(), from, w, List.of());
            topHits.add(bucketHits(s, from, w, subsetDf));
            nested.add(evalChildren(s.child, from, w, subsetDf));
        }
        return s.build(candidates, topHits, nested, subsetSize, supersetSize);
    }

    /** One bucket's foreground rows (each a term {@code k0} and its {@code doc_count}) and the bucket's size. */
    record ForegroundBucket(List<Map<String, Object>> terms, long size) {}

    /**
     * The background of {@code s} for this request ({@link #backgrounds}),
     * holding the count of every term that may be among a bucket's best
     * {@code shard_size} by score, for each of {@code buckets}: its size read
     * once, and the terms not yet read in one statement per round.
     *
     * <p>When the score never rises with the background count
     * ({@link Significant#scoreFallsWithBackground}), a term's score at the
     * lowest count it can have (its own count in the bucket, or its entry in
     * {@code lower}) bounds its score from above. Each round reads, for each
     * bucket, the terms whose bound is not below the scores of the
     * {@code shard_size} terms it already has, or its best bounds while it
     * has fewer: the terms left unread then score below {@code shard_size}
     * read ones, so they are not among the best and need no count. With any
     * other heuristic every term is read.
     */
    private Background background(Significant s, List<ForegroundBucket> buckets, Map<String, Long> lower) {
        String backgroundRows = backgroundRows(s);
        Background bg = backgroundOf(s, backgroundRows);
        Map<String, Long> background = bg.counts;
        if (bg.complete) {
            // Every term the background holds is counted; one it lacks counts 0.
            for (ForegroundBucket b : buckets) {
                for (Map<String, Object> row : b.terms()) {
                    background.putIfAbsent(keyString(row.get("k0")), 0L);
                }
            }
            return bg;
        }
        boolean bounded = Significant.scoreFallsWithBackground(s.heuristic);
        // Each term's bound, worked out once for every round.
        List<List<Bounded>> bounds = new ArrayList<>();
        if (bounded) {
            for (ForegroundBucket b : buckets) {
                bounds.add(boundsOf(s, b, bg, lower));
            }
        }
        while (true) {
            Map<String, String> unread = new LinkedHashMap<>();
            for (int i = 0; i < buckets.size(); i++) {
                ForegroundBucket b = buckets.get(i);
                if (bounded) {
                    unreadBestBounds(s, b, bounds.get(i), bg, unread);
                } else {
                    for (Map<String, Object> row : b.terms()) {
                        String term = keyString(row.get("k0"));
                        if (!background.containsKey(term)) {
                            unread.putIfAbsent(term, listedLiteral(s.keyKind, row.get("k0")));
                        }
                    }
                }
            }
            if (unread.isEmpty()) {
                return bg;
            }
            List<String> literals = new ArrayList<>(unread.values());
            // At most MAX_PREFETCHED_ROWS terms go in one IN list.
            for (int from = 0; from < literals.size(); from += MAX_PREFETCHED_ROWS) {
                List<String> part = literals.subList(from, Math.min(literals.size(), from + MAX_PREFETCHED_ROWS));
                for (Map<String, Object> row : sqlRows(
                    "SELECT k0, COUNT(*) AS bg FROM " + backgroundRows + " WHERE k0 IN (" + String.join(", ", part) + ") GROUP BY 1"
                )) {
                    background.put(keyString(row.get("k0")), asLong(row.get("bg")));
                }
            }
            // A term no background row holds counts 0; remember that too.
            for (String term : unread.keySet()) {
                background.putIfAbsent(term, 0L);
            }
        }
    }

    /** The background of {@code s} over {@code backgroundRows} ({@link #backgroundRows}) for this request: its size read once. */
    private Background backgroundOf(Significant s, String backgroundRows) {
        return backgrounds.computeIfAbsent(backgroundRows, rows -> {
            Background whole = wholeTableBackground(s);
            return whole != null ? whole : new Background(asLong(oneRow("SELECT COUNT(*) AS c FROM " + rows).get("c")));
        });
    }

    /** A term of a foreground bucket: its key, its {@link #keyString}, its count there, and its score's bound. */
    private record Bounded(Object key, String term, long subsetDf, double bound) {}

    /**
     * The terms of bucket {@code b}, each with its bound: the score at the
     * lowest background count it can have, its count in the bucket or its
     * entry in {@code lower}.
     */
    private static List<Bounded> boundsOf(Significant s, ForegroundBucket b, Background bg, Map<String, Long> lower) {
        List<Bounded> out = new ArrayList<>(b.terms().size());
        for (Map<String, Object> row : b.terms()) {
            Object key = row.get("k0");
            String term = keyString(key);
            long subsetDf = asLong(row.get("doc_count"));
            long least = Math.max(subsetDf, lower.getOrDefault(term, 0L));
            out.add(new Bounded(key, term, subsetDf, s.heuristic.getScore(subsetDf, b.size(), least, bg.size)));
        }
        return out;
    }

    /**
     * Add to {@code unread} the terms of bucket {@code b} ({@code terms}, with
     * their bounds) whose background count {@link #background} reads next:
     * with fewer than {@code shard_size} terms read, the unread ones with the
     * best bounds, enough to make up {@code shard_size}; after that every
     * unread term whose bound is not below the {@code shard_size}th best
     * score read.
     */
    private static void unreadBestBounds(Significant s, ForegroundBucket b, List<Bounded> terms, Background bg, Map<String, String> unread) {
        int keep = s.candidates;
        if (keep <= 0) {
            return;
        }
        // The best keep scores read, the lowest on top.
        PriorityQueue<Double> read = new PriorityQueue<>();
        int readCount = 0;
        List<Integer> left = new ArrayList<>();
        for (int i = 0; i < terms.size(); i++) {
            Bounded t = terms.get(i);
            Long count = bg.counts.get(t.term());
            if (count == null) {
                left.add(i);
                continue;
            }
            readCount++;
            read.add(s.heuristic.getScore(t.subsetDf(), b.size(), Math.max(t.subsetDf(), count), bg.size));
            if (read.size() > keep) {
                read.poll();
            }
        }
        if (left.isEmpty()) {
            return;
        }
        if (readCount < keep) {
            // The best bounds, highest first, ties in the bucket's order: the
            // worst of them on top, so the heap holds the best.
            int want = Math.min(left.size(), keep - readCount);
            Comparator<Integer> best = (x, y) -> {
                int byBound = Double.compare(terms.get(y).bound(), terms.get(x).bound());
                return byBound != 0 ? byBound : Integer.compare(x, y);
            };
            PriorityQueue<Integer> worstFirst = new PriorityQueue<>(want + 1, best.reversed());
            for (int i : left) {
                worstFirst.add(i);
                if (worstFirst.size() > want) {
                    worstFirst.poll();
                }
            }
            List<Integer> picked = new ArrayList<>(worstFirst);
            picked.sort(best);
            for (int i : picked) {
                unread.putIfAbsent(terms.get(i).term(), listedLiteral(s.keyKind, terms.get(i).key()));
            }
            return;
        }
        double kept = read.peek();
        for (int i : left) {
            // Not below: a term that could tie the last kept one may sort before it by key.
            if (!(terms.get(i).bound() < kept)) {
                unread.putIfAbsent(terms.get(i).term(), listedLiteral(s.keyKind, terms.get(i).key()));
            }
        }
    }

    /**
     * The key of every row a significant_terms level's background counts
     * run over, as a relation of one column, {@code k0}: the rows of each
     * table the aggregations read that the background filter keeps and the
     * user may see. The document-level rule applies to the background as to
     * the foreground; without it the background counts would reveal how
     * often a term occurs in documents the user may not read.
     */
    private String backgroundRows(Significant s) {
        SignificantTermsAggregationBuilder st = (SignificantTermsAggregationBuilder) s.builder;
        List<String> branches = new ArrayList<>();
        for (String t : tables) {
            Map<String, Column> full = InfinoNative.columns(t);
            String where = t.equals(s.table) ? s.backgroundWhere : Significant.backgroundWhere(st, plan.access().columns(full), t, plan.nowMillis());
            String rule = plan.access().documentsWhere(full, t, plan.nowMillis());
            if (rule != null) {
                where = "(" + where + ") AND " + rule;
            }
            branches.add("SELECT " + s.keyExpr() + " AS k0 FROM " + quoteIdent(t) + " WHERE " + where);
        }
        return "(" + String.join(" UNION ALL ", branches) + ") AS " + quoteIdent(BACKGROUND_ALIAS);
    }

    /**
     * That a bucket key {@code keyExpr} over {@code source} has a value. A
     * terms key is the value itself, and a date or numeric histogram's key is
     * a rounding that is never null for a value that is not, so for a field
     * each document gives one value this is a null check on the value: the
     * engine then evaluates the rounding once per row, in the GROUP BY,
     * rather than again in the filter. A field some documents give several
     * values keys its buckets by another expression and keeps the key's own check.
     */
    private static String presence(String keyExpr, Source source) {
        return source.multi() ? keyExpr + " IS NOT NULL" : "(" + source.expr() + ") IS NOT NULL";
    }

    /** The composite page: the GROUP BY over every key, past the after key, in key order, cut to size. */
    private InternalAggregation evalComposite(Composite c, String from, String where) {
        List<Map<String, Object>> rows = countedDateBuckets(c, from, where);
        if (rows == null) {
            rows = groupedCompositeRows(c, from, where);
        }
        int n = c.sources.size();
        List<Grouped> levels = c.sources.stream().map(s -> s.level(c.builder)).toList();
        List<List<Object>> kept = keyTuples(rows, n - 1);
        List<List<InternalAggregation>> topHits = new ArrayList<>();
        List<List<InternalAggregation>> nested = new ArrayList<>();
        if (kept.isEmpty()) {
            return c.build(rows, topHits, nested);
        }
        Map<List<String>, List<List<Map<String, Object>>>> hits = null;
        try {
            readHistograms(c.metrics, rows, levelKeyCols(levels, n - 1), from, where + " AND " + bucketsRestriction(levels, kept, n, true), levelMultiKeys(levels, n - 1));
            hits = levelHits(levels, n - 1, c.hits, kept, from, where);
        } catch (RuntimeException e) {
            if (!refusedTogether(e)) {
                throw e;
            }
        }
        var under = c.child == null ? null : childrenUnder(c.child, new Parents(levels, kept, ""), from, where);
        for (int i = 0; i < rows.size(); i++) {
            Map<String, Object> row = rows.get(i);
            List<Object> keys = kept.get(i);
            long docCount = asLong(row.get("doc_count"));
            if (hits == null) {
                String bucket = "(" + where + ") AND " + tupleRestriction(levels, List.of(keys), n, false, from, where);
                readHistograms(c.metrics, List.of(row), List.of(), from, bucket, List.of());
                topHits.add(bucketHits(c, from, bucket, docCount));
            } else {
                topHits.add(builtHits(c.hits, hits.get(tupleKey(keys)), docCount));
            }
            nested.add(under == null ? List.of() : under.apply(keys, docCount));
        }
        return c.build(rows, topHits, nested);
    }

    /** Most date buckets {@link #countedDateBuckets} counts; past it one grouped statement reads them faster. */
    static final int MAX_COUNTED_DATE_BUCKETS = 64;

    /**
     * A composite's page counted bucket by bucket from the date column's
     * range index, with no statement planned, when that answers it: one date
     * histogram source over the column the request's one range bounds (the
     * range gives the buckets to count), no missing bucket, no after key, and
     * nothing in a bucket but its count. Each bucket is one interval of the
     * column ({@link #bucketCounts}), so the engine counts it from the index.
     * Null when the composite is not of that shape, spans more than
     * {@link #MAX_COUNTED_DATE_BUCKETS} buckets, or on the hosted service
     * its counts would take more AND/OR connectives than one statement may
     * hold.
     */
    private List<Map<String, Object>> countedDateBuckets(Composite c, String from, String where) {
        Translation q = plan.query();
        InfinoQueryTranslator.Span span = q.span();
        if (span == null
            || table == null
            || !where.equals(q.where())
            || !from.equals(q.from())
            || c.sources.size() != 1
            || c.after != null
            || !c.metrics.isEmpty()
            || !c.hits.isEmpty()
            || c.child != null) {
            return null;
        }
        CompositeSource s = c.sources.get(0);
        String column = InfinoQueryTranslator.quoteIdent(span.column());
        if (s.rounding() == null || s.missingBucket() || !s.source().expr().equals(column)) {
            return null;
        }
        DateBuckets buckets = DateBuckets.of(s.rounding(), span.fromMillis(), span.untilMillis(), MAX_COUNTED_DATE_BUCKETS);
        if (buckets == null) {
            return null;
        }
        long[] counts = bucketCounts(span.column(), buckets, where);
        if (counts == null) {
            return null;
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] > 0) {
                rows.add(Map.of("k0", buckets.starts().get(i), "doc_count", counts[i]));
            }
        }
        if (s.desc()) {
            Collections.reverse(rows);
        }
        return rows.size() > c.size ? rows.subList(0, c.size) : rows;
    }

    /**
     * Buckets {@link #rangeCountedHistogram} counts in one call whatever
     * rows they hold; past it, only buckets dense enough to be worth
     * counting ({@link #MIN_ROWS_PER_COUNTED_BUCKET}). On the 100M-row big5
     * table a grouped statement costs at least about 5 ms however few rows
     * it reads, and counting 1,000 buckets costs about the same, so up to
     * here counting won at every density measured, one row a bucket included.
     */
    static final int MAX_RANGE_COUNTED_BUCKETS = 1024;

    /**
     * Most buckets {@link #rangeCountedHistogram} counts in one call; past it
     * the grouped statement reads them. A cap on one call's size, not a
     * break-even: counting costs the same for each bucket however many there
     * are (measured to 524,288 buckets on the 100M-row big5 table, with no
     * step), so below it the density check
     * ({@link #MIN_ROWS_PER_COUNTED_BUCKET}) decides, and past it counting
     * would win only over about 3,000 rows a bucket or more, some 200M rows
     * in the range. It is one more than stock's default
     * {@code search.max_buckets}, so by default a histogram past it fails
     * stock's bucket limit unless empty buckets at its ends are dropped.
     */
    static final int MAX_DENSE_COUNTED_BUCKETS = 65_536;

    /**
     * AND / OR connectives in each interval the engine counts
     * ({@link InfinoNative#countIntervals}): the one AND between its bounds,
     * as the hosted service receives it.
     */
    static final int INTERVAL_CONNECTIVES = 1;

    /**
     * Rows a bucket past {@link #MAX_RANGE_COUNTED_BUCKETS} holds on average
     * for the histogram to be counted rather than grouped. Counting costs
     * about the same for each bucket whatever it holds, while grouping costs
     * by the row, so a histogram of many sparse buckets is cheaper to group.
     *
     * <p>Measured on the 100M-row big5 table, each request sent down both
     * paths alternately (warm, p50): counting cost about 4.8 microseconds a
     * bucket; grouping about 1.5 nanoseconds a row plus 1 microsecond a
     * bucket. The rows a bucket must hold for counting to win grow with the
     * bucket count, as grouping's fixed cost is shared by more buckets:
     * under 1,100 at 2,000 buckets, about 1,700 at 5,000, 2,400 at 10,000 and
     * 3,000 at 20,000. 2,048 sits inside that band: over the measured histograms
     * its wrong choices are at most 1.22 times slower than the right one,
     * where 1,024 picked counting for histograms grouped 1.9 times faster.
     * It leans to counting rather than grouping because these timings are
     * from a warm cache: grouping reads the column's pages, counting only
     * its range index, so a cold read moves the break-even toward counting.
     * Measure again when the engine's interval count or grouping changes speed.
     */
    static final long MIN_ROWS_PER_COUNTED_BUCKET = 2048;

    /**
     * A date histogram's buckets as one interval of the date column each,
     * counted in one engine call with no statement planned
     * ({@link #bucketCounts}), which counts them from the column's
     * range index, every bucket in one pass over each superfile, with no row
     * read: a histogram whose buckets hold nothing but their count, over a
     * field that is the column itself, with no missing value and no hard
     * bounds, over the plain table either unfiltered or filtered by the
     * request's one range on the same column. The buckets run from
     * the range's start to its end, or with no range from the column's
     * least value to its greatest. Rows only for the buckets that hold a
     * row, keyed as the grouped statement keys them. Null when the
     * histogram is not of that shape, the table holds no value, it spans
     * more than {@link #MAX_DENSE_COUNTED_BUCKETS} buckets, or more than
     * {@link #MAX_RANGE_COUNTED_BUCKETS} that hold fewer than
     * {@link #MIN_ROWS_PER_COUNTED_BUCKET} rows each on average, or on the
     * hosted service its counts would take more AND/OR connectives than one
     * statement may hold ({@link InfinoNative#MAX_CONNECTIVES}).
     */
    private List<Map<String, Object>> rangeCountedHistogram(Grouped level, String from, String where) {
        if (level.date == null
            || table == null
            || !level.metrics.isEmpty()
            || !level.hits.isEmpty()
            || !(level.builder instanceof DateHistogramAggregationBuilder dh)
            || dh.missing() != null
            || dh.hardBounds() != null
            || level.source.column() == null
            || level.source.onlyWhere() != null
            || level.source.multi()) {
            return null;
        }
        String column = InfinoQueryTranslator.quoteIdent(level.source.column());
        if (!level.source.expr().equals(column) || !from.equals(InfinoQueryTranslator.quoteIdent(table))) {
            return null;
        }
        long lo;
        long until;
        boolean unfiltered = InfinoQueryTranslator.ALL.equals(where);
        if (unfiltered) {
            long[] ends = endsOf(level.source.column());
            if (ends == null) {
                return null;
            }
            lo = ends[0];
            until = ends[1] + 1;
        } else {
            Translation q = plan.query();
            InfinoQueryTranslator.Span span = q.span();
            if (span == null || !where.equals(q.where()) || !from.equals(q.from()) || !column.equals(InfinoQueryTranslator.quoteIdent(span.column()))) {
                return null;
            }
            lo = span.fromMillis();
            until = span.untilMillis();
        }
        DateBuckets buckets = DateBuckets.of(level.date.rounding(), lo, until, MAX_DENSE_COUNTED_BUCKETS);
        if (buckets == null) {
            return null;
        }
        List<Long> starts = buckets.starts();
        if (starts.isEmpty()) {
            return List.of();
        }
        // The hosted service takes the counts as one statement, and refuses one
        // past its limit of connectives: here those of the engine's intervals,
        // and bucketCounts checks the predicates it writes when there are none.
        if (InfinoNative.hosted() && (long) starts.size() * INTERVAL_CONNECTIVES > InfinoNative.MAX_CONNECTIVES) {
            return null;
        }
        if (starts.size() > MAX_RANGE_COUNTED_BUCKETS && !denseEnough(level.source.column(), lo, until, starts.size())) {
            return null;
        }
        // One engine call with no statement planned: the engine counts every
        // bucket, an interval of the column, in one pass over each superfile's
        // range index.
        long[] counts = bucketCounts(level.source.column(), buckets, where);
        if (counts == null) {
            return null;
        }
        if (counts.length != starts.size()) {
            throw new IllegalStateException("[infino] bucket counts gave " + counts.length + " counts for " + starts.size() + " buckets of " + table);
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 0; i < starts.size(); i++) {
            long n = counts[i];
            if (n > 0) {
                rows.add(Map.of("k0", starts.get(i), "doc_count", n));
            }
        }
        return rows;
    }

    /**
     * The least and the greatest value of the table's date {@code column}, null
     * when it holds none: the first row by it from each end of its range index,
     * or one statement where it has no such index and on the hosted service,
     * where each read is a request.
     */
    private long[] endsOf(String column) {
        List<Map<String, Object>> first = InfinoNative.hosted() ? null : InfinoNative.sortedRows(table, column, false, 1, false);
        List<Map<String, Object>> last = first == null ? null : InfinoNative.sortedRows(table, column, true, 1, false);
        Object lo;
        Object hi;
        if (last == null) {
            String ident = InfinoQueryTranslator.quoteIdent(column);
            Map<String, Object> ends = sqlRows("SELECT MIN(" + ident + ") AS lo, MAX(" + ident + ") AS hi FROM " + InfinoQueryTranslator.quoteIdent(table)).get(0);
            lo = ends.get("lo");
            hi = ends.get("hi");
        } else {
            lo = first.isEmpty() ? null : first.get(0).get(column);
            hi = last.isEmpty() ? null : last.get(0).get(column);
        }
        return lo == null || hi == null ? null : new long[] { asLong(lo), asLong(hi) };
    }

    /** A metric {@link #walkedHistogram} computes: its kind, the alias its columns are named by, and the column it reads. */
    record WalkedMetric(MetricKind kind, String alias, String column) {}

    /**
     * The groups of histogram level {@code i} of {@code chain}, under each of
     * the terms buckets {@code kept} when it is below the top, as
     * {@link #boundedByMaxBuckets} reads them from the level's grouped statement, computed from the rows the query keeps
     * ({@link #walkedRows}): over a small table, planning the grouped
     * statement is most of its time. Only where the computed groups are the
     * statement's, value for value: a histogram of a
     * field that is the column itself, an integer or a date, with no hard bounds, child level,
     * top hits or missing value, over the plain table, whose metrics are
     * value counts of a column, or sums, averages, minimums, maximums or stats
     * of an integer or date column. A date is keyed by stock's own {@link Rounding}.
     * Null, and the statement reads the groups, for any other histogram, when {@link #walkedRows} leaves the rows unread, or when
     * {@link #histogramOfRows} cannot answer as the statement would.
     */
    private List<Map<String, Object>> walkedHistogram(
        List<Grouped> chain,
        int i,
        String from,
        String where,
        Supplier<String> restriction,
        List<List<Object>> kept
    ) {
        Grouped level = chain.get(i);
        if (table == null || !from.equals(InfinoQueryTranslator.quoteIdent(table)) || !plainHistogram(level)) {
            return null;
        }
        List<WalkedKey> parents = walkedKeys(chain.subList(0, i));
        List<WalkedMetric> metrics = walkedMetrics(level);
        if (parents == null || metrics == null) {
            return null;
        }
        List<String> columns = new ArrayList<>(columnsOf(parents));
        columns.add(level.source.column());
        List<Map<String, Object>> rows = perValue(rowsUnderKept(columns, parents, where, restriction, metrics), parents);
        return rows == null ? null : nestedHistogramOfRows(rows, parents, i == 0 ? List.of(List.of()) : kept, level, metrics);
    }

    /** The groups of {@code level}, a {@link #plainHistogram}, under each of the buckets {@code kept} of {@code parents}, over {@code rows}; null where {@link #histogramOfRows} is. */
    private static List<Map<String, Object>> nestedHistogramOfRows(
        List<Map<String, Object>> rows,
        List<WalkedKey> parents,
        List<List<Object>> kept,
        Grouped level,
        List<WalkedMetric> metrics
    ) {
        Map<List<String>, List<Map<String, Object>>> under = rowsUnder(rows, parents, kept);
        if (under == null) {
            return null;
        }
        LongFunction<Object> bucketOf = bucketOf(level);
        List<Map<String, Object>> out = new ArrayList<>();
        for (List<Object> parent : kept) {
            List<Map<String, Object>> held = under.getOrDefault(tupleKey(parent), List.of());
            List<Map<String, Object>> groups = histogramOfRows(held, level.source.column(), bucketOf, metrics, level.minDocCount, InfinoSearch.maxBuckets());
            if (groups == null || out.size() + groups.size() > InfinoSearch.maxBuckets()) {
                return null;
            }
            groups.forEach(group -> out.add(underParent(group, parent)));
        }
        return out;
    }

    /** {@code group}, keyed {@code k0}, as the row of a level under the bucket {@code parent}. */
    private static Map<String, Object> underParent(Map<String, Object> group, List<Object> parent) {
        Map<String, Object> row = new HashMap<>(group);
        Object key = row.remove("k0");
        for (int j = 0; j < parent.size(); j++) {
            row.put("k" + j, parent.get(j));
        }
        row.put("k" + parent.size(), key);
        return row;
    }

    /** The keys of each of {@code rows}, buckets of level {@code i}, its parents' first. */
    private static List<List<Object>> keyTuples(List<Map<String, Object>> rows, int i) {
        List<List<Object>> tuples = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            List<Object> tuple = new ArrayList<>(i + 1);
            for (int j = 0; j <= i; j++) {
                tuple.add(row.get("k" + j));
            }
            tuples.add(tuple);
        }
        return tuples;
    }

    /** Whether {@code level} is a histogram {@link #walkedHistogram} computes, its metrics and table aside. */
    private static boolean plainHistogram(Grouped level) {
        return !level.terms
            && (level.date != null || level.hist != null)
            && level.hits.isEmpty()
            && level.within == null
            && plainColumn(level.source)
            && (level.source.isTimestamp() || level.date == null && level.source.type() == SqlType.INT);
    }

    /** The key of the bucket of {@code level}, a {@link #plainHistogram}, a value is in; {@link #UNSERVED_KEY} for one the statement must group. */
    private static LongFunction<Object> bucketOf(Grouped level) {
        if (level.date == null) {
            HistKey h = level.hist;
            boolean dateKey = level.source.isTimestamp();
            return value -> histogramKey(value, dateKey, h.interval(), h.offset());
        }
        // For unknown dates it can give a bucket months away where a zone's clocks move by part of an hour.
        Rounding.Prepared rounding = level.date.rounding().prepare(0, LAST_ROUNDED);
        return at -> at < 0 || at > LAST_ROUNDED ? UNSERVED_KEY : rounding.round(at);
    }

    /**
     * A histogram's groups over a range field, as {@link #boundedByMaxBuckets}
     * reads them from the level's grouped statement, computed from the rows
     * the query keeps ({@link #walkedRows}), each row counted in every
     * bucket its range reaches ({@link #rangeHistogramOfRows}). The statement
     * expands each range into a row per bucket and joins the documents back
     * for the metrics, which over a small table costs tens of milliseconds of
     * planning and joining for a few rows. Only where {@link #walkableRanges}
     * allows. A range reaching more buckets than one request may build is
     * refused here, as {@link InfinoRangeField.Samples#refuseWide} refuses
     * it: evalChain leaves this histogram's check to it. Null, and the
     * statement reads the groups after that check, when {@link #walkedRows}
     * leaves the rows unread or {@link #rangeHistogramOfRows} cannot answer as
     * the statement would.
     */
    private List<Map<String, Object>> walkedRangeHistogram(Grouped level, String from, String where) {
        InfinoRangeField.Samples samples = walkableRanges(level, from);
        if (samples == null) {
            return null;
        }
        List<WalkedMetric> metrics = walkedMetrics(level);
        List<Map<String, Object>> rows = walkedRows(List.of(samples.fromColumn(), samples.toColumn()), where, metrics);
        List<Map<String, Object>> groups = rows == null
            ? null
            : rangeHistogramOfRows(
                rows,
                samples,
                level.hist.interval(),
                level.hist.offset(),
                metrics,
                level.minDocCount,
                InfinoSearch.maxBuckets()
            );
        if (groups == null) {
            // Rows not read, or a count stopped short, leave some ranges unchecked.
            samples.refuseWide(from, where);
        }
        return groups;
    }

    /**
     * The values {@code level} reads from a range field, when
     * {@link #walkedRangeHistogram} computes its groups as its statement
     * does: a histogram (not a date histogram) over one range per document
     * of an integer or date range field, with no bounds cutting the ranges,
     * a whole-number interval ({@link InfinoRangeField.Samples#wholeValues}),
     * no child level or top hits, over the plain table, whose metrics
     * {@link #walkedMetrics} computes. Null for any other level.
     */
    private InfinoRangeField.Samples walkableRanges(Grouped level, String from) {
        if (table == null
            || level.hist == null
            || level.date != null
            || level.child != null
            || !level.hits.isEmpty()
            || level.within != null
            || level.source.masked()
            || level.source.onlyWhere() != null
            || level.source.values() == null
            || !from.equals(InfinoQueryTranslator.quoteIdent(table))) {
            return null;
        }
        InfinoRangeField.Samples samples = level.source.values().samples();
        if (samples == null || !samples.wholeValues() || !table.equals(samples.range().table) || walkedMetrics(level) == null) {
            return null;
        }
        return samples;
    }

    /**
     * The metrics of {@code level} as {@link #groupsOfRows} computes them
     * from rows: value counts of a column that is not a string, or sums,
     * averages, minimums, maximums or stats of an integer or date column, or the
     * cardinality of an integer, string or boolean column, each read as the
     * column is.
     * Null when the level has any other.
     */
    private static List<WalkedMetric> walkedMetrics(Grouped level) {
        return walkedMetrics(level.metrics);
    }

    private static List<WalkedMetric> walkedMetrics(List<Metric> planned) {
        List<WalkedMetric> metrics = new ArrayList<>();
        for (Metric m : planned) {
            if (m.source == null || !rowComputed(m.kind, m.source.type(), m.source.inMillis()) || m.hdr() || !plainColumn(m.source)) {
                return null;
            }
            metrics.add(new WalkedMetric(m.kind, m.alias, m.source.column()));
        }
        return metrics;
    }

    /** Whether {@link #walkedRows} may read the rows {@code where} keeps: few enough, as the table or the query's own count tells. */
    private boolean mayWalk(String where) {
        if (InfinoNative.hosted() || InfinoQueryTranslator.readsTextIndex(where) || where.contains(InfinoQueryTranslator.ID_SUBQUERY)) {
            return false;
        }
        if (matched != null && matched <= mostRows && readsTable(plan) && where.equals(plan.query().where())) {
            return true;
        }
        return smallTable();
    }

    /** Whether the whole table holds few enough rows to read. */
    private boolean smallTable() {
        if (walkable == null) {
            Long tableRows = InfinoNative.countFromIndex(table, InfinoQueryTranslator.ALL);
            walkable = tableRows != null && tableRows <= mostRows;
        }
        return walkable;
    }

    /** Whether {@code builders} take more than one statement: every bucket level its own, and the top-level metrics one. */
    private static boolean severalStatements(Collection<AggregationBuilder> builders) {
        long levels = builders.stream().filter(b -> !isMetric(b)).count();
        return levels > 1
            || levels == 1 && builders.size() > 1
            || builders.stream().anyMatch(b -> b.getSubAggregations().stream().anyMatch(sub -> !isMetric(sub)));
    }

    /**
     * How many rows the query keeps, uncounted before: from an index with no
     * statement, or when they are few enough to be {@link #keptRows}, by
     * reading them, which stops past the bound. Null otherwise, and a query
     * that differs in its values alone is not tried again soon.
     */
    private Long countedByTrying(String where) {
        if (where.equals(InfinoQueryTranslator.ALL) || !readsTable(plan) || !where.equals(plan.query().where()) || !searched.any(plan, false)) {
            return null;
        }
        Long counted = countWithNoStatement(plan);
        if (counted != null) {
            return counted;
        }
        ReadKey key = shapeKey(searched, plan);
        if (TRIED_IN_VAIN.get(key) != null) {
            return null;
        }
        // As if counted, for the read alone: it finds out itself.
        matched = 0L;
        KeptRows read = readKept();
        matched = null;
        if (read == null) {
            TRIED_IN_VAIN.put(key, Boolean.TRUE);
            return null;
        }
        return (long) read.rows().size();
    }

    /** A string or a number in a condition. */
    private static final Pattern LITERAL = Pattern.compile("'(?:[^']|'')*'|\\b\\d+(?:\\.\\d+)?\\b");

    /** The queries {@link #countedByTrying} lately read too many rows of, by table, columns and condition without its values. */
    private static final Cache<ReadKey, Boolean> TRIED_IN_VAIN = CacheBuilder.<ReadKey, Boolean>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /** The searches {@link #countsFirst} is true for, by the first table they read. */
    private static final Cache<ReadKey, Boolean> COUNTS_FIRST = CacheBuilder.<ReadKey, Boolean>builder()
        .setExpireAfterWrite(TimeValue.timeValueMinutes(10))
        .setMaximumWeight(10_000)
        .build();

    /** The {@link #keptRows} of a table none of whose rows the query keeps. */
    static final KeptRows NO_ROWS = new KeptRows(Set.of(), Set.of(), List.of(), 0);

    /** Whether {@link #keptRows} are the rows {@code where} keeps, with {@code keyColumns} and the columns of {@code metrics}. */
    private boolean keptRowsHold(List<String> keyColumns, String where, List<WalkedMetric> metrics) {
        return keptRows != null
            && readsTable(plan)
            && where.equals(plan.query().where())
            && keptRows.hold(keyColumns)
            && keptRows.hold(metrics.stream().map(WalkedMetric::column).toList());
    }

    /**
     * The rows a query keeps of one small table, read once for the search's
     * match count and every aggregation over them: the names of the columns
     * read, every column of the table, each row's values, and about how much
     * heap they take.
     */
    record KeptRows(Set<String> read, Set<String> table, List<Map<String, Object>> rows, long bytes) {
        /** Whether the rows give every value of {@code names}: a column the table does not have holds none, but every table has the id's. */
        boolean hold(Collection<String> names) {
            return rows.isEmpty()
                || names.stream().allMatch(n -> read.contains(n) || !n.equals(InfinoQueryTranslator.OSID) && !table.contains(n));
        }
    }

    /** How many rows {@code plan}'s query keeps, where the table's statistics alone tell: none, or every row. Null otherwise. */
    static Long countFromStatistics(Plan plan) {
        if (plan.query().where().equals(InfinoQueryTranslator.ALL)) {
            return countWithNoStatement(plan);
        }
        return asksTable(plan) && !InfinoNative.mayMatch(plan.table(), plan.query().where()) ? 0L : null;
    }

    /** How many rows {@code plan}'s query keeps, where the engine counts them from an index with no statement; null otherwise. */
    static Long countWithNoStatement(Plan plan) {
        return asksTable(plan) ? InfinoNative.countFromIndex(plan.table(), plan.query().where()) : null;
    }

    /** Whether the engine may answer for {@code plan}'s query from what it keeps of the table: a condition on columns alone. */
    static boolean asksTable(Plan plan) {
        return readsTable(plan) && !InfinoNative.hosted() && !InfinoQueryTranslator.readsTextIndex(plan.query().where());
    }

    /**
     * The rows {@code plan}'s query keeps, with the columns {@code builders}
     * read, in the place of a statement that counts them. Null, for the count,
     * where none of {@code perIndex} has groups computed from this index's
     * rows, nor {@code overAll} says one over every index is computed from
     * them, and where {@link #walkedRows} leaves them unread.
     */
    static KeptRows countedByReading(
        InfinoRowReads searched,
        InfinoRowReads perIndex,
        boolean overAll,
        Plan plan,
        InfinoRowMemory memory
    ) {
        if (!readsTable(plan) || searched.columns(plan).isEmpty() || !(overAll || perIndex.any(plan, false))) {
            return null;
        }
        return rowReader(searched, plan, memory).readKept();
    }

    /**
     * The rows {@link #countedByReading} gives, in the order of {@code plan}'s
     * page and with the columns its hits are chosen by: one read in the place
     * of the page's own and the aggregations'. Only for a table of at most
     * {@code fetch} rows, all of which the page may read anyway. Null, too,
     * for a page the plain table's columns do not sort alone.
     */
    static KeptRows readInPageOrder(
        InfinoRowReads searched,
        InfinoRowReads perIndex,
        boolean overAll,
        Plan plan,
        InfinoRowMemory memory,
        int fetch
    ) {
        if (!InfinoSearch.sortsByColumns(plan)
            || plan.postWhere() != null
            || !readsTable(plan)
            || searched.columns(plan).isEmpty()
            || !(overAll || perIndex.any(plan, false))) {
            return null;
        }
        InfinoAggregationProcessor reader = rowReader(searched, plan, memory);
        reader.pageSorts = plan.sorts();
        reader.mostRows = Math.min(fetch, MAX_WALKED_ROWS);
        return reader.readKept();
    }

    static boolean isMetric(AggregationBuilder b) {
        return b.bucketCardinality() == AggregationBuilder.BucketCardinality.NONE;
    }

    /** Forgets how large the rows of {@code table} were, once it is dropped: a table built again by that name may hold other rows. */
    static void forgetTable(String table) {
        WIDE_ALONE.invalidate(table);
        forget(WIDE_COLUMNS, key -> key.startsWith(table + "\u0000"));
        forget(WIDE_PAGES, key -> key.table().equals(table));
        forget(ROWS_READ, key -> key.table().equals(table));
        forget(KEPT_TOO_MUCH, key -> key.page().table().equals(table));
        forget(TRIED_IN_VAIN, key -> key.page().table().equals(table));
        forget(COUNTS_FIRST, key -> key.page().table().equals(table));
    }

    private static <K> void forget(Cache<K, ?> remembered, Predicate<K> of) {
        remembered.keysSnapshot().stream().filter(of).forEach(remembered::invalidate);
    }

    /**
     * Whether a search that differs from this one in its values alone lately read more rows than one search may
     * keep, so this one counts them first.
     */
    static boolean countsFirst(InfinoRowReads searched, Plan plan) {
        return COUNTS_FIRST.get(shapeKey(searched, plan)) != null;
    }

    /** Makes {@link #countsFirst} true for searches like this one; {@code plan} is that of the first table read. */
    static void rememberCountsFirst(InfinoRowReads searched, Plan plan) {
        COUNTS_FIRST.put(shapeKey(searched, plan), Boolean.TRUE);
    }

    /** What {@code plan}'s query reads of its table, with the condition's values left out. */
    private static ReadKey shapeKey(InfinoRowReads searched, Plan plan) {
        return new ReadKey(new PageKey(plan.table(), searched.columns(plan)), LITERAL.matcher(plan.query().where()).replaceAll("?").hashCode());
    }

    /** Whether the rows of tables that hold {@code counts} of them (null: not known) may be kept together ({@link #shardRowsWith}). */
    static boolean mayKeep(List<Long> counts) {
        long total = 0;
        for (Long rows : counts) {
            total += rows == null ? 0 : rows;
            if (total > MAX_KEPT_ROWS || rows != null && rows > MAX_WALKED_ROWS) {
                return false;
            }
        }
        return true;
    }

    /** Whether this search recently read more rows than one search may keep. */
    static boolean keptTooMuch(InfinoRowReads searched, Plan plan) {
        return KEPT_TOO_MUCH.get(keptKey(searched, plan)) != null;
    }

    /** Makes {@link #keptTooMuch} true for this search. */
    static void rememberKeptTooMuch(InfinoRowReads searched, Plan plan) {
        KEPT_TOO_MUCH.put(keptKey(searched, plan), Boolean.TRUE);
    }

    private static ReadKey keptKey(InfinoRowReads searched, Plan plan) {
        return new ReadKey(new PageKey(plan.table(), searched.columns(plan)), plan.query().where().hashCode());
    }

    /** A processor that only reads the rows {@code plan}'s query keeps, with the columns {@code searched} reads. */
    private static InfinoAggregationProcessor rowReader(InfinoRowReads searched, Plan plan, InfinoRowMemory memory) {
        InfinoAggregationProcessor reader = new InfinoAggregationProcessor(null);
        reader.table = plan.table();
        reader.plan = plan;
        reader.searched = searched;
        reader.memory = memory;
        return reader;
    }

    /** The rows the plan's query keeps; null where {@link #walkedRows} leaves them unread. */
    private KeptRows readKept() {
        return walkedRows(List.of(), plan.query().where(), List.of()) == null ? null : keptRows;
    }

    /**
     * Whether every one of {@link #shardsFrom}'s tables has its rows in
     * {@link #shardKeptRows} with the columns {@code read}, reading those not
     * read yet: one read a table in the place of a union that plans every
     * table's branch. None is read unless all can be, and may be kept
     * together as far as is known before reading them.
     */
    private boolean keepsShardRows(Set<String> read) {
        if (shardKeptRows == null || shardRows == null) {
            return false;
        }
        List<KeptRows> all = shardRowsWith(read);
        if (all == null) {
            // No later aggregation tries again.
            releaseShardRows();
            return false;
        }
        for (int i = 0; i < all.size(); i++) {
            KeptRows had = shardKeptRows.set(i, all.get(i));
            if (had != all.get(i)) {
                memory.release(Collections.singletonList(had));
            }
        }
        return true;
    }

    /** Drops {@link #shardKeptRows}, from the caller's list too, and gives back their memory. */
    private void releaseShardRows() {
        memory.release(shardKeptRows);
        Collections.fill(shardKeptRows, null);
        shardKeptRows = null;
    }

    /** {@link #shardKeptRows} with the missing tables read, each with the columns {@code read}; null unless all of them can be kept. */
    private List<KeptRows> shardRowsWith(Set<String> read) {
        if (shardPlans.stream().anyMatch(p -> keptTooMuch(searched, p))) {
            return null;
        }
        long total = 0;
        long least = 0;
        List<Integer> unread = new ArrayList<>();
        List<InfinoAggregationProcessor> readers = new ArrayList<>();
        List<Long> reserves = new ArrayList<>();
        List<KeptRows> all = new ArrayList<>(shardKeptRows);
        for (int i = 0; i < all.size(); i++) {
            long rows = shardRows.get(i);
            total += rows;
            if (rows > MAX_WALKED_ROWS || total > MAX_KEPT_ROWS) {
                return null;
            }
            if (rows == 0) {
                all.set(i, NO_ROWS);
            } else if (all.get(i) == null || !all.get(i).hold(read)) {
                Plan p = shardPlans.get(i);
                InfinoAggregationProcessor reader = rowReader(searched, p, memory);
                reader.matched = rows;
                Set<String> columns = reader.keptColumns(Set.of());
                if (!readsTable(p) || anyWide(p.table(), read) || wide(p.table(), columns)) {
                    return null;
                }
                unread.add(i);
                readers.add(reader);
                long fixed = InfinoRowMemory.bytesOf(rows, columns.size());
                RowsRead before = ROWS_READ.get(new PageKey(p.table(), columns));
                // Capped at the bytes seen, so a few long rows do not rule out reading many short ones.
                least += before == null ? fixed : Math.min(before.bytesOf(rows), before.bytes());
                long most = oneSize(columns, p) ? fixed : fixed + MAX_WALKED_BYTES;
                reserves.add(before == null ? most : Math.min(before.bytesOf(rows), most));
            }
        }
        if (!memory.reserve(least, false)) {
            return null;
        }
        // Each read below reserves its own.
        memory.settle(-least);
        if (InfinoSearch.eachIndex(readers, reader -> reader.mayWalk(reader.plan.query().where())).contains(false)) {
            return null;
        }
        // Reads as many tables at once as fit at their largest expected size, and always at least one.
        int next = 0;
        while (next < readers.size()) {
            int from = next;
            long reserved = reserves.get(next++);
            memory.reserve(reserved, true);
            while (next < readers.size() && memory.reserve(reserves.get(next), false)) {
                reserved += reserves.get(next++);
            }
            List<KeptRows> now = InfinoSearch.eachIndex(readers.subList(from, next), InfinoAggregationProcessor::readKept);
            long taken = 0;
            boolean held = true;
            for (int i = 0; i < now.size(); i++) {
                KeptRows rows = now.get(i);
                all.set(unread.get(from + i), rows);
                taken += rows == null ? 0 : rows.bytes();
                held &= rows != null && rows.hold(read);
            }
            boolean within = memory.settle(taken - reserved);
            if (!within) {
                shardPlans.forEach(p -> rememberKeptTooMuch(searched, p));
            }
            if (!within || !held) {
                memory.release(unread.subList(0, next).stream().map(all::get).toList());
                return null;
            }
        }
        return all;
    }

    /** Whether each of {@code columns} holds one number, boolean or date per row, so the row count alone gives their size. */
    private static boolean oneSize(Set<String> columns, Plan plan) {
        Set<String> sized = new HashSet<>();
        for (Column c : plan.cols().values()) {
            if (!c.isList() && ONE_SIZE_TYPES.contains(InfinoScriptTranslator.typeOf(c))) {
                sized.add(c.name());
            }
        }
        return sized.containsAll(columns);
    }

    private static final Set<SqlType> ONE_SIZE_TYPES = Set.of(SqlType.INT, SqlType.FLOAT, SqlType.BOOL, SqlType.DATE);

    /** Whether {@code plan}'s query is a condition on its plain table's columns, with no text clause. */
    private static boolean readsTable(Plan plan) {
        Translation q = plan.query();
        return q.principal() == null && q.from().equals(InfinoQueryTranslator.quoteIdent(plan.table()));
    }

    /**
     * Whether {@code b} and every level under it may be computed from rows,
     * adding to {@code columns} what the levels that may be read. It only chooses the columns read together: {@link #walkedTerms},
     * {@link #walkedNestedTerms}, {@link #walkedHistogram} and
     * {@link #walkedMetrics} each decide for themselves whether to read rows.
     */
    static boolean rowComputed(AggregationBuilder b, Plan plan, Set<String> columns) {
        if (!(b instanceof ValuesSourceAggregationBuilder<?> v) || v.script() != null || v.field() == null) {
            return false;
        }
        boolean terms = b instanceof TermsAggregationBuilder;
        if (v.missing() != null && !terms) {
            return false;
        }
        boolean dates = b instanceof DateHistogramAggregationBuilder;
        boolean histogram = dates || b instanceof HistogramAggregationBuilder;
        MetricKind kind = ROW_COMPUTED_METRICS.get(b.getType());
        if (!terms && !histogram && kind == null) {
            return false;
        }
        List<AggregationBuilder> metrics = new ArrayList<>();
        List<AggregationBuilder> levels = new ArrayList<>();
        for (AggregationBuilder sub : b.getSubAggregations()) {
            (isMetric(sub) ? metrics : levels).add(sub);
        }
        Set<String> key = new LinkedHashSet<>();
        Column c = InfinoSearch.columnFor(plan.cols(), v.field());
        // A field this table does not have reads none of its columns; another index may have it.
        if (c != null) {
            Column list = c.isList() ? c : InfinoQueryTranslator.listOf(plan.cols(), c);
            SqlType type = InfinoScriptTranslator.typeOf(c);
            boolean typed;
            if (terms) {
                typed = (type == SqlType.INT || type == SqlType.STRING || type == SqlType.BOOL)
                    && (list == null || v.missing() == null);
            } else {
                typed = list == null && (histogram ? type == SqlType.DATE || type == SqlType.INT && !dates : rowComputed(kind, type, heldInMillis(c)));
            }
            if (!typed || c.masked()) {
                return false;
            }
            key.add(c.name());
            if (list != null) {
                key.add(list.name());
            }
        }
        Set<String> own = new LinkedHashSet<>(key);
        boolean grouped = !terms && !histogram
            || b instanceof TermsAggregationBuilder t && t.minDocCount() <= 1
            || b instanceof DateHistogramAggregationBuilder d && d.hardBounds() == null
            || b instanceof HistogramAggregationBuilder h && Grouped.hardBounds(h) == null;
        for (AggregationBuilder metric : metrics) {
            grouped = grouped && rowComputed(metric, plan, own);
        }
        if (grouped) {
            columns.addAll(own);
        }
        if (levels.isEmpty()) {
            return grouped;
        }
        // Sibling levels run a statement per parent bucket, which the query's rows do not answer.
        Set<String> below = new LinkedHashSet<>();
        boolean all = (terms || histogram) && levels.size() == 1 && rowComputed(levels.get(0), plan, below);
        if (!below.isEmpty()) {
            // Even when a statement picks the buckets here, the level below can be computed from the rows.
            columns.addAll(key);
            columns.addAll(below);
        }
        return grouped && all;
    }

    /** The metric types {@link #walkedMetrics} computes. */
    static final Map<String, MetricKind> ROW_COMPUTED_METRICS = Map.of(
        "sum",
        MetricKind.SUM,
        "avg",
        MetricKind.AVG,
        "min",
        MetricKind.MIN,
        "max",
        MetricKind.MAX,
        "stats",
        MetricKind.STATS,
        "value_count",
        MetricKind.VALUE_COUNT,
        "cardinality",
        MetricKind.CARDINALITY
    );

    /** Whether the table is known to hold {@code c}'s dates in milliseconds. */
    static boolean heldInMillis(Column c) {
        return c.readAs() != null && c.readAs().inMillis();
    }

    /** Whether a metric of {@code kind} over a column of {@code type}, dates known to be {@code inMillis} or not, is computed from rows as a statement computes it. */
    private static boolean rowComputed(MetricKind kind, SqlType type, boolean inMillis) {
        return switch (kind) {
            // A sum rounds a finer date before 1970 down in a statement, and up from the rows read.
            case SUM, AVG, MIN, MAX, STATS -> type == SqlType.INT || type == SqlType.DATE && inMillis;
            // A string would be read whole only to be counted.
            case VALUE_COUNT -> type != SqlType.STRING;
            case CARDINALITY -> type == SqlType.INT || type == SqlType.STRING || type == SqlType.BOOL;
            default -> false;
        };
    }

    /**
     * The {@code keyColumns} and the columns of {@code metrics} of every row
     * of the table {@code where} keeps. Null where reading the rows
     * costs more than grouping them in the engine: a table that is hosted or
     * attached, more than {@link #MAX_WALKED_ROWS} rows kept or, uncounted, in
     * the table, columns too long to read whole ({@link #page}), or a
     * condition with a text match or a subquery.
     */
    private List<Map<String, Object>> walkedRows(List<String> keyColumns, String where, List<WalkedMetric> metrics) {
        if (keptRowsHold(keyColumns, where, metrics)) {
            return keptRows.rows();
        }
        if (!mayWalk(where)) {
            return null;
        }
        Set<String> columns = new LinkedHashSet<>(keyColumns);
        metrics.forEach(m -> columns.add(m.column()));
        // The query's own rows are kept, with every column the search's other aggregations may compute from.
        if (readsTable(plan) && where.equals(plan.query().where())) {
            Set<String> kept = keptColumns(columns);
            KeptRows page = page(kept, where);
            if (page != null) {
                if (keptRows != null) {
                    memory.charge(-keptRows.bytes());
                }
                keptRows = page;
                return page.rows();
            }
            // Too long together, the level's own columns may still not be.
            if (columns.isEmpty() || columns.equals(kept)) {
                return null;
            }
        }
        releaseLevelRows();
        KeptRows page = page(columns, where);
        if (page == null) {
            return null;
        }
        levelBytes = page.bytes();
        return page.rows();
    }

    private void releaseLevelRows() {
        memory.charge(-levelBytes);
        levelBytes = 0;
    }

    /** The columns read with {@code columns} for the search's other aggregations too: the id's where none reads one. */
    private Set<String> keptColumns(Set<String> columns) {
        Set<String> kept = new LinkedHashSet<>(columns);
        kept.addAll(searched.columns(plan));
        if (kept.isEmpty() || !pageSorts.isEmpty()) {
            kept.add(InfinoQueryTranslator.OSID);
        }
        pageSorts.forEach(s -> kept.add(s.name()));
        return kept;
    }

    /** Whether one of {@code columns} was lately too long to read even alone ({@link #page}). */
    static boolean anyWide(String table, Collection<String> columns) {
        Set<String> wide = WIDE_ALONE.get(table);
        return wide != null && columns.stream().anyMatch(wide::contains);
    }

    /** Whether a page of {@code columns}, or of one of them alone, was lately too long to read ({@link #page}). */
    private static boolean wide(String table, Set<String> columns) {
        return anyWide(table, columns) || WIDE_PAGES.get(new PageKey(table, columns)) != null;
    }

    /**
     * {@code columns} of every row of the table {@code where} keeps. Null past
     * {@link #MAX_WALKED_ROWS} rows or {@link #MAX_WALKED_BYTES} of them, which
     * long strings and long lists reach; {@link #WIDE_PAGES} then remembers
     * the columns, so the next search does not read them to find out again.
     * Null too when {@link #memory} has no room. The longest text a read may
     * return is charged before it, then corrected to what the rows take, which
     * for many short values is more.
     */
    private KeptRows page(Set<String> columns, String where) {
        if (wide(table, columns) || !memory.charge(MAX_WALKED_BYTES)) {
            return null;
        }
        long left = MAX_WALKED_BYTES;
        try {
            InfinoRow.Page page = pageRows(columns, where);
            if (page == null || page.rows().isEmpty()) {
                return page == null ? null : NO_ROWS;
            }
            // Every row is read, and a statement with no order needs no planning.
            List<Map<String, Object>> rows = pageSorts.isEmpty() ? page.rows() : InfinoSearch.inOrder(page.rows(), pageSorts);
            long bytes = page.bytes();
            if (!memory.charge(bytes - left)) {
                return null;
            }
            left = 0;
            PageKey key = new PageKey(table, columns);
            RowsRead before = ROWS_READ.get(key);
            if (before == null || before.rows() <= rows.size()) {
                ROWS_READ.put(key, new RowsRead(rows.size(), bytes));
            }
            return new KeptRows(columns, InfinoNative.names(plan.cols()), rows, bytes);
        } finally {
            memory.charge(-left);
        }
    }

    /** {@link #page}'s rows as the engine reads them. */
    private InfinoRow.Page pageRows(Set<String> columns, String where) {
        InfinoRow.Page page = InfinoNative.sqlRowsWithin(
            "SELECT " + columns.stream().map(InfinoQueryTranslator::quoteIdent).collect(Collectors.joining(", ")) + " FROM " + InfinoQueryTranslator.quoteIdent(table) + " WHERE " + where
                + " LIMIT " + (MAX_WALKED_ROWS + 1),
            MAX_WALKED_BYTES
        );
        if (page == null) {
            WIDE_PAGES.put(new PageKey(table, columns), Boolean.TRUE);
            if (columns.size() == 1) {
                Set<String> wide = new HashSet<>(columns);
                Set<String> known = WIDE_ALONE.get(table);
                wide.addAll(known == null ? Set.of() : known);
                WIDE_ALONE.put(table, wide);
            }
            return null;
        }
        // Rows added since the count can take the table past the bound, and this page then misses some.
        return page.rows().size() > MAX_WALKED_ROWS ? null : page;
    }

    /**
     * A terms level's groups, as its grouped statement over the plain table
     * gives them ({@link #levelInner}, with {@code present} its presence check
     * and without it the rows missing a key as one group keyed null),
     * computed from the rows the query keeps ({@link #walkedRows}): over a
     * small table, planning the grouped statement is most of its time.
     * Only where the computed groups are the statement's, value for value: a
     * terms level keyed by a column itself (a string, boolean, integer or ip
     * column, a missing value standing in or not, under an include/exclude or not; no script), over the plain
     * table, whose metrics {@link #walkedMetrics} computes. A field some
     * document gives several values is walked too ({@link #perValue}), only
     * where {@code present}: the groups without the check add up to the rows,
     * which such a field's do not. Null, and the statement reads the groups, for
     * any other level, when {@link #walkedRows} leaves the rows unread, or when
     * {@link #termsOfRows} cannot answer as the statement would.
     */
    private List<Map<String, Object>> walkedTerms(Grouped level, String from, String where, boolean present) {
        if (table == null || level.within != null || level.minDocCount > 1 || !from.equals(InfinoQueryTranslator.quoteIdent(table))) {
            return null;
        }
        List<WalkedMetric> metrics = walkedMetrics(level);
        WalkedKey key = walkedKey(level);
        if (metrics == null || key == null || key.listed() != null && !(present && keepsWholeDocuments(key, where))) {
            return null;
        }
        List<Map<String, Object>> rows = perValue(walkedRows(key.columns(), where, metrics), List.of(key));
        return rows == null ? null : termsOfRows(rows, key, !present, metrics);
    }

    /**
     * The groups of a terms level with no metrics over the whole table, keyed by a keyword field some
     * document gives several values: the counts of its column, from the term index, and those of its
     * lists, which a statement reads. A document with a list has no value in the column, so it counts
     * in one of the two only. Null, for the level's own statement, for any other level or column and
     * for more than {@link #MAX_GROUPS_PICKED_HERE} values.
     */
    private List<Map<String, Object>> listedValueCounts(Grouped level, String from, String where) {
        Source source = level.source;
        String list = source.multi() ? walkedField(source) : null;
        if (list == null
            || table == null
            || source.values().own() == null
            || !level.metrics.isEmpty()
            || level.filtering != null
            || !countedFromRows(level)
            || !level.keyExpr.equals(source.expr())
            || !where.equals(InfinoQueryTranslator.ALL)
            || !from.equals(InfinoQueryTranslator.quoteIdent(table))
            || MANY_GROUPS.get(Objects.hash(table, list)) != null) {
            return null;
        }
        Map<String, Object> top = InfinoNative.valueCountsTop(table, source.column(), MAX_GROUPS_PICKED_HERE);
        List<Map<String, Object>> groups = topGroups(top, source.column());
        if (groups == null) {
            return null;
        }
        List<Map<String, Object>> listed = asLong(top.get("groups")) > MAX_GROUPS_PICKED_HERE
            ? null
            : sqlRows(
                "SELECT " + source.expr() + " AS k0, COUNT(*) AS doc_count FROM (SELECT unnest(" + distinctValues(source.values().list()) + ") AS "
                    + source.expr() + " FROM " + from + ") " + VALUE_ROWS + " GROUP BY 1 LIMIT " + (MAX_GROUPS_PICKED_HERE + 1)
            );
        if (listed == null || listed.size() > MAX_GROUPS_PICKED_HERE) {
            MANY_GROUPS.put(Objects.hash(table, list), Boolean.TRUE);
            return null;
        }
        Map<Object, Long> counts = new HashMap<>();
        for (List<Map<String, Object>> part : List.of(groups, listed)) {
            for (Map<String, Object> group : part) {
                if (group.get("k0") != null) {
                    counts.merge(group.get("k0"), asLong(group.get("doc_count")), Long::sum);
                }
            }
        }
        List<Map<String, Object>> out = new ArrayList<>(counts.size());
        counts.forEach((key, count) -> out.add(Map.of("k0", key, "doc_count", count)));
        return out.size() > MAX_GROUPS_PICKED_HERE ? null : out;
    }

    /**
     * The name of the list column {@code source} keeps a document's several
     * values in, when the source is a table's field read as it is: its own
     * column and list, no script's values, range, mask or condition standing
     * in. Null for any other source.
     */
    private static String walkedField(Source source) {
        Values values = source.values();
        if (values == null
            || values.samples() != null
            || values.derived()
            || values.table() == null
            || source.masked()
            || source.onlyWhere() != null
            || (source.column() == null ? values.own() != null : !source.expr().equals(InfinoQueryTranslator.quoteIdent(source.column())))) {
            return null;
        }
        return unquoted(values.list());
    }

    /**
     * The groups of terms level {@code i} of {@code chain}, below the top,
     * under each of the parents' buckets {@code kept}, as its window
     * statement gives them: per parent, its first {@code size} groups in the
     * level's order, each with its rank ({@code rn}) and the parent's
     * {@code keyed_total}, the rows of all its groups. Computed from the rows
     * {@code where} keeps (the query and the parents' buckets), read with
     * every level's column ({@link #walkedRows}).
     * Only where every level down to this one is a terms level
     * {@link #walkedKey} gives the key of, over the plain table, and this level has
     * no minimum count above 1 or condition of its own, an order
     * {@link #sortTermsOf} reads, and metrics {@link #walkedMetrics} computes.
     * Null, for the window statement, for any other level, when
     * {@link #walkedRows} leaves the rows unread, or when {@link #nestedTermsOfRows}
     * cannot answer as the statement would.
     */
    private List<Map<String, Object>> walkedNestedTerms(
        List<Grouped> chain,
        int i,
        String from,
        String where,
        Supplier<String> restriction,
        List<List<Object>> kept
    ) {
        Grouped level = chain.get(i);
        if (table == null || kept == null || !from.equals(InfinoQueryTranslator.quoteIdent(table)) || !countedFromRows(level)) {
            return null;
        }
        List<WalkedKey> keys = walkedKeys(chain.subList(0, i + 1));
        if (keys == null) {
            return null;
        }
        List<WalkedMetric> metrics = walkedMetrics(level);
        if (metrics == null) {
            return null;
        }
        List<Map<String, Object>> rows = perValue(rowsUnderKept(columnsOf(keys), keys, where, restriction, metrics), keys);
        return rows == null ? null : nestedTermsOfRows(rows, keys, kept, metrics, sortTermsOf(level.orderTemplate, level.metrics), level.keyKind, level.size);
    }

    /**
     * {@link #walkedRows} for a level under the parents' buckets {@code restriction} keeps. Rows read already are not read
     * again for those buckets: the caller leaves out the rows under no kept one. A restriction on a field some document gives
     * several values is about each value, not the document, so then the query's own rows are read. Null too for a
     * condition of that kind in {@code where} ({@link #keepsWholeDocuments}).
     */
    private List<Map<String, Object>> rowsUnderKept(
        List<String> columns,
        List<WalkedKey> keys,
        String where,
        Supplier<String> restriction,
        List<WalkedMetric> metrics
    ) {
        if (!keys.stream().allMatch(key -> keepsWholeDocuments(key, where))) {
            return null;
        }
        boolean whole = keptRowsHold(columns, where, metrics) || keys.stream().anyMatch(key -> key.listed() != null);
        return walkedRows(columns, whole ? where : where + restriction.get(), metrics);
    }

    /**
     * Whether {@code where} keeps or leaves whole documents as far as {@code key} goes: it is the query's own, or names
     * neither column of a key read from a document's several values. A level's condition on such a field is about each value.
     */
    private boolean keepsWholeDocuments(WalkedKey key, String where) {
        return key.listed() == null
            || where.equals(plan.query().where())
            || Stream.concat(Stream.of(key.column()), key.columns().stream().map(InfinoQueryTranslator::quoteIdent)).noneMatch(where::contains);
    }

    /**
     * Whether a terms level's groups are its rows' alone: no condition of its own but its include/exclude, no minimum count, and
     * an order read here ({@link #sortTermsOf}).
     */
    private static boolean countedFromRows(Grouped level) {
        return level.within == null && level.minDocCount <= 1 && sortTermsOf(level.orderTemplate, level.metrics) != null;
    }

    /**
     * A level's key as a row gives it: its value of {@code column}, or {@code standIn} where it has none
     * (null when nothing stands in). With {@code bucketOf}, a histogram's: the bucket of the value,
     * {@link #UNSERVED_KEY} for one the statement must group. With {@code listed}, a field's some document
     * gives several values: a row of {@link #perValue} then holds one of them as {@code column}, a name no
     * table's column has. With {@code keeps}, null for a value it drops.
     */
    record WalkedKey(String column, Object standIn, LongFunction<Object> bucketOf, Listed listed, Predicate<Object> keeps) {
        WalkedKey(String column, Object standIn) {
            this(column, standIn, null, null, null);
        }

        WalkedKey(String column, Object standIn, LongFunction<Object> bucketOf) {
            this(column, standIn, bucketOf, null, null);
        }

        Object of(Map<String, Object> row) {
            Object value = row.get(column);
            if (value == null) {
                value = standIn;
            }
            if (value == null || keeps != null && !keeps.test(value)) {
                return null;
            }
            if (bucketOf == null) {
                return value;
            }
            return value instanceof Integer || value instanceof Long ? bucketOf.apply(((Number) value).longValue()) : UNSERVED_KEY;
        }

        /** The table's columns the key is read from. */
        List<String> columns() {
            return listed == null ? List.of(column) : listed.own() == null ? List.of(listed.list()) : List.of(listed.own(), listed.list());
        }
    }

    /** How a row gives {@code source}'s value: its column's own, one a missing value stands in for, or none where an include/exclude drops it; null for any other source. */
    private static WalkedKey walkedKey(Source source) {
        return plainColumn(source) ? new WalkedKey(source.column(), null) : source.rowKey();
    }

    /** Where a table keeps a document's values of one field: its one value in {@code own} (null for a field with no such column), or several in {@code list}. */
    record Listed(String own, String list) {
        /** Every value {@code row}'s document has, one it repeats only once; null when the list is not one. */
        Set<Object> of(Map<String, Object> row) {
            Set<Object> values = new LinkedHashSet<>();
            Object several = row.get(list);
            if (several instanceof Collection<?> each) {
                values.addAll(each);
            } else if (several != null) {
                return null;
            } else if (own != null) {
                values.add(row.get(own));
            }
            values.remove(null);
            return values;
        }
    }

    /** {@code row} with {@code value} as one more column, {@code column}. */
    private static final class ValueRow extends AbstractMap<String, Object> {
        private final Map<String, Object> row;
        private final String column;
        private final Object value;

        ValueRow(Map<String, Object> row, String column, Object value) {
            this.row = row;
            this.column = column;
            this.value = value;
        }

        @Override
        public Object get(Object name) {
            return column.equals(name) ? value : row.get(name);
        }

        @Override
        public Set<Entry<String, Object>> entrySet() {
            Map<String, Object> all = new HashMap<>(row);
            all.put(column, value);
            return all.entrySet();
        }
    }

    /**
     * {@code rows} as levels keyed by {@code keys} count them: over a field some document gives several values, the
     * document once for each value the level keeps, so it counts in each of those buckets and in the levels under them,
     * and not at all when the level keeps none. {@code rows} itself when no key is of such a field. Null when it is,
     * when a list is not one, or past {@link #MAX_KEPT_ROWS} rows.
     */
    static List<Map<String, Object>> perValue(List<Map<String, Object>> rows, List<WalkedKey> keys) {
        for (WalkedKey key : keys) {
            if (rows == null || key.listed() == null) {
                continue;
            }
            List<Map<String, Object>> each = new ArrayList<>(rows.size());
            for (Map<String, Object> row : rows) {
                Set<Object> values = key.listed().of(row);
                if (values == null) {
                    return null;
                }
                for (Object value : values) {
                    if (key.keeps() == null || key.keeps().test(value)) {
                        each.add(new ValueRow(row, key.column(), value));
                    }
                }
                if (each.size() > MAX_KEPT_ROWS) {
                    return null;
                }
            }
            rows = each;
        }
        return rows;
    }

    /**
     * How a row gives the key of terms level {@code level}: a column's value ({@link #WALKED_TERMS_KEYS}), its own or one a
     * missing value stands in for, or each of a field's several, less the keys its include/exclude drops. Null for any other key.
     */
    private static WalkedKey walkedKey(Grouped level) {
        Source source = level.source;
        if (!level.terms || !WALKED_TERMS_KEYS.contains(level.keyKind)) {
            return null;
        }
        if (!source.multi()) {
            return level.keyExpr.equals(source.expr()) ? walkedKey(source) : null;
        }
        Predicate<Object> keeps = level.filtering == null ? null : level.filtering.filter().keeps();
        boolean itself = level.filtering == null ? level.keyExpr.equals(source.expr()) : keeps != null;
        Listed listed = itself ? listedValues(source) : null;
        // Quoted, the name is no column's, and a field read by two levels has one for each (Source#above).
        return listed == null ? null : new WalkedKey(source.expr(), null, null, listed, keeps);
    }

    /** Where the table keeps the several values of {@code source}, a field read as it is; null for a script's values, a range's, or ones under a mask or condition. */
    private static Listed listedValues(Source source) {
        Values values = source.values();
        if (values.samples() != null || values.derived() || source.masked() || source.onlyWhere() != null) {
            return null;
        }
        String list = unquoted(values.list());
        String own = values.own() == null ? null : unquoted(values.own());
        return list == null || values.own() != null && own == null ? null : new Listed(own, list);
    }

    /** The name the quoted identifier {@code ident} is; null for any other expression. */
    private static String unquoted(String ident) {
        boolean quoted = ident.length() > 1 && ident.startsWith("\"") && ident.endsWith("\"");
        return quoted ? ident.substring(1, ident.length() - 1).replace("\"\"", "\"") : null;
    }

    /** The key of each of {@code levels}, when every one is a terms level {@link #walkedKey} reads or a {@link #plainHistogram}; null otherwise. */
    private static List<WalkedKey> walkedKeys(List<Grouped> levels) {
        List<WalkedKey> keys = new ArrayList<>(levels.size());
        for (Grouped g : levels) {
            WalkedKey key = plainHistogram(g) ? new WalkedKey(g.source.column(), null, bucketOf(g)) : walkedKey(g);
            if (key == null) {
                return null;
            }
            keys.add(key);
        }
        return keys;
    }

    private static List<String> columnsOf(List<WalkedKey> keys) {
        return keys.stream().flatMap(key -> key.columns().stream()).toList();
    }

    /**
     * The groups of every level of {@code chain} over several tables' rows
     * read as one ({@link #shardsFrom}), as {@link #evalChain}'s statements
     * give them, computed from the rows the search read of each table
     * ({@link #shardKeptRows}). Null, for the statements, when they were not
     * read or lack a column, or when a level is neither one
     * {@link #walkedNestedTerms} computes nor, under all the others, a
     * {@link #plainHistogram}. {@code counts} takes each level's
     * {@link ParentCounts}, some when the answer is null too.
     */
    private List<List<Map<String, Object>>> walkedOverShards(List<Grouped> chain, String from, String where, List<ParentCounts> counts) {
        if (shardKeptRows == null || !from.equals(shardsFrom) || !where.equals(InfinoQueryTranslator.ALL)) {
            return null;
        }
        Grouped last = chain.get(chain.size() - 1);
        boolean histogram = plainHistogram(last);
        List<Grouped> terms = histogram ? chain.subList(0, chain.size() - 1) : chain;
        List<WalkedKey> keys = walkedKeys(terms);
        if (keys == null) {
            return null;
        }
        List<WalkedLevel> levels = new ArrayList<>(terms.size());
        Set<String> read = new HashSet<>(columnsOf(keys));
        for (Grouped level : terms) {
            List<WalkedMetric> metrics = walkedMetrics(level);
            boolean zeroCounts = level.builder instanceof TermsAggregationBuilder t && t.minDocCount() == 0;
            if (metrics == null || zeroCounts || !level.hits.isEmpty() || level.minDocCount > 1 || level.terms && !countedFromRows(level)) {
                return null;
            }
            metrics.forEach(m -> read.add(m.column()));
            // A shard sends every bucket of a histogram, in key order.
            levels.add(
                level.terms
                    ? new WalkedLevel(metrics, sortTermsOf(level.orderTemplate, level.metrics), level.keyKind, level.size)
                    : new WalkedLevel(metrics, List.of(COUNT_AND_KEY_TERMS.get("{key} ASC")), KeyKind.LONG, Integer.MAX_VALUE)
            );
        }
        List<WalkedMetric> metrics = histogram ? walkedMetrics(last) : List.of();
        if (metrics == null) {
            return null;
        }
        if (histogram) {
            read.add(last.source.column());
            metrics.forEach(m -> read.add(m.column()));
        }
        if (!keepsShardRows(read)) {
            return null;
        }
        List<List<Map<String, Object>>> shards = new ArrayList<>();
        shardKeptRows.forEach(kept -> shards.add(kept.rows()));
        List<List<Map<String, Object>>> groups = termsOverShards(shards, keys, levels, counts);
        if (groups == null || !histogram) {
            return groups;
        }
        // A shard sends every bucket of a histogram, so the rows left of all the tables are grouped together.
        List<List<Object>> kept = terms.isEmpty() ? List.of(List.of()) : keyTuples(groups.get(groups.size() - 1), groups.size() - 1);
        if (kept.isEmpty()) {
            return groups;
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        shards.forEach(rows::addAll);
        List<Map<String, Object>> buckets = nestedHistogramOfRows(rows, keys, kept, last, metrics);
        if (buckets == null) {
            return null;
        }
        groups.add(buckets);
        counts.add(new ParentCounts(Map.of(), Map.of()));
        return groups;
    }

    /**
     * The figures of {@code metrics} over every row of {@code from}, as one
     * statement's row gives them, computed from the rows of one table
     * ({@link #walkedRows}), or from the values ({@link #distinctOfValues}) or
     * the rows of each of several. Null when neither gives them.
     */
    private Map<String, Object> walkedFigures(List<Metric> metrics, String from, String where) {
        List<WalkedMetric> walked = walkedMetrics(metrics);
        if (shardsFrom != null) {
            boolean ofShards = walked != null && from.equals(shardsFrom) && where.equals(InfinoQueryTranslator.ALL);
            Map<String, Object> figures = ofShards && shardKeptRows != null ? figuresOfShards(walked) : null;
            if (figures == null && ofShards) {
                figures = distinctOfValues(metrics);
            }
            if (figures == null && ofShards && keepsShardRows(walked.stream().map(WalkedMetric::column).collect(Collectors.toSet()))) {
                figures = figuresOfShards(walked);
            }
            if (figures == null && shardKeptRows != null) {
                // Top-level metrics are evaluated last, so nothing else reads these rows.
                releaseShardRows();
            }
            return figures;
        }
        // Uncounted, the statement counts the rows too.
        if (walked == null || table == null || matched == null || !from.equals(InfinoQueryTranslator.quoteIdent(table))) {
            return null;
        }
        // Of a larger table, one row of figures costs less than the rows kept, unless they are read already.
        if (!keptRowsHold(List.of(), where, walked) && !(mayWalk(where) && smallTable())) {
            return null;
        }
        List<Map<String, Object>> rows = walkedRows(List.of(), where, walked);
        return rows == null ? null : figuresOfRows(rows, walked);
    }

    /**
     * The distinct counts {@code metrics} are, over several tables read whole: each table's own values
     * ({@link #valuesOf}) put together, in the place of a union that reads every row. Null
     * for any other metric, a query that filters a table, or a table with more than
     * {@link #MAX_GROUPS_PICKED_HERE} values, which {@link #MANY_GROUPS} then remembers.
     */
    private Map<String, Object> distinctOfValues(List<Metric> metrics) {
        boolean whole = shardPlans.stream().allMatch(p -> readsTable(p) && p.query().where().equals(InfinoQueryTranslator.ALL));
        if (!whole || !metrics.stream().allMatch(m -> m.kind == MetricKind.CARDINALITY)) {
            return null;
        }
        Map<String, Object> row = new HashMap<>();
        for (Metric m : metrics) {
            String column = m.source.column();
            List<Plan> having = shardPlans.stream().filter(p -> p.cols().containsKey(InfinoQueryTranslator.keyOf(column))).toList();
            SqlType type = m.source.type();
            if (having.stream().anyMatch(p -> MANY_GROUPS.get(Objects.hash(p.table(), column)) != null)) {
                return null;
            }
            Set<Object> distinct = new HashSet<>();
            for (List<Object> values : InfinoSearch.eachIndex(having, p -> valuesOf(p.table(), column, type))) {
                if (values == null) {
                    return null;
                }
                distinct.addAll(values);
            }
            row.put(m.alias + "_d", distinct.size());
        }
        return row;
    }

    /**
     * Every value of a column of {@code type}: a keyword one's from its term index, any other's from the table's
     * statistics or, where those are not exact, a grouped count. Null for a keyword column with no such index, and for
     * more values than are read across.
     */
    private static List<Object> valuesOf(String table, String column, SqlType type) {
        List<Map<String, Object>> groups;
        boolean many;
        if (type == SqlType.STRING) {
            Map<String, Object> top = InfinoNative.valueCountsTop(table, column, MAX_GROUPS_PICKED_HERE);
            groups = topGroups(top, column);
            many = groups != null && asLong(top.get("groups")) > groups.size();
        } else {
            // One more for the rows without a value.
            groups = topGroups(Collections.singletonMap("rows", InfinoNative.valueCounts(table, column, MAX_GROUPS_PICKED_HERE + 1)), column);
            many = groups == null;
        }
        if (many) {
            MANY_GROUPS.put(Objects.hash(table, column), Boolean.TRUE);
        }
        return many || groups == null ? null : groups.stream().map(group -> group.get("k0")).filter(Objects::nonNull).toList();
    }

    /** {@link #walkedFigures} over {@link #shardKeptRows}; null when a table's rows were not read, or lack a column. */
    private Map<String, Object> figuresOfShards(List<WalkedMetric> metrics) {
        List<String> columns = metrics.stream().map(WalkedMetric::column).toList();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 0; i < shardKeptRows.size(); i++) {
            KeptRows t = shardKeptRows.get(i);
            if (t == null && shardRows != null && shardRows.get(i) == 0) {
                continue;
            }
            if (t == null || !t.hold(columns)) {
                return null;
            }
            rows.addAll(t.rows());
        }
        return figuresOfRows(rows, metrics);
    }

    /** The figures of {@code m} over a field no table searched maps, which no row changes; null for any other metric. */
    private static Map<String, Object> figuresOfNoValue(Metric m) {
        if (m.source == null || !m.source.unmappedField() || !ROW_COMPUTED_METRICS.containsValue(m.kind)) {
            return null;
        }
        return figuresOfRows(List.of(), List.of(new WalkedMetric(m.kind, m.alias, m.source.column())));
    }

    /** The figures of {@code metrics} over {@code rows} as one group, of no row too; null where {@link #groupsOfRows} is. */
    static Map<String, Object> figuresOfRows(List<Map<String, Object>> rows, List<WalkedMetric> metrics) {
        if (rows.isEmpty()) {
            return groupRow(null, WalkedGroup.empty(metrics), metrics);
        }
        List<Map<String, Object>> one = groupsOfRows(rows, row -> null, true, HashMap::new, metrics, 0);
        return one == null ? null : one.get(0);
    }

    /** How {@link #termsOverShards} counts one level: its metrics, its order over keys of its kind, and how many groups it keeps. */
    record WalkedLevel(List<WalkedMetric> metrics, List<SortTerm> order, KeyKind keyKind, int size) {}

    /**
     * The groups of nested terms {@code levels}, keyed by {@code keys}, over
     * the rows of several {@code shards}. As a stock shard does before the
     * reduce, each shard keeps a level's first {@code size} groups under each
     * parent; the rows of the others count in {@code keyed_total} and in no
     * group of the level or below it, and leave {@code shards}, which is
     * changed. Null when {@link #termsOfRows} cannot
     * answer as the statement would.
     */
    static List<List<Map<String, Object>>> termsOverShards(
        List<List<Map<String, Object>>> shards,
        List<WalkedKey> keys,
        List<WalkedLevel> levels,
        List<ParentCounts> counts
    ) {
        List<List<Map<String, Object>>> out = new ArrayList<>();
        List<List<Object>> kept = List.of(List.of());
        for (int i = 0; i < levels.size() && !kept.isEmpty(); i++) {
            WalkedLevel level = levels.get(i);
            WalkedKey own = keys.get(i);
            if (own.listed() != null) {
                List<List<Map<String, Object>>> each = InfinoSearch.eachIndex(shards, rows -> perValue(rows, List.of(own)));
                if (each.contains(null) || each.stream().mapToLong(List::size).sum() > MAX_KEPT_ROWS) {
                    return null;
                }
                Collections.copy(shards, each);
            }
            Map<List<String>, Long> dropped = new HashMap<>();
            Map<List<String>, Long> errors = new HashMap<>();
            // A shard holds at most one group a row, so one with fewer rows than the level keeps sends every group.
            List<Integer> large = IntStream.range(0, shards.size()).filter(s -> shards.get(s).size() >= level.size()).boxed().toList();
            List<WalkedKey> down = keys.subList(0, i + 1);
            List<List<Object>> parents = kept;
            List<ShardRows> cut = InfinoSearch.eachIndex(large, s -> withoutDroppedGroups(shards.get(s), down, parents, level));
            for (int c = 0; c < cut.size(); c++) {
                ShardRows left = cut.get(c);
                if (left == null) {
                    return null;
                }
                shards.set(large.get(c), left.rows());
                left.dropped().forEach((parent, count) -> dropped.merge(parent, count, Long::sum));
                left.errors().forEach((parent, count) -> errors.merge(parent, count, Long::sum));
            }
            List<Map<String, Object>> rows = new ArrayList<>();
            shards.forEach(rows::addAll);
            List<Map<String, Object>> groups = nestedTermsOfRows(
                rows,
                down,
                kept,
                level.metrics(),
                level.order(),
                level.keyKind(),
                level.size()
            );
            if (groups == null) {
                return null;
            }
            out.add(dropped.isEmpty() ? groups : withDroppedRows(groups, i, dropped));
            counts.add(new ParentCounts(Map.of(), errors));
            kept = keyTuples(groups, i);
        }
        return out;
    }

    /** One shard's rows in the groups it keeps, and by parent, the rows of the groups it drops and the count of the last it keeps of a full size. */
    private record ShardRows(List<Map<String, Object>> rows, Map<List<String>, Long> dropped, Map<List<String>, Long> errors) {}

    /**
     * One shard's {@code rows} less those of the groups past {@code level}'s
     * size under each of the parents {@code kept}. Rows under no kept parent
     * are left out too. Null when {@link #termsOfRows} is.
     */
    private static ShardRows withoutDroppedGroups(List<Map<String, Object>> rows, List<WalkedKey> keys, List<List<Object>> kept, WalkedLevel level) {
        Map<List<String>, Long> dropped = new HashMap<>();
        Map<List<String>, Long> errors = new HashMap<>();
        // A shard ranks its groups by its own figures: only the metrics the order reads.
        Set<String> ranked = level.order().stream().filter(term -> term.by() != null).map(term -> term.by().metric().alias).collect(Collectors.toSet());
        List<WalkedMetric> ranking = level.metrics().stream().filter(m -> ranked.contains(m.alias())).toList();
        int depth = keys.size() - 1;
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        Map<List<String>, List<Map<String, Object>>> under = rowsUnder(rows, keys.subList(0, depth), kept);
        if (under == null) {
            return null;
        }
        for (Map.Entry<List<String>, List<Map<String, Object>>> parent : under.entrySet()) {
            List<Map<String, Object>> groups = termsOfRows(parent.getValue(), keys.get(depth), false, ranking);
            if (groups == null) {
                return null;
            }
            if (groups.size() < level.size()) {
                out.addAll(parent.getValue());
                continue;
            }
            sortTerms(level.order(), level.keyKind(), "k0", groups);
            errors.merge(parent.getKey(), asLong(groups.get(level.size() - 1).get("doc_count")), Long::sum);
            Set<Object> past = new HashSet<>();
            for (Map<String, Object> group : groups.subList(level.size(), groups.size())) {
                past.add(group.get("k0"));
                dropped.merge(parent.getKey(), asLong(group.get("doc_count")), Long::sum);
            }
            for (Map<String, Object> row : parent.getValue()) {
                if (!past.contains(keys.get(depth).of(row))) {
                    out.add(row);
                }
            }
        }
        return new ShardRows(out, dropped, errors);
    }

    /** {@code rows} by which of the buckets {@code kept} each is under, keyed as {@link #tupleKey} writes it, in their order; rows under none and buckets over none left out. Null when a parent's key is {@link #UNSERVED_KEY}. */
    private static Map<List<String>, List<Map<String, Object>>> rowsUnder(
        List<Map<String, Object>> rows,
        List<WalkedKey> parentKeys,
        List<List<Object>> kept
    ) {
        Map<List<String>, List<Map<String, Object>>> under = new LinkedHashMap<>();
        for (List<Object> tuple : kept) {
            under.put(tupleKey(tuple), null);
        }
        if (parentKeys.isEmpty()) {
            // Every row is under the one bucket of no level, when it is kept.
            under.replaceAll((bucket, none) -> rows);
            under.values().removeIf(List::isEmpty);
            return under;
        }
        // The rows of each distinct tuple read, so its key is written once; empty for one under no bucket.
        Map<List<Object>, Optional<List<Map<String, Object>>>> read = new HashMap<>();
        List<Object> prefix = new ArrayList<>(parentKeys.size());
        for (Map<String, Object> row : rows) {
            prefix.clear();
            for (WalkedKey key : parentKeys) {
                Object value = key.of(row);
                if (value == UNSERVED_KEY) {
                    return null;
                }
                prefix.add(value);
            }
            Optional<List<Map<String, Object>>> bucket = read.get(prefix);
            if (bucket == null) {
                List<String> key = tupleKey(prefix);
                bucket = under.containsKey(key) ? Optional.of(under.computeIfAbsent(key, k -> new ArrayList<>())) : Optional.empty();
                read.put(new ArrayList<>(prefix), bucket);
            }
            bucket.ifPresent(of -> of.add(row));
        }
        under.values().removeIf(Objects::isNull);
        return under;
    }

    /**
     * What the window statement of a terms level below the top gives over
     * {@code rows} (each one row's columns of {@code keys}, the parents' first and
     * the level's last, and its metrics' columns): for each parent bucket of
     * {@code kept}, in that order, the groups {@link #termsOfRows} gives over
     * the rows under it, the rows missing the level's key in none, sorted by
     * {@code order} over keys of {@code keyKind} as the statement's
     * ORDER BY sorts them, the first {@code size} kept, each with every
     * level's key ({@code k0} to {@code kN}), its rank {@code rn} from 1, and
     * {@code keyed_total}, the rows of every group under the parent. A parent
     * with no such rows has no groups. A row under no kept parent is left
     * out. Null when {@link #termsOfRows} cannot answer as the statement
     * would.
     */
    static List<Map<String, Object>> nestedTermsOfRows(
        List<Map<String, Object>> rows,
        List<WalkedKey> keys,
        List<List<Object>> kept,
        List<WalkedMetric> metrics,
        List<SortTerm> order,
        KeyKind keyKind,
        int size
    ) {
        int depth = keys.size() - 1;
        Map<List<String>, List<Map<String, Object>>> under = rowsUnder(rows, keys.subList(0, depth), kept);
        if (under == null) {
            return null;
        }
        Map<List<String>, List<Object>> parents = new HashMap<>();
        for (List<Object> tuple : kept) {
            parents.put(tupleKey(tuple), tuple);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<List<String>, List<Map<String, Object>>> entry : under.entrySet()) {
            List<Map<String, Object>> groups = termsOfRows(entry.getValue(), keys.get(depth), false, metrics);
            if (groups == null) {
                return null;
            }
            long keyedTotal = 0;
            for (Map<String, Object> group : groups) {
                keyedTotal += asLong(group.get("doc_count"));
            }
            sortTerms(order, keyKind, "k0", groups);
            List<Object> parent = parents.get(entry.getKey());
            for (int r = 0; r < Math.min(size, groups.size()); r++) {
                Map<String, Object> row = underParent(groups.get(r), parent);
                row.put("rn", (long) (r + 1));
                row.put("keyed_total", keyedTotal);
                out.add(row);
            }
        }
        return out;
    }

    /**
     * The terms keys {@link #walkedTerms} groups as a statement does: a
     * value read as the column holds it. Not a float, whose zeros and NaNs a
     * statement may group apart from how they read here, nor a date, whose
     * finer values a statement groups apart and the engine hands over in
     * whole milliseconds.
     */
    private static final Set<KeyKind> WALKED_TERMS_KEYS = Set.of(KeyKind.STR, KeyKind.BOOL, KeyKind.LONG, KeyKind.IP);

    /** Whether {@code source} reads its column as it is: one value per document, no missing value or condition standing in. */
    private static boolean plainColumn(Source source) {
        return source.column() != null
            && !source.multi()
            && !source.masked()
            && source.onlyWhere() == null
            && source.expr().equals(InfinoQueryTranslator.quoteIdent(source.column()));
    }

    /**
     * The groups the histogram level's grouped statement gives over
     * {@code rows} (each the {@code keyColumn} value and the metrics' columns
     * of one row the query keeps), in key order, as
     * {@link #boundedByMaxBuckets} returns them: each row's key as the
     * statement computes it ({@link Grouped#histExpr}: its value, as a double,
     * less the offset, divided by the interval, floored, times the interval,
     * plus the offset), the rows missing a key in no group, the groups under
     * {@code minDocCount} left out, and each value typed as the statement's
     * JSON row types it (an integral number as an Integer or a Long). Null,
     * for the statement to read them, when a value is not an integer as read,
     * when a date key is before 1970 (the engine hands a finer date over in
     * whole milliseconds, toward zero, where the statement floors it), when a
     * sum passes a long, or when there are more than {@code maxBuckets}
     * groups, for the statement to raise stock's error.
     */
    static List<Map<String, Object>> histogramOfRows(
        List<Map<String, Object>> rows,
        String keyColumn,
        boolean dateKey,
        double interval,
        double offset,
        List<WalkedMetric> metrics,
        long minDocCount,
        int maxBuckets
    ) {
        return histogramOfRows(rows, keyColumn, value -> histogramKey(value, dateKey, interval, offset), metrics, minDocCount, maxBuckets);
    }

    /** As above, each row keyed by {@code bucketOf} its value: {@link #UNSERVED_KEY} for one the statement must group. */
    private static List<Map<String, Object>> histogramOfRows(
        List<Map<String, Object>> rows,
        String keyColumn,
        LongFunction<Object> bucketOf,
        List<WalkedMetric> metrics,
        long minDocCount,
        int maxBuckets
    ) {
        List<Map<String, Object>> out = groupsOfRows(rows, new WalkedKey(keyColumn, null, bucketOf)::of, false, () -> new TreeMap<>(HISTOGRAM_KEY_ORDER), metrics, minDocCount);
        return out == null || out.size() > maxBuckets ? null : out;
    }

    /**
     * The groups a range histogram's grouped statement gives over
     * {@code rows} (each a row's two ends under {@code samples}' columns and
     * the metrics' columns), as {@link #histogramOfRows} gives a plain
     * histogram's: each row counted once in every bucket its range reaches
     * ({@link InfinoRangeField.Samples#eachBucket}), keyed by that bucket's
     * first value read from the range. Each count goes straight into its
     * group, so a range reaching many buckets costs those groups' figures
     * and no copy of its row. Null, for the statement to read them, where
     * {@code eachBucket} leaves the rows to it, or where
     * {@link #histogramOfRows} would be null. Refuses a range reaching more
     * buckets than one request may build, as {@code eachBucket} does.
     */
    static List<Map<String, Object>> rangeHistogramOfRows(
        List<Map<String, Object>> rows,
        InfinoRangeField.Samples samples,
        double interval,
        double offset,
        List<WalkedMetric> metrics,
        long minDocCount,
        int maxBuckets
    ) {
        boolean dateKey = samples.range().kind == InfinoRangeField.Kind.DATE;
        WalkedGroups groups = new WalkedGroups(new HashMap<>(), metrics);
        boolean counted = samples.eachBucket(rows, interval, offset, (row, value) -> {
            Object key = histogramKey(value, dateKey, interval, offset);
            return key != UNSERVED_KEY && groups.add(key, row) && groups.size() <= maxBuckets;
        });
        if (!counted) {
            return null;
        }
        List<Map<String, Object>> out = groups.rows(minDocCount);
        // Sorted once here: a sorted map would compare keys at every bucket of every row.
        out.sort(Comparator.comparing(group -> group.get("k0"), HISTOGRAM_KEY_ORDER));
        return out.size() > maxBuckets ? null : out;
    }

    /**
     * The key of the histogram group holding {@code v}, as the statement
     * computes it ({@link Grouped#histExpr}: the value, as a double, less the
     * offset, divided by the interval, floored, times the interval, plus the
     * offset) and its JSON row types it ({@link #jsonNumber}).
     * {@link #UNSERVED_KEY} for a date key before 1970 (the engine hands a
     * finer date over in whole milliseconds, toward zero, where the statement
     * floors it), or a key past a long.
     */
    private static Object histogramKey(long v, boolean dateKey, double interval, double offset) {
        if (dateKey && v < 0) {
            return UNSERVED_KEY;
        }
        Object key = jsonNumber(Math.floor(((double) v - offset) / interval) * interval + offset);
        return key == null ? UNSERVED_KEY : key;
    }

    /** The order of a histogram's groups: by key. */
    private static final Comparator<Object> HISTOGRAM_KEY_ORDER = Comparator.comparingDouble(key -> ((Number) key).doubleValue());

    /**
     * The groups a terms level's grouped statement gives over {@code rows}
     * (each the {@code key}'s column and the metrics' columns of one row
     * the query keeps), in no order: each value of the key its own
     * group, keyed by the value as the statement's JSON row gives it, and
     * with {@code withMissing} the rows missing a key as one more group keyed
     * null, as a GROUP BY with no presence check gives them. Null, for the
     * statement to read them, when a key is not a string, a boolean or an
     * integer as read (a float, whose zeros and NaNs a statement may group
     * apart from how they read here), or a sum passes a long.
     */
    static List<Map<String, Object>> termsOfRows(
        List<Map<String, Object>> rows,
        WalkedKey key,
        boolean withMissing,
        List<WalkedMetric> metrics
    ) {
        Function<Map<String, Object>, Object> keyOf = row -> {
            Object value = key.of(row);
            if (value == null || value instanceof String || value instanceof Boolean || value instanceof Integer || value instanceof Long) {
                return value;
            }
            return UNSERVED_KEY;
        };
        return groupsOfRows(rows, keyOf, withMissing, HashMap::new, metrics, 0);
    }

    /** What a key function of {@link #groupsOfRows} returns for a row whose key it cannot give as the statement does. */
    private static final Object UNSERVED_KEY = new Object();

    /** The last date {@link #bucketOf} gives a bucket, the end of 2099: a zone's clock changes are read up to it. */
    private static final long LAST_ROUNDED = Instant.parse("2100-01-01T00:00:00Z").toEpochMilli() - 1;

    /**
     * The groups of {@code rows} by {@code keyOf} (null for a row missing its
     * key, {@link #UNSERVED_KEY} for one the statement must group), in the
     * order of the maps {@code groups} makes to collect them into, as a grouped
     * statement's JSON rows give them: {@code k0}, {@code doc_count} and each
     * metric's columns, a sum, least or greatest of no value null. The rows
     * missing a key are one more group keyed null with {@code withMissing},
     * in no group otherwise; groups under {@code minDocCount} are left out.
     * Null when a key is unserved, a summed or compared value is not an integer
     * as read, or a sum passes a long. More than {@link #MAX_WALKED_ROWS} rows
     * are grouped that many at a time, at once ({@link InfinoSearch#eachIndex}),
     * so {@code keyOf} is called from several threads.
     */
    private static List<Map<String, Object>> groupsOfRows(
        List<Map<String, Object>> rows,
        Function<Map<String, Object>, Object> keyOf,
        boolean withMissing,
        Supplier<Map<Object, WalkedGroup>> groups,
        List<WalkedMetric> metrics,
        long minDocCount
    ) {
        List<List<Map<String, Object>>> parts = new ArrayList<>();
        for (int from = 0; from == 0 || from < rows.size(); from += MAX_WALKED_ROWS) {
            parts.add(rows.subList(from, Math.min(from + MAX_WALKED_ROWS, rows.size())));
        }
        WalkedGroups all = null;
        for (WalkedGroups part : InfinoSearch.eachIndex(parts, part -> groupedPart(part, keyOf, withMissing, new WalkedGroups(groups.get(), metrics)))) {
            if (part == null || all != null && !all.addAll(part)) {
                return null;
            }
            all = all == null ? part : all;
        }
        return all.rows(minDocCount);
    }

    /** {@code counted} with {@code rows} counted into it; null where {@link #groupsOfRows} is. */
    private static WalkedGroups groupedPart(
        List<Map<String, Object>> rows,
        Function<Map<String, Object>, Object> keyOf,
        boolean withMissing,
        WalkedGroups counted
    ) {
        for (Map<String, Object> row : rows) {
            Object key = keyOf.apply(row);
            if (key == UNSERVED_KEY) {
                return null;
            }
            if (key == null && !withMissing) {
                continue;
            }
            if (!counted.add(key, row)) {
                return null;
            }
        }
        return counted;
    }

    /**
     * The groups rows are counted into ({@link #groupsOfRows},
     * {@link #rangeHistogramOfRows}): per group its row count, then for each
     * metric its values' count, sum, least and greatest, or its distinct
     * values, in the order of the map they are collected into, and the rows
     * missing a key as one more group.
     */
    static final class WalkedGroups {
        private final Map<Object, WalkedGroup> groups;
        private final List<WalkedMetric> metrics;
        private WalkedGroup missing;

        WalkedGroups(Map<Object, WalkedGroup> groups, List<WalkedMetric> metrics) {
            this.groups = groups;
            this.metrics = metrics;
        }

        /**
         * Counts {@code row} in the group keyed {@code key}, null for the
         * rows missing a key. False when a metric's value is not one it is
         * computed from as read, or a sum passes a long.
         */
        boolean add(Object key, Map<String, Object> row) {
            WalkedGroup group;
            if (key == null) {
                if (missing == null) {
                    missing = WalkedGroup.empty(metrics);
                }
                group = missing;
            } else {
                group = groups.computeIfAbsent(key, k -> WalkedGroup.empty(metrics));
            }
            long[] figures = group.figures();
            figures[0]++;
            for (int m = 0; m < metrics.size(); m++) {
                Object figure = row.get(metrics.get(m).column());
                if (figure == null) {
                    continue;
                }
                int at = 1 + WALKED_METRIC_FIGURES * m;
                figures[at]++;
                MetricKind kind = metrics.get(m).kind();
                if (kind == MetricKind.VALUE_COUNT) {
                    continue;
                }
                boolean integer = figure instanceof Integer || figure instanceof Long;
                if (kind == MetricKind.CARDINALITY) {
                    if (!integer && !(figure instanceof String) && !(figure instanceof Boolean)) {
                        return false;
                    }
                    group.distinct().get(m).add(figure);
                    continue;
                }
                if (!integer) {
                    return false;
                }
                long x = ((Number) figure).longValue();
                try {
                    figures[at + 1] = Math.addExact(figures[at + 1], x);
                } catch (ArithmeticException overflow) {
                    return false;
                }
                figures[at + 2] = Math.min(figures[at + 2], x);
                figures[at + 3] = Math.max(figures[at + 3], x);
            }
            return true;
        }

        /** Adds the groups of other rows, which {@code other} no longer owns. False when a sum passes a long. */
        boolean addAll(WalkedGroups other) {
            boolean within = true;
            for (Map.Entry<Object, WalkedGroup> entry : other.groups.entrySet()) {
                WalkedGroup group = groups.putIfAbsent(entry.getKey(), entry.getValue());
                within = within && (group == null || group.addAll(entry.getValue()));
            }
            if (missing == null) {
                missing = other.missing;
            } else if (other.missing != null) {
                within = within && missing.addAll(other.missing);
            }
            return within;
        }

        /** How many keyed groups have been counted so far. */
        int size() {
            return groups.size();
        }

        /**
         * The groups as a grouped statement's JSON rows give them
         * ({@link #groupRow}), the group of rows missing a key last, and the
         * groups under {@code minDocCount} left out.
         */
        List<Map<String, Object>> rows(long minDocCount) {
            List<Map<String, Object>> out = new ArrayList<>();
            for (Map.Entry<Object, WalkedGroup> entry : groups.entrySet()) {
                if (minDocCount <= 1 || entry.getValue().figures()[0] >= minDocCount) {
                    out.add(groupRow(entry.getKey(), entry.getValue(), metrics));
                }
            }
            if (missing != null && (minDocCount <= 1 || missing.figures()[0] >= minDocCount)) {
                out.add(groupRow(null, missing, metrics));
            }
            return out;
        }
    }

    /**
     * One group's figures (its row count, then each metric's count, sum,
     * least and greatest) and, by metric, the values a cardinality has seen,
     * null for any other metric.
     */
    record WalkedGroup(long[] figures, List<Set<Object>> distinct) {
        /** A group before its first row: sums of zero, and least and greatest past any value. */
        static WalkedGroup empty(List<WalkedMetric> metrics) {
            long[] figures = new long[1 + WALKED_METRIC_FIGURES * metrics.size()];
            List<Set<Object>> distinct = new ArrayList<>(metrics.size());
            for (int m = 0; m < metrics.size(); m++) {
                figures[3 + WALKED_METRIC_FIGURES * m] = Long.MAX_VALUE;
                figures[4 + WALKED_METRIC_FIGURES * m] = Long.MIN_VALUE;
                distinct.add(metrics.get(m).kind() == MetricKind.CARDINALITY ? new HashSet<>() : null);
            }
            return new WalkedGroup(figures, distinct);
        }

        /** Adds the figures and values of the same group over other rows, which may keep them. False when a sum passes a long. */
        boolean addAll(WalkedGroup other) {
            figures[0] += other.figures[0];
            for (int m = 0; m < distinct.size(); m++) {
                int at = 1 + WALKED_METRIC_FIGURES * m;
                figures[at] += other.figures[at];
                try {
                    figures[at + 1] = Math.addExact(figures[at + 1], other.figures[at + 1]);
                } catch (ArithmeticException overflow) {
                    return false;
                }
                figures[at + 2] = Math.min(figures[at + 2], other.figures[at + 2]);
                figures[at + 3] = Math.max(figures[at + 3], other.figures[at + 3]);
                if (distinct.get(m) != null) {
                    distinct.get(m).addAll(other.distinct.get(m));
                }
            }
            return true;
        }
    }

    /** One group of {@link #groupsOfRows} as the grouped statement's JSON row gives it. */
    private static Map<String, Object> groupRow(Object key, WalkedGroup walked, List<WalkedMetric> metrics) {
        long[] group = walked.figures();
        Map<String, Object> row = new HashMap<>();
        row.put("k0", key);
        row.put("doc_count", jsonInteger(group[0]));
        for (int m = 0; m < metrics.size(); m++) {
            WalkedMetric metric = metrics.get(m);
            int at = 1 + WALKED_METRIC_FIGURES * m;
            long values = group[at];
            Object sum = values == 0 ? null : jsonInteger(group[at + 1]);
            Object least = values == 0 ? null : jsonInteger(group[at + 2]);
            Object greatest = values == 0 ? null : jsonInteger(group[at + 3]);
            String alias = metric.alias();
            switch (metric.kind()) {
                case VALUE_COUNT -> row.put(alias + "_c", jsonInteger(values));
                case CARDINALITY -> row.put(alias + "_d", jsonInteger(walked.distinct().get(m).size()));
                case SUM -> row.put(alias + "_s", sum);
                case AVG -> {
                    row.put(alias + "_s", sum);
                    row.put(alias + "_c", jsonInteger(values));
                }
                case MIN -> row.put(alias + "_v", least);
                case MAX -> row.put(alias + "_v", greatest);
                case STATS -> {
                    row.put(alias + "_s", sum);
                    row.put(alias + "_c", jsonInteger(values));
                    row.put(alias + "_mn", least);
                    row.put(alias + "_mx", greatest);
                }
                default -> throw new IllegalStateException("a " + metric.kind() + " metric is not computed from rows");
            }
        }
        return row;
    }

    /** The figures {@link #groupsOfRows} keeps for each metric of a group: its values' count, sum, least and greatest. */
    private static final int WALKED_METRIC_FIGURES = 4;

    /**
     * {@code value} as the JSON row of a statement types it: the engine
     * writes an integral double with no fraction, which is read back as an
     * Integer, or a Long past one; any other, -0.0 included, as a Double. Null
     * for an integral value past a long.
     */
    static Object jsonNumber(double value) {
        if (value != Math.rint(value) || Double.isInfinite(value) || Double.valueOf(value).equals(-0.0)) {
            return value;
        }
        if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
            return (int) value;
        }
        if (Math.abs(value) <= InfinoRangeField.EXACT_DOUBLE_INTEGER) {
            return (long) value;
        }
        // The engine writes the fewest digits that tell a double from others, which past 2^53 are not its exact value.
        BigInteger digits = new BigDecimal(Double.toString(value)).toBigInteger();
        return digits.bitLength() < Long.SIZE ? digits.longValue() : null;
    }

    /** {@code value} as the JSON row of a statement types an integer: an Integer where one holds it, else a Long. */
    static Object jsonInteger(long value) {
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE ? (Object) (int) value : (Object) value;
    }

    /**
     * Whether {@code buckets} buckets over {@code [from, until)} of the date
     * column hold {@link #MIN_ROWS_PER_COUNTED_BUCKET} rows each on average,
     * counted in one interval; false when the engine does not count
     * intervals of the column.
     */
    private boolean denseEnough(String dateColumn, long from, long until, int buckets) {
        long[] rows = InfinoNative.countIntervals(table, dateColumn, new long[] { from }, new long[] { until });
        return rows != null && rows[0] / buckets >= MIN_ROWS_PER_COUNTED_BUCKET;
    }

    /**
     * A date histogram's buckets over the rows from {@code from} to
     * {@code until} (exclusive), in order: each bucket's key, which starts
     * its interval, the interval's end, and the interval cut to those rows
     * ({@code los}, {@code his}).
     */
    record DateBuckets(List<Long> starts, List<Long> ends, List<Long> los, List<Long> his) {
        /** The buckets {@code rounding} makes; null when it does not advance, or past {@code max} buckets. */
        static DateBuckets of(Rounding rounding, long from, long until, int max) {
            DateBuckets b = new DateBuckets(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
            Rounding.Prepared steps = rounding.prepareForUnknown();
            long start = rounding.round(from);
            while (start < until) {
                long next = steps.nextRoundingValue(start);
                if (next <= start || b.starts.size() == max) {
                    return null;
                }
                b.starts.add(start);
                b.ends.add(next);
                b.los.add(Math.max(start, from));
                b.his.add(Math.min(next, until));
                start = next;
            }
            return b;
        }
    }

    /**
     * The rows of each of {@code buckets} of the date column, in order, under
     * {@code where}, which keeps every row or exactly the buckets' rows (the
     * request's one range on the column). Counted as the cut intervals
     * ({@link InfinoNative#countIntervals}) when the engine counts intervals
     * of the column, a date in milliseconds, which the cut intervals hold
     * exactly. Otherwise each bucket is its whole interval under
     * {@code where}, written out only then: on a column finer than a
     * millisecond (an attached table's nanoseconds, say) the cut interval,
     * whose ends are milliseconds, may gain or lose a row at the range's
     * ends. Null on the hosted service when those predicates hold more AND/OR
     * connectives than it takes in one statement
     * ({@link InfinoNative#MAX_CONNECTIVES}): the caller groups the rows.
     */
    private long[] bucketCounts(String dateColumn, DateBuckets buckets, String where) {
        long[] counts = InfinoNative.countIntervals(
            table,
            dateColumn,
            buckets.los().stream().mapToLong(Long::longValue).toArray(),
            buckets.his().stream().mapToLong(Long::longValue).toArray()
        );
        if (counts != null) {
            return counts;
        }
        String column = InfinoQueryTranslator.quoteIdent(dateColumn);
        List<String> predicates = new ArrayList<>(buckets.starts().size());
        for (int i = 0; i < buckets.starts().size(); i++) {
            String bucket = column + " >= " + timestampLiteral(buckets.starts().get(i)) + " AND " + column + " < " + timestampLiteral(buckets.ends().get(i));
            predicates.add(InfinoQueryTranslator.ALL.equals(where) ? bucket : "(" + where + ") AND " + bucket);
        }
        if (InfinoNative.hosted() && predicates.stream().mapToLong(InfinoAggregationProcessor::connectives).sum() > InfinoNative.MAX_CONNECTIVES) {
            return null;
        }
        return InfinoNative.countWhere(table, predicates);
    }

    /**
     * The AND / OR connectives in {@code sql}, as the engine counts them
     * against {@link InfinoNative#MAX_CONNECTIVES}, or more: each word AND or
     * OR outside a quoted literal or identifier. The AND of a BETWEEN counts
     * too, which only errs high.
     */
    static int connectives(String sql) {
        int n = 0;
        int i = 0;
        while (i < sql.length()) {
            char ch = sql.charAt(i);
            if (ch == '\'' || ch == '"') {
                // A doubled quote inside closes and opens again, which skips the same text.
                int close = sql.indexOf(ch, i + 1);
                i = close < 0 ? sql.length() : close + 1;
            } else if (Character.isLetterOrDigit(ch) || ch == '_') {
                int end = i;
                while (end < sql.length() && (Character.isLetterOrDigit(sql.charAt(end)) || sql.charAt(end) == '_')) {
                    end++;
                }
                String word = sql.substring(i, end);
                if (word.equalsIgnoreCase("AND") || word.equalsIgnoreCase("OR")) {
                    n++;
                }
                i = end;
            } else {
                i++;
            }
        }
        return n;
    }

    /**
     * An instant to compare a date with. Text is read as a nanosecond timestamp, which holds only 1677 to 2262; the
     * epoch value as a millisecond timestamp reads any instant the same.
     */
    private static String dateLiteral(long millis) {
        return millis > NANOS_MIN_MILLIS && millis < NANOS_MAX_MILLIS ? literal(Instant.ofEpochMilli(millis).toString()) : epochLiteral(millis);
    }

    private static String epochLiteral(long millis) {
        return "arrow_cast(" + millis + ", " + UTC_MILLIS + ")";
    }

    /** A key in an IN list, which takes its dates in one form: only the epoch value reads them all. */
    private static String listedLiteral(KeyKind kind, Object key) {
        return kind == KeyKind.DATE ? epochLiteral(asLong(key)) : Grouped.keyLiteral(kind, key);
    }

    /**
     * An instant as a literal of a date column's type, so a comparison with
     * the column is one the engine counts from its range index as written.
     */
    static String timestampLiteral(long millis) {
        return "arrow_cast('" + Instant.ofEpochMilli(millis) + "', 'Timestamp(Millisecond, Some(\"UTC\"))')";
    }

    /** A composite's page from one statement grouping by every source's key. */
    private List<Map<String, Object>> groupedCompositeRows(Composite c, String from, String where) {
        List<String> keyCols = new ArrayList<>();
        List<String> present = new ArrayList<>();
        // The sources that read a field some document gives several values.
        List<Source> multi = new ArrayList<>();
        for (int i = 0; i < c.sources.size(); i++) {
            CompositeSource s = c.sources.get(i);
            keyCols.add(s.keyExpr() + " AS k" + i);
            if (!s.missingBucket()) {
                present.add(presence(s.keyExpr(), s.source()));
            }
            if (s.source().multi()) {
                multi.add(s.source());
            }
        }
        String metrics = c.metrics.isEmpty() ? "" : metricColumns(c.metrics);
        String w = present.isEmpty() ? where : "(" + where + ") AND " + String.join(" AND ", present);
        String inner = groupStatement(keyCols, metrics, from, w, multi, "");
        String page = c.after == null ? "" : " WHERE " + c.keysetPredicate();
        return sqlRows("SELECT * FROM (" + inner + ") t" + page + " ORDER BY " + c.order() + " LIMIT " + c.size);
    }

    /**
     * Evaluate a chain of grouped levels: one GROUP BY per depth over all keys
     * above it, each level restricted to the buckets its parent kept, then
     * fold the rows into nested buckets. A level's top hits are one window
     * statement per top_hits, partitioned by the level's keys. An explicit,
     * significant or composite level under the chain's leaf is evaluated per
     * leaf bucket.
     */
    private InternalAggregation evalChain(Grouped root, String from, String where, long total) {
        return readChain(chainOf(root), 0, null, from, where, "", total).apply(List.of(), total);
    }

    /**
     * Reads the levels of {@code chain} from level {@code start} on, under the buckets {@code kept} of
     * the levels before it (null for none), which leave out the rows {@code parentsCut} does (empty for none).
     * Each level is read once for all of those buckets. The result builds level {@code start} under one
     * bucket, given its keys and its row count.
     */
    private BiFunction<List<Object>, Long, InternalAggregation> readChain(
        List<Grouped> chain,
        int start,
        List<List<Object>> kept,
        String from,
        String where,
        String parentsCut,
        long total
    ) {
        BucketSpec leafChild = chain.get(chain.size() - 1).child;

        List<List<Map<String, Object>>> rowsByLevel = new ArrayList<>();
        List<Map<List<String>, List<List<Map<String, Object>>>>> hitsByLevel = new ArrayList<>();
        List<ParentCounts> countsByLevel = new ArrayList<>();
        for (int i = 0; i < start; i++) {
            rowsByLevel.add(List.of());
            hitsByLevel.add(Map.of());
            countsByLevel.add(new ParentCounts(Map.of(), Map.of()));
        }
        // Over several shards read as one, a terms level keeps on each shard
        // only its shard size of groups, as a stock shard does before the
        // reduce adds the shards' groups up, and it and every level under it
        // leave out the rows of the groups their shard dropped (cut).
        // Read over every shard's rows instead, a term past a shard's shard
        // size there still counted, so a terms level with a cardinality under
        // it answered other counts than the same level without one, which each
        // index or shard answers on its own.
        boolean perShard = cutsPerShard(from);
        if (perShard && leafChild == null && start == 0) {
            List<List<Map<String, Object>>> walked = walkedOverShards(chain, from, where, countsByLevel);
            if (walked != null) {
                rowsByLevel.addAll(walked);
                while (rowsByLevel.size() < chain.size()) {
                    rowsByLevel.add(List.of());
                    countsByLevel.add(new ParentCounts(Map.of(), Map.of()));
                }
                hitsByLevel.addAll(Collections.nCopies(chain.size(), Map.of()));
                var walkedByParent = byParent(rowsByLevel);
                return (parent, count) -> fold(chain, 0, parent, walkedByParent, hitsByLevel, countsByLevel, count, null);
            }
            // The statements count every level again.
            countsByLevel.clear();
        }
        // Beside the condition, not in it: a level's own cut repeats the condition, and would nest its parents' cuts.
        String cut = parentsCut;
        List<CutLevel> cutLevels = new ArrayList<>();
        List<Map<String, Object>> holding = List.of();
        LevelsTogether together = start > 0 || levelsAhead.isEmpty() ? null : levelsAhead.get(levelInner(chain, 0, from, where, "", true));
        for (int i = start; i < chain.size(); i++) {
            Grouped level = chain.get(i);
            List<String> aliases = new ArrayList<>();
            for (int j = 0; j <= i; j++) {
                aliases.add("k" + j);
            }
            int at = i;
            // A term without a row holds nothing to read, so no statement names it.
            List<List<Object>> parentBuckets = i > start && listsEmpty(chain.get(i - 1)) ? keyTuples(holding, i - 1) : kept;
            // Over a value per row, a parent's bucket is the row's value in it.
            // Written only when asked for: groups computed from the rows need no statement.
            Supplier<String> restriction = new CachedSupplier<>(
                () -> parentBuckets == null ? "" : " AND " + (parentBuckets.isEmpty() ? "FALSE" : bucketsRestriction(chain, parentBuckets, at, true))
            );
            InfinoRangeField.Samples samples = level.source.multi() ? level.source.values().samples() : null;
            // A histogram walkedRangeHistogram reads checks its ranges' widths itself, as it reads them.
            boolean checksWidths = chain.size() == 1 && leafChild == null && walkableRanges(level, from) != null;
            if (samples != null && !checksWidths) {
                refuseWide(samples, levelMultiKeys(chain, i - 1), from, "(" + where + ")" + restriction.get() + cut);
            }
            // The shards that may fill the level's shard size, all when not known
            // (null): the others keep every group and add no count error. Each table a statement reads costs it time, over a
            // hundred daily indices most of it, so only these are read to find
            // the groups dropped and to leave them out.
            List<Integer> dropping = perShard && level.terms ? mayDrop(from, level) : List.of();
            Map<List<String>, Long> dropped = Map.of();
            Map<List<String>, Long> errors = perShard ? new HashMap<>() : null;
            if (dropping == null || !dropping.isEmpty()) {
                String shards = dropping == null ? from : shardUnion(dropping);
                dropped = droppedRows(chain, i, shards, where, restriction.get() + cut, errors);
                // Only a level some shard dropped groups of is cut: the engine
                // refuses a statement with too many connectives, which a deep
                // chain's cuts on top of a long query come to.
                if (!dropped.isEmpty()) {
                    int depth = i;
                    // The parents' buckets only save ranking groups under others, which no row of the level is in.
                    boolean named = i == 0 || kept.size() <= MAX_PARENT_TUPLES && connectives(restriction.get()) <= MAX_REPEATED_CONNECTIVES;
                    String under = named ? restriction.get() : "";
                    cutLevels.add(new CutLevel(i, bucket -> shardDropped(chain, depth, shards, where, under + bucket)));
                    cut += " AND " + notDropped(chain, i, shardDropped(chain, i, shards, where, under));
                }
            }
            // A terms level has no bucket for the missing value, so rows without
            // one leave before the window: they take no slot and count as other to no one.
            // A histogram's metrics are read only over rows in a bucket: a script
            // stock never runs on a row missing the key may fail on it.
            // Over one table, a terms level's groups under the minimum are read too: some count as other.
            boolean dropsUnderMinimum = level.terms && !perShard && level.minDocCount > Math.max(1, shardMinDocCount(level));
            long least = dropsUnderMinimum ? shardMinDocCount(level) : level.minDocCount;
            // Ranked by count first, no group under the minimum takes the place of one that reaches it.
            boolean minimumLast = level.orderTemplate.startsWith("doc_count DESC");
            String cuts = cut;
            Supplier<String> inner = new CachedSupplier<>(
                () -> levelInner(chain, at, from, where, restriction.get() + cuts, level.terms || !level.metrics.isEmpty(), true, least)
            );
            String parents = String.join(", ", aliases.subList(0, i));
            // A terms level at min_doc_count 0 also lists the index's terms no
            // matching row holds, each with a zero count, as a stock shard's
            // term dictionary does (withZeroCountTerms). It reads the request's
            // own min_doc_count: a shard of several takes the lower
            // shard_min_doc_count as its level's, 0 by default, and stock fills
            // zeros only for a request that asks for them.
            boolean listsEmpty = listsEmpty(level);
            boolean zeroCounts = i == 0 && listsEmpty;
            List<Map<String, Object>> rows;
            if (zeroCounts && total == 0) {
                // No row of this index matches the query: every term counts zero.
                rows = List.of();
            } else {
                boolean picks = i == 0
                    && level.terms
                    && cut.isEmpty()
                    && (!dropsUnderMinimum || minimumLast)
                    && sortTermsOf(level.orderTemplate, level.metrics) != null;
                List<Map<String, Object>> walked = null;
                if (together == null && picks && (readAhead.isEmpty() || !readAhead.containsKey(inner.get()))) {
                    // The level's groups computed from the rows, when they can be, for
                    // pickTopTerms to pick from as from its statement's.
                    walked = walkedTerms(level, from, where, true);
                    walked = walked == null ? listedValueCounts(level, from, where) : walked;
                    together = walked == null ? levelsTogether(chain, from, where) : null;
                }
                if (walked != null) {
                    rows = topTerms(level, walked, rowsOf(walked));
                } else if (together != null) {
                    rows = together.levels().get(i);
                } else {
                    rows = i == 0 && level.terms && (!dropsUnderMinimum || minimumLast)
                        ? pickTopTerms(level, inner.get(), readAhead, fusedKeyedTotals.get(inner.get()))
                        : null;
                }
            }
            if (rows == null && i == 0 && !level.terms) {
                boolean alone = chain.size() == 1 && leafChild == null;
                // Rows already read, or read for the levels below too, cost nothing more to group; else counts from the index read none.
                boolean read = keptRows != null || !alone;
                rows = read ? walkedHistogram(chain, 0, from, where, restriction, null) : rangeCountedHistogram(level, from, where);
                if (rows == null && !alone) {
                    together = levelsTogether(chain, from, where);
                    rows = together == null ? null : together.levels().get(0);
                }
                if (rows == null) {
                    rows = read ? rangeCountedHistogram(level, from, where) : walkedHistogram(chain, 0, from, where, restriction, null);
                }
                if (rows == null && alone) {
                    rows = walkedRangeHistogram(level, from, where);
                }
            }
            if (rows == null && i > 0 && cut.isEmpty() && dropped.isEmpty()) {
                rows = level.terms ? walkedNestedTerms(chain, i, from, where, restriction, kept) : walkedHistogram(chain, i, from, where, restriction, kept);
            }
            if (rows == null && i > 0 && level.terms && !dropsUnderMinimum) {
                rows = pickNestedTerms(chain, i, inner.get(), groupsRead(chain, i, from, where), kept, mostBuckets(chain, kept, i));
            }
            if (rows == null) {
                if (dropsUnderMinimum && !minimumLast) {
                    rows = levelRows(level, minimumRanked(level, i, inner.get(), parents), mostBuckets(chain, kept, i));
                } else if (level.terms) {
                    String partition = i == 0 ? "" : "PARTITION BY " + parents + " ";
                    // keyed_total: the rows with a value under this parent, so what the
                    // window drops is counted exactly, without the field-less rows.
                    String sql = "SELECT * FROM (SELECT t.*, ROW_NUMBER() OVER (" + partition + "ORDER BY " + level.order("k" + i) + ") AS rn, SUM(doc_count) OVER ("
                        + partition.trim() + ") AS keyed_total FROM (" + inner.get() + ") t) WHERE rn <= " + level.size + " ORDER BY " + (i == 0 ? "rn" : parents + ", rn");
                    rows = levelRows(level, sql, mostBuckets(chain, kept, i));
                } else {
                    rows = boundedByMaxBuckets(inner.get(), aliases, mostBuckets(chain, kept, i));
                }
            }
            if (!dropped.isEmpty()) {
                rows = withDroppedRows(rows, i, dropped);
            }
            if (dropsUnderMinimum) {
                dropped = new HashMap<>();
                rows = reachingMinimum(rows, i, level.minDocCount, minimumLast, dropped);
            }
            countsByLevel.add(new ParentCounts(dropped, errors));
            if (zeroCounts) {
                rows = withZeroCountTerms(level, rows, total == 0 ? null : inner.get());
            } else if (listsEmpty) {
                rows = withZeroCountTerms(chain, i, rows, kept, from, where + cut);
            }
            if (rows.size() >= CHARGED_GROUPS) {
                memory.chargeOrBreak(InfinoRowMemory.bytesOf(rows.size(), rows.get(0).size()));
            }
            rowsByLevel.add(rows);
            // Nothing is read under a term without a row, unless the level below lists its own.
            holding = listsEmpty ? rows.stream().filter(row -> asLong(row.get("doc_count")) > 0).toList() : rows;
            kept = keyTuples(i + 1 < chain.size() && listsEmpty(chain.get(i + 1)) ? rows : holding, i);
            List<List<Object>> held = keyTuples(holding, i);
            hitsByLevel.add(levelHits(chain, i, level.hits, held, from, where + cut));
            if (level.metrics.stream().anyMatch(m -> m.hdr() || m.perValue())) {
                // Read over the level's own buckets alone: a metric script stock never
                // runs on a row in no bucket may fail on it.
                String histogramsOf = " AND " + bucketsRestriction(chain, held, i + 1, true);
                readHistograms(level.metrics, holding, levelKeyCols(chain, i), from, where + cut + histogramsOf, levelMultiKeys(chain, i));
            }
            if (kept.isEmpty()) {
                break;
            }
            if (i + 1 < chain.size() && kept.size() > mostBuckets(chain, kept, i + 1)) {
                refuseBuckets(InfinoSearch.maxBuckets(), kept.size());
            }
        }
        while (rowsByLevel.size() < chain.size()) {
            rowsByLevel.add(List.of());
            hitsByLevel.add(Map.of());
            countsByLevel.add(new ParentCounts(Map.of(), Map.of()));
        }
        // What is under the leaf leaves out the groups each shard dropped, a
        // document at a time: over a field some document gives several values
        // the cut names one value, not the document, so there each bucket
        // leaves out the shards that dropped it instead (shardsKeeping).
        boolean multiValued = !levelMultiKeys(chain, chain.size() - 1).isEmpty();
        String leafCut = multiValued ? parentsCut : cut;
        String leafWhere = where + leafCut;
        List<CutLevel> cutByBucket = multiValued ? cutLevels : List.of();
        // One bucket reads its own foreground, unless it was read with the parent level's groups.
        if (holding.size() > 1 || (chain.size() == 1 && leafChild instanceof Significant s && fused.containsKey(s))) {
            prefetchSignificant(chain, kept, holding, leafChild, from, leafWhere);
        }
        BiFunction<List<Object>, Long, List<InternalAggregation>> under;
        if (leafChild == null || kept.isEmpty()) {
            under = null;
        } else if (cutByBucket.isEmpty()) {
            under = childrenUnder(leafChild, new Parents(chain, kept, leafCut), from, where);
        } else {
            under = (keys, count) -> evalChildren(
                leafChild,
                from,
                "(" + leafWhere + ") AND " + tupleRestriction(chain, List.of(keys), keys.size(), false, from, leafWhere) + shardsKeeping(chain, cutByBucket, keys),
                count
            );
        }
        var byParent = byParent(rowsByLevel);
        // The terms without a row share one answer, the one over no rows.
        Supplier<List<InternalAggregation>> underNone = new CachedSupplier<>(() -> evalChildren(leafChild, from, "(" + where + ") AND FALSE", 0));
        BiFunction<List<Object>, Long, List<InternalAggregation>> underLeaf = leafChild == null
            ? null
            : (keys, count) -> count == 0 ? underNone.get() : under.apply(keys, count);
        return (parent, count) -> fold(chain, start, parent, byParent, hitsByLevel, countsByLevel, count, underLeaf);
    }

    /** Whether {@code level} also lists the index's terms that no row holds. */
    private static boolean listsEmpty(Grouped level) {
        return level.terms && level.builder instanceof TermsAggregationBuilder requested && requested.minDocCount() == 0;
    }

    /** The buckets some levels kept, for what is under each to be read together: the levels, each bucket's keys, and the rows they leave out, as readChain's cut. */
    private record Parents(List<Grouped> chain, List<List<Object>> kept, String cut) {}

    /**
     * What builds the aggregations of {@code child} (or each of its {@link Siblings}) under one bucket of {@code parents}, given its
     * keys and its row count. Each is read for all of them at once where {@link #aggregationUnder} can, else a bucket at a time as it
     * is built, so a refusal there ends the request and no level above reads again for it.
     */
    private BiFunction<List<Object>, Long, List<InternalAggregation>> childrenUnder(BucketSpec child, Parents parents, String from, String where) {
        // A single bucket is read as one of its own, which can count from the index. Over indices read as one, only a read of
        // values serves a field of several.
        boolean alone = parents.kept.size() == 1 && parents.chain.stream().noneMatch(level -> level.source.multi());
        List<BiFunction<List<Object>, Long, InternalAggregation>> each = new ArrayList<>();
        for (BucketSpec c : child instanceof Siblings s ? s.children : List.of(child)) {
            BiFunction<List<Object>, Long, InternalAggregation> together = alone ? null : aggregationUnder(c, parents, from, where);
            String kept = where + parents.cut;
            each.add(
                together != null
                    ? together
                    : (keys, count) -> evalBucket(c, from, "(" + kept + ") AND " + tupleRestriction(parents.chain, List.of(keys), keys.size(), false, from, kept), count)
            );
        }
        return (keys, count) -> each.stream().map(built -> built.apply(keys, count)).toList();
    }

    /**
     * What builds {@code child} for a bucket of {@code parents} from reads made once for all of them. Null when each bucket has to be
     * read on its own: a significant_terms or composite, a level over a parent's own field of several values, or a statement over all of the buckets that is refused.
     */
    private BiFunction<List<Object>, Long, InternalAggregation> aggregationUnder(BucketSpec child, Parents parents, String from, String where) {
        try {
            if (child instanceof Explicit e) {
                return e.kind == ExplicitKind.GLOBAL ? null : explicitUnder(e, parents, from, where);
            }
            if (!(child instanceof Grouped g)) {
                return null;
            }
            List<Grouped> levels = chainOf(g);
            if (levels.stream().anyMatch(level -> parents.chain.stream().anyMatch(parent -> level.source.readsValuesOf(parent.source)))) {
                return null;
            }
            List<Grouped> chain = new ArrayList<>(parents.chain);
            chain.addAll(levels);
            return readChain(chain, parents.chain.size(), parents.kept, from, where, parents.cut, 0);
        } catch (RuntimeException e) {
            if (refusedTogether(e)) {
                return null;
            }
            throw e;
        }
    }

    /**
     * The most buckets to read under the buckets {@code kept} of the first {@code count} levels of {@code chain}: the limit,
     * or {@link #mostWithSurplus} where a terms level kept more under a parent than the request asks for. The reduce counts those
     * only until it drops them, one parent at a time; the first level has no parent, and all of its buckets count.
     */
    private static long mostBuckets(List<Grouped> chain, List<List<Object>> kept, int count) {
        for (int j = 1; j < count; j++) {
            int at = j;
            if (chain.get(j).builder instanceof TermsAggregationBuilder t
                && kept.stream().map(bucket -> bucket.subList(0, at + 1)).distinct()
                    .collect(Collectors.groupingBy(bucket -> bucket.subList(0, at), Collectors.counting())).values().stream().anyMatch(n -> n > t.size())) {
                return mostWithSurplus();
            }
        }
        return InfinoSearch.maxBuckets();
    }

    private static long mostWithSurplus() {
        return Math.max(InfinoSearch.maxBuckets(), (long) MAX_SURPLUS * MultiBucketConsumerService.DEFAULT_MAX_BUCKETS);
    }

    /** Refuses {@code buckets} buckets with stock's error for more than {@code limit}. */
    private static void refuseBuckets(int limit, long buckets) {
        new MultiBucketConsumerService.MultiBucketConsumer(limit, new NoopCircuitBreaker(CircuitBreaker.REQUEST)).accept(
            (int) Math.min(Integer.MAX_VALUE, buckets)
        );
    }

    /** Whether {@code e} refuses a statement over many buckets as too long, each of which may still be read on its own. */
    private static boolean refusedTogether(RuntimeException e) {
        return e instanceof InfinoNative.InfinoException refused && InfinoNative.isTooManyConnectives(refused);
    }

    /**
     * {@link #aggregationUnder} for {@code e}, grouped by the parents' keys: a statement for each of its buckets, or one that
     * counts every bucket of a range without metrics ({@link #countedByFilter}).
     */
    private BiFunction<List<Object>, Long, InternalAggregation> explicitUnder(Explicit e, Parents parents, String from, String where) {
        List<Grouped> chain = parents.chain;
        int last = chain.size() - 1;
        List<String> keyCols = levelKeyCols(chain, last);
        List<Source> multi = levelMultiKeys(chain, last);
        String in = " AND " + bucketsRestriction(chain, parents.kept, chain.size(), true);
        List<Map<String, Object>> counted = null;
        if (e.metrics.isEmpty() && e.buckets.size() > 1 && countedByFilter(e)) {
            String counts = bucketCounts(e);
            counted = sqlRows(groupStatement(keyCols, counts, from, "(" + where + ")" + parents.cut + in, multi, ""));
        }
        List<Map<List<String>, Map<String, Object>>> rows = new ArrayList<>();
        List<Map<List<String>, List<List<Map<String, Object>>>>> hits = new ArrayList<>();
        List<BiFunction<List<Object>, Long, List<InternalAggregation>>> under = new ArrayList<>();
        // Parents with no row in a bucket share one answer, the one over no rows.
        List<Supplier<List<InternalAggregation>>> underNone = new ArrayList<>();
        for (int i = 0; i < e.buckets.size(); i++) {
            String w = "(" + where + ") AND (" + e.buckets.get(i).predicate() + ")";
            List<Map<String, Object>> read;
            if (counted == null) {
                read = sqlRows(groupStatement(keyCols, e.metrics.isEmpty() ? "" : metricColumns(e.metrics), from, w + parents.cut + in, multi, ""));
                readHistograms(e.metrics, read, keyCols, from, w + parents.cut + in, multi);
            } else {
                read = new ArrayList<>();
                for (Map<String, Object> row : counted) {
                    if (asLong(row.get(bucketCount(i))) > 0) {
                        Map<String, Object> own = new HashMap<>(row);
                        own.put("doc_count", row.get(bucketCount(i)));
                        read.add(own);
                    }
                }
            }
            Map<List<String>, Map<String, Object>> byKeys = new HashMap<>();
            read.forEach(row -> byKeys.put(tupleKey(keysOf(row, chain.size())), row));
            rows.add(byKeys);
            List<List<Object>> holding = keyTuples(read, last);
            hits.add(levelHits(chain, last, e.hits, holding, from, w + parents.cut));
            under.add(e.child == null || holding.isEmpty() ? null : childrenUnder(e.child, new Parents(chain, holding, parents.cut), from, w));
            underNone.add(new CachedSupplier<>(() -> evalChildren(e.child, from, "(" + w + ") AND FALSE", 0)));
        }
        return (keys, count) -> {
            List<String> parent = tupleKey(keys);
            List<Map<String, Object>> own = new ArrayList<>();
            List<List<InternalAggregation>> topHits = new ArrayList<>();
            List<List<InternalAggregation>> children = new ArrayList<>();
            for (int i = 0; i < e.buckets.size(); i++) {
                Map<String, Object> row = rows.get(i).getOrDefault(parent, Map.of());
                long docCount = asLong(row.get("doc_count"));
                own.add(row);
                topHits.add(builtHits(e.hits, hits.get(i).get(tupleKey(keys)), docCount));
                children.add(row.isEmpty() ? underNone.get(i).get() : under.get(i) == null ? List.of() : under.get(i).apply(keys, docCount));
            }
            return e.build(own, topHits, children);
        };
    }

    /** Each of {@code hits} built from its rows of one bucket ({@link #levelHits}; null for a bucket with none). */
    private List<InternalAggregation> builtHits(List<TopHits> hits, List<List<Map<String, Object>>> rows, long docCount) {
        List<InternalAggregation> out = new ArrayList<>(hits.size());
        for (int h = 0; h < hits.size(); h++) {
            out.add(hits.get(h).build(rows == null || h >= rows.size() ? List.of() : rows.get(h), docCount, index));
        }
        return out;
    }

    /**
     * The rows of the statement {@code sql} of terms level {@code level}, refused past {@code most} ({@link #mostBuckets}), or past
     * {@link #mostWithSurplus} where it keeps a surplus itself.
     */
    private static List<Map<String, Object>> levelRows(Grouped level, String sql, long most) {
        long read = level.size > ((TermsAggregationBuilder) level.builder).size() ? mostWithSurplus() : most;
        List<Map<String, Object>> rows = sqlRows(sql + " LIMIT " + (read + 1));
        if (rows.size() > read) {
            refuseBuckets(InfinoSearch.maxBuckets(), rows.size());
        }
        return rows;
    }

    /** {@code root} and the grouped levels under it, each the only child of the one before. */
    private static List<Grouped> chainOf(Grouped root) {
        List<Grouped> chain = new ArrayList<>();
        for (BucketSpec level = root; level instanceof Grouped g; level = g.child) {
            chain.add(g);
        }
        return chain;
    }

    /**
     * What {@link #MANY_GROUPS} remembers the groups of level {@code i} by: its keys and its condition
     * without the values, so a search that differs in those alone is not read in vain again.
     */
    private static int groupsRead(List<Grouped> chain, int i, String from, String where) {
        return Objects.hash(from, levelKeyCols(chain, i), LITERAL.matcher(where).replaceAll("?"));
    }

    /** The buckets of every level of a chain, and the rows its statement grouped, those missing a key too. */
    private record LevelsTogether(List<List<Map<String, Object>>> levels, long rows) {}

    /**
     * The groups of every level of {@code chain}, terms levels and histograms, from the
     * statement of the last one alone: its groups add up to those of the levels above. Null, for a
     * statement a level, when a level's groups are not its rows' alone, when one above the last has
     * metrics, when the last has any not of a plain column (a script may fail on a row stock puts
     * in no bucket), and when there are more than {@link #MAX_WALKED_ROWS} groups.
     */
    private LevelsTogether levelsTogether(List<Grouped> chain, String from, String where) {
        int last = chain.size() - 1;
        if (last == 0 || cutsPerShard(from)) {
            return null;
        }
        List<WalkedKey> keys = walkedKeys(chain);
        // A document of several values is in several groups, which add up to more than their parent's.
        if (keys == null || keys.stream().anyMatch(key -> key.listed() != null)) {
            return null;
        }
        for (Grouped level : chain) {
            if (level.filtering != null
                || level.minDocCount > 1
                || level.terms && sortTermsOf(level.orderTemplate, level.metrics) == null
                || (level != chain.get(last) && !level.metrics.isEmpty())) {
                return null;
            }
        }
        for (Metric m : chain.get(last).metrics) {
            if (m.source == null || !plainColumn(m.source) || m.hdr() || m.perValue()) {
                return null;
            }
        }
        int read = groupsRead(chain, last, from, where);
        if (MANY_GROUPS.get(read) != null) {
            return null;
        }
        // A row missing the key of a level still counts in the buckets above it.
        String inner = levelInner(chain, last, from, where, "", false);
        List<Map<String, Object>> groups = sqlRows(inner + " LIMIT " + (MAX_WALKED_ROWS + 1));
        if (groups.size() > MAX_WALKED_ROWS) {
            MANY_GROUPS.put(read, Boolean.TRUE);
            return null;
        }
        List<List<Map<String, Object>>> levels = new ArrayList<>(chain.size());
        List<List<Object>> kept = List.of(List.of());
        for (int i = 0; i <= last; i++) {
            List<Map<String, Object>> rows = levelOfGroups(chain.get(i), i, groups, kept, i == last);
            if (rows == null) {
                return null;
            }
            levels.add(rows);
            kept = keyTuples(rows, i);
        }
        return new LevelsTogether(levels, rowsOf(groups));
    }

    /**
     * The buckets of {@code level}, the {@code i}th of its chain, under each of {@code kept}, from the
     * {@code groups} of the chain's last level: added up by its key, or as they are when it is the {@code last}.
     */
    private static List<Map<String, Object>> levelOfGroups(
        Grouped level,
        int i,
        List<Map<String, Object>> groups,
        List<List<Object>> kept,
        boolean last
    ) {
        Map<List<String>, Map<String, Map<String, Object>>> under = new HashMap<>();
        kept.forEach(parent -> under.put(tupleKey(parent), new LinkedHashMap<>()));
        for (Map<String, Object> group : groups) {
            List<Object> parent = new ArrayList<>(i);
            for (int j = 0; j < i; j++) {
                parent.add(group.get("k" + j));
            }
            Object key = group.get("k" + i);
            Map<String, Map<String, Object>> buckets = under.get(tupleKey(parent));
            if (key == null || buckets == null) {
                continue;
            }
            Map<String, Object> bucket = last ? new HashMap<>(group) : Map.of("k0", key, "doc_count", asLong(group.get("doc_count")));
            if (last) {
                bucket.put("k0", key);
            }
            buckets.merge(keyString(key), bucket, (a, b) -> Map.of("k0", key, "doc_count", asLong(a.get("doc_count")) + asLong(b.get("doc_count"))));
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (List<Object> parent : kept) {
            List<Map<String, Object>> buckets = new ArrayList<>(under.get(tupleKey(parent)).values());
            if (level.terms) {
                buckets = topTerms(level, buckets, rowsOf(buckets));
                if (buckets == null) {
                    return null;
                }
            } else {
                buckets.sort(Comparator.comparingDouble(bucket -> asDouble(bucket.get("k0"), Double.NaN)));
            }
            buckets.forEach(bucket -> out.add(underParent(bucket, parent)));
        }
        return out;
    }

    /**
     * {@code rows} of level {@code i} with {@code least} documents or more. {@code keyed} takes each
     * parent's keyed_total, less the documents of the groups left out when {@code sent}: those are
     * groups a stock shard sends and its reduce drops, counted nowhere.
     */
    private static List<Map<String, Object>> reachingMinimum(List<Map<String, Object>> rows, int i, long least, boolean sent, Map<List<String>, Long> keyed) {
        for (Map<String, Object> row : rows) {
            keyed.putIfAbsent(parentKey(row, i), asLong(row.get("keyed_total")));
            long docCount = asLong(row.get("doc_count"));
            if (sent && docCount < least) {
                keyed.merge(parentKey(row, i), -docCount, Long::sum);
            }
        }
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            if (asLong(row.get("doc_count")) >= least) {
                Map<String, Object> reached = new HashMap<>(row);
                reached.put("keyed_total", keyed.get(parentKey(row, i)));
                out.add(reached);
            }
        }
        return out;
    }

    /**
     * The groups {@code groups} of terms level {@code i} with a minimum count, at most the level's
     * size under each parent, those that reach the minimum first. {@code keyed_total} leaves out the
     * rows of a group under the minimum that a stock shard would send: the reduce drops
     * such a group and counts it nowhere, while one past the shard size counts as other.
     */
    private static String minimumRanked(Grouped level, int i, String groups, String parents) {
        String over = i == 0 ? "" : "PARTITION BY " + parents;
        String order = level.order("k" + i);
        String reaches = "doc_count >= " + level.minDocCount;
        return "SELECT * FROM (SELECT r.*, ROW_NUMBER() OVER (" + over + " ORDER BY CASE WHEN " + reaches + " THEN 0 ELSE 1 END, " + order + ") AS rn, "
            + "SUM(CASE WHEN " + reaches + " OR " + SHARD_RANK + " > " + level.size + " THEN doc_count ELSE 0 END) OVER (" + over + ") AS keyed_total "
            + "FROM (SELECT t.*, ROW_NUMBER() OVER (" + over + " ORDER BY " + order + ") AS " + SHARD_RANK + " FROM (" + groups + ") t) r) WHERE rn <= " + level.size
            + " ORDER BY " + (i == 0 ? "rn" : parents + ", rn");
    }

    /**
     * What a terms level says of each parent besides its buckets, by the parent's keys: the rows it
     * counts as other when it keeps no bucket, and the most rows a bucket may miss ({@link #droppedRows}),
     * null when no shard was cut apart from the others.
     */
    private record ParentCounts(Map<List<String>, Long> other, Map<List<String>, Long> errors) {
        long error(List<String> parent) {
            return errors == null ? UNKNOWN_ERROR : errors.getOrDefault(parent, 0L);
        }
    }

    /** The error of a terms level whose reduce is left to tell it from the number of buckets. */
    private static final long UNKNOWN_ERROR = -1;

    /**
     * Whether a terms level over {@code from} is cut per shard
     * ({@link #shardDropped}): over several shards' tables read as one
     * ({@link #unionOf}). Over one table its window is the shard's own cut.
     */
    private boolean cutsPerShard(String from) {
        return tables.size() > 1 && isUnion(from);
    }

    /**
     * The groups of terms level {@code i} of {@code chain} on each shard of
     * {@code from} (a union, {@link #unionOf}) over the rows the parents'
     * buckets ({@code restriction}) hold: the level's keys and every
     * parent's, the shard as one more key ({@code k<i+1>}), the row count and
     * the metrics the level's order reads, each with its rank
     * ({@link #SHARD_RANK}) among the shard's groups under the same parent
     * in the level's order, as a stock shard ranks them. A shard's groups
     * under one parent are ranked apart from those under any other, so they
     * are ranked here under every parent, the parents' own cut aside: a row
     * is checked against each level's dropped groups ({@link #notDropped}), so
     * one under a parent its shard dropped is left out by the parent's. Not
     * nesting the parents' groups keeps the statement as shallow at any
     * depth, as the engine refuses one nested too deep.
     */
    private static String shardRanked(List<Grouped> chain, int i, String from, String where, String restriction) {
        Grouped level = chain.get(i);
        String shardKey = "k" + (i + 1);
        List<String> keyCols = new ArrayList<>(levelKeyCols(chain, i));
        keyCols.add(quoteIdent(SHARD_COLUMN) + " AS " + shardKey);
        // The level's order may read its metrics; a shard orders by its own.
        String metrics = ordersByMetric(level) ? metricColumns(level.metrics) : "";
        String keep = " AND " + presence(level.keyExpr, level.source) + (level.within == null ? "" : " AND " + level.within);
        String groups = groupStatement(keyCols, metrics, from, where + restriction + keep, levelMultiKeys(chain, i), "");
        List<String> partition = new ArrayList<>();
        partition.add(shardKey);
        for (int j = 0; j < i; j++) {
            partition.add("k" + j);
        }
        // A shard keeps only groups at its minimum count: the groups under it
        // rank after every other, so they take none of the kept ranks.
        long shardMin = shardMinDocCount(level);
        String belowMin = shardMin > 1 ? "CASE WHEN doc_count >= " + shardMin + " THEN 0 ELSE 1 END, " : "";
        return "SELECT " + SHARD_GROUPS + ".*, ROW_NUMBER() OVER (PARTITION BY " + String.join(", ", partition) + " ORDER BY " + belowMin + level.order("k" + i)
            + ") AS " + SHARD_RANK + " FROM (" + groups + ") " + SHARD_GROUPS;
    }

    /**
     * The minimum count at which a shard keeps a group of terms level
     * {@code level}; the request's own minimum applies to the groups' sums.
     */
    private static long shardMinDocCount(Grouped level) {
        return level.builder instanceof TermsAggregationBuilder t ? shardMinDocCount(t) : 0;
    }

    /** The minimum count at which a shard keeps a term of {@code t}: stock lowers one above the request's own minimum to it. */
    private static long shardMinDocCount(TermsAggregationBuilder t) {
        return Math.min(t.shardMinDocCount(), t.minDocCount());
    }

    /**
     * Whether a shard's ranked group ({@link #shardRanked}) of terms level
     * {@code level} is one the shard drops: past the level's shard size, or
     * under its shard minimum count.
     */
    private static String shardDrops(Grouped level) {
        long shardMin = shardMinDocCount(level);
        return "(" + SHARD_RANK + " > " + level.size + (shardMin > 1 ? " OR doc_count < " + shardMin : "") + ")";
    }

    /**
     * The shards of {@code from} that may fill terms level {@code level}'s
     * shard size, and so drop groups or add to its count error
     * ({@link #droppedRows}), in shard order, when the caller counted each
     * shard's rows: those with at least as many rows as the level keeps, as a
     * shard holds at most one group a row under each parent. Under a
     * shard minimum count any shard with a row may drop one, and over a
     * field some document gives several values a row is in several groups,
     * so there it is those with a row. Null, every shard, when the rows were
     * not counted, or when the level's order reads a metric {@code from}
     * joins to the union's rows ({@link #perDocument}, {@link #withHits}),
     * which the branches alone ({@link #shardUnion}) do not hold.
     */
    private List<Integer> mayDrop(String from, Grouped level) {
        if (shardRows == null || (!from.equals(shardsFrom) && ordersByMetric(level))) {
            return null;
        }
        long least = shardMinDocCount(level) > 1 || level.source.multi() ? 1 : level.size;
        List<Integer> dropping = new ArrayList<>();
        for (int s = 0; s < shardRows.size(); s++) {
            if (shardRows.get(s) >= least) {
                dropping.add(s);
            }
        }
        return dropping;
    }

    /** The union of only {@code shards}' branches of {@link #shardsFrom}, each under its own shard number. */
    private String shardUnion(List<Integer> shards) {
        List<String> branches = new ArrayList<>(shards.size());
        for (int s : shards) {
            branches.add(shardBranches.get(s));
        }
        return unionOf(branches);
    }

    /**
     * The groups each shard of {@code shards} (a union, {@link #unionOf})
     * drops of terms level {@code i}, as a stock shard does
     * ({@link #shardDrops}), each as its keys ({@link #DROPPED_KEY} and the
     * depth) and its shard ({@link #DROPPED_SHARD}).
     */
    private static String shardDropped(List<Grouped> chain, int i, String shards, String where, String restriction) {
        List<String> select = new ArrayList<>();
        for (int j = 0; j <= i; j++) {
            select.add("k" + j + " AS " + DROPPED_KEY + j);
        }
        select.add("k" + (i + 1) + " AS " + DROPPED_SHARD);
        return "SELECT " + String.join(", ", select) + " FROM (" + shardRanked(chain, i, shards, where, restriction) + ") " + SHARD_GROUPS + " WHERE "
            + shardDrops(chain.get(i));
    }

    /**
     * The rows of the groups {@code shards} drop of terms level {@code i}
     * ({@link #shardDropped}), added up under each parent they drop any
     * under, by the parent's keys ({@link #tupleKey}); empty when they drop
     * none. A group under the shard minimum count adds no row.
     * {@code restriction} leaves out the parents their shard dropped, whose
     * own level counts their rows. {@code errors} takes, under each parent,
     * the counts of the last group each shard with a full shard size keeps,
     * added up: the most rows a bucket may miss.
     */
    private static Map<List<String>, Long> droppedRows(
        List<Grouped> chain,
        int i,
        String shards,
        String where,
        String restriction,
        Map<List<String>, Long> errors
    ) {
        Grouped level = chain.get(i);
        StringBuilder parents = new StringBuilder();
        List<String> positions = new ArrayList<>();
        for (int j = 0; j < i; j++) {
            parents.append("k").append(j).append(", ");
            positions.add(String.valueOf(j + 1));
        }
        String drops = shardDrops(level);
        String perShard = "SELECT " + parents + "SUM(CASE WHEN " + drops + " AND doc_count >= " + shardMinDocCount(level) + " THEN doc_count ELSE 0 END) AS "
            + DROPPED_ROWS + ", SUM(CASE WHEN " + drops + " THEN 1 ELSE 0 END) AS " + DROPPED_GROUPS + ", SUM(CASE WHEN " + SHARD_RANK + " = " + level.size
            + " AND NOT " + drops + " THEN doc_count ELSE 0 END) AS " + LAST_KEPT + " FROM (" + shardRanked(chain, i, shards, where, restriction) + ") "
            + SHARD_GROUPS + " GROUP BY " + parents + "k" + (i + 1);
        String sql = "SELECT " + parents + "SUM(" + DROPPED_ROWS + ") AS " + DROPPED_ROWS + ", SUM(" + DROPPED_GROUPS + ") AS " + DROPPED_GROUPS + ", SUM("
            + LAST_KEPT + ") AS " + LAST_KEPT + " FROM (" + perShard + ") s" + (i == 0 ? "" : " GROUP BY " + String.join(", ", positions));
        Map<List<String>, Long> out = new HashMap<>();
        for (Map<String, Object> row : sqlRows(sql)) {
            if (row.get(DROPPED_GROUPS) == null) {
                continue; // no shard holds a group
            }
            if (asLong(row.get(DROPPED_GROUPS)) > 0) {
                out.put(parentKey(row, i), asLong(row.get(DROPPED_ROWS)));
            }
            if (asLong(row.get(LAST_KEPT)) > 0) {
                errors.put(parentKey(row, i), asLong(row.get(LAST_KEPT)));
            }
        }
        return out;
    }

    /** The keys of the parent of {@code row}, a row of level {@code i}, as {@link #tupleKey} writes them. */
    private static List<String> parentKey(Map<String, Object> row, int i) {
        List<Object> parent = new ArrayList<>(i);
        for (int j = 0; j < i; j++) {
            parent.add(row.get("k" + j));
        }
        return tupleKey(parent);
    }

    /**
     * Terms level {@code i}'s {@code rows} with the rows of the groups shards
     * dropped under their parent ({@link #droppedRows}) added to keyed_total:
     * a stock shard counts the groups past its shard size as other, and the
     * reduce counts those past its size too, so the level's other count is
     * keyed_total less the buckets it returns.
     */
    private static List<Map<String, Object>> withDroppedRows(List<Map<String, Object>> rows, int i, Map<List<String>, Long> dropped) {
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            Map<String, Object> counted = new HashMap<>(row);
            counted.put("keyed_total", asLong(row.get("keyed_total")) + dropped.getOrDefault(parentKey(row, i), 0L));
            out.add(counted);
        }
        return out;
    }

    /** Whether terms level {@code level}'s order reads one of its metrics, not only its count and key. */
    private static boolean ordersByMetric(Grouped level) {
        if (level.metrics.isEmpty()) {
            return false;
        }
        for (String term : level.orderTemplate.split(", ")) {
            String by = term.split(" ")[0];
            if (!by.equals("doc_count") && !by.equals("{key}")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a row of a union ({@link #unionOf}) is in no group its shard
     * dropped of terms level {@code depth} of {@code chain} ({@code dropped},
     * {@link #shardDropped}): its shard and its keys down to that level are
     * none of them.
     */
    private static String notDropped(List<Grouped> chain, int depth, String dropped) {
        List<String> same = new ArrayList<>();
        same.add(SHARD_DROPPED + "." + DROPPED_SHARD + " = " + quoteIdent(SHARD_COLUMN));
        for (int j = 0; j <= depth; j++) {
            same.add("(" + SHARD_DROPPED + "." + DROPPED_KEY + j + " IS NOT DISTINCT FROM " + chain.get(j).keyExpr + ")");
        }
        return "NOT EXISTS (SELECT 1 FROM (" + dropped + ") " + SHARD_DROPPED + " WHERE " + String.join(" AND ", same) + ")";
    }

    /**
     * A terms level of a chain some shard dropped groups of: its depth, and
     * those groups ({@link #shardDropped}) under one more restriction, which
     * may name only the level's parents, as any other changes the ranks.
     */
    private record CutLevel(int depth, Function<String, String> dropped) {}

    /**
     * {@code AND ..} restricting the documents of the bucket keyed
     * {@code keys} of {@code chain} to the shards that dropped it at no
     * level of {@code cutLevels}: read by document over a field some
     * document gives several values, where a row's key is not its document's.
     * Over several shards that is a histogram of a range field, as a bucket
     * over any other such field is refused there ({@link Source#anyValue}).
     * The parents are each named by their own rows
     * ({@link Grouped#rowPredicate}), not by their key beside a literal, which
     * the engine's planner may rewrite wrongly for a date's.
     */
    private static String shardsKeeping(List<Grouped> chain, List<CutLevel> cutLevels, List<Object> keys) {
        StringBuilder sb = new StringBuilder();
        for (CutLevel c : cutLevels) {
            int depth = c.depth();
            String parents = depth == 0 ? "" : " AND " + tupleRestriction(chain, List.of(keys), depth, true, null, null);
            sb.append(" AND ").append(quoteIdent(SHARD_COLUMN)).append(" NOT IN (SELECT ").append(SHARD_DROPPED).append(".").append(DROPPED_SHARD);
            sb.append(" FROM (").append(c.dropped().apply(parents)).append(") ").append(SHARD_DROPPED).append(" WHERE ").append(SHARD_DROPPED).append(".");
            sb.append(DROPPED_KEY).append(depth).append(" = ").append(Grouped.keyLiteral(chain.get(depth).keyKind, keys.get(depth))).append(")");
        }
        return sb.toString();
    }

    /**
     * The buckets of a terms level with {@code min_doc_count} 0 at the top of
     * its chain: its groups over the query ({@code rows}, in the level's
     * order) and every other term of the index the request may see, each with
     * a zero count, in the level's order and cut to its size. Stock reads those
     * terms from the shard's term dictionary, whatever the query keeps; the
     * grouped statement over the query cannot see them, so they are read over
     * every row of the index, less the terms of {@code inner}, the level's
     * groups over the query (null when the query keeps no row).
     */
    private List<Map<String, Object>> withZeroCountTerms(Grouped level, List<Map<String, Object>> rows, String inner) {
        if (level.source.unmappedField()) {
            return rows;
        }
        // A zero bucket adds nothing to the count of the rows with a term.
        Object keyedTotal = rows.isEmpty() ? 0L : rows.get(0).get("keyed_total");
        List<Map<String, Object>> groups = new ArrayList<>(rows);
        boolean zeros = false;
        for (Object term : indexTerms(level, inner, level.size)) {
            Map<String, Object> zero = new HashMap<>();
            zero.put("k0", term);
            zero.put("doc_count", 0L);
            zero.put("keyed_total", keyedTotal);
            groups.add(zero);
            zeros = true;
        }
        if (!zeros) {
            return rows;
        }
        sortTerms(sortTermsOf(level.orderTemplate, level.metrics), level.keyKind, "k0", groups);
        return groups.size() <= level.size ? groups : new ArrayList<>(groups.subList(0, level.size));
    }

    /**
     * The first {@code most} terms of the index the request may see, in the level's key order, less those of {@code inner} (null for
     * none). Terms no row holds tie on every order but the key's, so of those no more than the level's size can reach its cut.
     */
    private List<Object> indexTerms(Grouped level, String inner, int most) {
        boolean descending = false;
        for (String term : level.orderTemplate.split(", ")) {
            String[] parts = term.split(" ");
            if (parts[0].equals("{key}")) {
                descending = parts[1].equals("DESC");
                break;
            }
        }
        // Only the keys: a metric over a field of several values reads figures the plain table lacks.
        String all = ownTable == null
            ? levelInner(List.of(level), 0, everyRow(), InfinoQueryTranslator.ALL, "", true, false, level.minDocCount)
            : levelInner(List.of(level), 0, allRows(), globalWhere(), "", true, false, level.minDocCount);
        String terms = inner == null
            ? "SELECT k0 FROM (" + all + ") terms GROUP BY k0"
            : "SELECT k0 FROM (" + all + ") terms EXCEPT SELECT k0 FROM (" + inner + ") matched";
        String sql = "SELECT k0 FROM (" + terms + ") zero ORDER BY " + (level.keyKind == KeyKind.IP ? InfinoIp.key("k0") : "k0")
            + (descending ? " DESC" : " ASC") + " LIMIT " + most;
        return InfinoNative.sqlRows(sql).stream().map(row -> row.get("k0")).toList();
    }

    /**
     * {@link #withZeroCountTerms(Grouped, List, String)} for level {@code i}, under each of {@code parents}: the index's terms are read
     * once, twice the level's size of them, since a bucket's own rows leave out at most its size. A bucket whose rows fill the size
     * may have more terms than it shows ({@link #termsHeld}), which only matters where a term without a row could sort before them.
     */
    private List<Map<String, Object>> withZeroCountTerms(
        List<Grouped> chain,
        int i,
        List<Map<String, Object>> rows,
        List<List<Object>> parents,
        String from,
        String where
    ) {
        Grouped level = chain.get(i);
        if (level.source.unmappedField() || parents.isEmpty()) {
            return rows;
        }
        boolean zerosLast = level.orderTemplate.startsWith("doc_count DESC");
        Map<List<String>, List<Map<String, Object>>> byParent = new HashMap<>();
        rows.forEach(row -> byParent.computeIfAbsent(parentKey(row, i), p -> new ArrayList<>()).add(row));
        Predicate<List<Object>> full = parent -> byParent.getOrDefault(tupleKey(parent), List.of()).size() >= level.size;
        if (zerosLast && parents.stream().allMatch(full)) {
            return rows;
        }
        boolean byKey = level.orderTemplate.startsWith("{key}");
        String key = "k" + i;
        List<SortTerm> order = sortTermsOf(level.orderTemplate, level.metrics);
        int requested = ((TermsAggregationBuilder) level.builder).size();
        long buckets = 0;
        List<Map<String, Object>> out = new ArrayList<>();
        int read = 2 * level.size;
        List<Object> terms = indexTerms(level, null, read);
        Map<List<String>, Set<String>> heldByFull = new HashMap<>();
        List<List<Object>> asked = zerosLast || byKey ? List.of() : parents.stream().filter(full).toList();
        while (!asked.isEmpty()) {
            heldByFull.putAll(termsHeld(chain, i, terms, asked, from, where));
            // A bucket holding most of the terms read needs more of them, if the index has more.
            int known = terms.size();
            asked = known < read ? List.of() : asked.stream().filter(parent -> known - heldByFull.getOrDefault(tupleKey(parent), Set.of()).size() < level.size).toList();
            if (!asked.isEmpty()) {
                read *= 4;
                terms = indexTerms(level, null, read);
            }
        }
        for (List<Object> parent : parents) {
            List<Map<String, Object>> groups = byParent.getOrDefault(tupleKey(parent), new ArrayList<>());
            if (!full.test(parent) || !zerosLast) {
                Set<String> shown = new HashSet<>(heldByFull.getOrDefault(tupleKey(parent), Set.of()));
                groups.forEach(row -> shown.add(keyString(row.get(key))));
                Object keyedTotal = groups.isEmpty() ? 0L : groups.get(0).get("keyed_total");
                terms.stream().filter(term -> !shown.contains(keyString(term))).limit(level.size).toList().forEach(term -> {
                    Map<String, Object> zero = new HashMap<>();
                    for (int j = 0; j < i; j++) {
                        zero.put("k" + j, parent.get(j));
                    }
                    zero.put(key, term);
                    zero.put("doc_count", 0L);
                    zero.put("keyed_total", keyedTotal);
                    groups.add(zero);
                });
                sortTerms(order, level.keyKind, key, groups);
            }
            out.addAll(groups.size() <= level.size ? groups : groups.subList(0, level.size));
            // The reduce keeps, and counts, no more than the size asked for.
            buckets += Math.min(groups.size(), requested);
            if (buckets > InfinoSearch.maxBuckets()) {
                refuseBuckets(InfinoSearch.maxBuckets(), buckets);
            }
        }
        return out;
    }

    /** Which of {@code terms}, keys of level {@code i}, the rows of each of {@code parents} hold, by {@link #tupleKey}, read for all of them at once. */
    private static Map<List<String>, Set<String>> termsHeld(List<Grouped> chain, int i, List<Object> terms, List<List<Object>> parents, String from, String where) {
        Map<List<String>, Set<String>> held = new HashMap<>();
        Grouped level = chain.get(i);
        // The terms are a run of the index's in the order of their keys, which is not the order of an address's text.
        boolean listed = level.keyKind == KeyKind.IP || level.keyKind == KeyKind.BOOL;
        String among = " AND "
            + (listed ? tupleRestriction(List.of(level), terms.stream().map(Collections::singletonList).toList(), 1, true, null, null) : level.rowsAround(terms));
        String in = " AND " + bucketsRestriction(chain, parents, i, true);
        for (Map<String, Object> row : sqlRows(groupStatement(levelKeyCols(chain, i), "", from, where + among + in, levelMultiKeys(chain, i), ""))) {
            held.computeIfAbsent(parentKey(row, i), p -> new HashSet<>()).add(keyString(row.get("k" + i)));
        }
        return held;
    }

    /**
     * The groups of a histogram or date_histogram level ({@code inner}, keyed
     * by {@code aliases}), in key order, read only up to one past
     * {@code most} ({@link #mostBuckets}), so no more groups than that reach
     * the heap. A group missing the level's own key, the last
     * (rows without the field), is no bucket, so it is left out; one missing a
     * parent's is, under a composite's bucket for the missing. Past the limit the level fails with stock's own error, raised by
     * stock's bucket counter, as stock's reduce raises it: for every bucket
     * of the level at once, so the groups are counted in the engine first,
     * one count and no rows.
     *
     * <p>The groups are read with no condition on their key, and those
     * missing it dropped here: a condition on a grouped statement's keys is
     * moved under its GROUP BY, where each row's key is computed a second
     * time, and a date key costs more than the grouping itself (a minute
     * histogram over 19M rows read in 87 ms rather than 57). The groups
     * missing it sort after every bucket instead, which costs a sort of
     * the groups, not of the rows. So one read answers: when it is full and
     * holds a group missing its key, every bucket sorted before that group and
     * is in it; when every group it holds has its key, there are more
     * buckets than the limit. A level with metrics leaves out the rows
     * missing its key in {@code inner} itself, by a check on the value
     * ({@link #presence}), so its metrics never run on a row stock puts in
     * no bucket.
     */
    static List<Map<String, Object>> boundedByMaxBuckets(String inner, List<String> aliases, long most) {
        String key = aliases.get(aliases.size() - 1);
        // The key's own NULLS LAST is not enough under a parent: (0, NULL)
        // sorts before (1, 0). The flag puts every group missing its key last.
        String order = " ORDER BY (" + key + " IS NULL), " + String.join(", ", aliases);
        List<Map<String, Object>> rows = sqlRows("SELECT * FROM (" + inner + ") t" + order + " LIMIT " + (most + 1));
        List<Map<String, Object>> keyed = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            if (row.get(key) != null) {
                keyed.add(row);
            }
        }
        if (keyed.size() > most) {
            refusePast(most, inner, aliases);
        }
        return keyed;
    }

    /** Refuses the groups of {@code inner}, which are more than {@code most}, with how many there are. */
    private static void refusePast(long most, String inner, List<String> aliases) {
        long groups = asLong(sqlRows("SELECT COUNT(*) AS n FROM (" + inner + ") t WHERE " + aliases.get(aliases.size() - 1) + " IS NOT NULL").get(0).get("n"));
        refuseBuckets((int) Math.min(most, InfinoSearch.maxBuckets()), Math.max(groups, most + 1));
    }

    /**
     * Read the foreground of each significant_terms level directly under the
     * chain's leaf for every leaf bucket in {@code kept} in one statement,
     * rather than one per bucket: the same GROUP BY, also grouped by the
     * chain's keys, every term of every bucket, which {@link #evalSignificant}
     * then scores and cuts per bucket. Only when that is the same rows:
     * every chain level a terms level on a field each document gives one
     * value (so a document's keys are its buckets), and the significant
     * level carries no metric. Otherwise, past {@link #MAX_PARENT_TUPLES}
     * buckets, or past {@link #MAX_BATCHED_FOREGROUND_ROWS} rows, the level
     * reads each bucket on its own as before. {@code leafRows} are the
     * leaf level's rows, one per tuple of {@code kept}, in its order, each
     * with the bucket's {@code doc_count}.
     *
     * <p>The background counts every bucket's best terms by score need are
     * then read for all the buckets together ({@link #background}). Where
     * the background holds every foreground row
     * ({@link #backgroundHoldsForegrounds}), a term's background count is at
     * least its count summed over the buckets, which they are given as its
     * least count: the buckets hold no row twice.
     */
    private void prefetchSignificant(
        List<Grouped> chain,
        List<List<Object>> kept,
        List<Map<String, Object>> leafRows,
        BucketSpec leafChild,
        String from,
        String where
    ) {
        if (kept == null || kept.size() > MAX_PARENT_TUPLES) {
            return;
        }
        for (Grouped g : chain) {
            if (!g.terms || g.source.multi() || g.date != null || g.hist != null) {
                return;
            }
        }
        List<BucketSpec> leaves = leafChild instanceof Siblings sib ? sib.children : leafChild == null ? List.of() : List.of(leafChild);
        int n = chain.size();
        for (BucketSpec leaf : leaves) {
            if (!(leaf instanceof Significant s) || !s.metrics.isEmpty()) {
                continue;
            }
            String restriction = keptBuckets(chain, kept, leafRows, from, where);
            if (fencedForeground(s, chain, kept, leafRows, from, where, restriction)) {
                continue;
            }
            Map<List<String>, List<Map<String, Object>>> byTuple = fullForeground(s, chain, from, where, restriction);
            if (byTuple == null) {
                // Past the rows one statement is let return: read each bucket
                // on its own.
                continue;
            }
            Map<String, List<Map<String, Object>>> byWhere = new HashMap<>();
            List<ForegroundBucket> buckets = new ArrayList<>();
            for (int t = 0; t < kept.size(); t++) {
                List<Object> tuple = kept.get(t);
                List<Map<String, Object>> fg = byTuple.get(tupleKey(tuple));
                if (fg == null) {
                    // No candidate came back under this bucket's keys: the bucket
                    // reads its own foreground, so a key the statement printed
                    // differently is not taken for an empty bucket.
                    continue;
                }
                String bucketWhere = "(" + where + ") AND " + tupleRestriction(chain, List.of(tuple), n, false, from, where);
                byWhere.put(bucketWhere, fg);
                buckets.add(new ForegroundBucket(fg, asLong(leafRows.get(t).get("doc_count"))));
            }
            foregrounds.computeIfAbsent(s, level -> new HashMap<>()).putAll(byWhere);
            Map<String, Long> lower = new HashMap<>();
            if (backgroundHoldsForegrounds(s)) {
                for (List<Map<String, Object>> fg : byTuple.values()) {
                    for (Map<String, Object> row : fg) {
                        lower.merge(keyString(row.get("k0")), asLong(row.get("doc_count")), Long::sum);
                    }
                }
            }
            lowerBackgrounds.put(s, lower);
            // Every bucket's terms are known now: the background counts their
            // best need are read for all buckets at once, not bucket by bucket.
            background(s, buckets, lower);
        }
    }

    /**
     * The rows of the chain's kept leaf buckets, as a predicate: the
     * {@link #tupleRestriction} of {@code kept}, or, when the chain is one
     * terms level that kept every group it has ({@link #keptEveryGroup}),
     * the rows with its key. A document is then in a kept bucket exactly
     * when it has a key, and the engine checks one null rather than the key
     * against every bucket's. The documents are those of {@code from} that
     * {@code where} keeps.
     */
    static String keptBuckets(List<Grouped> chain, List<List<Object>> kept, List<Map<String, Object>> leafRows, String from, String where) {
        if (chain.size() == 1 && keptEveryGroup(chain.get(0), leafRows)) {
            Grouped level = chain.get(0);
            return presence(level.keyExpr, level.source);
        }
        return tupleRestriction(chain, kept, chain.size(), false, from, where);
    }

    /**
     * Whether a top terms level's {@code rows} are every group it has: their
     * counts add up to keyed_total, the count of every group with a key (each
     * at least 1), with no minimum count leaving groups out of both. Only for
     * a field each document gives one value, whose bucket is the document's
     * value, keyed by a string, boolean or integer, whose literal is the key
     * exactly: then the documents in the buckets are those with a value.
     */
    static boolean keptEveryGroup(Grouped level, List<Map<String, Object>> rows) {
        if (!level.terms || level.source.multi() || level.minDocCount > 1 || rows.isEmpty()) {
            return false;
        }
        if (level.keyKind != KeyKind.STR && level.keyKind != KeyKind.BOOL && level.keyKind != KeyKind.LONG) {
            return false;
        }
        long sum = 0;
        for (Map<String, Object> row : rows) {
            if (!(row.get("keyed_total") instanceof Number total) || total.longValue() != asLong(rows.get(0).get("keyed_total")) || row.get("k0") == null) {
                return false;
            }
            sum += asLong(row.get("doc_count"));
        }
        return sum == asLong(rows.get(0).get("keyed_total"));
    }

    /**
     * Every term of every bucket {@code restriction} names, one statement:
     * the cut to shard_size is by score (see {@link #evalSignificant}),
     * which needs each term's background count. The rows by bucket, keyed
     * by {@link #tupleKey} of the chain's keys, each a term {@code k0} and
     * its {@code doc_count}; null past {@link #MAX_BATCHED_FOREGROUND_ROWS}.
     */
    private static Map<List<String>, List<Map<String, Object>>> fullForeground(
        Significant s,
        List<Grouped> chain,
        String from,
        String where,
        String restriction
    ) {
        int n = chain.size();
        List<String> parents = new ArrayList<>();
        for (int j = 0; j < n; j++) {
            parents.add(chain.get(j).keyExpr + " AS p" + j);
        }
        String key = s.keyExpr();
        List<Map<String, Object>> rows = sqlRows(
            "SELECT " + String.join(", ", parents) + ", " + key + " AS k0, COUNT(*) AS doc_count FROM " + from + " WHERE (" + where + ") AND "
                + restriction + " AND " + key + " IS NOT NULL GROUP BY " + positions(n + 1) + " LIMIT " + (MAX_BATCHED_FOREGROUND_ROWS + 1)
        );
        if (rows.size() > MAX_BATCHED_FOREGROUND_ROWS) {
            return null;
        }
        Map<List<String>, List<Map<String, Object>>> byTuple = new HashMap<>();
        for (Map<String, Object> row : rows) {
            Map<String, Object> fg = new HashMap<>();
            fg.put("k0", row.get("k0"));
            fg.put("doc_count", row.get("doc_count"));
            byTuple.computeIfAbsent(tupleKey(parentTuple(row, n)), k -> new ArrayList<>()).add(fg);
        }
        return byTuple;
    }

    /**
     * {@code 1, 2, ..., n}: a GROUP BY by SELECT position, as groupStatement
     * groups, since a field named p0 or k0 would take the alias's place in a
     * GROUP BY by name.
     */
    private static String positions(int n) {
        StringBuilder out = new StringBuilder();
        for (int j = 1; j <= n; j++) {
            out.append(j == 1 ? "" : ", ").append(j);
        }
        return out.toString();
    }

    /** The parent keys {@code p0 .. p(n-1)} of a batched foreground row. */
    private static List<Object> parentTuple(Map<String, Object> row, int n) {
        List<Object> tuple = new ArrayList<>(n);
        for (int j = 0; j < n; j++) {
            tuple.add(row.get("p" + j));
        }
        return tuple;
    }

    /**
     * Rows a bucket's bound-ordered foreground ({@link #fencedForeground})
     * reads per term the bucket keeps, plus one: the fence. A bucket's terms
     * come back best bound first, and those past the fence are left unread
     * when the fence's bound is below the bucket's shard_size-th score. On a
     * shape of 7 buckets of 4,734 terms each keeping 25, 26 rows per bucket
     * proved no bucket (28 to 34 were needed) and 51 proved every one.
     */
    static final int FENCE_ROWS_PER_KEPT_TERM = 2;

    /** The rows per bucket {@link #fencedForeground} reads for a level keeping {@code candidates} terms. */
    static int fenceRows(int candidates) {
        return candidates * FENCE_ROWS_PER_KEPT_TERM + 1;
    }

    /**
     * JLH's score ({@link JLHScore#getScore}) in SQL over the columns
     * {@code subsetDf}, {@code subsetSize}, {@code supersetDf} and the
     * superset size: the same operations in the same order on doubles, so
     * it rounds to the same value. The superset count must be at least 1 and
     * at least the subset count, as JLH's caller here always passes it.
     */
    static String jlhScoreSql(String subsetDf, String subsetSize, String supersetDf, long supersetSize) {
        String p = "(CAST(" + subsetDf + " AS DOUBLE) / CAST(" + subsetSize + " AS DOUBLE))";
        String q = "(CAST(" + supersetDf + " AS DOUBLE) / CAST(" + supersetSize + " AS DOUBLE))";
        String change = "(" + p + " - " + q + ")";
        return "CASE WHEN " + change + " > 0.0 THEN " + change + " * (" + p + " / " + q + ") ELSE 0.0 END";
    }

    /**
     * The bound-ordered foreground of a significant_terms level under a chain
     * of {@code parents.size()} terms levels: every (bucket, term) group of
     * {@code from WHERE where AND restriction} (no restriction when null),
     * the rows without the term among them so that {@code ptotal}, the sum
     * over the bucket, is the bucket's size; {@code ktotal}, the term's count
     * over every bucket read; {@code ub}, the JLH score at that count against
     * {@code supersetSize}; and the first {@code fence} rows of each bucket by
     * {@code ub}, highest first, the rows without the term last. With a
     * {@code parentOrder} (over one parent, its count {@code ptotal} and key
     * {@code p0}), the statement reads the parent level's groups too: only
     * the first {@code parentSize} buckets in that order keep rows, each
     * carrying {@code total}, the count of every row, and {@code keyed_total},
     * of every row with a parent key; with no such bucket, the first row of
     * the one without a key carries them.
     */
    static String fencedForegroundSql(
        List<String> parents,
        String key,
        String from,
        String where,
        String restriction,
        long supersetSize,
        int fence,
        String parentOrder,
        int parentSize
    ) {
        int n = parents.size();
        List<String> select = new ArrayList<>();
        List<String> aliases = new ArrayList<>();
        for (int j = 0; j < n; j++) {
            select.add(parents.get(j) + " AS p" + j);
            aliases.add("p" + j);
        }
        String bucket = String.join(", ", aliases);
        String grouped = "SELECT " + String.join(", ", select) + ", " + key + " AS k0, COUNT(*) AS doc_count FROM " + from + " WHERE (" + where + ")"
            + (restriction == null ? "" : " AND " + restriction) + " GROUP BY " + positions(n + 1);
        String totals = "SELECT g.*, SUM(doc_count) OVER (PARTITION BY " + bucket + ") AS ptotal, SUM(doc_count) OVER (PARTITION BY k0) AS ktotal FROM ("
            + grouped + ") g";
        String bounded = "SELECT t.*, " + jlhScoreSql("doc_count", "ptotal", "ktotal", supersetSize) + " AS ub FROM (" + totals + ") t";
        String rn = "ROW_NUMBER() OVER (PARTITION BY " + bucket + " ORDER BY k0 IS NULL, ub DESC, k0) AS rn";
        if (parentOrder == null) {
            return "SELECT * FROM (SELECT b.*, " + rn + " FROM (" + bounded + ") b) WHERE rn <= " + fence + " ORDER BY " + bucket + ", rn";
        }
        String ranked = "SELECT b.*, " + rn + ", DENSE_RANK() OVER (ORDER BY p0 IS NULL, " + parentOrder + ") AS prank, SUM(doc_count) OVER () AS total, "
            + "SUM(CASE WHEN p0 IS NULL THEN 0 ELSE doc_count END) OVER () AS keyed_total FROM (" + bounded + ") b";
        return "SELECT * FROM (" + ranked + ") WHERE rn <= " + fence + " AND ((p0 IS NOT NULL AND prank <= " + parentSize + ") OR (prank = 1 AND rn = 1))"
            + " ORDER BY " + bucket + ", rn";
    }

    /** One bucket's rows of a bound-ordered foreground ({@link #fencedForeground}). */
    private static final class FencedBucket {
        final List<Object> tuple;
        final List<Map<String, Object>> terms = new ArrayList<>();
        /** The bucket's size, every row of it, with the term or without. */
        long size = -1;
        /** The bound of the fence row, the last read, when it holds a term; NaN when the bucket's terms all came back. */
        double fenceBound = Double.NaN;
        String where;

        FencedBucket(List<Object> tuple) {
            this.tuple = tuple;
        }
    }

    /**
     * Read the foreground of {@code s} under the chain's buckets as
     * {@link #prefetchSignificant} does, but only each bucket's best terms by
     * bound: the first {@link #fenceRows} of its terms by their JLH score at
     * the least background count they can have, their count over every
     * bucket read (the background holds every foreground row). Every term
     * past the fence has a bound no higher than the fence's, and a score no
     * higher than its bound (JLH falls as the background count rises, see
     * {@link Significant#scoreFallsWithBackground}). So once the background
     * counts are read, a bucket whose fence bound is strictly below its
     * shard_size-th score keeps the same terms as from every term: the rest
     * score below shard_size terms it read, and cannot tie them. A bucket
     * where it is not below is read in full, as before.
     *
     * <p>The bound the statement orders by is checked against the one Java
     * computes from the same counts, bit for bit, on every row read, and each
     * bucket's size against the parent level's count: on any difference the
     * level is read in full. False, with nothing read into the level, when
     * the heuristic is not JLH, the background does not hold every
     * foreground row ({@link #backgroundHoldsForegrounds}), or the rows are
     * past {@link #MAX_BATCHED_FOREGROUND_ROWS}.
     */
    private boolean fencedForeground(
        Significant s,
        List<Grouped> chain,
        List<List<Object>> kept,
        List<Map<String, Object>> leafRows,
        String from,
        String where,
        String restriction
    ) {
        if (!Significant.scoreFallsWithBackground(s.heuristic) || s.candidates <= 0 || !backgroundHoldsForegrounds(s)) {
            return false;
        }
        Background bg = backgroundOf(s, backgroundRows(s));
        if (bg.size <= 0) {
            return false;
        }
        int n = chain.size();
        int fence = fenceRows(s.candidates);
        List<String> parents = new ArrayList<>();
        for (Grouped g : chain) {
            parents.add(g.keyExpr);
        }
        // Read already with the parent level's groups: every bucket's rows, kept or not.
        Fused ahead = fused.remove(s);
        List<Map<String, Object>> rows;
        if (ahead != null && n == 1 && ahead.from().equals(from) && ahead.where().equals(where)) {
            rows = ahead.rows();
        } else {
            rows = sqlRows(
                fencedForegroundSql(parents, s.keyExpr(), from, where, restriction, bg.size, fence, null, 0) + " LIMIT " + (MAX_BATCHED_FOREGROUND_ROWS + 1)
            );
            if (rows.size() > MAX_BATCHED_FOREGROUND_ROWS) {
                return false;
            }
        }
        Map<List<String>, FencedBucket> byTuple = new HashMap<>();
        for (List<Object> tuple : kept) {
            byTuple.put(tupleKey(tuple), new FencedBucket(tuple));
        }
        // A term's count over every bucket read: the least background count it can have.
        Map<String, Long> lower = new HashMap<>();
        for (Map<String, Object> row : rows) {
            // Rows read with the parent level's groups hold its other buckets too.
            FencedBucket b = byTuple.get(tupleKey(parentTuple(row, n)));
            if (b == null) {
                continue;
            }
            long size = asLong(row.get("ptotal"));
            if (b.size >= 0 && b.size != size) {
                return false;
            }
            b.size = size;
            Object k = row.get("k0");
            if (k == null) {
                continue;
            }
            long subsetDf = asLong(row.get("doc_count"));
            long least = asLong(row.get("ktotal"));
            // Counts JLH refuses cannot come from a background holding the bucket.
            if (subsetDf < 1 || subsetDf > size || least < subsetDf || least > bg.size) {
                return false;
            }
            double bound = s.heuristic.getScore(subsetDf, size, least, bg.size);
            if (!(row.get("ub") instanceof Number ub) || Double.doubleToLongBits(ub.doubleValue()) != Double.doubleToLongBits(bound)) {
                log.debug("[infino] significant_terms bound {} from the engine is not {}; reading every term", row.get("ub"), bound);
                return false;
            }
            Map<String, Object> fg = new HashMap<>();
            fg.put("k0", k);
            fg.put("doc_count", row.get("doc_count"));
            b.terms.add(fg);
            lower.put(keyString(k), least);
            if (asLong(row.get("rn")) == fence) {
                b.fenceBound = bound;
            }
        }
        List<FencedBucket> read = new ArrayList<>();
        for (int t = 0; t < kept.size(); t++) {
            List<Object> tuple = kept.get(t);
            FencedBucket b = byTuple.get(tupleKey(tuple));
            if (b == null || b.terms.isEmpty()) {
                // No term came back under this bucket's keys: the bucket reads
                // its own foreground, so a key the statement printed
                // differently is not taken for an empty bucket.
                continue;
            }
            if (b.size != asLong(leafRows.get(t).get("doc_count"))) {
                return false;
            }
            b.where = "(" + where + ") AND " + tupleRestriction(chain, List.of(tuple), n, false, from, where);
            read.add(b);
        }
        Map<String, List<Map<String, Object>>> byWhere = new HashMap<>();
        List<ForegroundBucket> buckets = new ArrayList<>();
        for (FencedBucket b : read) {
            byWhere.put(b.where, b.terms);
            buckets.add(new ForegroundBucket(b.terms, b.size));
        }
        lowerBackgrounds.put(s, lower);
        background(s, buckets, lower);
        List<FencedBucket> unproven = new ArrayList<>();
        for (int i = 0; i < read.size(); i++) {
            FencedBucket b = read.get(i);
            // Strictly below: a term past the fence that tied the last kept one could sort before it by key.
            if (!Double.isNaN(b.fenceBound) && !(b.fenceBound < keptScore(s, buckets.get(i), bg))) {
                unproven.add(b);
            }
        }
        if (!unproven.isEmpty()) {
            readInFull(s, chain, unproven, from, where, byWhere, lower);
        }
        foregrounds.computeIfAbsent(s, level -> new HashMap<>()).putAll(byWhere);
        return true;
    }

    /**
     * The shard_size-th best score among the terms of bucket {@code b} whose
     * background count is read; negative infinity with fewer read.
     */
    private static double keptScore(Significant s, ForegroundBucket b, Background bg) {
        PriorityQueue<Double> best = new PriorityQueue<>();
        for (Map<String, Object> row : b.terms()) {
            Long count = bg.counts.get(keyString(row.get("k0")));
            if (count == null) {
                continue;
            }
            long subsetDf = asLong(row.get("doc_count"));
            best.add(s.heuristic.getScore(subsetDf, b.size(), Math.max(subsetDf, count), bg.size));
            if (best.size() > s.candidates) {
                best.poll();
            }
        }
        return best.size() < s.candidates ? Double.NEGATIVE_INFINITY : best.peek();
    }

    /**
     * Read every term of the {@code unproven} buckets of a bound-ordered
     * foreground in one statement, as {@link #prefetchSignificant} reads
     * them without a fence, in place of their fenced rows, and their
     * background counts. A bucket past the statement's bound, or whose key
     * the statement printed differently, reads its own foreground.
     */
    private void readInFull(
        Significant s,
        List<Grouped> chain,
        List<FencedBucket> unproven,
        String from,
        String where,
        Map<String, List<Map<String, Object>>> byWhere,
        Map<String, Long> lower
    ) {
        List<List<Object>> tuples = new ArrayList<>();
        for (FencedBucket b : unproven) {
            tuples.add(b.tuple);
        }
        Map<List<String>, List<Map<String, Object>>> full = fullForeground(s, chain, from, where, tupleRestriction(chain, tuples, chain.size(), false, from, where));
        List<ForegroundBucket> buckets = new ArrayList<>();
        Map<String, Long> sums = new HashMap<>();
        for (FencedBucket b : unproven) {
            List<Map<String, Object>> fg = full == null ? null : full.get(tupleKey(b.tuple));
            if (fg == null) {
                byWhere.remove(b.where);
                continue;
            }
            byWhere.put(b.where, fg);
            buckets.add(new ForegroundBucket(fg, b.size));
            for (Map<String, Object> row : fg) {
                sums.merge(keyString(row.get("k0")), asLong(row.get("doc_count")), Long::sum);
            }
        }
        // Each is a least background count: the fenced read's over every bucket, this one's over these.
        sums.forEach((term, sum) -> lower.merge(term, sum, Math::max));
        if (!buckets.isEmpty()) {
            background(s, buckets, lower);
        }
    }

    /**
     * Whether the background of {@code s} holds every row its foreground
     * counts: it is every row of the one table the aggregations read, with
     * no background filter and no rule narrowing what the user may see, and
     * the term is a field each document gives one value, so a row counts
     * once for its term in either. A term's background count is then at
     * least its foreground count over any set of buckets that share no row.
     */
    private boolean backgroundHoldsForegrounds(Significant s) {
        return tables.size() == 1
            && tables.get(0).equals(s.table)
            && !s.source.multi()
            && InfinoQueryTranslator.ALL.equals(s.backgroundWhere)
            && plan.access().documentsWhere(InfinoNative.columns(s.table), s.table, plan.nowMillis()) == null;
    }

    /**
     * The bare GROUP BY of level {@code i} of {@code chain}: the level's keys
     * and every parent's, the row count and the level's metrics, over
     * {@code from WHERE where} narrowed by {@code restriction} and the rows
     * the level buckets ({@link Grouped#within}), without rows
     * missing the level's key when {@code present}, and with the level's
     * minimum count as a HAVING. A key over a field some document gives
     * several values is read per value ({@link #groupStatement}).
     */
    private static String levelInner(List<Grouped> chain, int i, String from, String where, String restriction, boolean present) {
        return levelInner(chain, i, from, where, restriction, present, true, chain.get(i).minDocCount);
    }

    /** {@link #levelInner}, with the level's metrics only when {@code withMetrics}, and the groups of {@code least} rows or more. */
    private static String levelInner(
        List<Grouped> chain,
        int i,
        String from,
        String where,
        String restriction,
        boolean present,
        boolean withMetrics,
        long least
    ) {
        Grouped level = chain.get(i);
        List<String> keyCols = levelKeyCols(chain, i);
        List<Source> multi = levelMultiKeys(chain, i);
        String metrics = level.metrics.isEmpty() || !withMetrics ? "" : metricColumns(level.metrics);
        String keep = (present ? " AND " + presence(level.keyExpr, level.source) : "") + (level.within == null ? "" : " AND " + level.within);
        String having = least > 1 ? " HAVING COUNT(*) >= " + least : "";
        return groupStatement(keyCols, metrics, from, where + restriction + keep, multi, having);
    }

    /** The keys of level {@code i} of {@code chain} and every parent's, as its GROUP BY selects them: {@code expression AS kN}. */
    private static List<String> levelKeyCols(List<Grouped> chain, int i) {
        List<String> keyCols = new ArrayList<>();
        for (int j = 0; j <= i; j++) {
            keyCols.add(chain.get(j).keyExpr + " AS k" + j);
        }
        return keyCols;
    }

    /** {@link InfinoRangeField.Samples#refuseWide} over the rows {@code where} keeps, one for each value of {@code multi}, reading only the columns it names. */
    private static void refuseWide(InfinoRangeField.Samples samples, List<Source> multi, String from, String where) {
        if (multi.isEmpty()) {
            samples.refuseWide(from, where);
            return;
        }
        List<String> ends = samples.columns().stream().map(InfinoQueryTranslator::quoteIdent).toList();
        List<String> read = readColumns(from, ends, where, multi, tableColumns(from, InfinoNative::cachedColumns));
        samples.refuseWide(valuesRelation(read == null ? from : narrowed(from, read), multi) + " " + VALUE_ROWS, where);
    }

    /** The sources of those keys that read a field some document gives several values. */
    private static List<Source> levelMultiKeys(List<Grouped> chain, int i) {
        List<Source> multi = new ArrayList<>();
        for (int j = 0; j <= i; j++) {
            if (chain.get(j).source.multi()) {
                multi.add(chain.get(j).source);
            }
        }
        return multi;
    }

    /**
     * The request's exact total read from a top terms aggregation's own
     * groups, so it costs no statement of its own: the level's GROUP BY with
     * the rows missing its key kept as one more group, whose counts add up to
     * the relation's rows. The groups with a key are kept for the level to
     * pick its buckets from (see {@link #pickTopTerms}), under the statement it
     * would have run. Null, and the count is left to its own statement, when
     * that count is not a statement (a bare text query's count is a direct
     * call), when the level's buckets are not picked from its groups, when a
     * minimum count leaves groups out of the sum, when the level reads a field
     * some document gives several values (that document counts once in each of
     * its values' groups, so the groups add up to more than the rows), or when
     * the engine reads more groups than are picked here.
     */
    private Long totalFromTopTerms(Spec spec, Translation q) {
        if (q.principal() != null && InfinoQueryTranslator.ALL.equals(q.where())) {
            return null;
        }
        if (!picksTopTerms(spec)) {
            return null;
        }
        Grouped level = (Grouped) spec;
        List<Grouped> chain = List.of(level);
        String picked = levelInner(chain, 0, q.from(), q.where(), "", true);
        Long filteredTotal = filteredValueCounts(level, q, picked);
        if (filteredTotal != null) {
            return filteredTotal;
        }
        if (!readsValueCounts(level, q)) {
            Long fusedTotal = fusedTopTerms(level, q, picked);
            if (fusedTotal != null) {
                return fusedTotal;
            }
        }
        List<Map<String, Object>> groups = null;
        boolean walked = false;
        boolean counts = readsValueCounts(level, q);
        if (counts) {
            Long topTotal = topValueCounts(level, q, picked);
            if (topTotal != null) {
                return topTotal;
            }
            groups = valueCounts(level, q);
        }
        if (!counts || groups == null && level.source.column() == null) {
            groups = walkedTerms(level, q.from(), q.where(), false);
            walked = groups != null;
            if (!walked) {
                LevelsTogether together = levelsTogether(chainOf(level), q.from(), q.where());
                if (together != null) {
                    levelsAhead.put(picked, together);
                    return together.rows();
                }
                groups = sqlRows(levelInner(chain, 0, q.from(), q.where(), "", false) + " LIMIT " + (MAX_GROUPS_PICKED_HERE + 2));
            }
        }
        // One group more than are picked here may be the missing key's.
        if (groups == null || (!walked && groups.size() > MAX_GROUPS_PICKED_HERE + 1)) {
            readAhead.put(picked, null);
            return null;
        }
        long total = 0;
        List<Map<String, Object>> keyed = new ArrayList<>();
        for (Map<String, Object> group : groups) {
            total += asLong(group.get("doc_count"));
            if (group.get("k0") != null) {
                keyed.add(group);
            }
        }
        if (!walked && keyed.size() > MAX_GROUPS_PICKED_HERE) {
            readAhead.put(picked, null);
            return total;
        }
        readAhead.put(picked, keyed);
        if (walked) {
            fusedKeyedTotals.put(picked, rowsOf(keyed));
        }
        return total;
    }

    /** The rows counted in {@code groups}. */
    private static long rowsOf(List<Map<String, Object>> groups) {
        return groups.stream().mapToLong(group -> asLong(group.get("doc_count"))).sum();
    }

    /**
     * The request's total and a top terms level's best groups read with the
     * bound-ordered foreground of the significant_terms level right under it
     * ({@link #fencedForegroundSql} with the level's order), in one statement
     * rather than the level's own GROUP BY and then the foreground: the
     * level's first {@code size} buckets in its order, each with its size
     * (ptotal, its rows with the term or without) and its fenced rows, and
     * the counts of every row and of every row with a key, window sums over
     * every bucket. The level picks its buckets from these (see
     * {@link #pickTopTerms}) and {@link #fencedForeground} takes their rows.
     * The statement ranks the buckets as the level's window statement does.
     *
     * <p>Only for a level whose groups the request total is read from (see
     * {@link #totalFromTopTerms}), with no metric, a lone significant_terms
     * child that fencedForeground serves, and no metric there, and when its
     * buckets' fence rows fit in {@link #MAX_BATCHED_FOREGROUND_ROWS}, so the
     * statement is never read for nothing. Null otherwise, for the level's
     * own statements to run.
     */
    private Long fusedTopTerms(Grouped level, Translation q, String picked) {
        if (!(level.child instanceof Significant s)
            || !s.metrics.isEmpty()
            || !level.metrics.isEmpty()
            || !Significant.scoreFallsWithBackground(s.heuristic)
            || s.candidates <= 0
            || !backgroundHoldsForegrounds(s)) {
            return null;
        }
        int fence = fenceRows(s.candidates);
        if ((long) level.size * fence + 1 > MAX_BATCHED_FOREGROUND_ROWS) {
            return null;
        }
        Background bg = backgroundOf(s, backgroundRows(s));
        if (bg.size <= 0) {
            return null;
        }
        // The level's order over the buckets' sizes: a count or key order (totalFromTopTerms checks).
        String parentOrder = level.order("p0").replace("doc_count", "ptotal");
        List<Map<String, Object>> rows = sqlRows(
            fencedForegroundSql(List.of(level.keyExpr), s.keyExpr(), q.from(), q.where(), null, bg.size, fence, parentOrder, level.size)
        );
        long total = rows.isEmpty() ? 0 : asLong(rows.get(0).get("total"));
        long keyed = rows.isEmpty() ? 0 : asLong(rows.get(0).get("keyed_total"));
        List<Map<String, Object>> groups = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            if (asLong(row.get("rn")) == 1 && row.get("p0") != null) {
                Map<String, Object> group = new HashMap<>();
                group.put("k0", row.get("p0"));
                group.put("doc_count", row.get("ptotal"));
                groups.add(group);
            }
        }
        readAhead.put(picked, groups);
        fusedKeyedTotals.put(picked, keyed);
        fused.put(s, new Fused(q.from(), q.where(), rows));
        return total;
    }

    /**
     * Whether {@code spec} is a top terms level whose buckets are picked from
     * its groups, read ahead and summed to the request's total
     * ({@link #totalFromTopTerms}).
     */
    private static boolean picksTopTerms(Spec spec) {
        return spec instanceof Grouped level
            && level.terms
            && level.minDocCount <= 1
            && !level.source.multi()
            && !readsFigures(level)
            && joinedFilters(List.of(level)).isEmpty()
            && !ordersByMetric(level);
    }

    /**
     * Whether a metric of {@code level}, at any depth, reads a field some
     * document gives several values, from the per-document figures
     * {@link #perDocument} joins into the request's relation: a statement
     * over the plain table, as {@link #picksTopTerms} reads, has none.
     */
    private static boolean readsFigures(Grouped level) {
        List<Source> figured = new ArrayList<>();
        multiMetricSources(List.of(level), figured);
        return !figured.isEmpty();
    }

    /**
     * {@link #filteredValueCounts} for a top terms level of a request whose
     * total is already known, so the level picks its kept groups from the
     * column's value counts as the first level does; nothing for any other.
     */
    private void filteredTopTerms(Spec spec, Translation q) {
        if (keptRows == null && spec instanceof Grouped level && level.filtering != null && picksTopTerms(spec)) {
            filteredValueCounts(level, q, levelInner(List.of(level), 0, q.from(), q.where(), "", true));
        }
    }

    /**
     * {@link #topValueCounts}, or {@link #valueCounts} where that does not
     * apply, for a lone top terms level of a request whose total is already
     * known: its groups would otherwise be computed from every row of the
     * table. Nothing where those rows are read already.
     */
    private void countedTopTerms(Spec spec, Translation q) {
        if (keptRows == null && readsCounts(spec, q)) {
            Grouped level = (Grouped) spec;
            String picked = levelInner(List.of(level), 0, q.from(), q.where(), "", true);
            List<Map<String, Object>> groups = topValueCounts(level, q, picked) == null ? valueCounts(level, q) : null;
            if (groups != null) {
                readAhead.put(picked, groups.stream().filter(group -> group.get("k0") != null).toList());
            }
        }
    }

    /** Whether {@code spec} is a lone terms level whose groups the index counts, with no row read. */
    private boolean readsCounts(Spec spec, Translation q) {
        return spec instanceof Grouped level
            && level.child == null
            && level.hits.isEmpty()
            && picksTopTerms(level)
            && readsValueCounts(level, q);
    }

    /**
     * The request's total and a filtered terms level's groups over the whole
     * table, read from its column's value counts and kept by the level's
     * include/exclude here, rather than by a statement that tests the
     * pattern on every row: the engine counts a keyword column's values from
     * its term index, so only the column's distinct values cross. The groups
     * kept are read ahead for the level to pick its buckets from
     * ({@link #pickTopTerms}), with their rows as its keyed total, so
     * {@code sum_other_doc_count} counts the kept groups left out, as the
     * statement would; every row, kept or not, counts toward the total.
     *
     * <p>Only for a request that does not filter the table, over a level with
     * no metrics whose key is a keyword column it may filter so
     * ({@link Filtering#column}). Null otherwise, and when the column has
     * more than {@link #MAX_VALUES_FILTERED_HERE} values or they are too long
     * to carry across ({@link InfinoNative#valueCounts}), for the level's own
     * statement to filter them.
     */
    private Long filteredValueCounts(Grouped level, Translation q, String picked) {
        if (level.filtering == null
            || level.filtering.column() == null
            || q.principal() != null
            || !InfinoQueryTranslator.ALL.equals(q.where())
            || !level.metrics.isEmpty()) {
            return null;
        }
        String column = level.filtering.column();
        List<Map<String, Object>> counts = narrowValueCounts(q.table(), column, MAX_VALUES_FILTERED_HERE);
        if (counts == null) {
            return null;
        }
        Predicate<Object> keep = level.filtering.filter().keeps();
        long total = 0;
        long keyedTotal = 0;
        List<Map<String, Object>> kept = new ArrayList<>();
        for (Map<String, Object> row : counts) {
            long count = asLong(row.get(InfinoNative.VALUE_COUNT));
            total += count;
            Object key = row.get(column);
            if (key != null && keep.test(key)) {
                Map<String, Object> group = new HashMap<>();
                group.put("k0", key);
                group.put("doc_count", count);
                kept.add(group);
                keyedTotal += count;
            }
        }
        readAhead.put(picked, kept);
        fusedKeyedTotals.put(picked, keyedTotal);
        return total;
    }

    /**
     * The request's total and a top terms level's best groups over the whole
     * table in one engine call ({@link InfinoNative#valueCountsTop}), however
     * many values the column has: the engine counts a keyword column's values
     * from its term index, keeps the level's first
     * {@code size} in its order, and gives the count of every row with a
     * value and of every row without. Those groups are read ahead for the
     * level to pick its buckets from ({@link #pickTopTerms}), with the count
     * of every row with a value as their keyed total, so
     * {@code sum_other_doc_count} counts the groups left out exactly, as the
     * window statement does. Without this, a column of more values than are
     * picked here counted them all once and then ran the window statement
     * over the table.
     *
     * <p>Only for a level whose groups are the table's value counts
     * ({@link #readsValueCounts}), keyed by a string shown as stored, in the
     * default order (count descending, then key ascending, which the engine
     * ranks by too), and taking no more groups than are picked here. Null
     * otherwise, and when the bridge declines (a column without the keyword
     * analyzer, as on a table made before it), for the level's own reads.
     */
    private Long topValueCounts(Grouped level, Translation q, String picked) {
        if (!takesTopValueCounts(level)) {
            return null;
        }
        Map<String, Object> top = InfinoNative.valueCountsTop(q.table(), level.source.column(), level.size);
        List<Map<String, Object>> groups = topGroups(top, level.source.column());
        if (groups == null) {
            return null;
        }
        long keyedTotal = asLong(top.get("keyed_total"));
        readAhead.put(picked, groups);
        fusedKeyedTotals.put(picked, keyedTotal);
        return keyedTotal + asLong(top.get("nulls"));
    }

    /**
     * Whether a terms level over the whole table may take its groups from
     * {@link InfinoNative#valueCountsTop}: keyed by a string column shown as
     * stored, in the default order (count descending, then key ascending,
     * which the engine ranks by too), and taking no more groups than are
     * picked here.
     */
    static boolean takesTopValueCounts(Grouped level) {
        return level.terms
            && level.keyKind == KeyKind.STR
            && level.source.column() != null
            && !level.source.masked()
            && level.size <= MAX_GROUPS_PICKED_HERE
            && "doc_count DESC, {key} ASC".equals(level.orderTemplate)
            // The engine's value counts name their count column so, and refuse a field of that name.
            && !InfinoNative.VALUE_COUNT.equals(level.source.column());
    }

    /**
     * The groups of {@link InfinoNative#valueCountsTop}'s answer, in its
     * order, as a level's GROUP BY names them ({@code k0}, {@code doc_count}).
     * Null for no answer.
     */
    static List<Map<String, Object>> topGroups(Map<String, Object> top, String column) {
        if (top == null || !(top.get("rows") instanceof List<?> rows)) {
            return null;
        }
        List<Map<String, Object>> groups = new ArrayList<>(rows.size());
        for (Object o : rows) {
            Map<?, ?> row = (Map<?, ?>) o;
            Map<String, Object> group = new HashMap<>();
            group.put("k0", row.get(column));
            group.put("doc_count", row.get(InfinoNative.VALUE_COUNT));
            groups.add(group);
        }
        return groups;
    }

    /**
     * Whether a top terms level's groups are the table's value counts: a
     * request that does not filter the table, over a column no document gives
     * several values (the counts are the column's own, not its list's), a
     * missing value standing in or not, with no metrics and no include/exclude.
     */
    private static boolean readsValueCounts(Grouped level, Translation q) {
        return level.filtering == null
            && q.principal() == null
            && InfinoQueryTranslator.ALL.equals(q.where())
            && countedKey(level.source) != null
            && !level.source.multi()
            && level.metrics.isEmpty();
    }

    /** The column whose value counts are {@code source}'s, and what stands in for a missing value; null for any other source. */
    private static WalkedKey countedKey(Source source) {
        return source.column() == null ? source.rowKey() : new WalkedKey(source.column(), null);
    }

    /**
     * A top terms level's groups over the whole table, the rows missing its
     * key among them or with its stand-in's, as its GROUP BY would return them, by a direct call
     * instead of a statement (see {@link #readsValueCounts}): the engine reads
     * them from the table's statistics when those count every row exactly,
     * and runs the grouped count otherwise. Null when there are more than are
     * picked here, the missing key's group aside.
     */
    private static List<Map<String, Object>> valueCounts(Grouped level, Translation q) {
        WalkedKey key = countedKey(level.source);
        List<Map<String, Object>> rows = narrowValueCounts(q.table(), key.column(), MAX_GROUPS_PICKED_HERE + 1);
        if (rows == null) {
            return null;
        }
        Map<Object, Long> counts = new HashMap<>();
        rows.forEach(row -> counts.merge(key.of(row), asLong(row.get(InfinoNative.VALUE_COUNT)), Long::sum));
        if (counts.size() > MAX_GROUPS_PICKED_HERE + (counts.containsKey(null) ? 1 : 0)) {
            return null;
        }
        List<Map<String, Object>> groups = new ArrayList<>(counts.size());
        counts.forEach((value, count) -> {
            Map<String, Object> group = new HashMap<>();
            group.put("k0", value);
            group.put("doc_count", count);
            groups.add(group);
        });
        return groups;
    }

    /**
     * The buckets of a top terms level picked from its bare GROUP BY
     * ({@code inner}), which the engine answers from the table's statistics,
     * instead of through the window statement, which it does not: the groups
     * in the level's order, the first {@code size} kept, each carrying
     * keyed_total, the rows of every group, as the window statement's rows
     * do. An order by a metric sorts by its value
     * ({@link Metric#orderValue}). Null, for the window statement to answer, when
     * the order reads anything else or the level has more groups than are
     * worth picking here. With a {@code fusedKeyedTotal}
     * ({@link #fusedKeyedTotals}), the groups read ahead are picked from
     * however many, and that is the rows of every group.
     */
    static List<Map<String, Object>> pickTopTerms(
        Grouped level,
        String inner,
        Map<String, List<Map<String, Object>>> readAhead,
        Long fusedKeyedTotal
    ) {
        if (sortTermsOf(level.orderTemplate, level.metrics) == null) {
            return null;
        }
        // The groups the request total was read from, when it was read from
        // them (see totalFromTopTerms); a null there is a level with too many.
        List<Map<String, Object>> groups;
        if (readAhead.containsKey(inner)) {
            List<Map<String, Object>> read = readAhead.get(inner);
            if (read == null) {
                return null;
            }
            groups = read;
        } else if (MANY_GROUPS.get(inner.hashCode()) != null) {
            return null;
        } else {
            groups = sqlRows(inner + " LIMIT " + (MAX_GROUPS_PICKED_HERE + 1));
            if (groups.size() > MAX_GROUPS_PICKED_HERE) {
                MANY_GROUPS.put(inner.hashCode(), Boolean.TRUE);
            }
        }
        return topTerms(level, groups, fusedKeyedTotal);
    }

    /**
     * {@link #pickTopTerms} for terms level {@code i} under other levels: its groups read once by
     * their bare GROUP BY and ranked here under each of {@code kept}, so the engine plans no window
     * statement, whose order by an address alone is an expression of hundreds of terms. Null, for the
     * window statement to answer, for a key or an order not ranked here, for more than
     * {@link #MAX_WALKED_ROWS} groups, remembered under {@code read} ({@link #groupsRead}) by this
     * or by {@link #levelsTogether}, and for more than {@code most} buckets.
     */
    private static List<Map<String, Object>> pickNestedTerms(
        List<Grouped> chain,
        int i,
        String inner,
        int read,
        List<List<Object>> kept,
        long most
    ) {
        Grouped level = chain.get(i);
        if (!WALKED_TERMS_KEYS.contains(level.keyKind)
            || kept.size() > MAX_WALKED_ROWS
            || sortTermsOf(level.orderTemplate, level.metrics) == null
            || MANY_GROUPS.get(read) != null) {
            return null;
        }
        List<Map<String, Object>> groups = sqlRows(inner + " LIMIT " + (MAX_WALKED_ROWS + 1));
        if (groups.size() > MAX_WALKED_ROWS) {
            MANY_GROUPS.put(read, Boolean.TRUE);
            return null;
        }
        List<Map<String, Object>> rows = levelOfGroups(level, i, groups, kept, true);
        return rows == null || rows.size() > most ? null : rows;
    }

    /**
     * {@link #pickTopTerms} from the level's {@code groups}. With no
     * {@code fusedKeyedTotal}, keyed_total is the rows of these groups, and
     * more of them than are worth picking here are null.
     */
    private static List<Map<String, Object>> topTerms(Grouped level, List<Map<String, Object>> groups, Long fusedKeyedTotal) {
        List<SortTerm> order = sortTermsOf(level.orderTemplate, level.metrics);
        if (order == null || groups.size() > MAX_GROUPS_PICKED_HERE && fusedKeyedTotal == null) {
            return null;
        }
        groups = new ArrayList<>(groups);
        long keyedTotal = 0;
        for (Map<String, Object> group : groups) {
            keyedTotal += asLong(group.get("doc_count"));
        }
        if (fusedKeyedTotal != null) {
            keyedTotal = fusedKeyedTotal;
        }
        sortTerms(order, level.keyKind, "k0", groups);
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> group : groups.subList(0, Math.min(level.size, groups.size()))) {
            Map<String, Object> row = new HashMap<>(group);
            row.put("keyed_total", keyedTotal);
            out.add(row);
        }
        return out;
    }

    /**
     * One term of a top terms level's order as it is sorted here: by a
     * metric's value ({@code by}), else by count ({@code byCount}) or by key.
     */
    record SortTerm(boolean byCount, MetricPath by, boolean asc) {}

    /** The terms of an order that read no metric, as {@link #orderClause} writes them. */
    private static final Map<String, SortTerm> COUNT_AND_KEY_TERMS = Map.of(
        "doc_count DESC",
        new SortTerm(true, null, false),
        "doc_count ASC",
        new SortTerm(true, null, true),
        "{key} ASC",
        new SortTerm(false, null, true),
        "{key} DESC",
        new SortTerm(false, null, false)
    );

    /**
     * A top terms level's order ({@link Grouped#orderTemplate}) as the terms
     * it is sorted by here, or null when it reads anything else. Each term is
     * read back from the template as {@link #orderClause} wrote it: by count,
     * by key, or by one of the level's metrics where the window statement
     * sorts by its value ({@link #orderTerm}).
     */
    static List<SortTerm> sortTermsOf(String orderTemplate, List<Metric> metrics) {
        Map<String, SortTerm> known = metrics.isEmpty() ? COUNT_AND_KEY_TERMS : new LinkedHashMap<>(COUNT_AND_KEY_TERMS);
        for (MetricPath p : metricPaths(metrics)) {
            for (boolean asc : new boolean[] { true, false }) {
                known.putIfAbsent(sortTerm(p, asc), new SortTerm(false, p, asc));
            }
        }
        List<SortTerm> out = new ArrayList<>();
        String rest = orderTemplate;
        while (!rest.isEmpty()) {
            String matched = null;
            for (String term : known.keySet()) {
                boolean whole = rest.startsWith(term) && (rest.length() == term.length() || rest.startsWith(", ", term.length()));
                if (whole && (matched == null || term.length() > matched.length())) {
                    matched = term;
                }
            }
            if (matched == null) {
                return null;
            }
            out.add(known.get(matched));
            rest = rest.substring(matched.length());
            if (rest.startsWith(", ")) {
                rest = rest.substring(2);
            }
        }
        return out;
    }

    /**
     * {@code groups} sorted in {@code order} ({@link #sortTermsOf}), each
     * group's count, key and metric values read once instead of at every
     * comparison: a string key is compared by its UTF-8 bytes, so it is
     * encoded once per group rather than twice per comparison. Metric values
     * ({@link Metric#orderValue}) are compared as stock's order by an
     * aggregation does: NaN, an empty average, last in either direction.
     */
    private static void sortTerms(List<SortTerm> order, KeyKind keyKind, String keyAlias, List<Map<String, Object>> groups) {
        if (groups.size() < 2) {
            return;
        }
        record Keyed(Map<String, Object> group, long count, Comparable<Object> key, double[] values) {}
        Comparator<Keyed> by = null;
        List<MetricPath> paths = new ArrayList<>();
        for (SortTerm term : order) {
            Comparator<Keyed> c;
            if (term.by() != null) {
                int i = paths.size();
                paths.add(term.by());
                c = (a, b) -> Comparators.compareDiscardNaN(a.values()[i], b.values()[i], term.asc());
            } else {
                c = term.byCount()
                    ? Comparator.comparingLong(Keyed::count)
                    : Comparator.comparing(Keyed::key, Comparator.nullsLast(Comparator.naturalOrder()));
                if (!term.asc()) {
                    c = c.reversed();
                }
            }
            by = by == null ? c : by.thenComparing(c);
        }
        List<Keyed> keyed = new ArrayList<>(groups.size());
        for (Map<String, Object> group : groups) {
            double[] values = new double[paths.size()];
            for (int i = 0; i < values.length; i++) {
                values[i] = paths.get(i).metric().orderValue(paths.get(i).stat(), group);
            }
            keyed.add(new Keyed(group, asLong(group.get("doc_count")), sortKey(keyKind, group.get(keyAlias)), values));
        }
        keyed.sort(by);
        for (int i = 0; i < keyed.size(); i++) {
            groups.set(i, keyed.get(i).group());
        }
    }

    /** A present key of {@code kind} as a value whose natural order is the engine's; null stays null. */
    @SuppressWarnings("unchecked")
    private static Comparable<Object> sortKey(KeyKind kind, Object key) {
        if (key == null) {
            return null;
        }
        Comparable<?> out = switch (kind) {
            case STR -> new BytesRef(key.toString());
            case IP -> InfinoIp.encoded(key);
            case BOOL -> asBoolean(key);
            case LONG, DATE -> asLong(key);
            case DOUBLE -> asDouble(key, 0.0);
        };
        return (Comparable<Object>) out;
    }

    /**
     * The top hits {@code hits} of every bucket level {@code i} kept: one window statement
     * per top_hits, the window partitioned by the level's keys over the rows
     * of the kept buckets, the first {@code from + size} of each bucket in the
     * request's order. A document stands in the bucket of each value it gives
     * a level's field. Many buckets are read {@link #MAX_PARENT_TUPLES} at a
     * time. Keyed by the bucket's key tuple, one row list per top_hits in
     * spec order.
     */
    private static Map<List<String>, List<List<Map<String, Object>>>> levelHits(
        List<Grouped> chain,
        int i,
        List<TopHits> hits,
        List<List<Object>> kept,
        String from,
        String where
    ) {
        Map<List<String>, List<List<Map<String, Object>>>> out = new HashMap<>();
        if (hits.isEmpty() || kept.isEmpty()) {
            return out;
        }
        if (kept.size() > MAX_PARENT_TUPLES) {
            for (int start = 0; start < kept.size(); start += MAX_PARENT_TUPLES) {
                List<List<Object>> some = kept.subList(start, Math.min(kept.size(), start + MAX_PARENT_TUPLES));
                out.putAll(levelHits(chain, i, hits, some, from, where));
            }
            return out;
        }
        String in = " AND " + bucketsRestriction(chain, kept, i + 1, false);
        List<String> keyExprs = new ArrayList<>();
        List<String> keyCols = levelKeyCols(chain, i);
        List<Source> multi = levelMultiKeys(chain, i);
        List<String> aliases = new ArrayList<>();
        for (int j = 0; j <= i; j++) {
            keyExprs.add(partitionKey(chain.get(j), chain.get(j).keyExpr));
            aliases.add("k" + j);
        }
        for (int h = 0; h < hits.size(); h++) {
            TopHits th = hits.get(h);
            List<String> cols = new ArrayList<>(aliases);
            cols.add(InfinoQueryTranslator.OSID);
            cols.add(InfinoQueryTranslator.SOURCE);
            cols.addAll(th.rowColumns());
            String ranked;
            if (keysAreValues(keyCols, multi)) {
                ranked = "SELECT t.*, " + String.join(", ", keyCols) + ", ROW_NUMBER() OVER (PARTITION BY " + String.join(", ", keyExprs) + " ORDER BY " + th.order() + ") AS hit_rank FROM "
                    + aliased(multi.isEmpty() ? from : valuesRelation(from, multi, true), "t") + " WHERE (" + where + ")" + in;
            } else {
                // Two values of a document may share a bucket, which holds it once.
                List<String> key = documentKey(from);
                ranked = "SELECT t.*, " + String.join(", ", aliases) + ", ROW_NUMBER() OVER (PARTITION BY " + String.join(", ", aliases) + " ORDER BY " + th.order() + ") AS hit_rank FROM ("
                    + bucketDocuments(key, keyCols, valuesRelation(from, multi) + " " + VALUE_ROWS, "(" + where + ")" + in) + ") " + BUCKET_KEYS + " JOIN " + aliased(from, "t") + " ON "
                    + sameDocument("t", key, BUCKET_KEYS, documentNames(key, BUCKET_DOC));
            }
            String first = ") WHERE hit_rank <= " + th.fetch() + " ORDER BY hit_rank";
            for (Map<String, Object> row : sqlRows("SELECT " + String.join(", ", cols) + " FROM (" + ranked + first)) {
                List<List<Map<String, Object>>> perSpec = out.computeIfAbsent(tupleKey(keysOf(row, i + 1)), k -> new ArrayList<>());
                while (perSpec.size() < hits.size()) {
                    perSpec.add(new ArrayList<>());
                }
                perSpec.get(h).add(row);
            }
        }
        return out;
    }

    /**
     * The rows in the parent levels' buckets, for the tuples they kept: over
     * rows that each hold one value of a field ({@code perValue},
     * {@link Grouped#rowPredicate}), else over the documents
     * ({@link Grouped#docPredicate}) of {@code from} that {@code where}
     * keeps (null over rows). Where every level's bucket is its key
     * itself ({@link Grouped#keyedByEquality}), the tuples are one list,
     * {@code k0 IN (a, ..) AND k1 IN (b, ..) AND (k0, k1) IN ((a, b), ..)},
     * whose connectives grow with the depth, not with how many buckets the
     * levels keep: a deep nesting keeps many, and the engine refuses a
     * statement past a fixed count of connectives. Each key's own list lets
     * the engine skip the files that hold none of that key's values, which it
     * cannot read off the row-value list. The tuples missing the same keys are a
     * list of their other keys beside {@code k0 IS NULL}. A tuple under a
     * level whose bucket is a range is {@code (k0 = a AND k1 = b)} in an
     * OR beside the list. The engine's planner reads a row value by its first
     * element alone, which must be a column or a literal, so the row value is
     * led by a level whose key is a column ({@link #leadLevel}), both sides in
     * that order; only when no level's key is a column do the tuples stay out
     * of the list. A negative number is a negation to the planner, not a
     * literal, so a tuple whose leading key is one keeps its own predicate.
     */
    private static String tupleRestriction(List<Grouped> chain, List<List<Object>> kept, int level, boolean perValue, String from, String where) {
        if (kept.size() > 1 && kept.stream().anyMatch(tuple -> tuple.subList(0, level).contains(null))) {
            Map<List<Integer>, List<List<Object>>> byHeld = new LinkedHashMap<>();
            for (List<Object> tuple : kept) {
                List<Integer> held = IntStream.range(0, level).filter(j -> tuple.get(j) != null).boxed().toList();
                byHeld.computeIfAbsent(held, k -> new ArrayList<>()).add(held.stream().map(tuple::get).toList());
            }
            List<String> alike = new ArrayList<>(byHeld.size());
            byHeld.forEach((held, tuples) -> {
                List<String> ands = new ArrayList<>();
                for (int j = 0; j < level; j++) {
                    if (!held.contains(j)) {
                        ands.add(perValue ? chain.get(j).rowPredicate(null) : chain.get(j).docPredicate(null, from, where));
                    }
                }
                if (!held.isEmpty()) {
                    ands.add(tupleRestriction(held.stream().map(chain::get).toList(), tuples, held.size(), perValue, from, where));
                }
                alike.add("(" + String.join(" AND ", ands) + ")");
            });
            return "(" + String.join(" OR ", alike) + ")";
        }
        boolean listed = kept.size() > 1;
        for (int j = 0; j < level && listed; j++) {
            listed = chain.get(j).keyedByEquality(perValue);
        }
        int lead = level == 1 ? 0 : leadLevel(chain, level);
        listed = listed && lead >= 0;
        List<Integer> order = new ArrayList<>(level);
        order.add(Math.max(lead, 0));
        for (int j = 0; j < level; j++) {
            if (j != lead) {
                order.add(j);
            }
        }
        List<String> ors = new ArrayList<>();
        List<Set<String>> perKey = new ArrayList<>(level);
        for (int j = 0; j < level; j++) {
            perKey.add(new LinkedHashSet<>());
        }
        Set<String> rows = new LinkedHashSet<>();
        for (List<Object> tuple : kept) {
            List<Object> keys = tuple.subList(0, level);
            List<String> literals = null;
            if (listed && !keys.contains(null) && !negativeLead(chain, keys, lead, level)) {
                literals = new ArrayList<>(level);
                for (int j = 0; j < level; j++) {
                    literals.add(Grouped.keyLiteral(chain.get(j).keyKind, keys.get(j)));
                }
            }
            if (literals != null) {
                List<String> row = new ArrayList<>(level);
                for (int j : order) {
                    perKey.get(j).add(literals.get(j));
                    row.add(literals.get(j));
                }
                rows.add("(" + String.join(", ", row) + ")");
                continue;
            }
            List<String> ands = new ArrayList<>();
            for (int j = 0; j < level; j++) {
                Grouped g = chain.get(j);
                ands.add(perValue ? g.rowPredicate(tuple.get(j)) : g.docPredicate(tuple.get(j), from, where));
            }
            ors.add("(" + String.join(" AND ", ands) + ")");
        }
        if (!rows.isEmpty()) {
            List<String> lists = new ArrayList<>(level + 1);
            List<String> keyExprs = new ArrayList<>(level);
            for (int j : order) {
                keyExprs.add(chain.get(j).keyExpr);
                lists.add(chain.get(j).keyExpr + " IN (" + String.join(", ", perKey.get(j)) + ")");
            }
            if (level == 1) {
                ors.add(0, lists.get(0));
            } else {
                lists.add("(" + String.join(", ", keyExprs) + ") IN (" + String.join(", ", rows) + ")");
                ors.add(0, "(" + String.join(" AND ", lists) + ")");
            }
        }
        return "(" + String.join(" OR ", ors) + ")";
    }

    /**
     * The rows in the buckets {@code kept} of the first {@code count} levels of {@code chain}, {@code all} of those the levels
     * kept or a part of them. A histogram's buckets are spanned ({@link Grouped#rowsAround}), as hundreds of ranges are slow to
     * check and pass the engine's limit of connectives. Where that lets in the rows of other buckets, {@link #inBuckets} leaves them out.
     */
    private static String bucketsRestriction(List<Grouped> chain, List<List<Object>> kept, int count, boolean all) {
        List<Integer> named = new ArrayList<>(count);
        List<String> conditions = new ArrayList<>();
        boolean others = !all;
        for (int j = 0; j < count; j++) {
            Grouped level = chain.get(j);
            if (level.terms) {
                named.add(j);
                others |= !conditions.isEmpty();
                continue;
            }
            int at = j;
            others |= level.minDocCount > 1 || level.builder instanceof CompositeAggregationBuilder;
            conditions.add(level.rowsAround(kept.stream().map(bucket -> bucket.get(at)).toList()));
            if (level.within != null) {
                conditions.add(level.within);
            }
        }
        boolean missing = kept.stream().anyMatch(bucket -> named.stream().anyMatch(j -> bucket.get(j) == null));
        if (named.size() == count && !missing || kept.size() == 1) {
            return tupleRestriction(chain, kept, count, true, null, null);
        }
        if (others || missing) {
            String each = tupleRestriction(chain, kept, count, true, null, null);
            if (connectives(each) <= MAX_REPEATED_CONNECTIVES) {
                return each;
            }
        }
        // Each key's own list lets the engine skip files, which it cannot by a row of several keys.
        for (int j : named) {
            List<List<Object>> keys = kept.stream().map(bucket -> bucket.subList(j, j + 1)).distinct().toList();
            conditions.add(tupleRestriction(List.of(chain.get(j)), keys, 1, true, null, null));
        }
        if (others || named.size() > 1 || missing) {
            conditions.add(inBuckets(chain, kept, count));
        }
        return "(" + String.join(" AND ", conditions) + ")";
    }

    /** The rows whose keys of the first {@code count} levels are those of a bucket of {@code kept}, by a join with a list of them. */
    private static String inBuckets(List<Grouped> chain, List<List<Object>> kept, int count) {
        List<String> names = new ArrayList<>(count);
        List<String> same = new ArrayList<>(count);
        for (int j = 0; j < count; j++) {
            int at = j;
            Grouped level = chain.get(j);
            String name = KEPT_KEY + j;
            names.add(name);
            String value = level.keyKind == KeyKind.DATE ? "arrow_cast(" + name + ", " + UTC_MILLIS + ")" : name;
            boolean missing = kept.stream().anyMatch(bucket -> bucket.get(at) == null);
            same.add(value + (missing ? " IS NOT DISTINCT FROM " : " = ") + partitionKey(level, level.keyExpr));
        }
        List<String> buckets = new ArrayList<>(kept.size());
        for (List<Object> bucket : kept) {
            List<String> keys = new ArrayList<>(count);
            for (int j = 0; j < count; j++) {
                Object key = bucket.get(j);
                KeyKind kind = chain.get(j).keyKind;
                keys.add(key == null ? "NULL" : kind == KeyKind.DATE ? Long.toString(asLong(key)) : Grouped.keyLiteral(kind, key));
            }
            buckets.add("(" + String.join(", ", keys) + ")");
        }
        return "EXISTS (SELECT 1 FROM (VALUES " + String.join(", ", buckets) + ") AS " + KEPT_KEY + "(" + String.join(", ", names) + ") WHERE " + String.join(" AND ", same) + ")";
    }

    /** Whether the key {@code keys} give the leading level is a negative number, which the planner reads as a negation. */
    private static boolean negativeLead(List<Grouped> chain, List<Object> keys, int lead, int level) {
        return level > 1 && chain.get(lead).keyKind == KeyKind.LONG && asLong(keys.get(lead)) < 0;
    }

    /**
     * The parent level, of the first {@code level}, whose key leads a row value
     * of their keys: the first whose key is a column and never negative (not
     * a long), else the first whose key is a column; -1 when none is.
     */
    private static int leadLevel(List<Grouped> chain, int level) {
        int column = -1;
        for (int j = 0; j < level; j++) {
            Grouped g = chain.get(j);
            if (g.keyIsColumn()) {
                if (g.keyKind != KeyKind.LONG) {
                    return j;
                }
                if (column < 0) {
                    column = j;
                }
            }
        }
        return column;
    }

    /** The rows of each level by the keys of the bucket they are under ({@link #parentKey}), in their order. */
    private static List<Map<List<String>, List<Map<String, Object>>>> byParent(List<List<Map<String, Object>>> rowsByLevel) {
        List<Map<List<String>, List<Map<String, Object>>>> out = new ArrayList<>(rowsByLevel.size());
        for (List<Map<String, Object>> rows : rowsByLevel) {
            Map<List<String>, List<Map<String, Object>>> under = new HashMap<>();
            int depth = out.size();
            rows.forEach(row -> under.computeIfAbsent(parentKey(row, depth), parent -> new ArrayList<>()).add(row));
            out.add(under);
        }
        return out;
    }

    /** Build level {@code depth} for the parent bucket whose keys are {@code prefix}, with what {@code underLeaf} builds under each of the last level's (null for nothing). */
    private InternalAggregation fold(
        List<Grouped> chain,
        int depth,
        List<Object> prefix,
        List<Map<List<String>, List<Map<String, Object>>>> rowsByLevel,
        List<Map<List<String>, List<List<Map<String, Object>>>>> hitsByLevel,
        List<ParentCounts> countsByLevel,
        long parentTotal,
        BiFunction<List<Object>, Long, List<InternalAggregation>> underLeaf
    ) {
        Grouped level = chain.get(depth);
        String keyAlias = "k" + depth;
        List<String> parent = tupleKey(prefix);
        return level.build(rowsByLevel.get(depth).getOrDefault(parent, List.of()), keyAlias, row -> {
            List<Object> keys = new ArrayList<>(prefix);
            keys.add(row.get(keyAlias));
            long docCount = asLong(row.get("doc_count"));
            // Only a level with top hits looks its bucket's up, and only a
            // child aggregation reads the bucket's predicate: a histogram's
            // thousands of buckets otherwise build both for nothing.
            List<InternalAggregation> topHits = level.hits.isEmpty()
                ? List.of()
                : builtHits(level.hits, hitsByLevel.get(depth).get(tupleKey(keys)), docCount);
            List<InternalAggregation> nested = List.of();
            if (depth + 1 < chain.size()) {
                nested = List.of(fold(chain, depth + 1, keys, rowsByLevel, hitsByLevel, countsByLevel, docCount, underLeaf));
            } else if (underLeaf != null) {
                nested = underLeaf.apply(keys, docCount);
            }
            return level.subs(row, topHits, nested);
        }, parentTotal, countsByLevel.get(depth).other().getOrDefault(parent, 0L), countsByLevel.get(depth).error(parent));
    }

    /** A key tuple as each key's {@link #keyString}, apart, so no key's text can run into the next's. */
    private static List<String> tupleKey(List<Object> tuple) {
        List<String> out = new ArrayList<>(tuple.size());
        for (Object key : tuple) {
            out.add(keyString(key));
        }
        return out;
    }

    /** {@code key} with -0.0 as 0.0, as groups hold it; without a literal zero, for which the engine may put a column equal to it. */
    private static String partitionKey(Grouped level, String key) {
        return level.keyKind == KeyKind.DOUBLE ? "(" + key + ") + ((" + key + ") - (" + key + "))" : key;
    }

    private static String keyString(Object key) {
        if (key == null) {
            return NULL_KEY;
        }
        // An integral key as itself: through a double, longs past 2^53 such as
        // 9007199254740992 and 9007199254740993 would print the same.
        if (key instanceof Long || key instanceof Integer || key instanceof Short || key instanceof Byte) {
            return key.toString();
        }
        if (key instanceof Number n) {
            // As a statement's row gives it, so a key worked out here and one read meet; both zeros are one key.
            Object read = jsonNumber(n.doubleValue() + 0.0);
            return read == null ? n.toString() : read.toString();
        }
        return key.toString();
    }

    // ---- values ----

    static long asLong(Object v) {
        if (v instanceof Number n) {
            return n.longValue();
        }
        if (v instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                return 0;
            }
        }
        return 0;
    }

    static double asDouble(Object v, double dflt) {
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        if (v instanceof String s) {
            try {
                return Double.parseDouble(s);
            } catch (NumberFormatException e) {
                return dflt;
            }
        }
        return dflt;
    }

    /**
     * A boolean key as the bridge returns it: a JSON {@code true} or
     * {@code false}, which the row parser reads as a Boolean. Anything else is
     * refused rather than read as false, which would put every key in one
     * place in a key order.
     */
    static boolean asBoolean(Object v) {
        if (v instanceof Boolean b) {
            return b;
        }
        if ("true".equals(v) || "false".equals(v)) {
            return "true".equals(v);
        }
        throw new IllegalStateException("a boolean key arrived as " + v);
    }
}
