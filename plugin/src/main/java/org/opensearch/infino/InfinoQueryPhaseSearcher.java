/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.grouping.CollapseTopFieldDocs;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SparseFixedBitSet;
import org.opensearch.common.cache.Cache;
import org.opensearch.common.cache.CacheBuilder;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.common.time.DateFormatter;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.mapper.IdFieldMapper;
import org.opensearch.index.fieldvisitor.FieldsVisitor;
import org.opensearch.index.mapper.Uid;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.infino.InfinoSearch.SortSpec;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationProcessor;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.PipelineAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.ScrollContext;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QueryCollectorContext;
import org.opensearch.search.query.QueryPhaseSearcher;
import org.opensearch.search.query.QueryPhaseSearcherWrapper;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.Supplier;

/**
 * The query phase of a shard of a shard-mode index ({@code index.infino.mode: shard}),
 * answered from the shard's table; every other shard gets the stock phase.
 *
 * <p>The shard plans from the search as the client wrote it (see
 * {@link InfinoQueryExt}) with proxy mode's planner and hit statement
 * ({@link InfinoSearch#plan}, {@link InfinoSearch#page}), under what the
 * security plugin lets the user see, so both modes serve the same requests
 * the same way. Each hit is kept whole, as proxy mode builds it
 * (source filtered and masked, requested fields, script fields, collapse
 * value), for the shard's fetch phase to hand out ({@link InfinoFetchSubPhase});
 * the shard result names each hit by its document in the shard's Lucene
 * skeleton, as any shard's does.
 *
 * <p>The coordinating node merges the shards' results as it merges any
 * shard's: a sorted page carries each hit's sort values (with the id the
 * table breaks ties on), a collapsed one its collapse value, and the
 * aggregations are the table's, which the coordinating node reduces. A
 * cardinality or percentiles result is built from the engine's exact values
 * and cannot be merged from the shards' parts, so when one is asked for
 * over several shards (of one index or of several), each shard gives where
 * its rows are in its place, and the coordinating node answers it once over
 * every reached shard's table, each at its shard's cut (see
 * {@link InfinoExactAggregation}). Every shard
 * reads {@code now} as the coordinating node set it, and a search whose
 * translation reads it is not kept in the shard request cache (see
 * {@link #beforeQueryPhase}). A scroll pages in a
 * fixed order, the id's when the request names none: each round resumes
 * after the last hit the coordinating node handed out from this shard, as
 * proxy mode's scroll resumes after its last.
 */
public class InfinoQueryPhaseSearcher implements QueryPhaseSearcher {

    /** Hits a query phase keeps for its fetch phase; past this, the oldest go, and their fetch reads the table again. */
    private static final long MAX_KEPT_HITS = 100_000;
    /** How long a kept hit waits for its fetch phase. */
    private static final TimeValue KEPT_HIT_TTL = TimeValue.timeValueMinutes(5);
    /** How a date sort value read back from the table as text is parsed to the epoch millis a sort compares. */
    private static final String SORT_DATE_FORMAT = "strict_date_optional_time||epoch_millis";
    /** Pages holding a row its reader does not know that one later scroll round reads at most (see scrollRows). */
    private static final int MAX_SCROLL_PAGES = 100;
    /**
     * The refusal of a search that returns hits from a copy whose skeleton
     * is being rebuilt ({@link InfinoEngine#answersSearches}), followed by
     * the shard: its page would leave out rows its total counts, so it
     * answers 503, as a shard that is not ready does, until the rebuild is
     * done. A count or an aggregation is answered meanwhile.
     */
    static final String SKELETON_INCOMPLETE = "[infino] the index is rebuilding its documents from its table and answers "
        + "searches that return hits once every row has one; try again shortly: ";

    /** The hits of each shard's query phase, by search, shard and id, until its fetch phase takes them. */
    private static final Cache<String, SearchHit> KEPT = CacheBuilder.<String, SearchHit>builder()
        .setMaximumWeight(MAX_KEPT_HITS)
        .setExpireAfterAccess(KEPT_HIT_TTL)
        .build();

    /**
     * What each shard of a scroll sorted by a field has handed out, by the
     * shard's scroll context; dropped with the context (see {@link HandedOut}).
     */
    private static final Map<ScrollContext, HandedOut> HANDED_OUT = Collections.synchronizedMap(new WeakHashMap<>());

    private final QueryPhaseSearcher fallback = new QueryPhaseSearcherWrapper();

    /**
     * The documents one shard of a scroll sorted by a field has handed out. An
     * update writes a document again as a new row, after every row written
     * before it, and the reader the scroll holds still has its id, so a
     * later round reads the new row again when its sort values tie with the
     * cursor's or moved past it: a hunt that tags each document it is handed
     * would be handed the same one without end. Stock's scroll reads the
     * point in time it opened at and hands each document out once, so a
     * later round skips the documents handed out already. A scroll ordered
     * by the id resumes after an id and never meets one again, so it keeps
     * none.
     *
     * <p>A document is kept as its number in the reader the scroll holds:
     * the scroll keeps that reader for its whole life, so a number names the
     * same id in every round. The set keeps a bit per document only in the
     * blocks of 4,096 it has handed one out of: a scroll of a thousand
     * documents of a ten-million-document shard keeps about 50 KB, one that
     * hands out all ten million about 1.3 MB, where an id each took about
     * 100 bytes. Which ones were handed out cannot be dropped as the cursor
     * passes their sort values: an update can move a document's sort value
     * past the cursor, the case this guards.
     */
    private static final class HandedOut {
        private final SparseFixedBitSet docs;
        /** The last round's documents from this shard, in order. */
        private List<ScoreDoc> roundDocs = List.of();

        HandedOut(int maxDoc) {
            // The set holds at least one document; an empty shard's reader has none.
            docs = new SparseFixedBitSet(Math.max(1, maxDoc));
        }

        /**
         * Count the last round's documents up to {@code lastEmitted}, the last
         * one handed out from this shard, as handed out; the rest come again.
         * When it is none of them, none of the last round's was handed out.
         * Over several shards the coordinating node records the last document
         * only for a shard it took one from, so a shard it took none from
         * still holds an earlier round's: handed out already, and never one
         * of the last round's, which skipped those.
         */
        synchronized void settle(ScoreDoc lastEmitted) {
            int upTo = -1;
            if (lastEmitted != null && !docs.get(lastEmitted.doc)) {
                for (int i = 0; i < roundDocs.size(); i++) {
                    if (roundDocs.get(i).doc == lastEmitted.doc) {
                        upTo = i;
                        break;
                    }
                }
            }
            for (int i = 0; i <= upTo; i++) {
                docs.set(roundDocs.get(i).doc);
            }
            roundDocs = List.of();
        }

        /** Record the documents this round reads from the shard. */
        synchronized void round(List<ScoreDoc> read) {
            roundDocs = read;
        }

        synchronized boolean handedOut(int doc) {
            return docs.get(doc);
        }
    }

    /** Whether a shard's index is served by its table in shard mode. */
    static boolean isEngineShard(SearchContext context) {
        try {
            return InfinoPlugin.inShardMode(context.indexShard().indexSettings().getSettings());
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** The hit a query phase kept for the fetch phase of {@code request} on {@code shard}, taken; null when none is kept. */
    static SearchHit take(String request, ShardId shard, String id) {
        String key = key(request, shard, id);
        SearchHit hit = KEPT.get(key);
        if (hit != null) {
            KEPT.invalidate(key);
        }
        return hit;
    }

    private static String key(String request, ShardId shard, String id) {
        return request + '\u0000' + shard + '\u0000' + id;
    }

    @Override
    public boolean searchWith(
        SearchContext context,
        ContextIndexSearcher searcher,
        Query query,
        LinkedList<QueryCollectorContext> collectors,
        boolean hasFilterCollector,
        boolean hasTimeout
    ) throws IOException {
        if (!isEngineShard(context)) {
            return fallback.searchWith(context, searcher, query, collectors, hasFilterCollector, hasTimeout);
        }
        try (ThreadContext.StoredContext reading = InfinoServices.readingFor(context.getTask())) {
            serve(context, searcher);
        }
        // Nothing to rescore: the table's order is the answer.
        return false;
    }

    @Override
    public AggregationProcessor aggregationProcessor(SearchContext context) {
        if (!isEngineShard(context)) {
            return fallback.aggregationProcessor(context);
        }
        // The aggregations are computed with the hits (see serve): no
        // collector is set up over the Lucene skeleton, which holds no values.
        return new AggregationProcessor() {
            @Override
            public void preProcess(SearchContext searchContext) {}

            @Override
            public void postProcess(SearchContext searchContext) {}
        };
    }

    /**
     * The time {@code now} means on this shard. A search routed to be kept
     * in the shard request cache ({@link InfinoQueryExt#CACHED_REQUEST})
     * carries no clock in its ext, which the cache keys on: it reads the
     * coordinating node's clock from the shard request, which the cache
     * leaves out of its key, as a stock shard reads it.
     */
    private static long clock(SearchContext context, InfinoQueryExt carried) {
        return kept(carried) ? context.request().nowInMillis() : carried.nowMillis();
    }

    private static boolean kept(InfinoQueryExt carried) {
        return carried != null && InfinoQueryExt.CACHED_REQUEST.equals(carried.request());
    }

    /**
     * Before the shard request cache is consulted for a search routed to
     * be kept: the shard translates it as its query phase will, and marks
     * it not cacheable when the translation read the clock, as a stock
     * shard marks a search whose parsing asked for the time. Any place a
     * translation turns {@code now} into a time reads it through
     * {@link InfinoClock}, so a {@code now} inside query text, an
     * aggregation's filter or a date range is caught wherever it is
     * written. A search the shard cannot translate is not kept either, nor
     * one on a copy that may not fill the cache ({@link #fillsRequestCache}).
     */
    static void beforeQueryPhase(SearchContext context) {
        if (!isEngineShard(context)) {
            return;
        }
        InfinoQueryExt carried = InfinoQueryExt.carried(context.request().source());
        if (!kept(carried)) {
            return;
        }
        boolean keep;
        try (ThreadContext.StoredContext reading = InfinoServices.readingFor(context.getTask())) {
            keep = fillsRequestCache(context) && readsClock(context, carried) == false;
        } catch (RuntimeException e) {
            keep = false;
        }
        if (keep == false) {
            context.getQueryShardContext().setIsCacheable(false);
        }
    }

    /**
     * Whether this copy of the shard may fill the shard request cache: only
     * its primary. The cache keys on the copy's skeleton reader, and a
     * replica's reader does not say what its table holds: the replica reads
     * a table another node writes, through a connection that may see it up
     * to a second late, while its reader stays the same. A count it read
     * too early would be served for that reader's life. A replica still
     * answers every search; it only does not keep the answer. A replica
     * becoming primary starts keeping them once it has written its history
     * into the table ({@link InfinoEngine#fillsRequestCache}). Nor is an
     * answer kept while the reader holds writes the table does not yet
     * ({@link InfinoEngine#aheadOfTable}): they land later with no new
     * reader, and a count kept before would be served after.
     */
    private static boolean fillsRequestCache(SearchContext context) {
        ShardId shard = context.indexShard().shardId();
        return context.indexShard().routingEntry().primary()
            && InfinoEngine.fillsRequestCache(shard)
            && !InfinoEngine.aheadOfTable(
                InfinoPlugin.tables().ensure(context.indexShard().indexSettings().getIndexMetadata(), shard.id()),
                readerVersion(context.searcher())
            );
    }

    /** Whether translating the search for this shard reads the clock: its query, sorts, filters and aggregations. */
    private static boolean readsClock(SearchContext context, InfinoQueryExt carried) {
        ShardId shardId = context.indexShard().shardId();
        String table = InfinoPlugin.tables().forRead(context.indexShard().indexSettings().getIndexMetadata(), shardId.id());
        InfinoAccess access = InfinoAccess.searching(shardId.getIndexName());
        SearchSourceBuilder source = carried.source();
        long now = context.request().nowInMillis();
        return InfinoClock.reads(() -> {
            InfinoSearch.Plan plan = InfinoSearch.plan(table, source, now, access);
            int position = 0;
            for (AggregationBuilder b : InfinoSearch.builders(source)) {
                InfinoAggregationProcessor.Spec.of(
                    b,
                    plan.cols(),
                    table,
                    List.of(table),
                    qb -> InfinoQueryTranslator.predicate(qb, plan.cols(), table, now),
                    access,
                    position++,
                    context.request().numberOfShards() > 1,
                    now
                );
            }
        });
    }

    private static void serve(SearchContext context, ContextIndexSearcher searcher) throws IOException {
        InfinoQueryExt carried = InfinoQueryExt.carried(context.request().source());
        if (carried == null) {
            throw new IllegalStateException("[infino] a search of a shard-mode index reached its shard without the search as written");
        }
        ShardId shardId = context.indexShard().shardId();
        Index index = shardId.getIndex();
        String table = InfinoPlugin.tables().forRead(context.indexShard().indexSettings().getIndexMetadata(), shardId.id());
        ScrollContext scroll = context.scrollContext();
        // A search that returns hits names skeleton documents; one that returns
        // none (a count, an aggregation) reads the table alone.
        boolean returnsHits = scroll != null || carried.source().size() != 0;
        if (returnsHits && !InfinoEngine.answersSearches(shardId, table, readerVersion(searcher))) {
            throw new InfinoNative.InfinoException(SKELETON_INCOMPLETE + shardId, RestStatus.SERVICE_UNAVAILABLE);
        }
        // What the security plugin lets the user see, narrowed to what a filtering
        // alias the search reached the index through keeps: the cluster resolved
        // it for this shard, as it does for a stock shard (null: the index whole).
        // The coordinating node checked the table answers it (InfinoAliasFilter).
        AliasFilter aliases = context.request().getAliasFilter();
        InfinoAccess access = InfinoAccess.searching(index.getName())
            .filteredBy(aliases == null ? null : aliases.getQueryBuilder());

        if (scroll != null && carried.source().terminateAfter() > 0) {
            throw new IllegalArgumentException(InfinoSearch.TERMINATE_AFTER_SCROLL);
        }
        boolean laterRound = scroll != null && scroll.totalHits != null;
        HandedOut handed = scroll == null || InfinoSearch.scrollsById(carried.source())
            ? null
            : HANDED_OUT.computeIfAbsent(scroll, s -> new HandedOut(searcher.getIndexReader().maxDoc()));
        if (handed != null && laterRound) {
            handed.settle(scroll.lastEmittedDoc);
        }
        // The sorts a later round's last hit carries values of, read only when it resumes from them.
        Supplier<List<SortSpec>> roundSorts = () -> InfinoSearch.plan(table, InfinoSearch.scrollSource(carried.source()), clock(context, carried), access)
            .sorts();
        SearchSourceBuilder source = scroll == null ? carried.source() : scrollRound(carried.source(), scroll, laterRound, searcher, roundSorts);
        // The coordinating node's clock, so every shard reads `now` the same.
        long now = clock(context, carried);
        // The rows this search's skeleton reader holds, as a stock shard's search sees its reader.
        Long cut = InfinoEngine.visibleSeqNo(table, readerVersion(searcher));
        long generation = InfinoEngine.generation(context.indexShard().indexSettings().getUUID());
        InfinoSearch.Plan plan = visibleTo(InfinoSearch.plan(table, source, now, access), cut, generation);
        if (scroll != null && plan.ranksByScore()) {
            throw new IllegalArgumentException(InfinoSearch.SCORE_SORT_SCROLL);
        }

        Collection<AggregationBuilder> builders = InfinoSearch.builders(source);
        // A cardinality or percentiles result is built from the engine's exact
        // values, and a minimum count holds for the shards' counts together:
        // the coordinating node cannot merge either from the shards' parts. When
        // the search reaches more shards than this one, the
        // coordinating node answers each such aggregation once, over every
        // reached shard's table (see InfinoExactAggregation), and this shard
        // gives where its rows are in its place.
        boolean atCoordinator = carried.exactAtCoordinator();
        List<AggregationBuilder> here = new ArrayList<>();
        for (AggregationBuilder b : builders) {
            if (!atCoordinator || !InfinoAggregationProcessor.answeredOnce(List.of(b))) {
                here.add(b);
            }
        }
        boolean deferred = here.size() < builders.size();
        boolean exact = trackTotal(source);
        boolean sharedTotal = !here.isEmpty() && !deferred && plan.vector() == null && plan.postWhere() == null && exact;
        boolean countWithAggs = sharedTotal && source.size() == 0;
        // A total the aggregations take as their population is counted in full
        // (see InfinoSearch.search); a scroll's next round resumes from this
        // round's last hit (see scrollRound).
        // A search of this shard alone cuts its window from this page: the hits
        // before it need no source. They are not kept, so a fetch that does ask
        // for one reads it again (see InfinoFetchSubPhase).
        int sourceFrom = scroll == null && context.request().numberOfShards() == 1 ? Math.max(0, source.from()) : 0;
        InfinoSearch.Page page = InfinoSearch.page(index, plan, source, !countWithAggs, scroll == null && !sharedTotal, scroll != null, sourceFrom);
        long total = page.total();
        if (!builders.isEmpty()) {
            // A search over several shards (this index's, or other indices')
            // is reduced on the coordinating node from each shard's groups.
            boolean shardOfMany = context.request().numberOfShards() > 1;
            InfinoAggregationProcessor processor = new InfinoAggregationProcessor(index, shardOfMany);
            InternalAggregations answered = InternalAggregations.EMPTY;
            if (!here.isEmpty()) {
                InfinoAggregationProcessor.Counted counted = processor.evaluate(here, plan, sharedTotal && !countWithAggs ? page.total() : null);
                answered = counted.aggregations();
                if (countWithAggs) {
                    total = counted.total();
                }
            }
            InfinoExactAggregation.Part rows = new InfinoExactAggregation.Part(index.getName(), index.getUUID(), table, cut, generation);
            List<InternalAggregation> ordered = new ArrayList<>(builders.size());
            for (AggregationBuilder b : builders) {
                if (here.contains(b)) {
                    InternalAggregation a = answered.get(b.getName());
                    ordered.add(a);
                } else {
                    ordered.add(new InfinoExactAggregation(b.getName(), b.getMetadata(), carried.request(), List.of(rows)));
                }
            }
            context.queryResult().aggregations(InternalAggregations.from(ordered));
        }
        // This shard's table holds this shard's rows alone.
        InfinoSearch.Terminated terminated = InfinoSearch.terminated(plan, source, total, 1);
        if (terminated != null) {
            total = terminated.total();
            context.queryResult().terminatedEarly(terminated.early());
        }
        TotalHits totalHits = laterRound
            ? scroll.totalHits
            : new TotalHits(total, page.exact() ? TotalHits.Relation.EQUAL_TO : TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);

        List<SearchHit> rows = page.hits();
        if (laterRound) {
            rows = scrollRows(searcher, carried.source(), source, plan, index, page, cut, generation, handed);
        }
        boolean sorted = !plan.sorts().isEmpty();
        boolean collapsed = plan.collapse() != null;
        // A request sorted by the score ascending, least first: the shards'
        // hits merge by the score reversed, as stock's sorted top docs carry it.
        boolean scoreAscending = !sorted && !collapsed && InfinoSearch.sortsByScoreAscending(source);
        SortField[] sortFields = sorted ? sortFields(plan.sorts())
            : collapsed ? new SortField[] { SortField.FIELD_SCORE }
            : scoreAscending ? new SortField[] { SCORE_ASCENDING }
            : null;
        List<ScoreDoc> docs = new ArrayList<>(rows.size());
        List<Object> collapseValues = new ArrayList<>();
        int unsourced = page.unsourced();
        for (int i = 0; i < rows.size(); i++) {
            SearchHit h = rows.get(i);
            int doc = docId(searcher, h.getId());
            if (doc < 0) {
                continue; // in the table, not in the skeleton reader this search holds (see scrollRows)
            }
            if (i >= unsourced) {
                KEPT.put(key(carried.request(), shardId, h.getId()), h);
            }
            float score = Float.isNaN(h.getScore()) && !sorted ? 1.0f : h.getScore();
            if (sorted) {
                docs.add(new FieldDoc(doc, score, sortValues(h.getSortValues(), plan.sorts())));
            } else if (collapsed || scoreAscending) {
                docs.add(new FieldDoc(doc, score, new Object[] { score }));
            } else {
                docs.add(new ScoreDoc(doc, score));
            }
            if (collapsed) {
                collapseValues.add(collapseValue(h, plan.collapse().name()));
            }
        }
        TopDocs topDocs;
        if (collapsed) {
            topDocs = new CollapseTopFieldDocs(
                plan.collapse().name(),
                totalHits,
                docs.toArray(new ScoreDoc[0]),
                sortFields,
                collapseValues.toArray()
            );
        } else if (sorted || scoreAscending) {
            topDocs = new TopFieldDocs(totalHits, docs.toArray(new FieldDoc[0]), sortFields);
        } else {
            topDocs = new TopDocs(totalHits, docs.toArray(new ScoreDoc[0]));
        }
        DocValueFormat[] formats = null;
        if (sortFields != null) {
            formats = new DocValueFormat[sortFields.length];
            Arrays.fill(formats, DocValueFormat.RAW);
            for (int i = 0; sorted && i < formats.length; i++) {
                // An address goes to the coordinating node in its 16-byte form, as stock's does, so the
                // shards' hits merge in address order; the format prints it.
                if (plan.sorts().get(i).ip()) {
                    formats[i] = DocValueFormat.IP;
                }
            }
        }
        context.queryResult().topDocs(new TopDocsAndMaxScore(topDocs, page.maxScore()), formats);
        if (handed != null) {
            handed.round(List.copyOf(docs));
        }
        if (scroll != null && !laterRound) {
            scroll.totalHits = totalHits;
            scroll.maxScore = page.maxScore();
        }
        // A scroll of one shard fetches on the shard, so nothing else records the
        // last document it handed out: the next round resumes after this page's
        // last, as the stock scroll's collector records it. Over several shards
        // the coordinating node records the last it handed out from each.
        if (scroll != null && !docs.isEmpty() && context.request().numberOfShards() == 1) {
            scroll.lastEmittedDoc = docs.get(docs.size() - 1);
        }
    }

    /**
     * The search one round of a scroll runs: proxy mode's scroll
     * source ({@link InfinoSearch#scrollSource}), which pages in a fixed
     * order; the first round also keeps the request's total and
     * aggregations, and every later one resumes after the last hit the
     * coordinating node handed out from this shard. A scroll that pages by
     * the id (its request names no sort, or {@code _doc}) resumes from that
     * hit's id in this shard's reader: the coordinating node names the hit
     * by its document there, and by sort values only of its own sort, which
     * is not the id.
     */
    private static SearchSourceBuilder scrollRound(
        SearchSourceBuilder written,
        ScrollContext scroll,
        boolean laterRound,
        ContextIndexSearcher searcher,
        Supplier<List<SortSpec>> sorts
    ) throws IOException {
        SearchSourceBuilder round = InfinoSearch.scrollSource(written);
        if (!laterRound) {
            if (written.trackTotalHitsUpTo() != null) {
                round.trackTotalHitsUpTo(written.trackTotalHitsUpTo());
            } else {
                round.trackTotalHits(true);
            }
            if (written.aggregations() != null) {
                for (AggregationBuilder b : written.aggregations().getAggregatorFactories()) {
                    round.aggregation(b);
                }
                for (PipelineAggregationBuilder b : written.aggregations().getPipelineAggregatorFactories()) {
                    round.aggregation(b);
                }
            }
            return round;
        }
        if (InfinoSearch.scrollsById(written)) {
            String id = scroll.lastEmittedDoc == null ? null : idOf(searcher, scroll.lastEmittedDoc.doc);
            if (id != null) {
                round.searchAfter(new Object[] { id });
            }
        } else if (scroll.lastEmittedDoc instanceof FieldDoc last) {
            round.searchAfter(searchAfter(last.fields, sorts.get()));
        }
        return round;
    }

    /** The version of the skeleton reader a search holds. */
    private static long readerVersion(ContextIndexSearcher searcher) {
        return searcher.getIndexReader() instanceof DirectoryReader reader ? reader.getVersion() : -1L;
    }

    /**
     * {@code plan} over the rows a skeleton reader holds: none that index
     * generation {@code generation} created by an operation past {@code cut};
     * the plan itself when {@code cut} is null or the table stamps no row.
     */
    static InfinoSearch.Plan visibleTo(InfinoSearch.Plan plan, Long cut, long generation) {
        if (cut == null || plan.vector() != null || !InfinoNative.columns(plan.table()).containsKey(InfinoQueryTranslator.SEQ)) {
            return plan;
        }
        String seq = InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.SEQ);
        String gen = InfinoQueryTranslator.quoteIdent(InfinoQueryTranslator.GEN);
        return plan.requiring("(" + seq + " IS NULL OR " + gen + " <> " + generation + " OR " + seq + " <= " + cut + ")");
    }

    /**
     * The rows of a later scroll round, read past the rows its skeleton
     * reader does not know. The reader is the one the scroll opened with,
     * so a row written since is in the table but has no document there; a
     * round whose page held only such rows would come back empty and end
     * the scroll before its last row. The round pages on, after the last row
     * read, until it holds as many known rows as it asks for or the table
     * runs out. A row this scroll handed out already is skipped too (see
     * {@link HandedOut}), but a page of those does not count toward the
     * bound: updates that write such rows again just past the cursor would
     * otherwise end the round short, and the scroll before the rows behind
     * them, which stock hands out.
     */
    private static List<SearchHit> scrollRows(
        ContextIndexSearcher searcher,
        SearchSourceBuilder written,
        SearchSourceBuilder round,
        InfinoSearch.Plan plan,
        Index index,
        InfinoSearch.Page first,
        Long cut,
        long generation,
        HandedOut handed
    ) throws IOException {
        int size = round.size() < 0 ? InfinoSearch.DEFAULT_SIZE : round.size();
        List<SearchHit> known = new ArrayList<>();
        List<SearchHit> page = first.hits();
        int chosen = first.chosen();
        int unknownPages = 0;
        while (true) {
            boolean unknown = false;
            for (SearchHit h : page) {
                if (known.size() < size) {
                    int doc = docId(searcher, h.getId());
                    if (doc < 0) {
                        unknown = true;
                    } else if (handed == null || !handed.handedOut(doc)) {
                        known.add(h);
                    }
                }
            }
            if (unknown) {
                unknownPages++;
            }
            if (scrollRoundDone(known.size(), page.size(), chosen, size) || unknownPages == MAX_SCROLL_PAGES) {
                return known;
            }
            SearchHit last = page.get(page.size() - 1);
            SearchSourceBuilder next = InfinoSearch.scrollSource(written).searchAfter(searchAfter(sortValues(last.getSortValues(), plan.sorts()), plan.sorts()));
            InfinoSearch.Plan nextPlan = visibleTo(InfinoSearch.plan(plan.table(), next, plan.nowMillis(), plan.access()), cut, generation);
            InfinoSearch.Page read = InfinoSearch.page(index, nextPlan, next, false);
            page = read.hits();
            chosen = read.chosen();
        }
    }

    /**
     * Whether a later scroll round stops paging: it holds the rows it asks
     * for, or the table ran out. The table ran out when the page's statement
     * chose fewer rows than asked, counted before a row deleted since dropped
     * out (a page that lost a hit that way is not the last). A page left with
     * no hit at all has no last hit to page on from, so it stops too.
     */
    static boolean scrollRoundDone(int known, int hits, int chosen, int size) {
        return known >= size || chosen < size || hits == 0;
    }

    /** Whether the request asks for the exact total (the default). */
    private static boolean trackTotal(SearchSourceBuilder source) {
        Integer upTo = source.trackTotalHitsUpTo();
        return upTo == null || upTo != SearchContext.TRACK_TOTAL_HITS_DISABLED;
    }

    /** The id of the Lucene document {@code doc} of the shard's skeleton, or null when it stores none. */
    private static String idOf(ContextIndexSearcher searcher, int doc) throws IOException {
        FieldsVisitor visitor = new FieldsVisitor(false);
        searcher.storedFields().document(doc, visitor);
        return visitor.id();
    }

    /**
     * The root Lucene document of an id in the shard's skeleton, or -1 when it
     * has none. A document's nested entries are Lucene documents of their own
     * that carry its id too, ahead of it in its block; the fetch phase takes a
     * hit on one of them for an inner hit and gives it {@code _nested}, so
     * only the root document, the one stock's non-nested filter keeps, may
     * stand for the hit.
     */
    private static int docId(ContextIndexSearcher searcher, String id) throws IOException {
        Query root = new BooleanQuery.Builder().add(
            new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(id))),
            BooleanClause.Occur.FILTER
        ).add(Queries.newNonNestedFilter(), BooleanClause.Occur.FILTER).build();
        TopDocs td = searcher.search(root, 1);
        return td.scoreDocs.length == 0 ? -1 : td.scoreDocs[0].doc;
    }

    /**
     * The sort fields the coordinating node merges the shards' hits by: one
     * per sort of the plan (the request's, then the id), typed as the
     * table's values compare, each in its direction with missing values
     * last (or first under {@code missing: _first}), as the plan orders them.
     */
    /** The score, least first: a {@code _score} sort ascending. */
    private static final SortField SCORE_ASCENDING = new SortField(null, SortField.Type.SCORE, true);

    static SortField[] sortFields(List<SortSpec> sorts) {
        SortField[] out = new SortField[sorts.size()];
        for (int i = 0; i < out.length; i++) {
            SortSpec s = sorts.get(i);
            if (s.isScore()) {
                // As stock sorts by the score: greatest first unless reversed; every hit has one.
                out[i] = new SortField(null, SortField.Type.SCORE, !s.desc());
                continue;
            }
            SortField.Type type = sortType(s.type());
            SortField f = new SortField(s.name(), type, s.desc());
            f.setMissingValue(missing(type, s));
            out[i] = f;
        }
        return out;
    }

    private static SortField.Type sortType(SqlType type) {
        return switch (type) {
            case INT, DATE -> SortField.Type.LONG;
            case FLOAT -> SortField.Type.DOUBLE;
            default -> SortField.Type.STRING;
        };
    }

    /**
     * The value a missing sort value stands in as, so it sorts where the plan
     * puts it in its direction: the least value when that side comes last in
     * a descending sort or first in an ascending one, else the greatest
     * ({@link SortSpec#standIn} for a long or a double).
     */
    private static Object missing(SortField.Type type, SortSpec s) {
        if (type == SortField.Type.STRING) {
            return s.desc() != s.nullsFirst() ? SortField.STRING_FIRST : SortField.STRING_LAST;
        }
        return s.standIn();
    }

    /** A hit's sort values from the table as its sort fields compare them. */
    static Object[] sortValues(Object[] values, List<SortSpec> sorts) {
        Object[] out = new Object[sorts.size()];
        for (int i = 0; i < out.length; i++) {
            Object v = values != null && i < values.length ? values[i] : null;
            SortSpec s = sorts.get(i);
            if (s.isScore()) {
                // The score's comparator reads a float.
                out[i] = v instanceof Number n ? n.floatValue() : v == null ? Float.NaN : Float.parseFloat(v.toString());
                continue;
            }
            SortField.Type type = sortType(s.type());
            if (v == null) {
                out[i] = type == SortField.Type.STRING ? null : missing(type, s);
                continue;
            }
            if (s.ip()) {
                out[i] = InfinoIp.encoded(v);
                continue;
            }
            out[i] = switch (type) {
                case LONG -> v instanceof Number n ? (Object) n.longValue() : (Object) epochMillis(v.toString());
                case DOUBLE -> v instanceof Number n ? n.doubleValue() : Double.parseDouble(v.toString());
                default -> new BytesRef(v.toString());
            };
        }
        return out;
    }

    /**
     * The search_after values a scroll resumes from, from the sort values of
     * the last hit handed out: text as text, the rest as it is. A missing
     * value's stand-in (the least or greatest long, or an infinity) is read
     * back as missing by the plan ({@link InfinoSearch.SortSpec#missingStandIn}),
     * which knows the side its sort puts the missing rows on and whether a
     * {@code missing} value leaves none missing; that value, even the least
     * or greatest long, is a present one there. An ip field's address,
     * carried in its 16-byte form, is the address as text.
     */
    static Object[] searchAfter(Object[] fields, List<SortSpec> sorts) {
        Object[] out = new Object[fields.length];
        for (int i = 0; i < fields.length; i++) {
            Object v = fields[i];
            boolean ip = i < sorts.size() && sorts.get(i).ip();
            out[i] = v instanceof BytesRef b ? (ip ? InfinoIp.shownEncoded(b) : b.utf8ToString()) : v;
        }
        return out;
    }

    /**
     * The value {@code hit} stands for under a collapse on {@code field}, as the
     * coordinating node compares it: text as bytes, whole numbers as longs and
     * others as the bits of a double. Null for a hit without the field.
     */
    static Object collapseValue(SearchHit hit, String field) {
        DocumentField held = hit.field(field);
        Object v = held == null ? null : held.getValue();
        return switch (v) {
            case null -> null;
            case Double d -> Double.doubleToLongBits(d);
            case Float f -> Double.doubleToLongBits(f);
            case Number n -> n.longValue();
            default -> new BytesRef(v.toString());
        };
    }

    private static long epochMillis(String text) {
        return DateFormatter.forPattern(SORT_DATE_FORMAT).parse(text).query(Instant::from).toEpochMilli();
    }
}
