/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.index.LeafReaderContext;
import org.opensearch.common.document.DocumentField;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.fieldvisitor.FieldsVisitor;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.FetchContext;
import org.opensearch.search.fetch.FetchSubPhase;
import org.opensearch.search.fetch.FetchSubPhaseProcessor;
import org.opensearch.search.fetch.subphase.FieldAndFormat;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * The fetch phase of a shard of a shard-mode index: each hit gets what its query
 * phase built for it from the table ({@link InfinoQueryPhaseSearcher}) —
 * its source, filtered and masked as proxy mode serves it, and the
 * requested fields, script fields and collapse value, and a field-sorted
 * hit's score under track_scores — since the shard's Lucene skeleton keeps
 * no source and no values. A hit whose kept copy is
 * gone (it waited past its time) is read from the table again by the same
 * hit statement, under the same rules. Other shards get no processor.
 */
public class InfinoFetchSubPhase implements FetchSubPhase {

    @Override
    public FetchSubPhaseProcessor getProcessor(FetchContext context) {
        if (!InfinoPlugin.inShardMode(context.getIndexSettings().getSettings())) {
            return null;
        }
        if (!(context.getSearchExt(InfinoQueryExt.NAME) instanceof InfinoQueryExt carried)) {
            return null;
        }
        ShardId shardId = new ShardId(context.getIndexSettings().getIndex(), context.getQueryShardContext().getShardId());
        String table = InfinoPlugin.tables().forRead(context.getIndexSettings().getIndexMetadata(), shardId.id());
        SearchSourceBuilder written = carried.source();
        long now = carried.nowMillis();
        // The query phase built every row up to the window's end; a disabled
        // _source is refused here, on the hits the coordinating node fetches.
        InfinoMappingSource stored = InfinoMappingSource.of(context.getIndexSettings().getIndexMetadata().mapping());
        List<FieldAndFormat> fetchFields = InfinoSearch.requestedFields(null, written.fetchFields());
        boolean noStoredFields = written.storedFields() != null && !written.storedFields().fetchFields();
        return new FetchSubPhaseProcessor() {
            @Override
            public void setNextReader(LeafReaderContext readerContext) {
                // The table is keyed by id, not by Lucene document: nothing per segment.
            }

            @Override
            public void process(HitContext hit) throws IOException {
                // Under stored_fields: _none_ the hit shows no id, but the kept copy is still found by it.
                String id = noStoredFields ? idOf(hit) : hit.hit().getId();
                if (id == null) {
                    return;
                }
                stored.refuse(shardId.getIndexName(), written.fetchSource(), fetchFields);
                SearchHit kept = InfinoQueryPhaseSearcher.take(carried.request(), shardId, id);
                if (kept != null && !Float.isNaN(kept.getScore())) {
                    // A hit sorted by fields carries the score its query phase gave it
                    // (under track_scores): the shard's Lucene skeleton cannot score it,
                    // and the coordinating node takes a field-sorted hit's score from
                    // its fetched copy. A hit read again below has no such score.
                    hit.hit().score(kept.getScore());
                }
                if (kept == null) {
                    kept = reread(table, shardId, id, written, now);
                }
                if (kept.getSourceRef() != null) {
                    hit.hit().sourceRef(kept.getSourceRef());
                }
                // The document fields alone: the metadata fields, _ignored among them, come from the shard's own document.
                for (Map.Entry<String, DocumentField> field : kept.getDocumentFields().entrySet()) {
                    hit.hit().setDocumentField(field.getKey(), field.getValue());
                }
            }
        };
    }

    /** The id of a hit's document in the shard's skeleton, which stores it for every document. */
    private static String idOf(HitContext hit) throws IOException {
        FieldsVisitor visitor = new FieldsVisitor(false);
        hit.reader().storedFields().document(hit.docId(), visitor);
        return visitor.id();
    }

    /**
     * A hit read from the table again, as the query phase built it: the
     * request's hit statement over this one id, so the source comes filtered
     * and masked and the requested fields and script fields come with it.
     */
    private static SearchHit reread(String table, ShardId shardId, String id, SearchSourceBuilder written, long now) {
        SearchSourceBuilder one = new SearchSourceBuilder().query(QueryBuilders.idsQuery().addIds(id)).size(1);
        if (written.fetchSource() != null) {
            one.fetchSource(written.fetchSource());
        }
        if (written.storedFields() != null) {
            one.storedFields(written.storedFields());
        }
        if (written.scriptFields() != null) {
            for (SearchSourceBuilder.ScriptField sf : written.scriptFields()) {
                one.scriptField(sf.fieldName(), sf.script(), sf.ignoreFailure());
            }
        }
        if (written.docValueFields() != null) {
            for (FieldAndFormat f : written.docValueFields()) {
                one.docValueField(f.field, f.format);
            }
        }
        if (written.fetchFields() != null) {
            for (FieldAndFormat f : written.fetchFields()) {
                one.fetchField(f.field, f.format);
            }
        }
        InfinoAccess access = InfinoAccess.searching(shardId.getIndexName());
        InfinoSearch.Plan plan = InfinoSearch.plan(table, one, now, access);
        List<SearchHit> hits = InfinoSearch.page(shardId.getIndex(), plan, one, false).hits();
        return hits.isEmpty() ? new SearchHit(0, id, Map.of(), Map.of()) : hits.get(0);
    }
}
