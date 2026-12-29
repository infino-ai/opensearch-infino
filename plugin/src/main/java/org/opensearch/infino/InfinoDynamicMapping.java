/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateObserver;
import org.opensearch.cluster.action.index.MappingUpdatedAction;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.MediaType;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.IndexService;
import org.opensearch.index.mapper.DocumentMapper;
import org.opensearch.index.mapper.DocumentMapperForType;
import org.opensearch.index.mapper.FieldMapper;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.Mapping;
import org.opensearch.index.mapper.ObjectMapper;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.mapper.SourceToParse;
import org.opensearch.indices.IndicesService;
import org.opensearch.node.NodeClosedException;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The mapping a proxy-mode bulk's new fields add, as a stock shard adds it.
 * Proxy mode answers a bulk before any shard sees it, so OpenSearch's
 * dynamic mapping never ran: a new string field stayed out of the mapping
 * and its column got no text index. Here each document with a field the
 * mapping does not hold is parsed with the index's own document mapper,
 * which applies every rule a shard applies ({@code dynamic}, dynamic
 * templates, date and numeric detection, a string's {@code keyword}
 * subfield); the update it yields goes to the cluster manager through the
 * same action a shard sends it with, and the bulk is written once this node
 * holds the new mapping, so its table is declared from it (a text field with
 * its text index) before the rows land. A document the mapper refuses (a new
 * field under {@code dynamic: strict}, a value its field cannot take) is
 * answered with the mapper's failure, as stock answers it.
 *
 * <p>Most documents add no field: one pass over each document's fields
 * finds that, and only a document with a new field is parsed. The updates
 * of one bulk go as one update per index, so a bulk sends at most one per
 * index and round, and none once its fields are mapped.
 *
 * <p>A field the table already holds as a column the mapping does not name
 * (written before this rule, or under {@code dynamic: false} by a release
 * that still gave such a field a column) is left as it is: a column's text index is fixed when the column is added, so mapping
 * it as text now would only make the table refuse the mapping.
 */
final class InfinoDynamicMapping {

    private static final Logger log = InfinoLog.getLogger(InfinoDynamicMapping.class);
    /**
     * How many rounds a document's update may go in. A document that would
     * still add a field after that is refused, never written with a field the
     * mapping does not hold yet: the table would give that field a column of
     * its own typing, which the mapping, once it holds the field, could not
     * be applied over.
     */
    private static final int MAX_ROUNDS = 3;
    /** The id a document is parsed under when the bulk has not given it one yet: the mapping does not depend on it. */
    private static final String PLACEHOLDER_ID = "_infino_dynamic_mapping";
    /** The {@code dynamic} setting that maps no new field, by its enum name. */
    private static final String DYNAMIC_FALSE = "FALSE";
    /** The {@code dynamic} setting that maps only a new field a dynamic template matches, by its enum name. */
    private static final String DYNAMIC_FALSE_ALLOW_TEMPLATES = "FALSE_ALLOW_TEMPLATES";

    private InfinoDynamicMapping() {}

    /** One document of the bulk to check: its slot, its index, its source, and whether a refusal answers its item. */
    private record Doc(int slot, String index, String id, String routing, BytesReference source, MediaType type, boolean answers) {}

    /**
     * A write the bridge refused because its document gives a value to a
     * field the mapping its table was declared from does not hold yet
     * ({@link InfinoNative#notMappedYet}): nothing of it was written, and
     * the bulk sends it again once its fields are mapped
     * ({@link InfinoBulkActionFilter#serve}). For an update, {@code document}
     * is the document the update made, which that round maps; null for an
     * index request, whose own source is mapped. Answered to a client once
     * the tries run out, as a 429 it sends again.
     */
    static final class NotMappedYet extends OpenSearchStatusException {
        private final String document;

        NotMappedYet(String reason, String document) {
            super("[infino] " + reason, RestStatus.TOO_MANY_REQUESTS);
            this.document = document;
        }

        /** The document an update made, or null for an index request. */
        String document() {
            return document;
        }
    }

    /**
     * Map the new fields of the documents {@code bulk} writes to the indices
     * in {@code infino}, then hand {@code then} those indices as the cluster
     * state now holds them, on the write pool. An item whose document the
     * mapper refuses, or whose mapping update fails, gets its answer in
     * {@code answered} and is not written. With no node services (a unit
     * test) or no local index service, nothing is mapped. {@code made} holds,
     * by slot, the document an update made when it was written before and
     * refused for a field not mapped yet ({@link NotMappedYet}): its new
     * fields are mapped too. The waits for this node to apply a mapping end
     * at {@code deadline} (by {@link System#nanoTime}), when the documents go
     * on under the mapping the cluster state then holds ({@link #awaitMappings}).
     */
    static void apply(
        BulkRequest bulk,
        List<String> concrete,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        Map<Integer, String> made,
        long deadline,
        ActionListener<Map<String, IndexMetadata>> then
    ) {
        ClusterService clusters = InfinoServices.clusterService();
        IndicesService indices = InfinoServices.indicesService();
        MappingUpdatedAction updates = InfinoServices.mappingUpdatedAction();
        if (clusters == null || indices == null || updates == null) {
            then.onResponse(infino);
            return;
        }
        List<Doc> docs = new ArrayList<>();
        for (int slot = 0; slot < bulk.requests().size(); slot++) {
            String index = concrete.get(slot);
            if (answered[slot] != null || index == null || !infino.containsKey(index)) {
                continue;
            }
            DocWriteRequest<?> item = bulk.requests().get(slot);
            if (item instanceof IndexRequest write) {
                docs.add(new Doc(slot, index, write.id(), write.routing(), write.source(), write.getContentType(), true));
            } else if (item instanceof UpdateRequest update) {
                // The partial document and the upsert hold the fields an update adds; the
                // document they merge into was mapped when it was written. Either alone
                // may lack what the merged one has, so a refusal here answers nothing:
                // the merged document is checked when its batch is written, as before.
                if (update.doc() != null) {
                    docs.add(new Doc(slot, index, update.id(), update.routing(), update.doc().source(), update.doc().getContentType(), false));
                }
                if (update.upsertRequest() != null) {
                    IndexRequest upsert = update.upsertRequest();
                    docs.add(new Doc(slot, index, update.id(), update.routing(), upsert.source(), upsert.getContentType(), false));
                }
                String document = made.get(slot);
                if (document != null) {
                    docs.add(new Doc(slot, index, update.id(), update.routing(), new BytesArray(document), MediaTypeRegistry.JSON, false));
                }
            }
        }
        if (docs.isEmpty()) {
            then.onResponse(infino);
            return;
        }
        round(docs, false, new HashSet<>(), new IdentityHashMap<>(), bulk, infino, answered, deadline, clusters, indices, updates, then);
    }

    /**
     * One round: parse the documents with a new field against the mapping
     * this node holds, merge their updates into one per index (a document
     * whose update conflicts with one merged before waits for the next
     * round, when the first is mapped, as it would follow it in stock),
     * send them, and once this node holds them run the next round over the
     * documents that waited. Merging two updates does not check the values
     * the documents hold, so when several documents' updates went as one,
     * those documents are parsed again in the next round, against the mapping
     * they made: one whose value the first document's field cannot take is
     * refused then, as stock refuses the later document. An index in
     * {@code single} sends one document's update per round, so a refused
     * update is answered to its own document.
     *
     * <p>Every document whose update went is parsed again in the next round,
     * against the mapping this node then holds. The wait for an update ends
     * at the first newer mapping this node applies ({@link #awaitMappings}),
     * which may be another bulk's: this node may not hold this update yet, so
     * a document parsed again that still adds a field sends its update again,
     * which the cluster manager takes as a no-op once it holds it.
     */
    private static void round(
        List<Doc> docs,
        boolean recheck,
        Set<String> single,
        Map<Doc, Integer> rounds,
        BulkRequest bulk,
        Map<String, IndexMetadata> infino,
        BulkItemResponse[] answered,
        long deadline,
        ClusterService clusters,
        IndicesService indices,
        MappingUpdatedAction updates,
        ActionListener<Map<String, IndexMetadata>> then
    ) {
        ClusterState state = clusters.state();
        Map<String, Mapping> byIndex = new LinkedHashMap<>();
        Map<String, List<Doc>> contributors = new HashMap<>();
        Map<String, Long> versions = new HashMap<>();
        Map<String, Unmapped> unmapped = new HashMap<>();
        List<Doc> waiting = new ArrayList<>();
        for (Doc doc : docs) {
            if (answered[doc.slot()] != null) {
                continue; // refused in an earlier round
            }
            IndexMetadata md = state.metadata().index(doc.index());
            IndexService service = md == null ? null : indices.indexService(md.getIndex());
            if (service == null) {
                // Not on the node that writes the table: nothing to parse against.
                log.debug("[infino] no index service for {} here: its new fields are not mapped here, and the bridge refuses a document the table has no column for as not mapped yet", doc.index());
                continue;
            }
            MapperService mappers = service.mapperService();
            Unmapped held = unmapped.computeIfAbsent(doc.index(), name -> Unmapped.of(md, mappers));
            Mapping update;
            try {
                update = update(doc, mappers, held, recheck);
            } catch (Exception e) {
                if (doc.answers()) {
                    answered[doc.slot()] = failure(bulk, doc, e);
                } else {
                    log.debug("[infino] the update of {} in {} adds no mapping: {}", doc.id(), doc.index(), e.getMessage());
                }
                continue;
            }
            if (update == null) {
                continue;
            }
            if (rounds.getOrDefault(doc, 0) >= MAX_ROUNDS) {
                if (doc.answers()) {
                    answered[doc.slot()] = failure(bulk, doc, stillUnmapped(doc.index()));
                } else {
                    log.debug("[infino] the update of {} in {} still adds a field after {} rounds", doc.id(), doc.index(), MAX_ROUNDS);
                }
                continue;
            }
            Mapping merged = byIndex.get(doc.index());
            if (merged != null && single.contains(doc.index())) {
                waiting.add(doc);
                continue;
            }
            try {
                merged = merged == null ? update : merged.merge(update, MapperService.MergeReason.MAPPING_UPDATE);
            } catch (IllegalArgumentException e) {
                waiting.add(doc);
                continue;
            }
            rounds.merge(doc, 1, Integer::sum);
            byIndex.put(doc.index(), merged);
            contributors.computeIfAbsent(doc.index(), k -> new ArrayList<>()).add(doc);
            versions.putIfAbsent(doc.index(), md.getMappingVersion());
        }
        if (byIndex.isEmpty()) {
            // Every field is mapped as this node's mappers hold it, and they may be ahead
            // of the cluster state the tables are declared from: the state is handed on
            // once it holds at least the mapping the mappers held ({@link #checkedVersions}).
            Map<String, Long> checked = checkedVersions(clusters.state(), infino, indices);
            if (applied(clusters.state(), checked)) {
                then.onResponse(current(clusters.state(), infino));
            } else {
                awaitMappings(checked, deadline, clusters, infino, then, () -> then.onResponse(current(clusters.state(), infino)));
            }
            return;
        }
        AtomicInteger pending = new AtomicInteger(byIndex.size());
        Map<String, Long> sent = new HashMap<>();
        for (List<Doc> from : contributors.values()) {
            waiting.addAll(from);
        }
        Runnable sentAll = () -> awaitMappings(
            sent,
            deadline,
            clusters,
            infino,
            then,
            () -> round(waiting, true, single, rounds, bulk, infino, answered, deadline, clusters, indices, updates, then)
        );
        for (Map.Entry<String, Mapping> e : byIndex.entrySet()) {
            String index = e.getKey();
            IndexMetadata md = state.metadata().index(index);
            send(updates, md, e.getValue(), ActionListener.wrap(ok -> {
                synchronized (sent) {
                    // The update makes a mapping newer than the one it was parsed against.
                    sent.put(index, versions.get(index) + 1);
                }
                if (pending.decrementAndGet() == 0) {
                    sentAll.run();
                }
            }, failure -> {
                List<Doc> from = contributors.get(index);
                synchronized (waiting) {
                    if (from.size() > 1) {
                        // Which document's field was refused is not known: they go again
                        // (already queued) one at a time, each answered on its own.
                        log.debug("[infino] mapping update for {} refused, retried per document: {}", index, failure.getMessage());
                        single.add(index);
                    } else {
                        // Its own update was refused: nothing to parse it again for.
                        waiting.removeAll(from);
                        for (Doc doc : from) {
                            if (doc.answers()) {
                                answered[doc.slot()] = failure(bulk, doc, failure);
                            }
                        }
                    }
                }
                if (pending.decrementAndGet() == 0) {
                    sentAll.run();
                }
            }));
        }
    }

    /**
     * The mapping update {@code doc} needs, or null when it adds no field.
     * Its fields are walked first, and only a document with a field the
     * mapping does not hold is parsed by the document mapper; the fields the
     * table already holds unmapped are taken out of it first. A document
     * {@code recheck}ed after another's update mapped its fields is always
     * parsed: the walk reads names, and its values must fit that mapping.
     */
    private static Mapping update(Doc doc, MapperService mappers, Unmapped held, boolean recheck) throws IOException {
        if (doc.source() == null || indexesNothing(mappers)) {
            return null;
        }
        MediaType type = doc.type() == null ? MediaTypeRegistry.JSON : doc.type();
        if (!recheck && !addsField(doc.source(), type, mappers, held)) {
            return null;
        }
        BytesReference source = doc.source();
        if (!held.columns().isEmpty()) {
            // The walk may have stopped before reaching them.
            source = without(source, type, held.columns());
            type = MediaTypeRegistry.JSON;
        }
        DocumentMapperForType mapper = mappers.documentMapperWithAutoCreate();
        String id = doc.id() == null ? PLACEHOLDER_ID : doc.id();
        ParsedDocument parsed = mapper.getDocumentMapper().parse(new SourceToParse(doc.index(), id, source, type, doc.routing()));
        if (mapper.getMapping() != null) {
            // The index has no mapping yet: the mapper made one, which goes with the update.
            parsed.addDynamicMappingsUpdate(mapper.getMapping());
        }
        return parsed.dynamicMappingsUpdate();
    }

    /**
     * Whether the walk over {@code source} finds a field the mapping does not
     * hold and would map ({@link Scan}), so the document must be parsed. A
     * document the walk cannot read is parsed, so the mapper reports it as
     * stock does.
     */
    static boolean addsField(BytesReference source, MediaType type, MapperService mappers, Unmapped held) {
        try (XContentParser parser = parser(source, type)) {
            return parser.nextToken() != XContentParser.Token.START_OBJECT || new Scan(mappers, held).object(parser, "");
        } catch (IOException | RuntimeException e) {
            return true;
        }
    }

    /**
     * Whether the mapping sets {@code enabled: false} at its root: it maps no
     * field of any document, so no document is parsed for one.
     */
    static boolean indexesNothing(MapperService mappers) {
        DocumentMapper mapper = mappers.documentMapper();
        return mapper != null && !mapper.root().isEnabled();
    }

    /**
     * The columns the table holds that the mapping does not name, and every
     * object path above them: a field there is left to the table as before.
     * The table's own columns hold no field: a field of the same name is
     * mapped as any new field is.
     */
    record Unmapped(Set<String> columns, Set<String> objects) {
        /** A table that holds no column the mapping does not name. */
        static final Unmapped NONE = new Unmapped(Set.of(), Set.of());

        static Unmapped of(IndexMetadata md, MapperService mappers) {
            Set<String> columns = new HashSet<>();
            Set<String> objects = new HashSet<>();
            for (Map.Entry<String, InfinoNative.Column> entry : InfinoNative.columns(InfinoNative.tableFor(md.getIndex(), md.getSettings()))
                .entrySet()) {
                String column = entry.getKey();
                String name = entry.getValue().name();
                boolean reserved = name.equals(InfinoQueryTranslator.OSID)
                    || name.equals(InfinoQueryTranslator.SOURCE)
                    || name.equals(InfinoQueryTranslator.SEQ)
                    || name.equals(InfinoQueryTranslator.VER)
                    || name.equals(InfinoQueryTranslator.IGNORED);
                if (reserved || mappers.fieldType(column) != null) {
                    continue;
                }
                columns.add(column);
                for (int dot = column.indexOf('.'); dot > 0; dot = column.indexOf('.', dot + 1)) {
                    objects.add(column.substring(0, dot));
                }
            }
            return new Unmapped(columns, objects);
        }
    }

    /**
     * A walk over a document's fields that finds whether any is new to the
     * mapping: a value under a path no field or object maps, or an object no
     * object maps. A field's own value (an object or array it takes, a
     * geo point, a range) and an object that is not indexed are not looked
     * into, and a null or an empty array adds nothing, as in stock. A mapped
     * field that copies its value ({@code copy_to}) to a field the mapping
     * does not hold adds that field, as the shard's mapper adds it
     * ({@link #copiesToNew}). Nor does
     * a new field where the mapping maps none ({@link #mapsNew}): under
     * {@code dynamic: false} it stays out of the mapping, so parsing the
     * document for it would only be repeated on every bulk that carries it.
     */
    private static final class Scan {
        private final MapperService mappers;
        private final Unmapped held;

        Scan(MapperService mappers, Unmapped held) {
            this.mappers = mappers;
            this.held = held;
        }

        /** Whether the object the parser is in (at its start) holds a new field. */
        boolean object(XContentParser parser, String prefix) throws IOException {
            XContentParser.Token token;
            while ((token = parser.nextToken()) == XContentParser.Token.FIELD_NAME) {
                String name = parser.currentName();
                String path = prefix.isEmpty() ? name : prefix + "." + name;
                if (value(parser, parser.nextToken(), path)) {
                    return true;
                }
            }
            return false;
        }

        private boolean value(XContentParser parser, XContentParser.Token token, String path) throws IOException {
            if (token == XContentParser.Token.VALUE_NULL) {
                return false;
            }
            if (mappers.fieldType(path) != null) {
                parser.skipChildren();
                return copiesToNew(path);
            }
            if (token == XContentParser.Token.START_OBJECT) {
                ObjectMapper object = mappers.getObjectMapper(path);
                if (object != null && !object.isEnabled()) {
                    parser.skipChildren();
                    return false;
                }
                if (object == null && !held.objects().contains(path)) {
                    if (mapsNew(path)) {
                        return true;
                    }
                    parser.skipChildren();
                    return false;
                }
                return object(parser, path);
            }
            if (token == XContentParser.Token.START_ARRAY) {
                while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                    if (value(parser, token, path)) {
                        return true;
                    }
                }
                return false;
            }
            if (held.columns().contains(path)) {
                return false;
            }
            return mapsNew(path);
        }

        /**
         * Whether the mapped field at {@code path} copies its values to a
         * field the mapping does not hold and would map ({@link #mapsNew}),
         * or would refuse under {@code dynamic: strict}: either way only the
         * mapper can say, so the document is parsed.
         */
        private boolean copiesToNew(String path) {
            DocumentMapper mapper = mappers.documentMapper();
            if (mapper == null || !(mapper.mappers().getMapper(path) instanceof FieldMapper field)) {
                return false;
            }
            for (String target : field.copyTo().copyToFields()) {
                if (mappers.fieldType(target) == null && mappers.getObjectMapper(target) == null && mapsNew(target)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Whether a field at {@code path}, which the mapping does not hold,
         * would be mapped: the nearest object above it that sets
         * {@code dynamic} says, else the root's, which maps a new field by
         * default. {@code false} maps none, and {@code false_allow_templates}
         * only one a dynamic template matches, so it is new when the mapping
         * has any. Read by name, so a release without the template-aware
         * values reads the same.
         */
        private boolean mapsNew(String path) {
            ObjectMapper.Dynamic dynamic = null;
            for (int dot = path.lastIndexOf('.'); dot > 0 && dynamic == null; dot = path.lastIndexOf('.', dot - 1)) {
                ObjectMapper object = mappers.getObjectMapper(path.substring(0, dot));
                dynamic = object == null ? null : object.dynamic();
            }
            DocumentMapper mapper = mappers.documentMapper();
            if (dynamic == null && mapper != null) {
                dynamic = mapper.root().dynamic();
            }
            if (dynamic == null) {
                return true;
            }
            return switch (dynamic.name()) {
                case DYNAMIC_FALSE -> false;
                case DYNAMIC_FALSE_ALLOW_TEMPLATES -> mapper != null && mapper.root().dynamicTemplates().length > 0;
                default -> true;
            };
        }
    }

    private static XContentParser parser(BytesReference source, MediaType type) throws IOException {
        return XContentHelper.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, source, type);
    }

    /** {@code source} as JSON without the fields at {@code paths}; an object left empty by that goes too. */
    @SuppressWarnings("unchecked")
    static BytesReference without(BytesReference source, MediaType type, Set<String> paths) throws IOException {
        Map<String, Object> map = XContentHelper.convertToMap(source, true, type).v2();
        prune(map, "", paths);
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.map(map);
            return BytesReference.bytes(b);
        }
    }

    @SuppressWarnings("unchecked")
    private static void prune(Map<String, Object> map, String prefix, Set<String> paths) {
        for (Iterator<Map.Entry<String, Object>> it = map.entrySet().iterator(); it.hasNext();) {
            Map.Entry<String, Object> e = it.next();
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            if (paths.contains(path)) {
                it.remove();
            } else if (e.getValue() instanceof Map<?, ?> inner) {
                prune((Map<String, Object>) inner, path, paths);
                if (inner.isEmpty()) {
                    it.remove();
                }
            } else if (e.getValue() instanceof List<?> list) {
                for (Object element : list) {
                    if (element instanceof Map<?, ?> inner) {
                        prune((Map<String, Object>) inner, path, paths);
                    }
                }
            }
        }
    }

    /**
     * Send {@code update} for {@code md}'s index as a shard sends a dynamic
     * update, as the node: the bulk's own user was already allowed to write
     * the index, which is the right a dynamic field needs in stock.
     */
    private static void send(MappingUpdatedAction updates, IndexMetadata md, Mapping update, ActionListener<Void> listener) {
        ThreadContext context = InfinoServices.threadContext();
        if (context == null) {
            updates.updateMappingOnClusterManager(md.getIndex(), update, listener);
            return;
        }
        ActionListener<Void> inCallerContext = new ContextPreservingActionListener<>(context.newRestorableContext(false), listener);
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            updates.updateMappingOnClusterManager(md.getIndex(), update, inCallerContext);
        }
    }

    /**
     * The mapping version of each index of {@code infino} this node holds an
     * index service for, as that service holds it now, read after the
     * documents were checked against its mappers. A node applying a new
     * cluster state gives the index service the new metadata, then merges
     * its mapping into the mappers, and only then makes the state the one
     * {@link ClusterService#state} returns. So a document checked meanwhile
     * may find its field mapped while that state's mapping does not hold it
     * yet: a table declared from that mapping would get the field from the
     * document instead, typed by the table (a column without a text index,
     * or a list column), and once the mapping holds the field the table could
     * no longer take the mapping. The version read here is at least the one
     * the mappers held during the check, since the metadata is set first.
     */
    private static Map<String, Long> checkedVersions(ClusterState state, Map<String, IndexMetadata> infino, IndicesService indices) {
        Map<String, Long> checked = new HashMap<>();
        for (String name : infino.keySet()) {
            IndexMetadata md = state.metadata().index(name);
            IndexService service = md == null ? null : indices.indexService(md.getIndex());
            if (service != null) {
                checked.put(name, service.getMetadata().getMappingVersion());
            }
        }
        return checked;
    }

    /**
     * Wait until this node's cluster state holds, for each index in
     * {@code atLeast}, a mapping at least that version, then run
     * {@code next} on the write pool. An update is acknowledged once the
     * cluster manager has published it, not once this node applied it, so
     * the bulk waits for that as a stock shard does. Past {@code deadline}
     * (by {@link System#nanoTime}) the documents go on under the mapping the
     * cluster state holds then, the bulk's whole rather than failed: the
     * bridge refuses a document that gives a value to a field its table has
     * no column for yet ({@link NotMappedYet}), so only such a document is
     * answered with a retryable refusal, and every other one is written.
     */
    static void awaitMappings(
        Map<String, Long> atLeast,
        long deadline,
        ClusterService clusters,
        Map<String, IndexMetadata> infino,
        ActionListener<Map<String, IndexMetadata>> then,
        Runnable next
    ) {
        awaitMappings(clusters.state(), atLeast, deadline, clusters, infino, then, next);
    }

    /**
     * {@link #awaitMappings(Map, long, ClusterService, Map, ActionListener, Runnable)}
     * from {@code seen}, the state the mappings are checked against. The wait
     * starts from that same state, so a mapping this node applies between the
     * check and the wait is a change it sees at once. Started from the state
     * at the time of the wait, it would already hold that mapping, and only
     * the next change of any kind, or the bulk's timeout, would end the wait.
     */
    static void awaitMappings(
        ClusterState seen,
        Map<String, Long> atLeast,
        long deadline,
        ClusterService clusters,
        Map<String, IndexMetadata> infino,
        ActionListener<Map<String, IndexMetadata>> then,
        Runnable next
    ) {
        Runnable onWritePool = () -> InfinoServices.fork(ThreadPool.Names.WRITE, then::onFailure, next);
        Map<String, Long> versions;
        synchronized (atLeast) {
            versions = Map.copyOf(atLeast);
        }
        if (versions.isEmpty() || applied(seen, versions)) {
            onWritePool.run();
            return;
        }
        Runnable goOn = () -> {
            log.debug("[infino] this node did not apply the mapping of {} before the bulk's timeout; its documents go on under the mapping it holds", versions.keySet());
            InfinoServices.fork(ThreadPool.Names.WRITE, then::onFailure, () -> then.onResponse(current(clusters.state(), infino)));
        };
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            goOn.run();
            return;
        }
        ThreadContext context = InfinoServices.threadContext();
        ClusterStateObserver observer = new ClusterStateObserver(seen, clusters, TimeValue.timeValueNanos(left), log, context);
        observer.waitForNextChange(new ClusterStateObserver.Listener() {
            @Override
            public void onNewClusterState(ClusterState state) {
                onWritePool.run();
            }

            @Override
            public void onClusterServiceClose() {
                then.onFailure(new NodeClosedException(clusters.localNode()));
            }

            @Override
            public void onTimeout(TimeValue waited) {
                goOn.run();
            }
        }, state -> applied(state, versions));
    }

    /** Whether {@code state} holds, for each index, a mapping at least the version given (or the index is gone). */
    private static boolean applied(ClusterState state, Map<String, Long> versions) {
        for (Map.Entry<String, Long> e : versions.entrySet()) {
            IndexMetadata md = state.metadata().index(e.getKey());
            if (md != null && md.getMappingVersion() < e.getValue()) {
                return false;
            }
        }
        return true;
    }

    /** The indices of {@code infino} as {@code state} holds them now, the ones it no longer holds as they were. */
    private static Map<String, IndexMetadata> current(ClusterState state, Map<String, IndexMetadata> infino) {
        Map<String, IndexMetadata> out = new LinkedHashMap<>();
        for (Map.Entry<String, IndexMetadata> e : infino.entrySet()) {
            IndexMetadata md = state.metadata().index(e.getKey());
            out.put(e.getKey(), md != null && md.getIndexUUID().equals(e.getValue().getIndexUUID()) ? md : e.getValue());
        }
        return out;
    }

    /**
     * Why a document that still adds a field after {@link #MAX_ROUNDS} is
     * refused: the mapping kept moving under it. A retry finds the fields
     * mapped, so it is answered as a rejection the client retries.
     */
    static OpenSearchStatusException stillUnmapped(String index) {
        return new OpenSearchStatusException(
            "[infino] the mapping of [" + index + "] kept changing while this document's new fields were mapped; retry the document",
            RestStatus.TOO_MANY_REQUESTS
        );
    }

    private static BulkItemResponse failure(BulkRequest bulk, Doc doc, Exception cause) {
        DocWriteRequest<?> item = bulk.requests().get(doc.slot());
        return new BulkItemResponse(doc.slot(), item.opType(), new BulkItemResponse.Failure(doc.index(), item.id(), cause));
    }
}
