/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.stats.CommonStats;
import org.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.opensearch.action.admin.indices.stats.ShardStats;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.index.shard.DocsStats;
import org.opensearch.index.store.StoreStats;
import org.opensearch.infino.InfinoQueryTranslator.Translation;
import org.opensearch.tasks.Task;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Reports what the tables of Infino-backed indices hold in {@code _stats}
 * (and so in {@code _cat/indices} and the index pages of Dashboards), which
 * read it from the shards. The request goes on to the shards as it came, and
 * before the response is handed back each copy of a proxy-mode index's first
 * shard reports the table's row count, every row live, and each primary adds
 * the bytes of the table holding its rows to its store's size. The shards'
 * other stats stay their own.
 */
public class InfinoStatsActionFilter implements ActionFilter {

    private static final Logger log = InfinoLog.getLogger(InfinoStatsActionFilter.class);
    /** The shard an Infino-backed index's documents are reported under: its table holds them all. */
    private static final int TABLE_SHARD = 0;
    /** Deleted documents reported: a deleted row no longer counts in the table. */
    private static final long NO_DELETED = 0L;
    /** Bytes reserved for the table's writes: the engine reserves none on a shard. */
    private static final long NO_RESERVED = 0L;

    private final Supplier<ClusterService> clusterService;
    private final InfinoTables tables;

    public InfinoStatsActionFilter(Supplier<ClusterService> clusterService, InfinoTables tables) {
        this.clusterService = clusterService;
        this.tables = tables;
    }

    @Override
    public int order() {
        // After the security plugin's checks, which run first.
        return Integer.MAX_VALUE;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        ClusterService clusters = clusterService.get();
        if (!IndicesStatsAction.NAME.equals(action)
            || !(request instanceof IndicesStatsRequest stats)
            || !(stats.docs() || sizesTables(stats))
            || clusters == null) {
            chain.proceed(task, action, request, listener);
            return;
        }
        chain.proceed(task, action, request, ActionListener.wrap(response -> {
            if (response instanceof IndicesStatsResponse indices) {
                if (stats.docs()) {
                    countDocuments(clusters.state(), indices);
                }
                // A hosted node holds no table data to measure, so its tables are left alone.
                if (sizesTables(stats) && !InfinoNative.hosted()) {
                    sizeStores(clusters.state(), indices);
                }
            }
            listener.onResponse(response);
        }, listener::onFailure));
    }

    /**
     * Whether a stats request's store sizes get the tables' bytes: not the
     * cluster manager's disk poll, which asks for the store alone across
     * open, closed and hidden indices and reads each shard's size as the disk
     * it needs on a node, while a table sits on storage every node shares.
     */
    static boolean sizesTables(IndicesStatsRequest stats) {
        boolean diskPoll = stats.flags().getFlags().length == 1
            && IndicesOptions.STRICT_EXPAND_OPEN_CLOSED_HIDDEN.equals(stats.indicesOptions());
        return stats.store() && !diskPoll;
    }

    /** Put each Infino-backed index's row count on its first shard's copies, one count per index. */
    private void countDocuments(ClusterState state, IndicesStatsResponse response) {
        Map<String, Long> counts = new HashMap<>();
        for (ShardStats shard : response.getShards()) {
            CommonStats stats = shard.getStats();
            if (stats.docs == null || shard.getShardRouting().id() != TABLE_SHARD) {
                continue;
            }
            String name = shard.getShardRouting().getIndexName();
            IndexMetadata md = state.metadata().index(name);
            // A default-mode index's shards keep each document's id, and count
            // them as a stock index's do.
            if (md == null || !InfinoPlugin.inProxyMode(md.getSettings())) {
                continue;
            }
            Long count = counts.computeIfAbsent(name, n -> rows(md));
            if (count != null) {
                stats.docs = new DocsStats(count, NO_DELETED, stats.docs.getTotalSizeInBytes());
            }
        }
    }

    /**
     * Add to each Infino-backed primary's store the bytes of the table holding
     * its rows: the index's one table on its first shard, or the shard's own.
     * Primaries only, as every copy of a shard reads the one table.
     */
    private void sizeStores(ClusterState state, IndicesStatsResponse response) {
        for (ShardStats shard : response.getShards()) {
            CommonStats stats = shard.getStats();
            ShardRouting routing = shard.getShardRouting();
            if (stats.store == null || !routing.primary()) {
                continue;
            }
            IndexMetadata md = state.metadata().index(routing.getIndexName());
            if (md == null || !InfinoPlugin.INFINO_ENABLED.get(md.getSettings())) {
                continue;
            }
            if (InfinoTables.oneTable(md.getSettings()) && routing.id() != TABLE_SHARD) {
                continue;
            }
            Long bytes = bytes(md, routing.id());
            if (bytes != null) {
                stats.store.add(new StoreStats(bytes, NO_RESERVED));
            }
        }
    }

    /** The bytes of the table holding a shard's rows; null when the connection is hosted or the table cannot answer, logged, so the shard's own store stands. */
    private Long bytes(IndexMetadata md, int shard) {
        try {
            return InfinoNative.storageBytes(tables.ensure(md, shard));
        } catch (Exception e) {
            log.warn("[infino] the size of {} could not be read from its table", md.getIndex().getName(), e);
            return null;
        }
    }

    /** The table's row count; null, with the reason logged, when the table cannot answer, so the shards' own count stands. */
    private Long rows(IndexMetadata md) {
        try {
            String table = tables.ensure(md);
            return InfinoSearch.count(table, new Translation(table, InfinoQueryTranslator.ALL, null));
        } catch (Exception e) {
            log.warn("[infino] the document count of {} could not be read from its table", md.getIndex().getName(), e);
            return null;
        }
    }
}
