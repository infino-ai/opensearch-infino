/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A default-mode index whose shard cannot start, though index creation
 * takes it: its table cannot be declared, so the engine fails to start.
 * (A vector field of fewer dimensions than the engine takes was the cause
 * before; index creation now refuses that field.) It runs on the cluster
 * with the k-NN plugin, where it was added.
 */
public class InfinoShardStartFailureKnnIT extends InfinoRestTestCase {

    /** What the live index whose table the unstartable one names is called after it. */
    private static final String OWNER_SUFFIX = "_owner";
    /** The prefix of the table an index is served from, before its name. */
    private static final String TABLE_PREFIX = "os_";
    /** What the index that leaves a table behind for the unstartable one is called after it. */
    private static final String EARLIER_SUFFIX = "_earlier";
    /** How long the cluster may take to try the shard a second time. */
    private static final long RETRIED_WITHIN_SECONDS = 120;
    /** Allocation tries of the shard that must have failed before the last failure is read. */
    private static final int TRIES_BEFORE_CHECK = 2;
    /** How long the registry may take to write or remove a row: its drain waits a second. */
    private static final long REGISTRY_WITHIN_SECONDS = 30;

    /**
     * Each try to start the shard fails for the table, never for the shard's
     * lock: a failed start lets the lock go, so a retry starts the shard once
     * the cause clears, as a stock shard's would.
     */
    @SuppressWarnings("unchecked")
    public void testEveryRetryOfAFailedStartFailsForItsCauseNotTheShardLock() throws Exception {
        String index = "ssf_retry";
        createUnstartable(index);
        try {
            assertBusy(() -> {
                Map<String, Object> info = unassignedInfo(index);
                assertNotNull("the shard is unassigned", info);
                assertTrue(info.toString(), ((Number) info.getOrDefault("failed_allocation_attempts", 0)).intValue() >= TRIES_BEFORE_CHECK);
            }, RETRIED_WITHIN_SECONDS, TimeUnit.SECONDS);
            String details = String.valueOf(unassignedInfo(index).get("details"));
            assertFalse(details, details.contains("shard lock"));
            assertTrue(details, details.contains("cannot declare the table"));
        } finally {
            call("DELETE", "/" + index, null);
            call("DELETE", "/" + index + OWNER_SUFFIX, null);
        }
    }

    /**
     * Deleting an index whose shard never started removes its registry row,
     * as for any index, so the index stays deleted through a restart or a
     * change of cluster manager, as a stock one does.
     */
    public void testADeletedIndexWhoseShardNeverStartedLeavesNoRegistryRow() throws Exception {
        String index = "ssf_deleted";
        createOverAnOlderTable(index);
        assertBusy(() -> assertEquals(true, registered(index)), REGISTRY_WITHIN_SECONDS, TimeUnit.SECONDS);
        call("DELETE", "/" + index, null);
        assertBusy(() -> assertEquals(false, registered(index)), REGISTRY_WITHIN_SECONDS, TimeUnit.SECONDS);
    }

    /** Whether the registry holds a row for {@code index}. */
    private Object registered(String index) throws IOException {
        return call("GET", "/_plugins/_infino/account/indices?name=" + index, null).get("registered");
    }

    /**
     * Create {@code index} served from the table of a live index made first,
     * without waiting for its shard: the older index keeps the table.
     */
    void createUnstartable(String index) throws IOException {
        String owner = index + OWNER_SUFFIX;
        call(
            "PUT",
            "/" + owner,
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"proxy\","
                + "\"number_of_shards\":1,\"number_of_replicas\":0}}"
        );
        call(
            "PUT",
            "/" + index + "?wait_for_active_shards=0",
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"default\","
                + "\"index.infino.table\":\""
                + TABLE_PREFIX
                + owner
                + "\",\"number_of_shards\":1,\"number_of_replicas\":0}}"
        );
    }

    /**
     * Create {@code index}, without waiting for its shard, over a table an
     * index deleted before it left behind with a field of another type. A
     * table named explicitly outlives its index, and the new index is its
     * only live one, so the index is served from it and registered; but the
     * table holds {@code v} as a number the new mapping reads as a keyword,
     * so it cannot be declared.
     */
    void createOverAnOlderTable(String index) throws IOException {
        String earlier = index + EARLIER_SUFFIX;
        String table = "\"index.infino.table\":\"" + TABLE_PREFIX + index + "\",";
        call(
            "PUT",
            "/" + earlier,
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"default\","
                + table
                + "\"number_of_shards\":1,\"number_of_replicas\":0},"
                + "\"mappings\":{\"properties\":{\"v\":{\"type\":\"long\"}}}}"
        );
        call("DELETE", "/" + earlier, null);
        call(
            "PUT",
            "/" + index + "?wait_for_active_shards=0",
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"default\","
                + table
                + "\"number_of_shards\":1,\"number_of_replicas\":0},"
                + "\"mappings\":{\"properties\":{\"v\":{\"type\":\"keyword\"}}}}"
        );
    }

    /** The primary's unassigned info, or null while it is assigned. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> unassignedInfo(String index) throws IOException {
        Map<String, Object> explain = call(
            "GET",
            "/_cluster/allocation/explain",
            "{\"index\":\"" + index + "\",\"shard\":0,\"primary\":true}"
        );
        return (Map<String, Object>) explain.get("unassigned_info");
    }
}
