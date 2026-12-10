/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A default-mode index whose shard cannot start: a vector field of fewer
 * dimensions than the engine takes, which index creation does not refuse
 * yet, so the table cannot be declared and the engine fails to start. It runs
 * on the cluster with the k-NN plugin, which owns the vector mapping.
 */
public class InfinoShardStartFailureKnnIT extends InfinoRestTestCase {

    /** Fewer dimensions than the engine's smallest vector, so the table cannot be declared. */
    private static final int TOO_FEW_DIMENSIONS = 2;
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
        }
    }

    /**
     * Deleting an index whose shard never started removes its registry row,
     * as for any index, so the index stays deleted through a restart or a
     * change of cluster manager, as a stock one does.
     */
    public void testADeletedIndexWhoseShardNeverStartedLeavesNoRegistryRow() throws Exception {
        String index = "ssf_deleted";
        createUnstartable(index);
        assertBusy(() -> assertEquals(true, registered(index)), REGISTRY_WITHIN_SECONDS, TimeUnit.SECONDS);
        call("DELETE", "/" + index, null);
        assertBusy(() -> assertEquals(false, registered(index)), REGISTRY_WITHIN_SECONDS, TimeUnit.SECONDS);
    }

    /** Whether the registry holds a row for {@code index}. */
    private Object registered(String index) throws IOException {
        return call("GET", "/_plugins/_infino/account/indices?name=" + index, null).get("registered");
    }

    /** Create {@code index} with a vector field the engine refuses, without waiting for its shard. */
    void createUnstartable(String index) throws IOException {
        call(
            "PUT",
            "/" + index + "?wait_for_active_shards=0",
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"default\","
                + "\"number_of_shards\":1,\"number_of_replicas\":0,\"index.knn\":true},"
                + "\"mappings\":{\"properties\":{\"v\":{\"type\":\"knn_vector\",\"dimension\":"
                + TOO_FEW_DIMENSIONS
                + "}}}}"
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
