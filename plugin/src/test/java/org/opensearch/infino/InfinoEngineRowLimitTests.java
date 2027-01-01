/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineCreationFailureException;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * A shard-mode engine on a hosted account at its row limit, where the
 * service refuses to create the shard's table: the shard starts without it,
 * and makes it with its first write once there is room.
 */
public class InfinoEngineRowLimitTests extends EngineTestCase {

    private RowLimitedService service;
    private Store shardStore;
    private EngineConfig shardConfig;
    private String table;

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            .build();
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        // The test framework's random term may not fit the epoch the engine takes its table over at.
        primaryTerm.set(InfinoEngineFenceTests.FIRST_TERM);
        InfinoNative.readWindow(TimeValue.ZERO);
        service = RowLimitedService.start(createTempDir());
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        shardStore = createStore();
        Path translog = createTempDir();
        shardStore.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
        String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        shardStore.associateIndexWithNewTranslog(translogUuid);
        shardConfig = config(defaultSettings, shardStore, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);
        table = InfinoTables.tablesOf(defaultSettings.getIndexMetadata()).get(shardId.id());
    }

    @Override
    public void tearDown() throws Exception {
        try {
            shardStore.close();
            assertEquals("no write leaves the account", List.of(), service.misplaced);
        } finally {
            InfinoPlugin.tables().forget(table);
            InfinoEngine.forgetCopy(shardId);
            RowLimitedService.stop();
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            super.tearDown();
        }
    }

    private InfinoEngine open() throws IOException {
        InfinoEngine engine = new InfinoEngine(shardConfig);
        engine.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, engine), engine.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        return engine;
    }

    private Engine.IndexResult write(InfinoEngine engine, String id) throws IOException {
        return engine.index(indexForDoc(testParsedDocument(id, null, testDocumentWithTextField(), new BytesArray("{\"n\":1}"), null)));
    }

    /**
     * A shard created at the limit starts, reads as empty and answers a write
     * with the service's refusal; once there is room a write after the pause
     * makes the table, with nothing restarted.
     */
    public void testAShardCreatedAtTheLimitStartsAndTakesWritesOnceThereIsRoom() throws Exception {
        service.full = true;
        try (InfinoEngine engine = open()) {
            assertFalse(service.holds(table));
            assertEquals(0, InfinoSkeletonAdopter.tableRows(InfinoPlugin.tables().forRead(defaultSettings.getIndexMetadata(), shardId.id())));
            Engine.IndexResult refused = write(engine, "1");
            assertEquals(Engine.Result.Type.FAILURE, refused.getResultType());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ((InfinoNative.InfinoException) refused.getFailure()).status());

            service.full = false;
            // The writes after a refused one are refused until its pause ends.
            assertBusy(() -> assertEquals(Engine.Result.Type.SUCCESS, write(engine, "1").getResultType()));
            engine.commitBeforeSync();
            assertTrue(service.holds(table));
            assertEquals(1, InfinoSkeletonAdopter.tableRows(table));
            engine.flush(true, true);
        }
        // It starts again from its own store, at the limit too, and still holds its document.
        service.full = true;
        InfinoPlugin.tables().forget(table);
        try (InfinoEngine again = open()) {
            assertNotNull(InfinoNative.getDoc(table, "1"));
        }
    }

    /** A shard still holding no document starts at the limit however often it is moved or restarted. */
    public void testAShardWithNoTableStartsAgain() throws Exception {
        service.full = true;
        for (int i = 0; i < 2; i++) {
            try (InfinoEngine engine = open()) {
                engine.flush(true, true);
            }
        }
        assertFalse(service.holds(table));
    }

    /**
     * A shard that holds documents but whose table is gone does not start:
     * reading it as empty would hide that its rows are lost.
     */
    public void testAShardWithDocumentsAndNoTableDoesNotStart() throws Exception {
        try (InfinoEngine engine = open()) {
            assertEquals(Engine.Result.Type.SUCCESS, write(engine, "1").getResultType());
            engine.commitBeforeSync();
            engine.flush(true, true);
        }
        InfinoNative.dropTable(table);
        InfinoPlugin.tables().forget(table);
        service.full = true;
        EngineCreationFailureException e = expectThrows(EngineCreationFailureException.class, this::open);
        assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains("does not exist and cannot be created"));
        assertEquals("the failed start let go of the store", 1, shardStore.refCount());
    }

    /** Any other refusal still fails the start, so the cluster tries again. */
    public void testAnyOtherRefusalStillFailsTheStart() throws Exception {
        service.refusal = "{\"error\":\"schema: server returned 403: the key was refused for this call: the key may not write\",\"status\":403}";
        expectThrows(EngineCreationFailureException.class, this::open);
        assertEquals(1, shardStore.refCount());
    }
}
