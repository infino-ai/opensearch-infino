/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineCreationFailureException;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A default-mode engine whose start fails because its table cannot be
 * declared (the service answers 429, say): the failure leaves the shard free
 * to start again on this node once the cause clears.
 */
public class InfinoEngineStartFailureTests extends EngineTestCase {

    /** What the fake service answers a declaration while it refuses them. */
    private static final String REFUSED = "{\"error\":\"schema: server returned 429: rate limit exceeded\"}";

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_DEFAULT)
            .build();
    }

    public void testAnEngineThatFailedToStartLetsTheShardStartAgain() throws Exception {
        RefusingService service = new RefusingService(InfinoNative.lib());
        InfinoNative.useLib(service.lib());
        InfinoNative.configure(new InfinoNative.Target("memory://", null, false, "memory://"));
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        Store shardStore = createStore();
        try {
            Path translog = createTempDir();
            shardStore.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
            String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
            shardStore.associateIndexWithNewTranslog(translogUuid);
            EngineConfig config = config(defaultSettings, shardStore, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);

            service.refusing.set(true);
            expectThrows(EngineCreationFailureException.class, () -> new InfinoEngine(config));
            // Only the test holds the store again: the failed engine let go of
            // it, which is what lets the shard's lock go when the shard closes.
            assertEquals(1, shardStore.refCount());

            // The cause clears, and the shard starts on the same store.
            service.refusing.set(false);
            try (InfinoEngine started = new InfinoEngine(config)) {
                assertEquals(SequenceNumbers.NO_OPS_PERFORMED, started.getProcessedLocalCheckpoint());
            }
        } finally {
            shardStore.close();
            InfinoEngine.forgetCopy(shardId);
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
        }
    }

    /** The real library, but refusing every table declaration while {@link #refusing}. */
    static final class RefusingService implements InvocationHandler {
        private final InfinoLib real;
        final AtomicBoolean refusing = new AtomicBoolean();

        RefusingService(InfinoLib real) {
            this.real = real;
        }

        InfinoLib lib() {
            return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            switch (method.getName()) {
                case "infino_free_string":
                    if (args[0] instanceof Memory) {
                        return null; // an answer of this fake's own
                    }
                    break;
                case "infino_ensure_table":
                    if (refusing.get()) {
                        return cString(REFUSED);
                    }
                    break;
                default:
                    break;
            }
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private static Pointer cString(String s) {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            Memory m = new Memory(bytes.length + 1);
            m.write(0, bytes, 0, bytes.length);
            m.setByte(bytes.length, (byte) 0);
            return m;
        }
    }
}
