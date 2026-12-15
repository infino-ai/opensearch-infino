/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.Version;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.create.CreateIndexResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexGraveyard;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.IndexTemplateMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.RemoteTransportException;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A node that starts with an empty data directory restores its indices from
 * the registry; until an index is back, a client must not create it (a
 * write's auto-create, or an explicit create) over the table that already
 * holds its rows.
 */
public class InfinoRestoreGateActionFilterTests extends OpenSearchTestCase {

    /** The registered index, its alias, and its mapping, as the issue's repro has it. */
    private static final String INDEX = "rb_one";
    private static final String ALIAS = "rb_alias";
    private static final String MAPPING = "{\"properties\":{\"w\":{\"type\":\"keyword\"}}}";
    /** An index the registry does not name. */
    private static final String OTHER = "not_registered";
    /** How long a create waits for the first read of the registry in these tests. */
    private static final TimeValue WAIT_IN_TESTS = TimeValue.timeValueMillis(300);
    /** How long a test waits for something it expects to happen. */
    private static final long BUSY_SECONDS = 10;
    /** The token of this node's storage. */
    private static final String OWN_TOKEN = "mine";
    /** Where this node's storage is. */
    private static final String OWN_STORAGE = "file:///data/infino";
    /** The cluster's token, when this node does not see the cluster's storage. */
    private static final String CLUSTER_TOKEN = "theirs";
    /** A legacy template that makes the indices it matches plain Lucene ones, and the pattern it matches. */
    private static final String PLAIN_TEMPLATE = "plain";
    private static final String PLAIN_PATTERN = "plain-*";
    /** An index {@link #PLAIN_TEMPLATE} matches. */
    private static final String PLAIN_BY_TEMPLATE = "plain-logs";
    /** A date-math name for today's index of {@link #DATED_PREFIX}, as a client's create gives it. */
    private static final String DATED_PREFIX = "rb-";
    private static final String DATED_EXPRESSION = "<" + DATED_PREFIX + "{now/d}>";
    /** Resolves date-math index names, as the node's resolver does. */
    private static final IndexNameExpressionResolver RESOLVER = new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY));
    /** A legacy template that makes the indices of {@link #DATED_PREFIX} Infino-backed, and the pattern it matches. */
    private static final String DATED_TEMPLATE = "infino-dated";
    private static final String DATED_PATTERN = DATED_PREFIX + "*";
    /** The security plugin's index, a system index. */
    private static final String SECURITY_INDEX = ".opendistro_security";
    /** The UUID of the index the cluster deleted, and of a later index of the same name. */
    private static final String DELETED_UUID = "deleted-uuid";
    private static final String LATER_UUID = "later-uuid";
    /** A second registered index, in the test of rows the graveyard does not name. */
    private static final String SECOND = "rb_two";
    /** Longer than the registry's first retry delay, so a retry scheduled before it has run. */
    private static final long PAST_FIRST_RETRY_MILLIS = InfinoRegistry.FIRST_RETRY_DELAY.millis() * 2;

    private ThreadPool threadPool;
    private ClusterService clusterService;
    private StubRegistry bridge;
    /** Whether an index created without the setting is Infino-backed, as the node's default says. */
    private volatile boolean defaultEnabled = true;
    /** The restore's own create requests, each with its listener, unanswered until a test answers it. */
    private final List<Map.Entry<CreateIndexRequest, ActionListener<Void>>> restoreCreates = new CopyOnWriteArrayList<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        clusterService = ClusterServiceUtils.createClusterService(threadPool);
        bridge = new StubRegistry();
        InfinoServices.bind(clusterService, threadPool);
        InfinoNative.useLib(bridge.lib());
        InfinoRegistry.undeclare();
        InfinoRegistry.unrestore();
        InfinoRegistry.creator((request, listener) -> restoreCreates.add(Map.entry(request, listener)));
        InfinoRestoreGateActionFilter.waitForRead(WAIT_IN_TESTS);
    }

    @Override
    public void tearDown() throws Exception {
        InfinoRestoreGateActionFilter.waitForRead(InfinoRestoreGateActionFilter.WAIT_FOR_READ);
        InfinoRegistry.creator(null);
        InfinoRegistry.unrestore();
        InfinoStorageIdentity.reset();
        InfinoServices.bind(null, null);
        InfinoNative.useLib(null);
        clusterService.close();
        terminate(threadPool);
        super.tearDown();
    }

    public void testAWriteWhileItsIndexIsRestoredIsRefusedWith503AndRetryAfter() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        InfinoRegistry.rebuild(clusterService.state());
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);

        // The issue's write: an auto-create of the index, and an explicit create, while it comes back.
        for (String name : List.of(INDEX, ALIAS)) {
            Answer answer = create(new CreateIndexRequest(name).cause("auto(bulk api)"));
            assertFalse(name + " is not created over the table", answer.proceeded);
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(answer.failure));
            assertEquals(
                List.of(String.valueOf(InfinoRestoreGateActionFilter.RETRY_AFTER_SECONDS)),
                ((OpenSearchException) answer.failure).getHeader(InfinoSearchActionFilter.RETRY_AFTER)
            );
        }
        // An index the registry does not name is created as ever.
        assertTrue(create(new CreateIndexRequest(OTHER)).proceeded);
        // The restore's own create goes on, with the registered mapping.
        CreateIndexRequest own = restoreCreates.get(0).getKey();
        assertTrue(own.mappings().contains("keyword"));
        assertTrue(create(own).proceeded);

        // Back: the name is the cluster's again, which answers a create of it as stock does.
        restoreCreates.get(0).getValue().onResponse(null);
        assertTrue(create(new CreateIndexRequest(INDEX)).proceeded);
        assertTrue(create(new CreateIndexRequest(ALIAS)).proceeded);
    }

    public void testACreateBeforeTheRegistryIsReadWaitsForTheRead() throws Exception {
        InfinoRestoreGateActionFilter.waitForRead(TimeValue.timeValueSeconds(BUSY_SECONDS));
        bridge.rows.put(INDEX, registeredRow());
        Answer early = createAsync(new CreateIndexRequest(INDEX));
        Answer other = createAsync(new CreateIndexRequest(OTHER));
        Thread.sleep(WAIT_IN_TESTS.millis());
        assertFalse(early.done());
        assertFalse(other.done());

        InfinoRegistry.rebuild(clusterService.state());
        // Once read, the registered name is refused while it is restored, and any other passes.
        assertBusy(() -> assertTrue(early.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertFalse(early.proceeded);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(early.failure));
        assertBusy(() -> assertTrue(other.proceeded), BUSY_SECONDS, TimeUnit.SECONDS);
    }

    public void testACreateThatWaitsTooLongForTheReadIsAnswered503() throws Exception {
        Answer answer = createAsync(new CreateIndexRequest(OTHER));
        assertBusy(() -> assertTrue(answer.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertFalse(answer.proceeded);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(answer.failure));
    }

    public void testARegistryThatCannotBeReadIsReadAgainAndCreatesWaitMeanwhile() throws Exception {
        bridge.failing = true;
        InfinoRegistry.rebuild(clusterService.state());
        Answer refused = createAsync(new CreateIndexRequest(OTHER));
        assertBusy(() -> assertTrue(refused.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(refused.failure));

        bridge.failing = false;
        // Read again after the first retry delay.
        assertBusy(() -> assertTrue(create(new CreateIndexRequest(OTHER)).proceeded), BUSY_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * The elected manager does not see the cluster's storage, so its read of
     * the registry is refused, and will be until an administrator fixes its
     * storage: a create does not wait for that read, or no index could be
     * created on such a cluster. Once the storage is fixed, creates wait for
     * the read again, and the restore holds back the registry's names.
     */
    public void testAManagerThatDoesNotSeeTheClustersStorageLetsCreatesOnUntilItIsFixed() throws Exception {
        InfinoRestoreGateActionFilter.waitForRead(TimeValue.timeValueSeconds(BUSY_SECONDS));
        bridge.rows.put(INDEX, registeredRow());
        InfinoStorageIdentity.Seen mine = new InfinoStorageIdentity.Seen(OWN_TOKEN, OWN_STORAGE);
        InfinoStorageIdentity.assume(mine, CLUSTER_TOKEN);
        InfinoRegistry.rebuild(clusterService.state());

        // The read was refused before this create came; the create is not held for the next one.
        Answer answer = createAsync(new CreateIndexRequest(OTHER));
        assertTrue("a create goes on without the registry read", answer.proceeded);
        assertTrue("the refused read restores nothing", restoreCreates.isEmpty());

        // The storage is fixed: the next read of the registry (a retry) restores, and a create waits for it.
        InfinoStorageIdentity.assume(mine, OWN_TOKEN);
        Answer registered = createAsync(new CreateIndexRequest(INDEX));
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertBusy(() -> assertTrue(registered.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertFalse(registered.proceeded);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(registered.failure));
    }

    /**
     * The manager's read fails, and it loses the election before the read is
     * tried again. Elected again, it reads the registry again: it does not
     * hold every create back until the node restarts.
     */
    public void testAManagerElectedAgainAfterAFailedReadReadsTheRegistryAgain() throws Exception {
        ClusterState asManager = clusterService.state();
        bridge.failing = true;
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", asManager, asManager));
        assertBusy(() -> assertEquals(1, bridge.reads.get()), BUSY_SECONDS, TimeUnit.SECONDS);
        Answer refused = createAsync(new CreateIndexRequest(OTHER));
        assertBusy(() -> assertTrue(refused.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(refused.failure));

        // Another node is elected before the retry is due; the registry can be read again meanwhile.
        ClusterState follower = managedElsewhere(asManager);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", follower, asManager));
        bridge.failing = false;
        Thread.sleep(PAST_FIRST_RETRY_MILLIS);
        assertEquals("the retry is let go on a node that is not the manager", 1, bridge.reads.get());

        // Elected again.
        ClusterState again = electedAgain(follower);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", again, follower));
        assertBusy(() -> assertTrue(create(new CreateIndexRequest(OTHER)).proceeded), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals("the registry is read again on re-election", 2, bridge.reads.get());
    }

    /**
     * The restore could not create the registered index, so a create of its
     * name is refused. The node loses the election, which forgets that, and
     * is elected again: it reads the registry again, and the name is still
     * not created over the table that keeps its rows.
     */
    public void testAManagerElectedAgainStillRefusesAnIndexItsRestoreCouldNotCreate() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        ClusterState asManager = clusterService.state();
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", asManager, asManager));
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        restoreCreates.get(0).getValue().onFailure(new IllegalStateException("mapping cannot be parsed"));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(create(new CreateIndexRequest(INDEX)).failure));

        ClusterState follower = managedElsewhere(asManager);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", follower, asManager));
        ClusterState again = electedAgain(follower);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", again, follower));

        // Read again: the restore tries the index again, and holds its name back meanwhile.
        assertBusy(() -> assertEquals(2, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        Answer restoring = create(new CreateIndexRequest(INDEX));
        assertFalse("not created while it is restored", restoring.proceeded);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(restoring.failure));
        restoreCreates.get(1).getValue().onFailure(new IllegalStateException("mapping cannot be parsed"));
        Answer refused = create(new CreateIndexRequest(INDEX));
        assertFalse("not created over its table", refused.proceeded);
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(refused.failure));
    }

    /**
     * A create names today's index of the registry by date math, while the
     * restore brings that index back: it is refused as a create of the
     * resolved name is, not let through to become that index.
     */
    public void testADateMathCreateOfAnIndexBeingRestoredIsRefused() throws Exception {
        String today = RESOLVER.resolveDateMathExpression(DATED_EXPRESSION);
        assertTrue(today, today.startsWith(DATED_PREFIX));
        bridge.rows.put(today, registeredRow(today));
        InfinoRegistry.rebuild(clusterService.state());
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);

        for (String name : List.of(today, DATED_EXPRESSION)) {
            Answer answer = create(new CreateIndexRequest(name));
            assertFalse(name + " is not created over the table", answer.proceeded);
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(answer.failure));
        }
    }

    /**
     * The read of the registry is under way when this node loses the election
     * and is elected again; the restore of that read then fails to create the
     * registered index. That read counts for nothing, as what it saw may be
     * stale: the node reads the registry again, and a create of the name is
     * still refused. Were the stale read counted, the failure, noted by no one
     * (it came from a read of an earlier term), would leave the name free.
     */
    public void testAReadHeldOpenAcrossALostElectionDoesNotCountAsRead() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        bridge.held = new CountDownLatch(1);
        ClusterState asManager = clusterService.state();
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", asManager, asManager));
        assertBusy(() -> assertEquals(1, bridge.reads.get()), BUSY_SECONDS, TimeUnit.SECONDS);

        ClusterState follower = managedElsewhere(asManager);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", follower, asManager));
        ClusterState again = electedAgain(follower);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", again, follower));
        bridge.held.countDown();

        // The stale read's restore fails; the read of this term then tries the index again.
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        restoreCreates.get(0).getValue().onFailure(new IllegalStateException("mapping cannot be parsed"));
        assertBusy(() -> assertEquals(2, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals("the registry is read again in this term", 2, bridge.reads.get());
        restoreCreates.get(1).getValue().onFailure(new IllegalStateException("mapping cannot be parsed"));
        Answer refused = create(new CreateIndexRequest(INDEX));
        assertFalse("not created over its table", refused.proceeded);
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(refused.failure));
    }

    /**
     * The read of the registry is under way when this node loses the election
     * and is elected again; meanwhile the registered index's row is deleted,
     * as the node that deletes an index deletes its row. The restore of the
     * stale read then fails to create the index: that failure is not noted,
     * as the read is of an earlier term, and the read of this term finds no
     * row of that name, so a client may create it.
     */
    public void testARestoreFailureOfAReadHeldOpenAcrossALostElectionIsNotNoted() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        bridge.held = new CountDownLatch(1);
        ClusterState asManager = clusterService.state();
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", asManager, asManager));
        assertBusy(() -> assertEquals(1, bridge.reads.get()), BUSY_SECONDS, TimeUnit.SECONDS);

        ClusterState follower = managedElsewhere(asManager);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", follower, asManager));
        ClusterState again = electedAgain(follower);
        InfinoRegistry.onClusterChanged(new ClusterChangedEvent("test", again, follower));
        bridge.held.countDown();

        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        bridge.rows.remove(INDEX);
        restoreCreates.get(0).getValue().onFailure(new IllegalStateException("mapping cannot be parsed"));
        assertBusy(() -> assertEquals(2, bridge.reads.get()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertBusy(() -> assertTrue("the registry names it no more", create(new CreateIndexRequest(INDEX)).proceeded), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals("the read of this term restores nothing", 1, restoreCreates.size());
    }

    /**
     * Indices are Infino-backed only by a template here, not by the node's
     * default. While the registry is unread, a create of today's index by
     * date math waits as a create of its resolved name does: the template
     * matches the resolved name, as it does when the manager creates it.
     */
    public void testADateMathCreateMatchesTemplatesByTheNameItMakes() throws Exception {
        defaultEnabled = false;
        IndexTemplateMetadata dated = IndexTemplateMetadata.builder(DATED_TEMPLATE)
            .patterns(List.of(DATED_PATTERN))
            .settings(Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), true))
            .build();
        ClusterState state = clusterService.state();
        ClusterServiceUtils.setState(clusterService, ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(dated)).build());
        bridge.failing = true;
        InfinoRegistry.rebuild(clusterService.state());

        String today = RESOLVER.resolveDateMathExpression(DATED_EXPRESSION);
        for (String name : List.of(today, DATED_EXPRESSION)) {
            Answer answer = createAsync(new CreateIndexRequest(name));
            assertFalse(name + " waits for the read", answer.done());
            assertBusy(() -> assertTrue(answer.done()), BUSY_SECONDS, TimeUnit.SECONDS);
            assertFalse(name + " is not created before the read", answer.proceeded);
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(answer.failure));
        }
    }

    /**
     * The security plugin's index is Infino-backed under the node's default,
     * and the registry brings it back with its rows: while the registry is
     * unread, its create waits as any Infino-backed index's does. Where the
     * default leaves it a plain index, it goes on at once.
     */
    public void testASystemIndexThatIsInfinoBackedWaitsForTheRead() throws Exception {
        bridge.failing = true;
        InfinoRegistry.rebuild(clusterService.state());

        Answer backed = createAsync(new CreateIndexRequest(SECURITY_INDEX));
        assertFalse("an Infino-backed system index waits for the read", backed.done());
        assertBusy(() -> assertTrue(backed.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(backed.failure));

        defaultEnabled = false;
        assertTrue("a plain system index goes on", createAsync(new CreateIndexRequest(SECURITY_INDEX)).proceeded);
    }

    /**
     * The registry holds only Infino-backed indices: while it is unread, a
     * create of an index that is not one (by its request, its template, or
     * the node's default) goes on at once, and only an Infino-backed one waits.
     */
    public void testACreateOfAnIndexThatIsNotInfinoBackedDoesNotWaitForTheRead() throws Exception {
        IndexTemplateMetadata plain = IndexTemplateMetadata.builder(PLAIN_TEMPLATE)
            .patterns(List.of(PLAIN_PATTERN))
            .settings(Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false))
            .build();
        ClusterState state = clusterService.state();
        ClusterServiceUtils.setState(clusterService, ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(plain)).build());
        bridge.failing = true;
        InfinoRegistry.rebuild(clusterService.state());

        CreateIndexRequest byRequest = new CreateIndexRequest(OTHER).settings(Settings.builder().put(InfinoPlugin.INFINO_ENABLED.getKey(), false));
        assertTrue("plain by its request", createAsync(byRequest).proceeded);
        assertTrue("plain by its template", createAsync(new CreateIndexRequest(PLAIN_BY_TEMPLATE)).proceeded);
        Answer backed = createAsync(new CreateIndexRequest(OTHER));
        assertFalse("an Infino-backed index waits for the read", backed.done());
        assertBusy(() -> assertTrue(backed.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(backed.failure));

        defaultEnabled = false;
        assertTrue("plain by the node's default", createAsync(new CreateIndexRequest(OTHER)).proceeded);
    }

    public void testAnIndexTheRestoreCouldNotCreateIsRefusedWith400() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        InfinoRegistry.rebuild(clusterService.state());
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        restoreCreates.get(0).getValue().onFailure(new IllegalStateException("mapping cannot be parsed"));

        Answer answer = create(new CreateIndexRequest(INDEX));
        assertFalse(answer.proceeded);
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(answer.failure));
        assertTrue(answer.failure.getMessage(), answer.failure.getMessage().contains("mapping cannot be parsed"));
        assertTrue(answer.failure.getMessage(), answer.failure.getMessage().contains(InfinoAccount.INDICES_ROUTE + "?name=" + INDEX));
        // The alias is no longer about to be created: a name like any other.
        assertTrue(create(new CreateIndexRequest(ALIAS)).proceeded);
    }

    /**
     * A delete's row removal failed, or the node stopped before it ran: the
     * row outlives the index. The cluster's graveyard holds the deleted
     * index's tombstone, so the restore removes the row and does not bring
     * the index back; the name is then free to create.
     */
    public void testAnIndexTheClusterDeletedIsNotRestoredAndItsRowIsRemoved() throws Exception {
        bridge.rows.put(INDEX, InfinoRegistry.rowOf(enabled(INDEX, DELETED_UUID)));
        ClusterServiceUtils.setState(clusterService, withTombstone(clusterService.state(), new Index(INDEX, DELETED_UUID)));
        PlainActionFuture<List<InfinoRegistry.Restored>> restored = new PlainActionFuture<>();
        InfinoRegistry.restore(clusterService.state(), null, restored);
        assertEquals(
            List.of(new InfinoRegistry.Restored(INDEX, InfinoRegistry.Outcome.DELETED, InfinoRegistry.DELETED_REASON)),
            restored.actionGet(BUSY_SECONDS, TimeUnit.SECONDS)
        );
        assertTrue(restoreCreates.isEmpty());
        assertEquals(List.of(INDEX), bridge.deleted);
        assertTrue(create(new CreateIndexRequest(INDEX)).proceeded);
    }

    /**
     * A tombstone takes out only the index it names: a row with no UUID (a
     * loader's, or one written before rows carried one), and the row of a
     * later index under a deleted one's name, are restored as before.
     */
    public void testARowTheGraveyardDoesNotNameIsRestored() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        bridge.rows.put(SECOND, InfinoRegistry.rowOf(enabled(SECOND, LATER_UUID)));
        ClusterState state = withTombstone(clusterService.state(), new Index(INDEX, DELETED_UUID));
        ClusterServiceUtils.setState(clusterService, withTombstone(state, new Index(SECOND, DELETED_UUID)));
        InfinoRegistry.rebuild(clusterService.state());
        // The restore creates one index at a time: each create is answered before the next is asked.
        assertBusy(() -> assertEquals(1, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        restoreCreates.get(0).getValue().onResponse(null);
        assertBusy(() -> assertEquals(2, restoreCreates.size()), BUSY_SECONDS, TimeUnit.SECONDS);
        restoreCreates.get(1).getValue().onResponse(null);
        assertEquals(Set.of(INDEX, SECOND), Set.of(restoreCreates.get(0).getKey().index(), restoreCreates.get(1).getKey().index()));
        assertTrue(bridge.deleted.isEmpty());
    }

    public void testANodeThatKeptItsIndicesRestoresNothingAndHoldsNothingBack() throws Exception {
        bridge.rows.put(INDEX, registeredRow());
        ClusterServiceUtils.setState(clusterService, withIndex(clusterService.state(), INDEX));
        InfinoRegistry.rebuild(clusterService.state());
        assertBusy(() -> assertTrue(create(new CreateIndexRequest(OTHER)).proceeded), BUSY_SECONDS, TimeUnit.SECONDS);
        assertTrue(restoreCreates.isEmpty());
        assertTrue(create(new CreateIndexRequest(INDEX)).proceeded);
    }

    public void testANodeThatIsNotTheElectedManagerSendsTheCreateOn() throws Exception {
        DiscoveryNode manager = new DiscoveryNode("other-manager", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNodes nodes = DiscoveryNodes.builder(clusterService.state().nodes()).add(manager).clusterManagerNodeId(manager.getId()).build();
        ClusterServiceUtils.setState(clusterService, ClusterState.builder(clusterService.state()).nodes(nodes).build());
        // The registry is unread here, and still the create goes on to the manager, which judges it.
        assertTrue(create(new CreateIndexRequest(INDEX)).proceeded);
    }

    public void testTheManagersRefusalKeepsItsRetryAfterOnTheNodeTheWriteCameTo() {
        DiscoveryNode manager = new DiscoveryNode("other-manager", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNodes nodes = DiscoveryNodes.builder(clusterService.state().nodes()).add(manager).clusterManagerNodeId(manager.getId()).build();
        ClusterServiceUtils.setState(clusterService, ClusterState.builder(clusterService.state()).nodes(nodes).build());
        AtomicReference<Exception> failure = new AtomicReference<>();
        // The manager refuses; its refusal comes back wrapped, as a transport failure does.
        new InfinoRestoreGateActionFilter(() -> clusterService, () -> RESOLVER, () -> defaultEnabled).apply(
            null,
            "indices:admin/auto_create",
            new CreateIndexRequest(INDEX),
            ActionListener.<CreateIndexResponse>wrap(r -> fail("refused"), failure::set),
            (task, action, req, listener) -> listener.onFailure(
                new RemoteTransportException("[manager][indices:admin/auto_create]", InfinoRestoreGateActionFilter.retryLater("restoring"))
            )
        );
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(failure.get()));
        assertEquals(
            List.of(String.valueOf(InfinoRestoreGateActionFilter.RETRY_AFTER_SECONDS)),
            ((OpenSearchException) failure.get()).getHeader(InfinoSearchActionFilter.RETRY_AFTER)
        );
    }

    /** Run {@code request} through the filter on this thread; the registry must have been read, so nothing waits. */
    private Answer create(CreateIndexRequest request) throws Exception {
        Answer answer = createAsync(request);
        assertBusy(() -> assertTrue(answer.done()), BUSY_SECONDS, TimeUnit.SECONDS);
        return answer;
    }

    private Answer createAsync(CreateIndexRequest request) {
        Answer answer = new Answer();
        new InfinoRestoreGateActionFilter(() -> clusterService, () -> RESOLVER, () -> defaultEnabled).apply(
            null,
            "indices:admin/create",
            request,
            ActionListener.<CreateIndexResponse>wrap(r -> {}, e -> {
                answer.failure = e;
                answer.finished.set(true);
            }),
            (task, action, req, listener) -> {
                answer.proceeded = true;
                answer.finished.set(true);
            }
        );
        return answer;
    }

    /** What became of a create: passed on, or refused with {@link #failure}. */
    private static final class Answer {
        volatile boolean proceeded;
        volatile Exception failure;
        final AtomicBoolean finished = new AtomicBoolean();

        boolean done() {
            return finished.get();
        }
    }

    /** {@code from} with another node elected manager, applied on this node. */
    private ClusterState managedElsewhere(ClusterState from) {
        DiscoveryNode other = new DiscoveryNode("other-manager", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNodes elsewhere = DiscoveryNodes.builder(from.nodes()).add(other).clusterManagerNodeId(other.getId()).build();
        ClusterState follower = ClusterState.builder(from).nodes(elsewhere).incrementVersion().build();
        ClusterServiceUtils.setState(clusterService, follower);
        return follower;
    }

    /** {@code from} with this node elected manager again, applied on this node. */
    private ClusterState electedAgain(ClusterState from) {
        DiscoveryNodes back = DiscoveryNodes.builder(from.nodes()).clusterManagerNodeId(from.nodes().getLocalNodeId()).build();
        ClusterState again = ClusterState.builder(from).nodes(back).incrementVersion().build();
        ClusterServiceUtils.setState(clusterService, again);
        return again;
    }

    /** The registry row of {@link #INDEX}, as the cluster records it. */
    private static String registeredRow() {
        return registeredRow(INDEX);
    }

    /** The registry row of the index {@code name}, with {@link #ALIAS} and {@link #MAPPING}. */
    private static String registeredRow(String name) {
        return "{\"name\":\""
            + name
            + "\",\"table\":\""
            + name
            + "\",\"version\":3,\"settings\":{\"index.number_of_shards\":\"1\",\"index.infino.enabled\":\"true\"},\"mappings\":"
            + quote(MAPPING)
            + ",\"aliases\":{\""
            + ALIAS
            + "\":{}}}";
    }

    private static String quote(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static ClusterState withIndex(ClusterState state, String name) {
        IndexMetadata md = IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        return ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(md, false)).build();
    }

    /** {@code state} with {@code deleted} in its index graveyard, as the cluster leaves an index it deleted. */
    private static ClusterState withTombstone(ClusterState state, Index deleted) {
        IndexGraveyard graveyard = IndexGraveyard.builder(state.metadata().indexGraveyard()).addTombstone(deleted).build();
        return ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).indexGraveyard(graveyard)).build();
    }

    /** An Infino-backed index {@code name} with the UUID {@code uuid}. */
    private static IndexMetadata enabled(String name, String uuid) {
        return IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, uuid).put(InfinoPlugin.INFINO_ENABLED.getKey(), true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }

    /**
     * A bridge whose registry table holds {@link #rows} (source by id), and fails every read while {@link #failing}.
     * A delete removes the rows it names and notes their ids in {@link #deleted}.
     */
    private static final class StubRegistry implements InvocationHandler {
        final Map<String, String> rows = new ConcurrentHashMap<>();
        /** The id of every row deleted, in order. */
        final List<String> deleted = new CopyOnWriteArrayList<>();
        volatile boolean failing;
        /** While set, every read of the registry waits for it, as a slow read does. */
        volatile CountDownLatch held;
        /** How many times the registry has been read, failed reads included. */
        final AtomicInteger reads = new AtomicInteger();

        InfinoLib lib() {
            return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            switch (method.getName()) {
                case "infino_open_with":
                    return new Memory(1);
                case "infino_ensure_table":
                    return string("{}");
                case "infino_sql": {
                    reads.incrementAndGet();
                    CountDownLatch wait = held;
                    if (wait != null) {
                        try {
                            wait.await(BUSY_SECONDS, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (failing) {
                        return string("{\"error\":\"the service is down\"}");
                    }
                    StringBuilder out = new StringBuilder("[");
                    for (Map.Entry<String, String> row : rows.entrySet()) {
                        out.append(out.length() > 1 ? "," : "")
                            .append("{\"")
                            .append(InfinoQueryTranslator.OSID)
                            .append("\":")
                            .append(quote(row.getKey()))
                            .append(",\"")
                            .append(InfinoQueryTranslator.SOURCE)
                            .append("\":")
                            .append(quote(row.getValue()))
                            .append('}');
                    }
                    return string(out.append(']').toString());
                }
                case "infino_delete_osids":
                    for (String id : List.of((String[]) args[2]).subList(0, (int) args[3])) {
                        deleted.add(id);
                        rows.remove(id);
                    }
                    return 0;
                default:
                    return null; // the frees
            }
        }

        private static Pointer string(String s) {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            Memory m = new Memory(bytes.length + 1);
            m.write(0, bytes, 0, bytes.length);
            m.setByte(bytes.length, (byte) 0);
            return m;
        }
    }
}
