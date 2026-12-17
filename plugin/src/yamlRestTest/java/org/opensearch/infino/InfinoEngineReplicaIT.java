/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.client.Request;
import org.opensearch.client.ResponseException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;

import java.io.IOException;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntUnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * A shard-mode index with a replica, on a two-node cluster over one
 * catalog. A replica added after writes the primary has not flushed
 * recovers by replaying them from the primary's history, which needs the
 * source each copy keeps for recovery; a replica that takes over as primary
 * serves every write the old primary acknowledged, each once; and a write
 * reaches the table only once the copies hold it.
 */
public class InfinoEngineReplicaIT extends InfinoRestTestCase {

    /** Documents written before the replica exists, or before the primary is taken away. */
    private static final int DOCS = 40;
    /** Documents written to the new primary after it takes over. */
    private static final int LATER = 5;
    /** How long a copy may take to recover. */
    private static final String GREEN_TIMEOUT = "60s";
    private static final long GREEN_WAIT_SECONDS = 60;
    /**
     * How long a node's reads may take to see another node's commit: well past
     * the table's read staleness window, which a run may widen to make a read
     * that should have read the latest commit fail every time.
     */
    private static final long STALENESS_WAIT_SECONDS = 10 + TimeUnit.MILLISECONDS.toSeconds(Long.getLong("tests.infino.read.staleness.ms", 0L));
    /** The retention lease a shard-mode table holds on its shard's history (the engine's {@code TABLE_LEASE}). */
    private static final String TABLE_LEASE = "infino_table";
    /** Distinct users among the documents written before the refresh. */
    private static final int USERS = 20;
    /** Searches sent in turn, so that each node of the two coordinates at least one. */
    private static final int COORDINATOR_ROUNDS = 4;
    /**
     * Settings that keep a write out of the table: the copies sync their
     * translogs only hourly, so the replica never holds a write durably and
     * the shard's global checkpoint does not move.
     */
    private static final String HELD = ",\"index.translog.durability\":\"async\",\"index.translog.sync_interval\":\"1h\"";
    /** The table the rebuild test's indices name, and the value its write over a row the skeleton lacks sets. */
    private static final String REBUILD_TABLE = "eng_rep_rebuild_rows";
    private static final int REWRITTEN_VALUE = 999;
    /** The cluster setting that holds skeleton rebuilds. */
    private static final String PAUSED = "infino.skeleton_rebuild.paused";
    /** The status a search that returns hits answers while its shard is rebuilt. */
    private static final int UNAVAILABLE = 503;
    /** A date format of a field's own, which the table does not read without the mapper's values. */
    private static final String CUSTOM_DATE = "yyyy/MM/dd HH:mm:ss";
    /** Documents written with a date in {@link #CUSTOM_DATE}, a second apart. */
    private static final int DATED = 5;
    /**
     * Documents the old primary never puts in the table before a takeover:
     * enough that the new primary takes a while to write them, so gets land
     * while it does.
     */
    private static final int TAKEOVER_DOCS = 5000;
    /** Gets the takeover test waits to see answered once the new primary is green. */
    private static final int GETS_AFTER_TAKEOVER = 100;
    /** How many wrong answers a failure shows. */
    private static final int WRONG_SHOWN = 10;
    /** Documents the writer sends while the primary moves, at most. */
    private static final int MOVING_DOCS = 400;
    /** How long the writer sends them, at most: past it, a write is refused for good. */
    private static final TimeValue MOVING_WRITES_LIMIT = TimeValue.timeValueMinutes(3);
    /** The pause before a refused write is sent again, in milliseconds. */
    private static final long REFUSED_WRITE_PAUSE_MILLIS = 20;
    /** What an update in the moving-primary test adds to a document's {@code n}, so the updated value differs from the first write's. */
    private static final int UPDATED_BY = 100_000;
    /** How long a primary that moved may take to serve its documents and take updates. */
    private static final long MOVED_SERVES_SECONDS = 60;

    public void testAReplicaAddedAfterUnflushedWritesRecoversFromThePrimarysHistory() throws IOException {
        String index = "eng_rep_recover";
        createIndex(index, 0, "");
        write(index, 0, DOCS);
        call("PUT", "/" + index + "/_settings", "{\"index\":{\"number_of_replicas\":1}}");
        assertGreen(index);
        call("POST", "/" + index + "/_refresh", null);
        for (String preference : new String[] { "_primary", "_replica" }) {
            assertEquals(preference, Set.copyOf(ids(0, DOCS)), hitIds(index, preference));
        }
        assertEquals(DOCS, count(index));
        call("DELETE", "/" + index, null);
    }

    public void testAPromotedReplicaServesEveryAcknowledgedWrite() throws Exception {
        String index = "eng_rep_promote";
        createIndex(index, 1, "");
        assertGreen(index);
        write(index, 0, DOCS);
        cancelPrimary(index);
        assertGreen(index);
        write(index, DOCS, LATER);
        call("POST", "/" + index + "/_refresh", null);
        assertServesEvery(index, DOCS + LATER);
        call("DELETE", "/" + index, null);
    }

    /**
     * Gets sent while a replica takes over, whose skeleton holds writes the
     * old primary never put in the table: the replica writes them into the
     * table as it is promoted, and until it has, a get there would find the
     * numbers of a write and no row, or an older one. Each get answers the
     * acknowledged document with its write's numbers and row, or a
     * retryable 503; never "not found", and never a row with another
     * write's numbers.
     */
    @SuppressWarnings("unchecked")
    public void testAGetDuringATakeoverAnswersTheAcknowledgedWriteOrUnavailable() throws Exception {
        String index = "eng_rep_takeover_get";
        createIndex(index, 1, HELD);
        assertGreen(index);
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < TAKEOVER_DOCS; i++) {
            bulk.append("{\"index\":{\"_id\":\"d").append(i).append("\"}}\n{\"n\":").append(i).append("}\n");
        }
        Request write = new Request("POST", "/" + index + "/_bulk");
        write.setJsonEntity(bulk.toString());
        Map<String, Long> seqOf = new ConcurrentHashMap<>();
        for (Object item : (List<Object>) entityAsMap(client().performRequest(write)).get("items")) {
            Map<String, Object> written = (Map<String, Object>) ((Map<String, Object>) item).get("index");
            seqOf.put(written.get("_id").toString(), ((Number) written.get("_seq_no")).longValue());
        }
        AtomicBoolean done = new AtomicBoolean();
        List<String> wrong = new CopyOnWriteArrayList<>();
        AtomicInteger unavailable = new AtomicInteger();
        AtomicInteger answered = new AtomicInteger();
        Thread getter = new Thread(() -> {
            for (int i = 0; !done.get(); i = (i + 1) % TAKEOVER_DOCS) {
                try {
                    Map<String, Object> got = entityAsMap(client().performRequest(new Request("GET", "/" + index + "/_doc/d" + i)));
                    Object n = ((Map<String, Object>) got.get("_source")).get("n");
                    long seq = ((Number) got.get("_seq_no")).longValue();
                    if (!Integer.valueOf(i).equals(n) || seq != seqOf.get("d" + i)) {
                        wrong.add("d" + i + ": n " + n + " at seq " + seq + ", written at " + seqOf.get("d" + i));
                    }
                    answered.incrementAndGet();
                } catch (ResponseException e) {
                    int status = e.getResponse().getStatusLine().getStatusCode();
                    if (status == RestStatus.SERVICE_UNAVAILABLE.getStatus()) {
                        unavailable.incrementAndGet();
                    } else {
                        wrong.add("d" + i + ": " + status);
                    }
                } catch (IOException e) {
                    wrong.add("d" + i + ": " + e);
                }
            }
        });
        getter.start();
        try {
            cancelPrimary(index);
            assertGreen(index);
            int before = answered.get();
            assertBusy(() -> assertTrue("gets answered after the takeover", answered.get() > before + GETS_AFTER_TAKEOVER));
        } finally {
            done.set(true);
            getter.join();
        }
        assertEquals("answered " + answered + ", unavailable " + unavailable, List.of(), wrong.subList(0, Math.min(wrong.size(), WRONG_SHOWN)));
        call("DELETE", "/" + index, null);
    }

    /**
     * A shard with a replica whose primary started empty over a table that
     * holds rows, as an index the registry recreates does. While its rebuild
     * is held, both copies refuse a search that returns hits (the replica
     * knows of the rebuild from its lease, which every copy is given) and
     * answer a count. When the primary is taken away mid-rebuild, the replica
     * that takes over knows the rebuild is unfinished: a write of an id it
     * has no document for replaces the table's row rather than adding a
     * second one, the new replica refuses searches too, and once the rebuild
     * is released the new primary finishes it, so both copies serve every
     * row once, with refresh off.
     */
    @SuppressWarnings("unchecked")
    public void testAReplicaAndATakenOverPrimaryKnowOfARebuildUnderWay() throws Exception {
        String old = "eng_rep_rebuild_old";
        String index = "eng_rep_rebuild";
        String table = ",\"index.infino.table\":\"" + REBUILD_TABLE + "\"";
        createIndex(old, 0, table);
        write(old, 0, DOCS);
        call("POST", "/" + old + "/_refresh", null);
        call("DELETE", "/" + old, null);

        call("PUT", "/_cluster/settings", "{\"persistent\":{\"" + PAUSED + "\":true}}");
        try {
            createIndex(index, 1, table);
            assertGreen(index);
            for (String preference : new String[] { "_primary", "_replica" }) {
                assertRebuilding(index, preference);
            }
            assertBusy(() -> {
                try {
                    assertEquals(DOCS, countOn(index, "_replica"));
                } catch (ResponseException e) {
                    throw new AssertionError(e);
                }
            }, STALENESS_WAIT_SECONDS, TimeUnit.SECONDS);

            cancelPrimary(index);
            assertGreen(index);
            // The skeleton has no document for d0, so the write reports it created,
            // but it replaces the table's row: the count stays.
            call("PUT", "/" + index + "/_doc/d0?refresh=true", "{\"n\":" + REWRITTEN_VALUE + "}");
            assertEquals("the write replaces the row", DOCS, countOn(index, "_primary"));
            for (String preference : new String[] { "_primary", "_replica" }) {
                assertRebuilding(index, preference);
            }
        } finally {
            call("PUT", "/_cluster/settings", "{\"persistent\":{\"" + PAUSED + "\":null}}");
        }
        assertBusy(() -> {
            for (String preference : new String[] { "_primary", "_replica" }) {
                try {
                    assertEquals(preference, Set.copyOf(ids(0, DOCS)), hitIds(index, preference));
                } catch (ResponseException e) {
                    throw new AssertionError(e);
                }
            }
        }, GREEN_WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(DOCS, count(index));
        assertEquals(REWRITTEN_VALUE, ((Map<String, Object>) call("GET", "/" + index + "/_doc/d0", null).get("_source")).get("n"));
        call("DELETE", "/" + index, null);
    }

    /** A search of {@code index} that returns hits, sent to the copy {@code preference} picks, answers 503: the shard is rebuilding. */
    private void assertRebuilding(String index, String preference) {
        ResponseException refused = expectThrows(
            ResponseException.class,
            () -> call("POST", "/" + index + "/_search?preference=" + preference, "{\"size\":" + (DOCS + 1) + "}")
        );
        assertEquals(preference, UNAVAILABLE, refused.getResponse().getStatusLine().getStatusCode());
        assertTrue(refused.getMessage(), refused.getMessage().contains("rebuilding its documents"));
    }

    /** The count of {@code index}, from the copy {@code preference} picks. */
    private int countOn(String index, String preference) throws IOException {
        return ((Number) call("GET", "/" + index + "/_count?preference=" + preference, null).get("count")).intValue();
    }

    /**
     * A primary whose replica does not hold its writes, as one cut off from
     * its replica would be, keeps them out of the table, so a search after a
     * refresh finds none; when the replica takes over, it writes them into
     * the table from its own history, as they are now the shard's.
     */
    public void testAWriteTheCopiesDoNotHoldStaysOutOfTheTableUntilOneTakesOver() throws Exception {
        String index = "eng_rep_held";
        // The copies sync their translogs only hourly, so the replica never holds
        // a write durably and the shard's global checkpoint does not move.
        createIndex(index, 1, HELD);
        assertGreen(index);
        write(index, 0, DOCS);
        call("POST", "/" + index + "/_refresh", null);
        assertEquals("no write reaches the table ahead of its copies", Set.of(), hitIds(index, "_primary"));
        assertEquals(0, count(index));
        cancelPrimary(index);
        assertGreen(index);
        call("POST", "/" + index + "/_refresh", null);
        assertServesEvery(index, DOCS);
        call("DELETE", "/" + index, null);
    }

    /**
     * A write the copies held when the replica takes over reaches the table
     * from the new primary's history, which is not checked as it is
     * replayed: a date in a format of its field's own mapping is read by the
     * mapper at the commit that meets it, so the table holds the document at
     * its instant rather than logging it as lost.
     */
    @SuppressWarnings("unchecked")
    public void testATakenOverWriteOfADateInItsFieldsOwnFormatIsCommittedAtItsInstant() throws Exception {
        String index = "eng_rep_date";
        createIndex(index, 1, HELD, "\"n\":{\"type\":\"long\"},\"when\":{\"type\":\"date\",\"format\":\"" + CUSTOM_DATE + "\"}");
        assertGreen(index);
        for (int i = 0; i < DATED; i++) {
            call("PUT", "/" + index + "/_doc/d" + i, "{\"n\":" + i + ",\"when\":\"2026/11/23 10:30:0" + i + "\"}");
        }
        call("POST", "/" + index + "/_refresh", null);
        assertEquals("no write reaches the table ahead of its copies", Set.of(), hitIds(index, "_primary"));
        cancelPrimary(index);
        assertGreen(index);
        call("POST", "/" + index + "/_refresh", null);
        assertEquals(Set.copyOf(ids(0, DATED)), hitIds(index, "_primary"));

        // Sorted by the field, each document at the instant the mapper read.
        Map<String, Object> sorted = (Map<String, Object>) call(
            "POST",
            "/" + index + "/_search?preference=_primary",
            "{\"sort\":[{\"when\":\"asc\"}]}"
        ).get("hits");
        List<Object> hits = (List<Object>) sorted.get("hits");
        assertEquals(DATED, hits.size());
        for (int i = 0; i < DATED; i++) {
            Map<String, Object> hit = (Map<String, Object>) hits.get(i);
            assertEquals("d" + i, hit.get("_id"));
            long instant = Instant.parse("2026-11-23T10:30:0" + i + "Z").toEpochMilli();
            assertEquals("d" + i, instant, ((Number) ((List<Object>) hit.get("sort")).get(0)).longValue());
        }
        // A range in the field's own format matches by those instants.
        Map<String, Object> ranged = (Map<String, Object>) call(
            "POST",
            "/" + index + "/_search?preference=_primary",
            "{\"size\":" + DATED + ",\"query\":{\"range\":{\"when\":{\"gte\":\"2026/11/23 10:30:02\"}}}}"
        ).get("hits");
        Set<Object> later = new HashSet<>();
        for (Object h : (List<?>) ranged.get("hits")) {
            later.add(((Map<String, Object>) h).get("_id"));
        }
        assertEquals(Set.copyOf(ids(2, DATED - 2)), later);
        // The source is kept as it was written.
        Map<String, Object> doc = call("GET", "/" + index + "/_doc/d0", null);
        assertEquals("2026/11/23 10:30:00", ((Map<String, Object>) doc.get("_source")).get("when"));
        call("DELETE", "/" + index, null);
    }

    /**
     * A taken-over write the table refuses even with the values the mapper
     * reads is logged and dropped, not tried again: here a fractional number
     * its long field coerced when the write was acknowledged, and no longer
     * coerces when the new primary replays it. The writes around it land,
     * those written after the takeover too, and the table's hold on the
     * shard's history moves past it, as it would not while a commit still
     * meant to try it.
     */
    public void testATakenOverWriteTheTableRefusesIsDroppedAndTheWritesAfterItLand() throws Exception {
        String index = "eng_rep_refused";
        createIndex(index, 1, HELD, "\"n\":{\"type\":\"long\"}");
        assertGreen(index);
        write(index, 0, 2);
        Map<String, Object> fraction = call("PUT", "/" + index + "/_doc/frac", "{\"n\":2.5}");
        assertEquals("created", fraction.get("result"));
        long fractionOp = ((Number) fraction.get("_seq_no")).longValue();
        write(index, 2, 1);
        call("PUT", "/" + index + "/_mapping", "{\"properties\":{\"n\":{\"type\":\"long\",\"coerce\":false}}}");
        call("POST", "/" + index + "/_refresh", null);
        assertEquals("no write reaches the table ahead of its copies", Set.of(), hitIds(index, "_primary"));
        cancelPrimary(index);
        // The new primary goes on alone, so a later write reaches the table at
        // its own translog sync; the cancelled copy, rebuilt from the history,
        // may read the fraction through the mapping that now refuses it.
        call("PUT", "/" + index + "/_settings", "{\"index\":{\"number_of_replicas\":0,\"translog.durability\":\"request\"}}");
        assertGreen(index);
        write(index, 3, 2);
        call("POST", "/" + index + "/_refresh", null);
        assertEquals(Set.copyOf(ids(0, 5)), hitIds(index, "_primary"));
        Long lease = tableLease(index, true);
        assertNotNull("the table holds a lease on the shard's history", lease);
        assertTrue("the table's lease " + lease + " is past the dropped write's operation " + fractionOp, lease > fractionOp);
        call("DELETE", "/" + index, null);
    }

    /**
     * Only the primary keeps a search in the shard request cache: a
     * replica reads a table another node writes, which it may see late
     * while its reader stays the same, so it answers without keeping.
     */
    public void testOnlyThePrimaryFillsTheShardRequestCache() throws Exception {
        String index = "eng_rep_cache";
        createIndex(index, 1, "");
        assertGreen(index);
        write(index, 0, DOCS);
        call("POST", "/" + index + "/_refresh", null);
        for (int i = 0; i < 3; i++) {
            assertEquals("_primary", DOCS, total(index, "_primary"));
        }
        // The replica may see the refresh up to the staleness window late;
        // it keeps none of these searches, so the waiting adds no stats.
        assertBusy(() -> {
            try {
                assertEquals("_replica", DOCS, total(index, "_replica"));
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }, STALENESS_WAIT_SECONDS, TimeUnit.SECONDS);
        for (int i = 0; i < 2; i++) {
            assertEquals("_replica", DOCS, total(index, "_replica"));
        }
        assertEquals("the primary: one miss, two hits", List.of(1, 2), requestCache(index, true));
        assertEquals("the replica: never kept", List.of(0, 0), requestCache(index, false));
        call("DELETE", "/" + index, null);
    }

    /** A {@code size: 0} search's total, on the copy {@code preference} names. */
    @SuppressWarnings("unchecked")
    private int total(String index, String preference) throws IOException {
        Map<String, Object> hits = (Map<String, Object>) call("POST", "/" + index + "/_search?preference=" + preference, "{\"size\":0}")
            .get("hits");
        return ((Number) ((Map<String, Object>) hits.get("total")).get("value")).intValue();
    }

    /** The shard request cache's misses and hits on the primary copy of shard 0, or on its replica. */
    @SuppressWarnings("unchecked")
    private List<Integer> requestCache(String index, boolean primary) throws IOException {
        Map<String, Object> indices = (Map<String, Object>) call("GET", "/" + index + "/_stats/request_cache?level=shards", null).get("indices");
        Map<String, Object> shards = (Map<String, Object>) ((Map<String, Object>) indices.get(index)).get("shards");
        for (Object c : (List<?>) shards.get("0")) {
            Map<String, Object> copy = (Map<String, Object>) c;
            if (primary == (Boolean) ((Map<String, Object>) copy.get("routing")).get("primary")) {
                Map<String, Object> cache = (Map<String, Object>) copy.get("request_cache");
                return List.of(((Number) cache.get("miss_count")).intValue(), ((Number) cache.get("hit_count")).intValue());
            }
        }
        throw new AssertionError("no " + (primary ? "primary" : "replica") + " copy of " + index);
    }

    /**
     * The table holds the shard's history from the first write it lacks: a
     * retention lease, moved forward as commits land, which the replica is
     * given too, so a promoted copy keeps every write it has to put in the
     * table however long commits failed before.
     */
    public void testTheTableHoldsTheShardsHistoryFromTheFirstWriteItLacks() throws Exception {
        String index = "eng_rep_lease";
        createIndex(index, 1, "");
        assertGreen(index);
        write(index, 0, DOCS);
        call("POST", "/" + index + "/_refresh", null);
        // Operations 0 to DOCS - 1 are in the table: it holds the history from DOCS.
        assertEquals(Long.valueOf(DOCS), tableLease(index, true));
        // The replica is given the lease when it is added, and its renewals at
        // the next lease sync (30 s apart): its copy is never past the
        // primary's, which only makes a takeover write more of its history.
        Long replica = tableLease(index, false);
        assertNotNull("the replica holds the table's lease", replica);
        assertTrue("the replica's lease " + replica + " is not past the primary's", replica <= DOCS);
        write(index, DOCS, LATER);
        call("POST", "/" + index + "/_refresh", null);
        assertEquals(Long.valueOf(DOCS + LATER), tableLease(index, true));
        cancelPrimary(index);
        assertGreen(index);
        call("POST", "/" + index + "/_refresh", null);
        assertServesEvery(index, DOCS + LATER);
        call("DELETE", "/" + index, null);
    }

    /**
     * #137: a lease renewal changes only the leases in memory, which reach
     * disk on the lease sync, while a flush records the history it keeps
     * from them. A flush between two syncs, then a store recovery, must not
     * load the table's lease behind that history: the shard recovers with
     * every acknowledged write. Writes run across a lease sync (every 30s,
     * a setting a node does not take), so it can save the table's lease
     * while a commit is in flight; the flush and the recovery follow at
     * once, before the next sync.
     */
    public void testAShardFlushedBetweenLeaseSyncsRecoversWithEveryWrite() throws Exception {
        String index = "eng_rep_lease_flush";
        createIndex(index, 0, "");
        assertGreen(index);
        Set<String> acked = ConcurrentHashMap.newKeySet();
        AtomicBoolean stop = new AtomicBoolean();
        Thread writer = new Thread(() -> {
            for (int i = 0; !stop.get(); i++) {
                try {
                    call("PUT", "/" + index + "/_doc/w" + i, "{\"n\":" + i + "}");
                    acked.add("w" + i);
                } catch (IOException e) {
                    return;
                }
            }
        });
        writer.start();
        Thread.sleep(35_000);
        stop.set(true);
        writer.join();
        call("POST", "/" + index + "/_flush?force=true", null);
        call("POST", "/" + index + "/_close", null);
        call("POST", "/" + index + "/_open", null);
        assertGreen(index);
        assertFalse("the writer acknowledged writes", acked.isEmpty());
        call("POST", "/" + index + "/_refresh", null);
        assertBusy(() -> {
            try {
                int served = count(index);
                assertTrue("served " + served + " of " + acked.size() + " acknowledged writes", served >= acked.size());
            } catch (ResponseException e) {
                throw new AssertionError(e);
            }
        }, STALENESS_WAIT_SECONDS, TimeUnit.SECONDS);
        call("DELETE", "/" + index, null);
    }

    /**
     * OpenSearch expires a lease not renewed within the lease period, and a
     * commit renews the table's lease only when it moves. The engine renews
     * it where it is, so a shard idle for several periods keeps it.
     */
    public void testTheTablesLeaseOutlivesTheLeasePeriodOnAnIdleShard() throws Exception {
        String index = "eng_rep_lease_idle";
        createIndex(index, 0, ",\"index.soft_deletes.retention_lease.period\":\"5s\"");
        assertGreen(index);
        write(index, 0, DOCS);
        call("POST", "/" + index + "/_refresh", null);
        assertEquals(Long.valueOf(DOCS), tableLease(index, true));
        Thread.sleep(40_000); // past the 5s period with no commit, and past a lease sync (every 30s), which expires stale leases
        assertEquals("the table's lease is kept, where it was", Long.valueOf(DOCS), tableLease(index, true));
        call("DELETE", "/" + index, null);
    }

    /**
     * An index whose two shards are on different nodes: a cardinality and a
     * count over it are the whole index's, answered once by the coordinating
     * node over both shards' tables, each read at its own shard's cut, so a
     * write no reader holds yet is in neither the hits nor the aggregation,
     * whichever node coordinates.
     */
    @SuppressWarnings("unchecked")
    public void testAnExactAggregationOverShardsOnTwoNodesIsTheWholeIndexs() throws Exception {
        String index = "eng_rep_exact";
        call(
            "PUT",
            "/" + index,
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"shard\",\"index.refresh_interval\":-1,"
                + "\"number_of_shards\":2,\"number_of_replicas\":0,\"index.routing.allocation.total_shards_per_node\":1},"
                + "\"mappings\":{\"properties\":{\"n\":{\"type\":\"long\"},\"user\":{\"type\":\"keyword\"}}}}"
        );
        assertGreen(index);
        Set<Object> nodes = new HashSet<>();
        for (Object shard : callList("GET", "/_cat/shards/" + index + "?format=json&h=node", null)) {
            nodes.add(((Map<String, Object>) shard).get("node"));
        }
        assertEquals("one shard on each node", 2, nodes.size());
        for (int i = 0; i < DOCS; i++) {
            call("PUT", "/" + index + "/_doc/d" + i, "{\"n\":" + i + ",\"user\":\"u" + (i % USERS) + "\"}");
        }
        call("POST", "/" + index + "/_refresh", null);
        // Written after the refresh: in the tables, in no reader, so in no answer.
        for (int i = DOCS; i < DOCS + LATER; i++) {
            call("PUT", "/" + index + "/_doc/d" + i, "{\"n\":" + i + ",\"user\":\"late" + i + "\"}");
        }
        // The client takes each node in turn, so each coordinates the search; a
        // node reads the other's table as it was within the table's read
        // staleness window, so the rounds retry until it has caught up.
        assertBusy(() -> {
            for (int round = 0; round < COORDINATOR_ROUNDS; round++) {
                Map<String, Object> answer;
                try {
                    answer = call(
                        "POST",
                        "/" + index + "/_search",
                        "{\"size\":0,\"aggs\":{\"users\":{\"cardinality\":{\"field\":\"user\"}},"
                            + "\"top\":{\"terms\":{\"field\":\"user\",\"size\":1},\"aggs\":{\"users\":{\"cardinality\":{\"field\":\"user\"}}}}}}"
                    );
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
                Map<String, Object> total = (Map<String, Object>) ((Map<String, Object>) answer.get("hits")).get("total");
                assertEquals(DOCS, ((Number) total.get("value")).intValue());
                Map<String, Object> aggs = (Map<String, Object>) answer.get("aggregations");
                assertEquals(USERS, ((Number) ((Map<String, Object>) aggs.get("users")).get("value")).intValue());
                // Each user wrote DOCS / USERS documents, and is one user within its own bucket.
                Map<String, Object> bucket = (Map<String, Object>) ((List<?>) ((Map<String, Object>) aggs.get("top")).get("buckets")).get(0);
                assertEquals(DOCS / USERS, ((Number) bucket.get("doc_count")).intValue());
                assertEquals(1, ((Number) ((Map<String, Object>) bucket.get("users")).get("value")).intValue());
            }
        }, STALENESS_WAIT_SECONDS, TimeUnit.SECONDS);
        call("DELETE", "/" + index, null);
    }

    /** Where the table's lease holds the history of the index's shard on its primary (or replica), or null when that copy has none. */
    @SuppressWarnings("unchecked")
    private Long tableLease(String index, boolean primary) throws IOException {
        Map<String, Object> stats = call("GET", "/" + index + "/_stats?level=shards", null);
        Map<String, Object> shards = (Map<String, Object>) ((Map<String, Object>) ((Map<String, Object>) stats.get("indices")).get(index)).get(
            "shards"
        );
        for (Object copy : (List<?>) shards.get("0")) {
            Map<String, Object> c = (Map<String, Object>) copy;
            if (((Map<String, Object>) c.get("routing")).get("primary").equals(primary)) {
                Map<String, Object> leases = (Map<String, Object>) c.get("retention_leases");
                for (Object lease : (List<?>) leases.get("leases")) {
                    Map<String, Object> l = (Map<String, Object>) lease;
                    if (TABLE_LEASE.equals(l.get("id"))) {
                        return ((Number) l.get("retaining_seq_no")).longValue();
                    }
                }
            }
        }
        return null;
    }

    /**
     * A primary moved to the other node while documents are written and
     * updated takes the shard's writes on there: once the move is done, it
     * serves every acknowledged document by get, multi-get and count, and an
     * update of a document merges there. It writes into the table the
     * history its old primary may have left out before it serves them, so a
     * read may be answered with a retryable 503 meanwhile, but not for long.
     */
    @SuppressWarnings("unchecked")
    public void testAPrimaryMovedToTheOtherNodeServesEveryWriteAndTakesUpdates() throws Exception {
        String index = "eng_rep_move";
        createIndex(index, 0, "");
        assertGreen(index);
        write(index, 0, DOCS);
        String from = primaryNode(index);
        String to = null;
        for (Object node : callList("GET", "/_cat/nodes?format=json&h=name", null)) {
            Object name = ((Map<String, Object>) node).get("name");
            if (!from.equals(name)) {
                to = name.toString();
            }
        }
        assertNotNull("the other node", to);
        AtomicBoolean done = new AtomicBoolean();
        AtomicInteger written = new AtomicInteger(DOCS);
        List<String> wrong = new CopyOnWriteArrayList<>();
        // Each step writes document d{i}, then updates d{i - DOCS} to a new value,
        // until both are acknowledged; a write refused while the primary moves is
        // sent again, as a client does. The writer stops only between steps, so
        // every acknowledged document is counted and every counted update applied.
        // A copy that answers 503 for good ends the writer at the deadline, and the test with it.
        long deadline = System.nanoTime() + MOVING_WRITES_LIMIT.nanos();
        Thread writer = new Thread(() -> {
            boolean put = false;
            while (written.get() < DOCS + MOVING_DOCS && (put || !done.get())) {
                int i = written.get();
                if (System.nanoTime() - deadline > 0) {
                    wrong.add("d" + i + ": still refused after " + MOVING_WRITES_LIMIT);
                    return;
                }
                try {
                    if (!put) {
                        call("PUT", "/" + index + "/_doc/d" + i, "{\"n\":" + i + "}");
                        put = true;
                    }
                    int updated = i - DOCS;
                    call("POST", "/" + index + "/_update/d" + updated, "{\"doc\":{\"n\":" + (updated + UPDATED_BY) + "},\"detect_noop\":false}");
                    put = false;
                    written.incrementAndGet();
                } catch (ResponseException e) {
                    int status = e.getResponse().getStatusLine().getStatusCode();
                    if (status != UNAVAILABLE && status != RestStatus.TOO_MANY_REQUESTS.getStatus()) {
                        wrong.add("d" + i + ": " + status);
                        return;
                    }
                    try {
                        Thread.sleep(REFUSED_WRITE_PAUSE_MILLIS);
                    } catch (InterruptedException interrupted) {
                        return;
                    }
                } catch (IOException e) {
                    wrong.add("d" + i + ": " + e);
                    return;
                }
            }
        });
        writer.start();
        try {
            call(
                "POST",
                "/_cluster/reroute",
                "{\"commands\":[{\"move\":{\"index\":\"" + index + "\",\"shard\":0,\"from_node\":\"" + from + "\",\"to_node\":\"" + to + "\"}}]}"
            );
            Map<String, Object> health = call(
                "GET",
                "/_cluster/health/" + index + "?wait_for_status=green&wait_for_no_relocating_shards=true&timeout=" + GREEN_TIMEOUT,
                null
            );
            assertEquals("moved: " + health, 0, ((Number) health.get("relocating_shards")).intValue());
            assertEquals(to, primaryNode(index));
        } finally {
            done.set(true);
            writer.join(MOVING_WRITES_LIMIT.millis());
            assertFalse("the writer stopped", writer.isAlive());
        }
        assertEquals(List.of(), wrong);
        int docs = written.get();
        // The documents the writer updated (d0 up to d{docs - DOCS}) hold their updated value; the rest their first.
        IntUnaryOperator expected = i -> i < docs - DOCS ? i + UPDATED_BY : i;
        String last = to;
        assertBusy(() -> {
            try {
                call("POST", "/" + index + "/_update/d0", "{\"doc\":{\"n\":" + expected.applyAsInt(0) + "},\"detect_noop\":false}");
                for (int i = 0; i < docs; i++) {
                    Map<String, Object> doc = call("GET", "/" + index + "/_doc/d" + i, null);
                    assertEquals("d" + i + " on " + last, expected.applyAsInt(i), ((Map<String, Object>) doc.get("_source")).get("n"));
                }
                String idList = ids(0, docs).stream().map(id -> "\"" + id + "\"").collect(Collectors.joining(","));
                List<Object> found = (List<Object>) call("POST", "/" + index + "/_mget", "{\"ids\":[" + idList + "]}").get("docs");
                for (int i = 0; i < docs; i++) {
                    Map<String, Object> doc = (Map<String, Object>) found.get(i);
                    assertEquals("mget d" + i + ": " + doc, expected.applyAsInt(i), ((Map<String, Object>) doc.get("_source")).get("n"));
                }
                call("POST", "/" + index + "/_refresh", null);
                assertEquals(docs, count(index));
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }, MOVED_SERVES_SECONDS, TimeUnit.SECONDS);
        call("DELETE", "/" + index, null);
    }

    /** The node that holds the primary of the index's shard 0. */
    @SuppressWarnings("unchecked")
    private String primaryNode(String index) throws IOException {
        for (Object shard : callList("GET", "/_cat/shards/" + index + "?format=json&h=prirep,state,node", null)) {
            Map<String, Object> s = (Map<String, Object>) shard;
            if ("p".equals(s.get("prirep")) && "STARTED".equals(s.get("state"))) {
                return s.get("node").toString();
            }
        }
        throw new AssertionError("no started primary of " + index);
    }

    /** Take the primary away from its node, so the replica takes over. */
    @SuppressWarnings("unchecked")
    private void cancelPrimary(String index) throws IOException {
        String primary = null;
        for (Object shard : callList("GET", "/_cat/shards/" + index + "?format=json&h=prirep,node", null)) {
            Map<String, Object> s = (Map<String, Object>) shard;
            if ("p".equals(s.get("prirep"))) {
                primary = s.get("node").toString();
            }
        }
        assertNotNull("the primary's node", primary);
        call(
            "POST",
            "/_cluster/reroute",
            "{\"commands\":[{\"cancel\":{\"index\":\"" + index + "\",\"shard\":0,\"node\":\"" + primary + "\",\"allow_primary\":true}}]}"
        );
    }

    /**
     * The primary serves documents {@code d0} to {@code d<docs - 1>}, each
     * once, by search, count and get. A count may run on the other node's
     * copy, from that node's own view of the table, which takes up another
     * node's commit within the table's read staleness window; so it retries.
     * A get, a multi-get and a source get are realtime: whichever node they
     * are sent to answers with the latest acknowledged write at once, so
     * they do not.
     */
    @SuppressWarnings("unchecked")
    private void assertServesEvery(String index, int docs) throws Exception {
        assertEquals(Set.copyOf(ids(0, docs)), hitIds(index, "_primary"));
        for (int i = 0; i < docs; i++) {
            Map<String, Object> doc = call("GET", "/" + index + "/_doc/d" + i, null);
            assertEquals("d" + i, i, ((Map<String, Object>) doc.get("_source")).get("n"));
            assertEquals("d" + i, i, call("GET", "/" + index + "/_source/d" + i, null).get("n"));
        }
        String idList = ids(0, docs).stream().map(id -> "\"" + id + "\"").collect(Collectors.joining(","));
        List<Object> found = (List<Object>) call("POST", "/" + index + "/_mget", "{\"ids\":[" + idList + "]}").get("docs");
        for (int i = 0; i < docs; i++) {
            Map<String, Object> doc = (Map<String, Object>) found.get(i);
            assertEquals("mget d" + i, i, ((Map<String, Object>) doc.get("_source")).get("n"));
        }
        assertBusy(() -> {
            try {
                assertEquals(docs, count(index));
            } catch (ResponseException e) {
                throw new AssertionError(e);
            }
        }, STALENESS_WAIT_SECONDS, TimeUnit.SECONDS);
    }

    /** A shard-mode index of one shard, with {@code extra} settings after the others. */
    private void createIndex(String index, int replicas, String extra) throws IOException {
        createIndex(index, replicas, extra, "\"n\":{\"type\":\"long\"}");
    }

    /** A shard-mode index of one shard, with {@code extra} settings after the others and the field mappings {@code properties}. */
    private void createIndex(String index, int replicas, String extra, String properties) throws IOException {
        // Refresh off: only a write's own translog sync commits it to the table.
        call(
            "PUT",
            "/" + index,
            "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"shard\",\"index.refresh_interval\":-1,"
                + "\"number_of_shards\":1,\"number_of_replicas\":"
                + replicas
                + extra
                + "},\"mappings\":{\"properties\":{"
                + properties
                + "}}}"
        );
    }

    /** Write documents {@code d<first>} on, one request each, unrefreshed. */
    private void write(String index, int first, int count) throws IOException {
        for (int i = first; i < first + count; i++) {
            call("PUT", "/" + index + "/_doc/d" + i, "{\"n\":" + i + "}");
        }
    }

    private void assertGreen(String index) throws IOException {
        Map<String, Object> health = call("GET", "/_cluster/health/" + index + "?wait_for_status=green&timeout=" + GREEN_TIMEOUT, null);
        assertEquals("green: " + health, "green", health.get("status"));
    }

    private int count(String index) throws IOException {
        return ((Number) call("GET", "/" + index + "/_count", null).get("count")).intValue();
    }

    @SuppressWarnings("unchecked")
    private Set<Object> hitIds(String index, String preference) throws IOException {
        Map<String, Object> hits = (Map<String, Object>) call(
            "POST",
            "/" + index + "/_search?preference=" + preference,
            "{\"size\":" + (DOCS + LATER + 1) + "}"
        ).get("hits");
        Set<Object> ids = new HashSet<>();
        for (Object h : (List<?>) hits.get("hits")) {
            assertTrue("each document once", ids.add(((Map<String, Object>) h).get("_id")));
        }
        return ids;
    }

    private static List<String> ids(int first, int count) {
        return IntStream.range(first, first + count).mapToObj(i -> "d" + i).toList();
    }
}
