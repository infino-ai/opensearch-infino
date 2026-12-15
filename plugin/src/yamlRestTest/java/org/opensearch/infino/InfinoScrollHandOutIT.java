/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.support.XContentMapValues;
import org.opensearch.test.rest.OpenSearchRestTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A default-mode scroll hands each document out once, as stock's does,
 * while documents it handed out already are updated between its pages, their
 * sort value kept or moved forward: an update writes the document again as a
 * new row, which a later page must not hand out again. Each page is read once
 * the updates before it are refreshed and settled. Each run is a scroll
 * sorted by a field or by {@code _doc}, over one index or two (the second
 * holding some of the first's ids and some of its own), of one shard or two.
 * The runs cycle through every such shape, with the documents' values, the
 * page size and which documents are updated drawn at random, so an
 * order-dependent fault shows within the runs.
 */
public class InfinoScrollHandOutIT extends OpenSearchRestTestCase {

    /** The admin user of the test cluster's internal user database. */
    private static final String ADMIN_BASIC = "admin:admin";
    /** Scrolls run; each shape below is run several times. */
    private static final int RUNS = 50;
    /** Documents in each index. */
    private static final int DOCS = 12;
    /** Where the second index's ids start: the ids below DOCS are in both indices. */
    private static final int SECOND_FIRST_ID = DOCS / 2;
    /** Distinct sort values: fewer than the documents, so values tie. */
    private static final int VALUES = 4;
    /** Page sizes a run draws from, 1 to this. */
    private static final int MAX_PAGE = 4;
    /** Documents handed out already that one page's updates touch at most. */
    private static final int MAX_UPDATES = 3;
    /** How far forward an update moves a sort value at most. */
    private static final int MAX_MOVE = 10;
    /** How long a page waits after the updates before it are refreshed, so the table has settled. */
    private static final long SETTLE_MILLIS = 200;
    /** Pages a scroll reads at most before the test calls it endless. */
    private static final int MAX_PAGES = 200;

    @Override
    protected Settings restClientSettings() {
        String token = Base64.getEncoder().encodeToString(ADMIN_BASIC.getBytes(StandardCharsets.UTF_8));
        return Settings.builder().put(super.restClientSettings()).put(ThreadContext.PREFIX + ".Authorization", "Basic " + token).build();
    }

    @Override
    protected boolean preserveIndicesUponCompletion() {
        // A wildcard delete would reach the security plugin's own index; each run deletes its own.
        return true;
    }

    public void testAScrollHandsEachDocumentOutOnceWhileUpdatesLand() throws IOException, InterruptedException {
        for (int run = 0; run < RUNS; run++) {
            boolean twoShards = (run & 1) != 0;
            boolean byDoc = (run & 2) != 0;
            boolean twoIndices = (run & 4) != 0;
            List<String> indices = new ArrayList<>();
            indices.add("scroll_once_" + run + "_a");
            if (twoIndices) {
                indices.add("scroll_once_" + run + "_b");
            }
            String shape = "run " + run + (twoShards ? ", two shards" : ", one shard") + (byDoc ? ", by _doc" : ", by t")
                + (twoIndices ? ", two indices" : ", one index");
            scroll(shape, indices, twoShards, byDoc);
            for (String index : indices) {
                client().performRequest(new Request("DELETE", "/" + index));
            }
        }
    }

    private void scroll(String shape, List<String> indices, boolean twoShards, boolean byDoc) throws IOException, InterruptedException {
        Set<String> all = new HashSet<>();
        Map<String, Integer> values = new HashMap<>();
        for (int i = 0; i < indices.size(); i++) {
            String index = indices.get(i);
            Request create = new Request("PUT", "/" + index);
            create.setJsonEntity(
                "{\"settings\":{\"index.infino.enabled\":true,\"index.infino.mode\":\"default\",\"number_of_shards\":"
                    + (twoShards ? 2 : 1)
                    + ",\"number_of_replicas\":0},\"mappings\":{\"properties\":{\"t\":{\"type\":\"long\"},\"tag\":{\"type\":\"keyword\"}}}}"
            );
            client().performRequest(create);
            StringBuilder bulk = new StringBuilder();
            int first = i == 0 ? 0 : SECOND_FIRST_ID;
            for (int d = first; d < first + DOCS; d++) {
                String id = "d" + d;
                int t = randomIntBetween(0, VALUES - 1);
                values.put(index + "/" + id, t);
                all.add(index + "/" + id);
                bulk.append("{\"index\":{\"_index\":\"").append(index).append("\",\"_id\":\"").append(id).append("\"}}\n");
                bulk.append("{\"t\":").append(t).append("}\n");
            }
            bulkRequest(bulk.toString());
        }

        int size = randomIntBetween(1, MAX_PAGE);
        String sort = byDoc ? "[\"_doc\"]" : "[{\"t\":\"asc\"}]";
        Request search = new Request("POST", "/" + String.join(",", indices) + "/_search");
        search.addParameter("scroll", "1m");
        search.setJsonEntity("{\"size\":" + size + ",\"sort\":" + sort + "}");
        Map<String, Object> page = entityAsMap(client().performRequest(search));
        assertEquals(shape, all.size(), ((Number) XContentMapValues.extractValue("hits.total.value", page)).intValue());
        String scrollId = (String) page.get("_scroll_id");

        Set<String> seen = new HashSet<>();
        for (int pages = 0;; pages++) {
            assertTrue(shape + ": the scroll did not end", pages < MAX_PAGES);
            List<?> hits = (List<?>) XContentMapValues.extractValue("hits.hits", page);
            if (hits.isEmpty()) {
                break;
            }
            for (Object o : hits) {
                Map<?, ?> hit = (Map<?, ?>) o;
                String key = hit.get("_index") + "/" + hit.get("_id");
                assertTrue(shape + ": " + key + " handed out twice", seen.add(key));
            }
            update(seen, values, indices);
            Request next = new Request("POST", "/_search/scroll");
            next.setJsonEntity("{\"scroll\":\"1m\",\"scroll_id\":\"" + scrollId + "\"}");
            page = entityAsMap(client().performRequest(next));
            scrollId = (String) page.get("_scroll_id");
        }
        assertEquals(shape + ": documents not handed out", all, seen);

        Request clear = new Request("DELETE", "/_search/scroll");
        clear.setJsonEntity("{\"scroll_id\":\"" + scrollId + "\"}");
        client().performRequest(clear);
    }

    /**
     * Update a few documents handed out already, as a hunt tags what it is
     * handed, then refresh and let the table settle before the next page.
     */
    private void update(Set<String> seen, Map<String, Integer> values, List<String> indices) throws IOException, InterruptedException {
        List<String> handed = new ArrayList<>(seen);
        List<String> touched = new ArrayList<>();
        int n = Math.min(handed.size(), randomIntBetween(1, MAX_UPDATES));
        for (int i = 0; i < n; i++) {
            String key = randomFrom(handed);
            if (!touched.contains(key)) {
                touched.add(key);
            }
        }
        StringBuilder bulk = new StringBuilder();
        for (String key : touched) {
            String[] parts = key.split("/");
            bulk.append("{\"update\":{\"_index\":\"").append(parts[0]).append("\",\"_id\":\"").append(parts[1]).append("\"}}\n");
            if (randomBoolean()) {
                int t = values.get(key) + randomIntBetween(1, MAX_MOVE);
                values.put(key, t);
                bulk.append("{\"doc\":{\"tag\":\"hunted\",\"t\":").append(t).append("}}\n");
            } else {
                bulk.append("{\"doc\":{\"tag\":\"hunted\"}}\n");
            }
        }
        bulkRequest(bulk.toString());
        client().performRequest(new Request("POST", "/" + String.join(",", indices) + "/_refresh"));
        Thread.sleep(SETTLE_MILLIS);
    }

    private void bulkRequest(String body) throws IOException {
        Request bulk = new Request("POST", "/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity(body);
        Response response = client().performRequest(bulk);
        assertEquals(Boolean.FALSE, entityAsMap(response).get("errors"));
    }
}
