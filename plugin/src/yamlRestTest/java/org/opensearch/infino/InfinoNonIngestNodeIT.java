/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.junit.After;
import org.junit.Before;
import org.opensearch.client.Node;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.RestClient;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.support.XContentMapValues;
import org.opensearch.test.rest.OpenSearchRestTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A bulk whose documents go through an ingest pipeline, sent to a node
 * without the ingest role, on a three-node cluster whose dedicated cluster
 * manager creates proxy-mode indices and whose data nodes create shard-mode
 * ones. As on stock, the node sends the bulk on to a node that has the role,
 * which runs the pipeline and writes the documents: to an index the bulk
 * creates, as a daily index is created by its first bulk, and to an existing
 * proxy-mode index. The created index takes the cluster manager's mode, not
 * the receiving node's guess.
 */
public class InfinoNonIngestNodeIT extends OpenSearchRestTestCase {

    /** The admin user of the test cluster's internal user database. */
    private static final String ADMIN_BASIC = "admin:admin";
    /** The pipeline every test's documents go through: it marks each document. */
    private static final String PIPELINE = "mark";
    /** The field the pipeline sets, and the value it sets it to. */
    private static final String MARK_FIELD = "marked";
    private static final String MARK_VALUE = "yes";
    /** The documents each test's bulk writes. */
    private static final int DOCS = 3;

    /** A client reaching only the node without the ingest role. */
    private RestClient nonIngest;

    @Override
    protected Settings restClientSettings() {
        return Settings.builder().put(super.restClientSettings()).put(ThreadContext.PREFIX + ".Authorization", adminAuthorization()).build();
    }

    /** The Authorization header of the admin user. */
    private static String adminAuthorization() {
        return "Basic " + Base64.getEncoder().encodeToString(ADMIN_BASIC.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    protected boolean preserveIndicesUponCompletion() {
        // A wildcard delete would reach the security plugin's own index.
        return true;
    }

    /** The client of the data node without the ingest role, and the pipeline the tests use. */
    @SuppressWarnings("unchecked")
    @Before
    public void openNonIngestClient() throws IOException {
        Map<String, Object> info = entityAsMap(client().performRequest(new Request("GET", "/_nodes/http")));
        Set<Integer> ports = new HashSet<>();
        for (Object node : ((Map<String, Object>) info.get("nodes")).values()) {
            Map<String, Object> described = (Map<String, Object>) node;
            List<String> roles = (List<String>) described.get("roles");
            // The dedicated cluster manager has no ingest role either: the
            // node a bulk must be sent to is the data node without it.
            if (roles.contains("data") && !roles.contains("ingest")) {
                String address = String.valueOf(((Map<String, Object>) described.get("http")).get("publish_address"));
                ports.add(Integer.parseInt(address.substring(address.lastIndexOf(':') + 1)));
            }
        }
        assertEquals("one data node without the ingest role", 1, ports.size());
        for (Node n : client().getNodes()) {
            if (ports.contains(n.getHost().getPort())) {
                nonIngest = RestClient.builder(n).build();
                break;
            }
        }
        assertNotNull("a client for the node without the ingest role", nonIngest);
        Request pipeline = new Request("PUT", "/_ingest/pipeline/" + PIPELINE);
        pipeline.setJsonEntity("{\"processors\":[{\"set\":{\"field\":\"" + MARK_FIELD + "\",\"value\":\"" + MARK_VALUE + "\"}}]}");
        client().performRequest(pipeline);
    }

    @After
    public void closeNonIngestClient() throws IOException {
        if (nonIngest != null) {
            nonIngest.close();
            nonIngest = null;
        }
    }

    /**
     * A bulk naming a pipeline, to an index that does not exist yet: the
     * node without the ingest role sends it on, and the index is created in
     * the cluster manager's mode, with the documents the pipeline marked.
     * Before, the node refused the bulk itself, and every retry through it
     * failed the same way.
     */
    public void testABulkWithAPipelineCreatesAMissingIndexThroughANodeWithoutIngest() throws IOException {
        String index = "noningest_new";
        bulkThroughNonIngest(index, "?pipeline=" + PIPELINE);
        assertEquals("the cluster manager's mode, not the receiving node's", "proxy", modeOf(index));
        assertMarked(index);
    }

    /**
     * A bulk to tomorrow's daily index, whose template gives it a default
     * pipeline: the index is created by that bulk, through the node without
     * the ingest role, and its documents are marked.
     */
    public void testADailyIndexWithADefaultPipelineIsCreatedThroughANodeWithoutIngest() throws IOException {
        Request template = new Request("PUT", "/_index_template/noningest_daily");
        template.setJsonEntity(
            "{\"index_patterns\":[\"noningest_daily-*\"],\"template\":{\"settings\":{\"index.default_pipeline\":\"" + PIPELINE + "\"}}}"
        );
        client().performRequest(template);
        String index = "noningest_daily-2026.12.15";
        bulkThroughNonIngest(index, "");
        assertEquals("the cluster manager's mode, not the receiving node's", "proxy", modeOf(index));
        assertMarked(index);
    }

    /**
     * A bulk with a pipeline to an existing proxy-mode index, through the
     * node without the ingest role: the node with the role runs the
     * pipeline and serves the bulk from the table.
     */
    public void testABulkWithAPipelineReachesAProxyIndexThroughANodeWithoutIngest() throws IOException {
        String index = "noningest_proxy";
        Request create = new Request("PUT", "/" + index);
        create.setJsonEntity("{\"settings\":{\"index.infino.mode\":\"proxy\",\"number_of_shards\":1,\"number_of_replicas\":0}}");
        client().performRequest(create);
        bulkThroughNonIngest(index, "?pipeline=" + PIPELINE);
        assertMarked(index);
    }

    /** A bulk of {@link #DOCS} documents to {@code index}, sent to the node without the ingest role, that writes every one. */
    @SuppressWarnings("unchecked")
    private void bulkThroughNonIngest(String index, String query) throws IOException {
        StringBuilder body = new StringBuilder();
        for (int i = 0; i < DOCS; i++) {
            body.append("{\"index\":{\"_index\":\"").append(index).append("\",\"_id\":\"d").append(i).append("\"}}\n");
            body.append("{\"n\":").append(i).append("}\n");
        }
        Request bulk = new Request("POST", "/_bulk" + query);
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity(body.toString());
        RequestOptions.Builder options = bulk.getOptions().toBuilder();
        options.addHeader("Authorization", adminAuthorization());
        bulk.setOptions(options);
        Response response = nonIngest.performRequest(bulk);
        Map<String, Object> answered = entityAsMap(response);
        assertEquals("no item failed: " + answered, false, answered.get("errors"));
        assertEquals(DOCS, ((List<Object>) answered.get("items")).size());
    }

    /** The mode {@code index}'s settings name, as the cluster manager stamped it. */
    @SuppressWarnings("unchecked")
    private String modeOf(String index) throws IOException {
        Map<String, Object> described = entityAsMap(client().performRequest(new Request("GET", "/" + index + "/_settings")));
        Object mode = XContentMapValues.extractValue("settings.index.infino.mode", (Map<String, Object>) described.get(index));
        assertNotNull("the mode of " + index + ": " + described, mode);
        return String.valueOf(mode);
    }

    /** Every document of {@code index} found by a search, each marked by the pipeline. */
    @SuppressWarnings("unchecked")
    private void assertMarked(String index) throws IOException {
        Request search = new Request("GET", "/" + index + "/_search");
        search.setJsonEntity("{\"size\":" + DOCS + ",\"track_total_hits\":true,\"query\":{\"match_all\":{}}}");
        Map<String, Object> found = entityAsMap(client().performRequest(search));
        Map<String, Object> hits = (Map<String, Object>) found.get("hits");
        String seen = found + " in " + entityAsMap(client().performRequest(new Request("GET", "/" + index + "/_settings")));
        assertEquals("every document found: " + seen, DOCS, ((Map<String, Object>) hits.get("total")).get("value"));
        for (Object hit : (List<Object>) hits.get("hits")) {
            assertEquals("marked by the pipeline: " + seen, MARK_VALUE, ((Map<String, Object>) ((Map<String, Object>) hit).get("_source")).get(MARK_FIELD));
        }
    }
}
