/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

public class InfinoAliasFilterTests extends OpenSearchTestCase {

    private static IndexMetadata.Builder index(String name) {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid")
            .build();
        return IndexMetadata.builder(name).settings(settings).numberOfShards(1).numberOfReplicas(0);
    }

    private static ClusterState holding(IndexMetadata... indices) {
        Metadata.Builder metadata = Metadata.builder();
        for (IndexMetadata md : indices) {
            metadata.put(md, false);
        }
        return ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).build();
    }

    /** A resolver that counts the times it resolves a request's expressions. */
    private static IndexNameExpressionResolver counting(AtomicInteger resolves) {
        return new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)) {
            @Override
            public Set<String> resolveExpressions(ClusterState state, String... expressions) {
                resolves.incrementAndGet();
                return super.resolveExpressions(state, expressions);
            }
        };
    }

    public void testAnIndexNoAliasNamesIsReadWholeWithoutResolvingTheRequest() {
        IndexMetadata plain = index("logs-1").build();
        ClusterState state = holding(plain);
        AtomicInteger resolves = new AtomicInteger();
        IndexNameExpressionResolver resolver = counting(resolves);
        String[] request = { "logs-*" };

        assertNull(InfinoAliasFilter.of(state, resolver, plain, request, "t", 0L));
        Supplier<Set<String>> resolved = InfinoAliasFilter.resolvedOnce(state, resolver, request);
        assertNull(InfinoAliasFilter.of(state, resolver, plain, resolved, "t", 0L));
        assertEquals(0, resolves.get());
    }

    public void testASearchOverManyIndicesResolvesItsExpressionsOnce() {
        IndexMetadata a = index("logs-1").putAlias(AliasMetadata.builder("logs")).build();
        IndexMetadata b = index("logs-2").putAlias(AliasMetadata.builder("logs")).build();
        ClusterState state = holding(a, b);
        AtomicInteger resolves = new AtomicInteger();
        IndexNameExpressionResolver resolver = counting(resolves);
        Supplier<Set<String>> resolved = InfinoAliasFilter.resolvedOnce(state, resolver, new String[] { "logs" });

        // An alias without a filter reads each index whole, as stock reads it.
        assertNull(InfinoAliasFilter.of(state, resolver, a, resolved, "t", 0L));
        assertNull(InfinoAliasFilter.of(state, resolver, b, resolved, "t", 0L));
        resolved.get();
        assertEquals(1, resolves.get());
    }
}
