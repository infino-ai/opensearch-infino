/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;

import java.util.Collections;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.Function;

/**
 * A value read from an index mapping once and kept for that mapping. Reading
 * it parses the mapping's source, which a search, get or mget would otherwise
 * do on every request. Keyed by the mapping, so a changed mapping is read
 * afresh, and weakly, so a mapping the cluster state no longer holds is let
 * go. Two threads that miss together may both read; each read gives the same
 * value, so either one may be kept.
 */
final class InfinoPerMapping<V> {

    private final Map<MappingMetadata, V> kept = Collections.synchronizedMap(new WeakHashMap<>());
    private final Function<MappingMetadata, V> read;

    /** Kept values of {@code read}, which must not return null. */
    InfinoPerMapping(Function<MappingMetadata, V> read) {
        this.read = read;
    }

    /** The value read from {@code mapping}, read now if it has not been yet. */
    V get(MappingMetadata mapping) {
        V value = kept.get(mapping);
        if (value == null) {
            value = read.apply(mapping);
            kept.put(mapping, value);
        }
        return value;
    }
}
