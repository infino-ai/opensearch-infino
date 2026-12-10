/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.Function;

/**
 * A value read from an index mapping once and kept for that mapping. Reading
 * it parses the mapping's source, which a search, get or mget would otherwise
 * do on every request. Keyed by the mapping, so a changed mapping is read
 * afresh. Two threads that miss together may both read; each read gives the
 * same value, so either one may be kept.
 *
 * <p>Unbounded, the values are kept weakly by mapping, so a mapping the
 * cluster state no longer holds is let go. Bounded, at most that many are
 * kept, the least recently read let go first: for a value large enough that
 * one per mapping of every index on a node would cost too much heap.
 */
final class InfinoPerMapping<V> {

    private final Map<MappingMetadata, V> kept;
    private final Function<MappingMetadata, V> read;

    /** Kept values of {@code read}, which must not return null, for every mapping still in use. */
    InfinoPerMapping(Function<MappingMetadata, V> read) {
        this.kept = Collections.synchronizedMap(new WeakHashMap<>());
        this.read = read;
    }

    /** Kept values of {@code read}, which must not return null, for at most {@code max} mappings. */
    InfinoPerMapping(Function<MappingMetadata, V> read, int max) {
        this.kept = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<MappingMetadata, V> eldest) {
                return size() > max;
            }
        });
        this.read = read;
    }

    /** The value read from {@code mapping}, read now if it is not kept. */
    V get(MappingMetadata mapping) {
        V value = kept.get(mapping);
        if (value == null) {
            value = read.apply(mapping);
            kept.put(mapping, value);
        }
        return value;
    }
}
