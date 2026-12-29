/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.util.WeakIdentityMap;
import org.opensearch.cluster.metadata.MappingMetadata;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * A value read from an index mapping once and kept for that mapping. Reading
 * it parses the mapping's source, which a search, get or mget would otherwise
 * do on every request. Keyed by the mapping, so a changed mapping is read
 * afresh. Two threads that miss together may both read; each read gives the
 * same value, so either one may be kept.
 *
 * <p>Unbounded, the values are kept weakly by mapping, so a mapping the
 * cluster state no longer holds is let go, and reading a kept one takes no
 * lock. Bounded, the values kept weigh at
 * most a budget, the least recently read let go first: for a value large
 * enough that one per mapping of every index on a node would cost too much
 * heap. The value read last is kept even when it alone weighs more.
 */
final class InfinoPerMapping<V> {
    /** The value of each mapping asked for when unbounded, read with no lock; null when bounded. */
    private final WeakIdentityMap<MappingMetadata, V> weak;
    /** The kept values, one for all equal mappings, under {@code this}. */
    private final Map<MappingMetadata, V> kept;
    private final Function<MappingMetadata, V> read;
    /** What a kept value weighs; null when unbounded. */
    private final ToLongFunction<V> weight;
    private final long budget;
    /** What the kept values weigh together, under {@code this}. */
    private long weighs;

    /** Kept values of {@code read}, which must not return null, for every mapping still in use. */
    InfinoPerMapping(Function<MappingMetadata, V> read) {
        this.weak = WeakIdentityMap.newConcurrentHashMap(false);
        this.kept = new WeakHashMap<>();
        this.read = read;
        this.weight = null;
        this.budget = Long.MAX_VALUE;
    }

    /** Kept values of {@code read}, which must not return null, for at most {@code max} mappings. */
    InfinoPerMapping(Function<MappingMetadata, V> read, int max) {
        this(read, v -> 1L, max);
    }

    /**
     * Kept values of {@code read}, which must not return null, weighing at
     * most {@code budget} together, each as {@code weight} weighs it.
     */
    InfinoPerMapping(Function<MappingMetadata, V> read, ToLongFunction<V> weight, long budget) {
        this.weak = null;
        this.kept = new LinkedHashMap<>(16, 0.75f, true);
        this.read = read;
        this.weight = weight;
        this.budget = budget;
    }

    /** The value read from {@code mapping}, read now if it is not kept. */
    V get(MappingMetadata mapping) {
        if (weak == null) {
            return shared(mapping);
        }
        V value = weak.get(mapping);
        if (value == null) {
            value = shared(mapping);
            weak.put(mapping, value);
        }
        return value;
    }

    /** The value kept for the mappings equal to {@code mapping}, read now if there is none. */
    private V shared(MappingMetadata mapping) {
        synchronized (this) {
            V value = kept.get(mapping);
            if (value != null) {
                return value;
            }
        }
        V value = read.apply(mapping);
        synchronized (this) {
            V before = kept.put(mapping, value);
            if (weight != null) {
                weighs += weight.applyAsLong(value) - (before == null ? 0 : weight.applyAsLong(before));
                Iterator<Map.Entry<MappingMetadata, V>> eldest = kept.entrySet().iterator();
                while (weighs > budget && kept.size() > 1) {
                    Map.Entry<MappingMetadata, V> e = eldest.next();
                    weighs -= weight.applyAsLong(e.getValue());
                    eldest.remove();
                }
            }
        }
        return value;
    }
}
