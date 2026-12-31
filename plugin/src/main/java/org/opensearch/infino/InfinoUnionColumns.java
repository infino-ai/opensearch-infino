/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.infino.InfinoNative.Column;

import java.util.AbstractMap;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The columns several tables read as one relation have, by key, as
 * {@link InfinoAggregationProcessor#columnsOver} describes them. A column is
 * looked up in the tables when it is asked for: a search over many wide
 * tables names a few of their columns.
 */
final class InfinoUnionColumns extends AbstractMap<String, Column> {
    /**
     * How the tables hold a key: the {@code first} column under it, whether
     * another table holds a different kind of value ({@code mixed}), whether
     * those kinds are all numbers, and whether the tables read different
     * columns under it ({@code apart}).
     */
    record Held(Column first, boolean mixed, boolean numbers, boolean apart) {
        private Column column() {
            return first == null || apart || (mixed && !numbers) ? null : mixed ? InfinoAggregationProcessor.asDouble(first) : first;
        }
    }

    private final List<Map<String, Column>> tables;
    private final Map<String, Held> held = new ConcurrentHashMap<>();
    private final Map<String, Column> added = new LinkedHashMap<>();

    InfinoUnionColumns(List<Map<String, Column>> tables) {
        this.tables = tables;
    }

    /** How the tables hold the column an aggregation on {@code field} reads, as {@link InfinoSearch#columnFor} finds it. */
    Held heldBy(String field) {
        Held own = held(field);
        if (own.first() == null && field.endsWith(".keyword")) {
            Held base = held(field.substring(0, field.length() - ".keyword".length()));
            if (base.first() != null && base.first().isString()) {
                return base;
            }
        }
        return own;
    }

    private Held held(String key) {
        Held known = held.get(key);
        if (known == null) {
            known = read(key);
            held.put(key, known);
        }
        return known;
    }

    private Held read(String key) {
        Column first = null;
        boolean mixed = false;
        boolean apart = false;
        for (Map<String, Column> table : tables) {
            Column c = table.get(key);
            if (first == null) {
                first = c;
            } else if (c != null && !first.name().equals(c.name())) {
                apart = true;
            } else if (c != null && !InfinoAggregationProcessor.sameKind(first, c)) {
                mixed = true;
            }
            // In milliseconds only where every table's dates are.
            if (c != null && InfinoAggregationProcessor.heldInMillis(first) && !InfinoAggregationProcessor.heldInMillis(c)) {
                first = first.readAs(null);
            }
        }
        // The relation has one column per name. A key one table lacks while
        // that table holds its column under another key (user.keyword where
        // the field is a plain keyword; an alias one index does not map)
        // would read that table's values, which stock reads as unmapped. Only an
        // alias can be such a key: a table has every column under its own.
        if (first != null && InfinoNative.isAlias(key, first)) {
            String name = first.name();
            apart |= tables.stream().anyMatch(table -> !table.containsKey(key) && InfinoNative.names(table).contains(name));
        }
        boolean numbers = mixed
            && !apart
            && InfinoAggregationProcessor.numbersOnly(key, tables)
            && !held(first.name() + InfinoQueryTranslator.LIST_SUFFIX).mixed();
        return new Held(first, mixed, numbers, apart);
    }

    @Override
    public Column get(Object key) {
        Column c = added.get(key);
        return c != null || !(key instanceof String name) ? c : held(name).column();
    }

    @Override
    public boolean containsKey(Object key) {
        return get(key) != null;
    }

    @Override
    public Column put(String key, Column column) {
        Column was = get(key);
        added.put(key, column);
        return was;
    }

    /** Every column, in the tables' order: for a search that names no column of its own. */
    @Override
    public Set<Map.Entry<String, Column>> entrySet() {
        Map<String, Column> all = new LinkedHashMap<>();
        for (Map<String, Column> table : tables) {
            for (String key : table.keySet()) {
                if (!all.containsKey(key)) {
                    all.put(key, get(key));
                }
            }
        }
        all.values().removeIf(c -> c == null);
        all.putAll(added);
        return Collections.unmodifiableSet(all.entrySet());
    }
}
