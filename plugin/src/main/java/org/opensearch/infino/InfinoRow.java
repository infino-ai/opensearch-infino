/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

/** One row of a result, by column name: a place in columns every row shares. Read only. */
final class InfinoRow extends AbstractMap<String, Object> {
    /** The kinds of column the bridge writes: whole numbers, strings, or any other values as JSON. */
    static final byte LONGS = 0;
    static final byte TEXTS = 1;
    static final byte VALUES = 2;

    /** A result's column names, the place of each, and each column's values by row. */
    private record Columns(String[] names, Map<String, Integer> places, Object[][] values) {}

    /** The rows of one result, and about the heap they take. */
    record Page(List<Map<String, Object>> rows, long bytes) {}

    private final Columns columns;
    private final int row;

    private InfinoRow(Columns columns, int row) {
        this.columns = columns;
        this.row = row;
    }

    /**
     * The rows of a result as the bridge's {@code columns_within} writes it,
     * each value as a row's JSON would give it: a whole number is an Integer
     * where it fits one. Rows with the same string share it.
     */
    static Page of(byte[] result) {
        ByteBuffer in = ByteBuffer.wrap(result).order(ByteOrder.LITTLE_ENDIAN);
        int rows = in.getInt();
        String[] names = new String[in.getInt()];
        Object[][] values = new Object[names.length][];
        Map<String, Integer> places = new HashMap<>();
        long bytes = InfinoRowMemory.bytesOf(rows, names.length);
        for (int c = 0; c < names.length; c++) {
            names[c] = text(in);
            places.put(names[c], c);
            byte kind = in.get();
            switch (kind) {
                case LONGS -> values[c] = longs(in, rows);
                case TEXTS -> {
                    String[] distinct = new String[in.getInt()];
                    for (int d = 0; d < distinct.length; d++) {
                        distinct[d] = text(in);
                        bytes += InfinoRowMemory.bytesBeside(distinct[d]);
                    }
                    values[c] = texts(in, rows, distinct);
                }
                case VALUES -> {
                    values[c] = InfinoNative.array(text(in)).toArray();
                    for (Object value : values[c]) {
                        bytes += InfinoRowMemory.bytesBeside(value);
                    }
                }
                default -> throw new IllegalStateException("[infino] no column is of kind " + kind);
            }
        }
        Columns columns = new Columns(names, places, values);
        return new Page(IntStream.range(0, rows).<Map<String, Object>>mapToObj(row -> new InfinoRow(columns, row)).toList(), bytes);
    }

    private static Object[] longs(ByteBuffer in, int rows) {
        Object[] values = new Object[rows];
        int present = in.position() + rows * Long.BYTES;
        for (int r = 0; r < rows; r++) {
            long value = in.getLong();
            if (in.get(present + r) != 0) {
                if (value == (int) value) {
                    values[r] = (int) value;
                } else {
                    values[r] = value;
                }
            }
        }
        in.position(present + rows);
        return values;
    }

    private static Object[] texts(ByteBuffer in, int rows, String[] distinct) {
        Object[] values = new Object[rows];
        for (int r = 0; r < rows; r++) {
            int place = in.getInt();
            values[r] = place < 0 ? null : distinct[place];
        }
        return values;
    }

    private static String text(ByteBuffer in) {
        int length = in.getInt();
        String text = new String(in.array(), in.position(), length, StandardCharsets.UTF_8);
        in.position(in.position() + length);
        return text;
    }

    @Override
    public Object get(Object name) {
        Integer place = columns.places().get(name);
        return place == null ? null : columns.values()[place][row];
    }

    @Override
    public boolean containsKey(Object name) {
        return columns.places().containsKey(name);
    }

    @Override
    public int size() {
        return columns.names().length;
    }

    @Override
    public Collection<Object> values() {
        return new AbstractList<>() {
            @Override
            public Object get(int c) {
                return columns.values()[c][row];
            }

            @Override
            public int size() {
                return InfinoRow.this.size();
            }
        };
    }

    @Override
    public Set<Entry<String, Object>> entrySet() {
        return new AbstractSet<>() {
            @Override
            public int size() {
                return InfinoRow.this.size();
            }

            @Override
            public Iterator<Entry<String, Object>> iterator() {
                return IntStream.range(0, size())
                    .<Entry<String, Object>>mapToObj(c -> new SimpleImmutableEntry<>(columns.names()[c], columns.values()[c][row]))
                    .iterator();
            }
        };
    }
}
