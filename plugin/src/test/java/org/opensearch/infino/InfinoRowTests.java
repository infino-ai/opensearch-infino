/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.test.OpenSearchTestCase;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class InfinoRowTests extends OpenSearchTestCase {
    /** Rows read from what the bridge writes are maps of the same values, a whole number typed as JSON types it. */
    public void testARowReadsAsAMapOfItsColumns() {
        int rows = randomInt(20);
        ByteBuffer out = ByteBuffer.allocate(1 << 16).order(ByteOrder.LITTLE_ENDIAN);
        List<Map<String, Object>> expected = new ArrayList<>();
        for (int r = 0; r < rows; r++) {
            expected.add(new LinkedHashMap<>());
        }
        int columns = randomInt(6);
        out.putInt(rows).putInt(columns);
        for (int c = 0; c < columns; c++) {
            String name = "é" + c;
            write(out, name);
            byte kind = randomFrom(InfinoRow.LONGS, InfinoRow.TEXTS, InfinoRow.VALUES);
            out.put(kind);
            List<Object> values = new ArrayList<>();
            for (int r = 0; r < rows; r++) {
                Object value = switch (kind) {
                    case InfinoRow.LONGS -> randomBoolean() ? (Object) randomInt() : (Object) (Integer.MAX_VALUE + 1L + randomInt(9));
                    case InfinoRow.TEXTS -> randomFrom("a", "é", "", "日本");
                    default -> randomFrom(true, 1.5, List.of(1, 2));
                };
                values.add(rarely() ? null : value);
                expected.get(r).put(name, values.get(r));
            }
            switch (kind) {
                case InfinoRow.LONGS -> {
                    values.forEach(v -> out.putLong(v == null ? 0 : ((Number) v).longValue()));
                    values.forEach(v -> out.put((byte) (v == null ? 0 : 1)));
                }
                case InfinoRow.TEXTS -> {
                    List<Object> distinct = values.stream().filter(v -> v != null).distinct().toList();
                    out.putInt(distinct.size());
                    distinct.forEach(v -> write(out, (String) v));
                    values.forEach(v -> out.putInt(distinct.indexOf(v)));
                }
                default -> write(out, values.stream().map(String::valueOf).collect(Collectors.joining(",", "[", "]")));
            }
        }
        List<Map<String, Object>> read = InfinoRow.of(Arrays.copyOf(out.array(), out.position())).rows();
        assertEquals(expected, read);
        for (int r = 0; r < rows; r++) {
            Map<String, Object> row = read.get(r);
            expected.get(r).forEach((name, value) -> {
                assertTrue(row.containsKey(name));
                assertEquals(value, row.get(name));
            });
            assertFalse(row.containsKey("no such column"));
            assertNull(row.get("no such column"));
            assertEquals(new ArrayList<>(expected.get(r).values()), new ArrayList<>(row.values()));
        }
    }

    /** Text reaches the engine in a statement as it is written, and its rows come back whole or not at all. */
    public void testTextCrossesTheBridgeUnchanged() {
        for (String text : List.of("", "plain", "é ß", "日本", "😀", "a\\b\"c\n", "é".repeat(100_000))) {
            String statement = "SELECT '" + text + "' AS t";
            assertEquals(text, InfinoNative.sqlRowsWithin(statement, 1 << 20).rows().get(0).get("t"));
            assertEquals(text, InfinoNative.sqlRows(statement).get(0).get("t"));
        }
        assertNull(InfinoNative.sqlRowsWithin("SELECT '" + "é".repeat(100) + "' AS t", 10));
        assertThrows(RuntimeException.class, () -> InfinoNative.sqlRowsWithin("SELECT 'é", 10));
    }

    private static void write(ByteBuffer out, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        out.putInt(bytes.length).put(bytes);
    }
}
