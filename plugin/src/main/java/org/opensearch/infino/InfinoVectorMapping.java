/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import java.util.List;
import java.util.Map;

/**
 * The {@code knn_vector} fields an Infino-backed index can hold. The engine
 * indexes a vector of {@link #MIN_DIMENSION} to {@link #MAX_DIMENSION}
 * components and refuses to declare a table with any other: the k-NN plugin
 * takes a smaller or larger one, so without this check the index would be
 * created and then every write and search on it would fail. A mapping with
 * such a field is refused instead, with a 400 that names the field and the
 * range, before the index is made or its mapping changed.
 */
final class InfinoVectorMapping {

    /**
     * The fewest components the engine indexes a vector with (its
     * {@code VECTOR_DIM_MIN}): below it the engine's 1-bit quantized index
     * keeps too little of each vector to rank by.
     */
    static final int MIN_DIMENSION = 16;
    /**
     * The most components the engine indexes a vector with (its
     * {@code VECTOR_DIM_MAX}): above it the engine's rotation matrix, one
     * dimension squared, and its per-vector build memory grow too large.
     */
    static final int MAX_DIMENSION = 4096;
    /** The mapping type of the k-NN plugin's vector field. */
    private static final String KNN_VECTOR = "knn_vector";
    private static final String TYPE = "type";
    private static final String DIMENSION = "dimension";
    private static final String PROPERTIES = "properties";
    private static final String DYNAMIC_TEMPLATES = "dynamic_templates";
    private static final String MAPPING = "mapping";
    /** The type name a mapping may still be wrapped in. */
    private static final String DOC_TYPE = "_doc";

    private InfinoVectorMapping() {}

    /**
     * Why {@code mapping} cannot be served: the first {@code knn_vector}
     * field, or dynamic template mapping one, whose dimension is outside
     * the engine's range. Null when there is none. A dimension the k-NN
     * plugin cannot read either (no number, or none at all, as a field
     * built from a model has) is left to that plugin.
     */
    @SuppressWarnings("unchecked")
    static String refusal(Map<String, Object> mapping) {
        if (mapping == null) {
            return null;
        }
        if (mapping.size() == 1 && mapping.get(DOC_TYPE) instanceof Map<?, ?> typed) {
            mapping = (Map<String, Object>) typed;
        }
        if (mapping.get(PROPERTIES) instanceof Map<?, ?> properties) {
            String why = walk((Map<String, Object>) properties, "");
            if (why != null) {
                return why;
            }
        }
        if (mapping.get(DYNAMIC_TEMPLATES) instanceof List<?> templates) {
            for (Object t : templates) {
                if (!(t instanceof Map<?, ?> named)) {
                    continue;
                }
                for (Map.Entry<?, ?> e : named.entrySet()) {
                    if (e.getValue() instanceof Map<?, ?> template && template.get(MAPPING) instanceof Map<?, ?> m) {
                        Integer dimension = outOfRange((Map<String, Object>) m);
                        if (dimension != null) {
                            return "[infino] dynamic template [" + e.getKey() + "] " + why(dimension);
                        }
                    }
                }
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static String walk(Map<String, Object> properties, String prefix) {
        for (Map.Entry<String, Object> e : properties.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> raw)) {
                continue;
            }
            Map<String, Object> field = (Map<String, Object>) raw;
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            Integer dimension = outOfRange(field);
            if (dimension != null) {
                return "[infino] field [" + path + "] " + why(dimension);
            }
            if (field.get(PROPERTIES) instanceof Map<?, ?> inner) {
                String why = walk((Map<String, Object>) inner, path);
                if (why != null) {
                    return why;
                }
            }
        }
        return null;
    }

    /** The dimension of {@code field} when it is a {@code knn_vector} the engine cannot index; else null. */
    private static Integer outOfRange(Map<String, Object> field) {
        if (!KNN_VECTOR.equals(field.get(TYPE))) {
            return null;
        }
        Integer dimension = dimension(field.get(DIMENSION));
        return dimension == null || (dimension >= MIN_DIMENSION && dimension <= MAX_DIMENSION) ? null : dimension;
    }

    /** A mapping's dimension as the k-NN plugin reads it, a whole number or a string of one; null for anything else. */
    private static Integer dimension(Object value) {
        if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
            long n = ((Number) value).longValue();
            return n < Integer.MIN_VALUE || n > Integer.MAX_VALUE ? null : (int) n;
        }
        if (value instanceof String s) {
            try {
                return Integer.parseInt(s.trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static String why(int dimension) {
        return "is a knn_vector of dimension ["
            + dimension
            + "]; an Infino-backed index holds vectors of "
            + MIN_DIMENSION
            + " to "
            + MAX_DIMENSION
            + " dimensions";
    }
}
