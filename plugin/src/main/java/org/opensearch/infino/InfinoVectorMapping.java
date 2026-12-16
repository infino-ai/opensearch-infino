/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@code knn_vector} fields an Infino-backed index can hold. The engine
 * indexes a vector of {@link #MIN_DIMENSION} to {@link #MAX_DIMENSION}
 * components and refuses to declare a table with any other: the k-NN plugin
 * takes a smaller or larger one, so without this check the index would be
 * created and then every write and search on it would fail. A mapping with
 * such a field is refused instead, with a 400 that names the field and the
 * range, before the index is made or its mapping changed. An index that
 * got such a field before this check keeps it: the field was added after
 * its table was made, so the engine holds it as a plain column, and the
 * index opens, takes settings updates and serves it as before.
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
    /** What starts a field's key among a mapping's refusals ({@link #refusals}). */
    private static final String FIELD_KEY = "field:";
    /** What starts a dynamic template's key among a mapping's refusals ({@link #refusals}). */
    private static final String TEMPLATE_KEY = "template:";

    private InfinoVectorMapping() {}

    /**
     * Why {@code mapping} cannot be served: the first {@code knn_vector}
     * field, or dynamic template mapping one, whose dimension is outside
     * the engine's range. Null when there is none. A dimension the k-NN
     * plugin cannot read either (no number, or none at all, as a field
     * built from a model has) is left to that plugin.
     */
    static String refusal(Map<String, Object> mapping) {
        return refusal(mapping, null);
    }

    /**
     * {@link #refusal(Map)} of {@code update}, a mapping added to an index
     * whose mapping is {@code current}: a field or dynamic template
     * {@code current} already maps with the same dimension is left alone.
     * It came before this check, as a column the engine holds without a
     * vector index, and the index keeps serving it as it did.
     */
    static String refusal(Map<String, Object> update, Map<String, Object> current) {
        Map<String, String> held = current == null ? Map.of() : refusals(current);
        for (Map.Entry<String, String> e : refusals(update).entrySet()) {
            if (!e.getValue().equals(held.get(e.getKey()))) {
                return e.getValue();
            }
        }
        return null;
    }

    /**
     * Each {@code knn_vector} field and dynamic template of {@code mapping}
     * whose dimension is outside the engine's range, by its path or
     * template name, in mapping order, with why it is refused.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, String> refusals(Map<String, Object> mapping) {
        Map<String, String> out = new LinkedHashMap<>();
        if (mapping == null) {
            return out;
        }
        if (mapping.size() == 1 && mapping.get(DOC_TYPE) instanceof Map<?, ?> typed) {
            mapping = (Map<String, Object>) typed;
        }
        if (mapping.get(PROPERTIES) instanceof Map<?, ?> properties) {
            walk((Map<String, Object>) properties, "", out);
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
                            out.put(TEMPLATE_KEY + e.getKey(), "[infino] dynamic template [" + e.getKey() + "] " + why(dimension));
                        }
                    }
                }
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static void walk(Map<String, Object> properties, String prefix, Map<String, String> out) {
        for (Map.Entry<String, Object> e : properties.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> raw)) {
                continue;
            }
            Map<String, Object> field = (Map<String, Object>) raw;
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            Integer dimension = outOfRange(field);
            if (dimension != null) {
                out.put(FIELD_KEY + path, "[infino] field [" + path + "] " + why(dimension));
            }
            if (field.get(PROPERTIES) instanceof Map<?, ?> inner) {
                walk((Map<String, Object>) inner, path, out);
            }
        }
    }

    /** The dimension of {@code field} when it is a {@code knn_vector} the engine cannot index; else null. */
    private static Integer outOfRange(Map<String, Object> field) {
        if (!KNN_VECTOR.equals(field.get(TYPE))) {
            return null;
        }
        Integer dimension = dimension(field.get(DIMENSION));
        return dimension == null || (dimension >= MIN_DIMENSION && dimension <= MAX_DIMENSION) ? null : dimension;
    }

    /**
     * A mapping's dimension as the k-NN plugin reads it: any number as its
     * whole part ({@code 3.0} is 3), or a string of a whole number; null for
     * anything else.
     */
    private static Integer dimension(Object value) {
        if (value instanceof Number n) {
            return n.intValue();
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
