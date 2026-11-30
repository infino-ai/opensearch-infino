/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.common.regex.Regex;
import org.opensearch.common.time.DateFormatter;
import org.opensearch.common.time.DateMathParser;
import org.opensearch.common.util.LocaleUtils;
import org.opensearch.common.xcontent.support.XContentMapValues;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.RangeType;
import org.opensearch.search.SearchHit;
import org.opensearch.search.fetch.subphase.FieldAndFormat;

import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.WeakHashMap;

/**
 * The range fields of a mapping as a search's {@code fields} reads them, the
 * way stock's range value fetcher does: each range in the source, its bounds
 * parsed by the field's type and formatted back, a date by the field's format
 * or the one the request names, and an {@code ip_range} given as a CIDR block
 * as that block. Read from the source, as stock reads it, so a hit shows the
 * range under the field's own name, never its bounds as fields of their own.
 */
final class InfinoRangeFetch {

    /** A mapping with no range fields. */
    static final InfinoRangeFetch NONE = new InfinoRangeFetch(Map.of());

    /** The mapping parameters a range field is read with. */
    private static final String TYPE = "type";
    private static final String PROPERTIES = "properties";
    private static final String FORMAT = "format";
    private static final String LOCALE = "locale";
    private static final String COERCE = "coerce";
    private static final String ALIAS = "alias";
    private static final String ALIAS_PATH = "path";

    /** Each mapping's range fields, read once; keyed weakly by the mapping, as {@link InfinoMappingSource} keeps its own. */
    private static final Map<MappingMetadata, InfinoRangeFetch> READ = Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * A range field as stock's field type holds it: its type, its date
     * formatter and the date math parser built from it (both null for a type
     * that is not a date), whether it coerces, and the source path its values
     * are read at (an alias reads its target's).
     */
    record Field(String type, RangeType rangeType, DateFormatter formatter, DateMathParser parser, boolean coerce, String sourcePath) {

        /**
         * The field's values in {@code source}, a date's bounds printed by
         * {@code printer} (the field's own formatter, or the one the request
         * names, compiled once for the request by {@link #requested}).
         */
        List<Object> values(Map<String, Object> source, DateFormatter printer) {
            Object found = XContentMapValues.extractValue(sourcePath, source, null);
            if (found == null) {
                return List.of();
            }
            List<Object> values = new ArrayList<>();
            // An array of arrays is read through, as stock reads it.
            Queue<Object> queue = new ArrayDeque<>();
            queue.add(found);
            while (!queue.isEmpty()) {
                Object value = queue.poll();
                if (value instanceof List<?> list) {
                    queue.addAll(list);
                } else {
                    values.add(parsed(value, printer));
                }
            }
            return values;
        }

        /** One range as stock gives it back: its bounds by the names the source gives them, parsed and formatted. */
        private Object parsed(Object value, DateFormatter printer) {
            if (!(value instanceof Map<?, ?> range)) {
                // Only an ip_range takes a range written as one value, a CIDR block.
                Tuple<InetAddress, Integer> block = InetAddresses.parseCidr(value.toString());
                return InetAddresses.toCidrString(block.v1(), block.v2());
            }
            // A hash map, as stock builds it, so the bounds come out in stock's order.
            Map<String, Object> out = new HashMap<>();
            for (Map.Entry<?, ?> e : range.entrySet()) {
                out.put(String.valueOf(e.getKey()), rangeType.formatValue(rangeType.parseValue(e.getValue(), coerce, parser), printer));
            }
            return out;
        }
    }

    /** The range fields and the aliases naming them, by full path. */
    private final Map<String, Field> fields;

    private InfinoRangeFetch(Map<String, Field> fields) {
        this.fields = fields;
    }

    /** The range fields of {@code mapping}; {@link #NONE} when there is none. */
    static InfinoRangeFetch of(MappingMetadata mapping) {
        if (mapping == null) {
            return NONE;
        }
        InfinoRangeFetch read = READ.get(mapping);
        if (read == null) {
            read = of(InfinoSearchChecks.properties(mapping));
            READ.put(mapping, read);
        }
        return read;
    }

    /** The range fields of a mapping's {@code properties}, through objects and nested objects. */
    static InfinoRangeFetch of(Map<String, Object> properties) {
        Map<String, Field> fields = new LinkedHashMap<>();
        Map<String, String> aliases = new LinkedHashMap<>();
        collect("", properties, fields, aliases);
        for (Map.Entry<String, String> alias : aliases.entrySet()) {
            Field target = fields.get(alias.getValue());
            if (target != null) {
                fields.put(alias.getKey(), target);
            }
        }
        return fields.isEmpty() ? NONE : new InfinoRangeFetch(fields);
    }

    @SuppressWarnings("unchecked")
    private static void collect(String prefix, Map<String, Object> properties, Map<String, Field> fields, Map<String, String> aliases) {
        for (Map.Entry<String, Object> e : properties.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> m)) {
                continue;
            }
            String path = prefix + e.getKey();
            Object type = m.get(TYPE);
            if (type instanceof String t && InfinoRangeField.TYPES.contains(t)) {
                fields.put(path, field(path, t, m));
            } else if (ALIAS.equals(type) && m.get(ALIAS_PATH) instanceof String target) {
                aliases.put(path, target);
            } else if (m.get(PROPERTIES) instanceof Map<?, ?> children) {
                collect(path + ".", (Map<String, Object>) children, fields, aliases);
            }
        }
    }

    /** A range field declared at {@code path} as {@code type} by {@code mapping}, as stock builds its field type. */
    private static Field field(String path, String type, Map<?, ?> mapping) {
        RangeType rangeType = Arrays.stream(RangeType.values()).filter(r -> r.name.equals(type)).findFirst().orElseThrow();
        DateFormatter formatter = null;
        if (rangeType == RangeType.DATE) {
            Object format = mapping.get(FORMAT);
            Object locale = mapping.get(LOCALE);
            formatter = format == null && locale == null
                ? DateFieldMapper.getDefaultDateTimeFormatter()
                : DateFormatter.forPattern(format == null ? DateFieldMapper.getDefaultDateTimeFormatter().pattern() : format.toString())
                    .withLocale(locale == null ? Locale.ROOT : LocaleUtils.parse(locale.toString()));
        }
        // The index's coerce default only decides what a document may hold; a value it took parses the same either way.
        boolean coerce = XContentMapValues.nodeBooleanValue(mapping.get(COERCE), COERCE, true);
        return new Field(type, rangeType, formatter, formatter == null ? null : formatter.toDateMathParser(), coerce, path);
    }

    /** Whether the mapping has no range field. */
    boolean isEmpty() {
        return fields.isEmpty();
    }

    /** Whether {@code path}, a leaf of the source, is a range field's value or one of its bounds. */
    boolean covers(String path) {
        for (Map.Entry<String, Field> e : fields.entrySet()) {
            String own = e.getValue().sourcePath();
            if (path.equals(own) || path.startsWith(own + ".")) {
                return true;
            }
        }
        return false;
    }

    /** One range field a request's {@code fields} reaches: the name it shows under, the field, and the printer of its dates. */
    private record Reached(String name, Field field, DateFormatter printer) {}

    /**
     * The range fields {@code fetchFields} reaches, by name or pattern, in
     * the request's order, each with its date printer compiled once for the
     * request. A {@code format} reaching a range field that is not a {@code
     * date_range} is refused: stock's range fetcher has no date format to
     * apply it to and fails the request.
     */
    Requested requested(List<FieldAndFormat> fetchFields) {
        if (fields.isEmpty() || fetchFields == null || fetchFields.isEmpty()) {
            return new Requested(this, List.of());
        }
        List<Reached> reached = new ArrayList<>();
        for (FieldAndFormat f : fetchFields) {
            for (Map.Entry<String, Field> e : fields.entrySet()) {
                if (!Regex.simpleMatch(f.field, e.getKey())) {
                    continue;
                }
                Field field = e.getValue();
                if (f.format != null && field.formatter() == null) {
                    throw new IllegalArgumentException(
                        "[infino] fields ["
                            + f.field
                            + "] with format ["
                            + f.format
                            + "] reaches ["
                            + e.getKey()
                            + "], a field of type ["
                            + field.type()
                            + "], which takes no format"
                    );
                }
                DateFormatter printer = f.format == null ? field.formatter() : DateFormatter.forPattern(f.format).withLocale(field.formatter().locale());
                reached.add(new Reached(e.getKey(), field, printer));
            }
        }
        return new Requested(this, reached);
    }

    /** What one request's {@code fields} reaches of a mapping's range fields ({@link #requested}). */
    static final class Requested {

        /** A request over a mapping with no range fields. */
        static final Requested NONE = new Requested(InfinoRangeFetch.NONE, List.of());

        private final InfinoRangeFetch mapping;
        private final List<Reached> reached;

        private Requested(InfinoRangeFetch mapping, List<Reached> reached) {
            this.mapping = mapping;
            this.reached = reached;
        }

        /** Whether the mapping has no range field, so a hit's source needs no range handling. */
        boolean isEmpty() {
            return mapping.isEmpty();
        }

        /** Whether {@code path}, a leaf of the source, is a range field's value or one of its bounds. */
        boolean covers(String path) {
            return mapping.covers(path);
        }

        /**
         * Each reached range field on the hit under {@code fields}, read from
         * {@code source} as stock reads it. A field with no value in the
         * source is left out, and so is one the mapper ignored ({@code
         * ignored}, by path), as stock leaves them out.
         */
        void fill(SearchHit h, Map<String, Object> source, List<String> ignored) {
            for (Reached r : reached) {
                if (ignored.contains(r.name())) {
                    continue;
                }
                List<Object> values = r.field().values(source, r.printer());
                if (!values.isEmpty()) {
                    h.setDocumentField(r.name(), new DocumentField(r.name(), values));
                }
            }
        }
    }
}
