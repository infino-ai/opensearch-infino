/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.Booleans;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.common.time.DateFormatter;
import org.opensearch.common.xcontent.support.XContentMapValues;
import org.opensearch.index.mapper.NumberFieldMapper;

import java.util.Map;
import java.util.Set;

/**
 * How a field's mapping reads a value that the {@code fields} option takes
 * from a document's source, as stock's value fetcher parses each value: by
 * the field's type, its {@code ignore_above}, whether it coerces a number,
 * and a date field's format. {@code docvalue_fields} leaves out a keyword
 * value longer than the same {@code ignore_above}. The fields option reads a {@code copy_to}
 * target from the source at the target's path and at each path that copies
 * into it, so the copied values are read by the target's rules, not by
 * those of the field they come from.
 *
 * <p>A type not named here (a range, a geo point, a {@code scaled_float})
 * shows its values as the source gives them.
 */
record InfinoSourceRule(String type, Integer ignoreAbove, boolean coerce, String dateFormat) {

    /** A field mapping's keys this rule reads. */
    private static final String TYPE = "type";
    private static final String IGNORE_ABOVE = "ignore_above";
    private static final String COERCE = "coerce";
    private static final String FORMAT = "format";
    /** The format a date field reads when its mapping names none. */
    private static final String DEFAULT_DATE_FORMAT = "strict_date_optional_time||epoch_millis";
    /** The types whose values the fields option shows as strings, a keyword one only within its {@code ignore_above}. */
    private static final Set<String> STRING_TYPES = Set.of("keyword", "wildcard", "text", "match_only_text");
    private static final Set<String> DATE_TYPES = Set.of("date", "date_nanos");

    /** The rule of a field's mapping; null for a field with no type (an object). */
    static InfinoSourceRule of(Map<?, ?> field) {
        if (!(field.get(TYPE) instanceof String type)) {
            return null;
        }
        Integer above = null;
        if (field.get(IGNORE_ABOVE) != null) {
            try {
                above = Integer.parseInt(String.valueOf(field.get(IGNORE_ABOVE)));
            } catch (NumberFormatException e) {
                // OpenSearch refuses such a mapping before it gets here.
            }
        }
        boolean coerce = XContentMapValues.nodeBooleanValue(field.get(COERCE), COERCE, true);
        String format = field.get(FORMAT) instanceof String f ? f : null;
        return new InfinoSourceRule(type, above, coerce, format);
    }

    /** Whether the field holds {@code v}, a value of the source, rather than leave it out for its length. */
    boolean holds(Object v) {
        return ignoreAbove == null || v.toString().length() <= ignoreAbove;
    }

    /**
     * {@code v}, one value of the source, as the fields option shows it on
     * this field: a keyword or text field's as a string (none when longer
     * than {@code ignore_above}), a number field's parsed as its type parses
     * it (a fraction an integer field coerces is truncated), a boolean or ip
     * field's parsed and an address in its usual form. A date field's value
     * is kept as it is, for the hit's date format to print, when the field's
     * format reads it. Null when the field shows nothing of it: a value its
     * mapping cannot read, as stock's fetcher drops a value its parse throws
     * for (one {@code ignore_malformed} let in).
     */
    Object read(Object v) {
        if (v == null) {
            return null;
        }
        try {
            if (STRING_TYPES.contains(type)) {
                return holds(v) ? v.toString() : null;
            }
            if ("boolean".equals(type)) {
                return v instanceof Boolean ? v : Booleans.parseBoolean(v.toString());
            }
            if ("ip".equals(type)) {
                return InetAddresses.toAddrString(InetAddresses.forString(v.toString()));
            }
            if (DATE_TYPES.contains(type)) {
                DateFormatter.forPattern(dateFormat == null ? DEFAULT_DATE_FORMAT : dateFormat).parse(v.toString());
                return v;
            }
            for (NumberFieldMapper.NumberType number : NumberFieldMapper.NumberType.values()) {
                if (number.typeName().equals(type)) {
                    return number.parse(v, coerce);
                }
            }
        } catch (RuntimeException e) {
            return null;
        }
        return v;
    }
}
