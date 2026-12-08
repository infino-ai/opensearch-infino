/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Text fields analyzed by OpenSearch's default {@code pattern} analyzer,
 * which the table serves with the engine's {@code pattern} analyzer, and the
 * other pattern settings, which it refuses.
 *
 * <p>The default pattern analyzer splits at every run of characters outside
 * {@code [A-Za-z0-9_]} (Java reads {@code \W} as ASCII only) and lowercases
 * each piece, with no stopwords. The engine's {@code pattern} analyzer gives
 * the same tokens at the same positions, on the column and on the query.
 *
 * <p>An analyzer is that analyzer when it is the built-in {@code pattern}
 * analyzer, a {@code pattern} analyzer with its defaults ({@code pattern}
 * {@code \W+}, no flags, {@code lowercase} true, no stopwords), or a
 * {@code custom} one whose tokenizer is the built-in {@code pattern}
 * tokenizer or one declared with its defaults ({@code group} -1), whose only
 * filter is a plain {@code lowercase} one (no {@code language}) and that has
 * no char filter. A field is served
 * with it when its index, search and quoted-search analyzers all are.
 *
 * <p>Any other pattern analyzer or tokenizer (another pattern, flags,
 * {@code lowercase: false}, stopwords, a group, other filters), and a field
 * whose index and search analyzers are not both that analyzer, are refused
 * when the index is created or its mapping updated ({@link #refusal}),
 * rather than served as {@code standard} with other hits than stock's.
 */
final class InfinoPatternAnalyzer {

    /** The key at a table mapping's root that lists the fields the table indexes with the engine's {@code pattern} analyzer, as the bridge reads it. */
    static final String KEY = "_pattern_analyzer";

    /** The default pattern, the only one served. */
    private static final String DEFAULT_PATTERN = "\\W+";
    /** The default capture group: split on the pattern. */
    private static final int DEFAULT_GROUP = -1;
    private static final String PATTERN = "pattern";
    private static final String CUSTOM = "custom";
    private static final String LOWERCASE = "lowercase";
    private static final String NO_STOPWORDS = "_none_";
    private static final String ANALYZERS = "index.analysis.analyzer.";
    private static final String TOKENIZERS = "index.analysis.tokenizer.";
    private static final String FILTERS = "index.analysis.filter.";
    private static final String DEFAULT = "default";
    private static final String DEFAULT_SEARCH = "default_search";
    private static final String DEFAULT_SEARCH_QUOTED = "default_search_quoted";
    private static final String STANDARD = "standard";
    private static final String TEXT = "text";
    private static final String MATCH_ONLY_TEXT = "match_only_text";
    /** What a refusal says is served. */
    private static final String SERVED = "only OpenSearch's default pattern analyzer is served (pattern \\W+, no flags, lowercase, no stopwords): "
        + "the built-in [pattern] analyzer, a [pattern] analyzer with its defaults, or a [custom] analyzer with the default [pattern] tokenizer "
        + "and only the [lowercase] filter";

    private InfinoPatternAnalyzer() {}

    /** Whether {@code c} is a word character of the pattern: an ASCII letter, digit or underscore. */
    static boolean word(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    }

    /** The tokens the default pattern analyzer makes of {@code text}: each run of word characters, lowercased. */
    static List<String> tokens(String text) {
        List<String> out = new ArrayList<>();
        int i = 0;
        int n = text.length();
        while (i < n) {
            if (!word(text.charAt(i))) {
                i++;
                continue;
            }
            int start = i;
            while (i < n && word(text.charAt(i))) {
                i++;
            }
            out.add(text.substring(start, i).toLowerCase(Locale.ROOT));
        }
        return out;
    }

    /** Whether {@code term} is one token of such a field: a non-empty run of lowercase ASCII letters, digits and underscores. */
    static boolean token(String term) {
        if (term.isEmpty()) {
            return false;
        }
        for (int i = 0; i < term.length(); i++) {
            char c = term.charAt(i);
            if (!word(c) || (c >= 'A' && c <= 'Z')) {
                return false;
            }
        }
        return true;
    }

    /**
     * The text fields of {@code properties} (a mapping's, at any depth) served
     * with the engine's {@code pattern} analyzer under {@code settings}, the
     * index's settings: the dotted path of each, in the mapping's order. A
     * multi-field has no column of its own and is not listed.
     */
    static List<String> fields(Map<String, Object> properties, Settings settings) {
        List<String> out = new ArrayList<>();
        if (properties != null) {
            walk(properties, "", settings, out, null);
        }
        return out;
    }

    /**
     * Why a mapping cannot be served under {@code settings}, the index's
     * settings: the first text field, multi-field or dynamic template that
     * names a pattern analyzer other than the default one, or that is indexed
     * and searched with different analyzers where one of them is a pattern
     * analyzer. Null when nothing is refused.
     */
    @SuppressWarnings("unchecked")
    static String refusal(Map<String, Object> mapping, Settings settings) {
        if (mapping == null) {
            return null;
        }
        if (mapping.size() == 1 && mapping.get("_doc") instanceof Map<?, ?> typed) {
            mapping = (Map<String, Object>) typed;
        }
        List<String> refused = new ArrayList<>();
        if (mapping.get("properties") instanceof Map<?, ?> properties) {
            walk((Map<String, Object>) properties, "", settings, new ArrayList<>(), refused);
        }
        if (refused.isEmpty() && mapping.get("dynamic_templates") instanceof List<?> templates) {
            for (Object t : templates) {
                if (!(t instanceof Map<?, ?> named)) {
                    continue;
                }
                for (Map.Entry<?, ?> e : named.entrySet()) {
                    if (e.getValue() instanceof Map<?, ?> template && template.get("mapping") instanceof Map<?, ?> m) {
                        String why = fieldRefusal((Map<String, Object>) m, settings, true);
                        if (why != null) {
                            return "[infino] dynamic template [" + e.getKey() + "] " + why;
                        }
                    }
                }
            }
        }
        return refused.isEmpty() ? null : refused.get(0);
    }

    /**
     * Why a mapping cannot be served on the hosted service, which does not
     * serve the engine's {@code pattern} analyzer yet: the first field it
     * would index with it. Null when there is none.
     */
    @SuppressWarnings("unchecked")
    static String hostedRefusal(Map<String, Object> mapping, Settings settings) {
        if (mapping == null) {
            return null;
        }
        if (mapping.size() == 1 && mapping.get("_doc") instanceof Map<?, ?> typed) {
            mapping = (Map<String, Object>) typed;
        }
        Object properties = mapping.get("properties");
        List<String> served = fields(properties instanceof Map<?, ?> m ? (Map<String, Object>) m : null, settings);
        return served.isEmpty()
            ? null
            : "[infino] field [" + served.get(0) + "] uses the pattern analyzer, which tables on the hosted service do not serve yet";
    }

    @SuppressWarnings("unchecked")
    private static void walk(Map<String, Object> properties, String prefix, Settings settings, List<String> out, List<String> refused) {
        for (Map.Entry<String, Object> e : properties.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> raw)) {
                continue;
            }
            Map<String, Object> field = (Map<String, Object>) raw;
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            if (refused != null) {
                String why = fieldRefusal(field, settings, false);
                if (why != null) {
                    refused.add("[infino] field [" + path + "] " + why);
                    return;
                }
                if (field.get("fields") instanceof Map<?, ?> multi) {
                    for (Map.Entry<?, ?> m : multi.entrySet()) {
                        if (m.getValue() instanceof Map<?, ?> sub && text(sub.get("type")) && anyPattern((Map<String, Object>) sub, settings)) {
                            refused.add(
                                "[infino] multi-field ["
                                    + path
                                    + "."
                                    + m.getKey()
                                    + "] uses a pattern analyzer, which is served only on a field of its own: a multi-field reads its parent's column"
                            );
                            return;
                        }
                    }
                }
            } else if (text(field.get("type")) && served(field, settings)) {
                out.add(path);
            }
            if (field.get("properties") instanceof Map<?, ?> inner) {
                walk((Map<String, Object>) inner, path, settings, out, refused);
                if (refused != null && !refused.isEmpty()) {
                    return;
                }
            }
        }
    }

    private static boolean text(Object type) {
        return TEXT.equals(type) || MATCH_ONLY_TEXT.equals(type);
    }

    /**
     * The field's index, search and quoted-search analyzers, each resolved as
     * OpenSearch resolves it: an index-level {@code default_search} wins over
     * the field's {@code analyzer}, and {@code default_search_quoted} over its
     * search analyzer, unless the field names its own.
     */
    private static String[] analyzers(Map<String, Object> field, Settings settings) {
        String index = field.get("analyzer") instanceof String a ? a : defined(settings, DEFAULT) ? DEFAULT : STANDARD;
        String search = field.get("search_analyzer") instanceof String s ? s
            : defined(settings, DEFAULT_SEARCH) ? DEFAULT_SEARCH
            : index;
        String quoted = field.get("search_quote_analyzer") instanceof String q ? q
            : defined(settings, DEFAULT_SEARCH_QUOTED) ? DEFAULT_SEARCH_QUOTED
            : search;
        return new String[] { index, search, quoted };
    }

    /** Whether a text field is served with the engine's pattern analyzer: all three of its analyzers are the default pattern analyzer. */
    private static boolean served(Map<String, Object> field, Settings settings) {
        for (String a : analyzers(field, settings)) {
            if (!PATTERN.equals(kind(a, settings).name)) {
                return false;
            }
        }
        return true;
    }

    private static boolean anyPattern(Map<String, Object> field, Settings settings) {
        for (String a : analyzers(field, settings)) {
            if (kind(a, settings).name != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Why a text field (or a dynamic template's mapping, which may leave its
     * type to the value) cannot be served; null when it can, or names no
     * pattern analyzer.
     */
    private static String fieldRefusal(Map<String, Object> field, Settings settings, boolean template) {
        Object type = field.get("type");
        if (!(text(type) || (template && (type == null || "{dynamic_type}".equals(type))))) {
            return null;
        }
        String[] names = analyzers(field, settings);
        String[] roles = { "analyzer", "search_analyzer", "search_quote_analyzer" };
        boolean anyPattern = false;
        boolean allDefault = true;
        for (int i = 0; i < names.length; i++) {
            Kind k = kind(names[i], settings);
            if (k.refused != null) {
                return "uses " + roles[i] + " [" + names[i] + "], " + k.refused + "; " + SERVED;
            }
            anyPattern |= k.name != null;
            allDefault &= k.name != null;
        }
        if (anyPattern && !allDefault) {
            return "is indexed with analyzer ["
                + names[0]
                + "] and searched with ["
                + names[1]
                + "] (quoted: ["
                + names[2]
                + "]): a pattern analyzer is served only when it both indexes and searches the field";
        }
        return null;
    }

    /** What an analyzer is to this class: the default pattern analyzer ({@code name} set), a refused pattern analyzer ({@code refused} set), or neither. */
    private record Kind(String name, String refused) {
        static final Kind OTHER = new Kind(null, null);

        static Kind refused(String why) {
            return new Kind(null, why);
        }
    }

    private static final Kind SERVED_PATTERN = new Kind(PATTERN, null);

    private static boolean defined(Settings settings, String analyzer) {
        return !settings.getByPrefix(ANALYZERS + analyzer + ".").isEmpty();
    }

    /** Whether the analyzer named {@code name} is the default pattern analyzer under {@code settings}, the index's. */
    static boolean servedPattern(String name, Settings settings) {
        return name != null && kind(name, settings).name != null;
    }

    /** What the analyzer named {@code name} is under {@code settings}. */
    static Kind kind(String name, Settings settings) {
        Settings a = settings.getByPrefix(ANALYZERS + name + ".");
        if (a.isEmpty()) {
            // A built-in analyzer, with its defaults.
            return PATTERN.equals(name) ? SERVED_PATTERN : Kind.OTHER;
        }
        String type = a.get("type", a.get("tokenizer") != null ? CUSTOM : null);
        if (PATTERN.equals(type)) {
            String why = patternSettings(a, "a pattern analyzer with");
            if (why == null && !a.getAsBoolean(LOWERCASE, true)) {
                why = "a pattern analyzer with [lowercase: false]";
            }
            if (why == null && a.get("stopwords_path") != null) {
                why = "a pattern analyzer with [stopwords_path]";
            }
            if (why == null) {
                List<String> stop = a.getAsList("stopwords");
                if (!stop.isEmpty() && !(stop.size() == 1 && NO_STOPWORDS.equals(stop.get(0)))) {
                    why = "a pattern analyzer with [stopwords: " + stop + "]";
                }
            }
            return why == null ? SERVED_PATTERN : Kind.refused(why);
        }
        if (CUSTOM.equals(type)) {
            String tokenizer = a.get("tokenizer");
            String tokenizerWhy = patternTokenizer(tokenizer, settings);
            if (tokenizerWhy == null) {
                // Not a pattern tokenizer: not this class's to serve or refuse.
                return Kind.OTHER;
            }
            if (!tokenizerWhy.isEmpty()) {
                return Kind.refused(tokenizerWhy);
            }
            List<String> chars = a.getAsList("char_filter");
            if (!chars.isEmpty()) {
                return Kind.refused("a pattern analyzer with [char_filter: " + chars + "]");
            }
            List<String> filters = a.getAsList("filter");
            if (!(filters.size() == 1 && lowercaseFilter(filters.get(0), settings))) {
                return Kind.refused("a pattern analyzer with [filter: " + filters + "], where only a [lowercase] filter with no [language] is served");
            }
            return SERVED_PATTERN;
        }
        return Kind.OTHER;
    }

    /**
     * Whether the tokenizer named {@code name} is a pattern tokenizer: null
     * when it is not, empty when it is the default one, else why it is
     * refused.
     */
    private static String patternTokenizer(String name, Settings settings) {
        if (name == null) {
            return null;
        }
        Settings t = settings.getByPrefix(TOKENIZERS + name + ".");
        if (t.isEmpty()) {
            return PATTERN.equals(name) ? "" : null;
        }
        if (!PATTERN.equals(t.get("type"))) {
            return null;
        }
        String why = patternSettings(t, "tokenizer [" + name + "] with");
        if (why == null && t.getAsInt("group", DEFAULT_GROUP) != DEFAULT_GROUP) {
            why = "tokenizer [" + name + "] with [group: " + t.get("group") + "]";
        }
        return why == null ? "" : why;
    }

    /**
     * Whether the token filter named {@code name} is the plain lowercase
     * filter: the built-in {@code lowercase} one, or one the index declares
     * with type {@code lowercase} and no {@code language}. A filter the index
     * declares under the name {@code lowercase} is that declaration, not the
     * built-in one.
     */
    private static boolean lowercaseFilter(String name, Settings settings) {
        Settings f = settings.getByPrefix(FILTERS + name + ".");
        if (f.isEmpty()) {
            return LOWERCASE.equals(name);
        }
        return LOWERCASE.equals(f.get("type")) && f.get("language") == null;
    }

    /** Why a pattern analyzer's or tokenizer's pattern and flags are refused; null when they are the defaults. */
    private static String patternSettings(Settings s, String what) {
        String pattern = s.get(PATTERN, DEFAULT_PATTERN);
        if (!DEFAULT_PATTERN.equals(pattern)) {
            return what + " [pattern: " + pattern + "]";
        }
        String flags = s.get("flags");
        if (flags != null && !flags.isEmpty()) {
            return what + " [flags: " + flags + "]";
        }
        return null;
    }
}
