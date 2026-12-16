/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
 *
 * <p>A {@code custom} analyzer whose tokenizer is a {@code char_group} one
 * that splits ASCII text at exactly the characters outside
 * {@code [A-Za-z0-9]} (as {@code tokenize_on_chars} {@code whitespace},
 * {@code punctuation} and {@code symbol} do), with its default
 * {@code max_token_length} of 255, whose only filter is a plain
 * {@code lowercase} one and that has no char filter, is served with the
 * engine's {@code split_by_non_alpha} analyzer ({@link Split#NON_ALPHA}),
 * which gives the same tokens on ASCII text: {@code send_email} is
 * {@code send} and {@code email}. Outside ASCII the two differ: the engine
 * keeps non-ASCII punctuation, symbols and spaces inside a word, and
 * lowercases only {@code A}-{@code Z}. ASCII control characters other than
 * white space are split on by the engine and kept by the tokenizer; no word
 * a query names holds one.
 *
 * <p>Any other {@code custom} analyzer is refused the same way, since the
 * table would index it with {@code standard} and give other hits than
 * stock's; one with the {@code standard} tokenizer and only the
 * {@code lowercase} filter, which is the {@code standard} analyzer, is not.
 */
final class InfinoPatternAnalyzer {

    /** The key at a table mapping's root that lists the fields the table indexes with the engine's {@code pattern} analyzer, as the bridge reads it. */
    static final String KEY = "_pattern_analyzer";
    /** The key at a table mapping's root that lists the fields the table indexes with the engine's {@code split_by_non_alpha} analyzer, as the bridge reads it. */
    static final String SPLIT_KEY = "_split_by_non_alpha_analyzer";

    /**
     * An engine analyzer that splits a text field's words at fixed
     * characters, besides {@code standard}: how the plugin reads the words
     * of a field indexed with it, as the engine reads them.
     */
    enum Split {
        /** The engine's {@code pattern} analyzer: runs of {@code [A-Za-z0-9_]}, lowercased. */
        PATTERN(KEY, "[A-Za-z0-9_]", "[^A-Za-z0-9_]", "pattern"),
        /**
         * The engine's {@code split_by_non_alpha} analyzer: runs of ASCII
         * letters and digits and of any non-ASCII character, with
         * {@code A}-{@code Z} and the Kelvin sign lowercased, a run longer
         * than {@link InfinoPatternAnalyzer#MAX_TOKEN_CHARS} characters cut into pieces of that
         * length.
         */
        NON_ALPHA(SPLIT_KEY, "[A-Za-z0-9\\x{80}-\\x{10FFFF}]", "[\\x{0}-\\x{2F}\\x{3A}-\\x{40}\\x{5B}-\\x{60}\\x{7B}-\\x{7F}]", "char_group");

        /** The table mapping's key that lists the fields indexed with it. */
        final String key;
        /** A regex character class of the characters a token may hold. */
        final String word;
        /** A regex character class of the characters that part two tokens. */
        final String gap;
        /** How a message names the mapping's analyzer a field indexed with it has: {@code pattern} or {@code char_group}. */
        final String label;
        /** How a refusal names a field indexed with it. */
        final String field;

        Split(String key, String word, String gap, String label) {
            this.key = key;
            this.word = word;
            this.gap = gap;
            this.label = label;
            this.field = "a " + label + " field";
        }

        /** Whether code point {@code ch} belongs to a token rather than parting two. */
        boolean word(int ch) {
            if (ch >= 0x80) {
                return this == NON_ALPHA;
            }
            return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || (this == PATTERN && ch == '_');
        }

        /** Code point {@code ch} as a token holds it: {@code A}-{@code Z} lowercased, and under {@link #NON_ALPHA} the Kelvin sign as {@code k}. */
        int fold(int ch) {
            if (ch >= 'A' && ch <= 'Z') {
                return ch + ('a' - 'A');
            }
            return this == NON_ALPHA && ch == KELVIN_SIGN ? 'k' : ch;
        }

        /** The tokens the analyzer makes of {@code text}, in order. */
        List<String> tokens(String text) {
            List<String> out = new ArrayList<>();
            StringBuilder run = new StringBuilder();
            int length = 0;
            for (int i = 0; i < text.length();) {
                int ch = text.codePointAt(i);
                i += Character.charCount(ch);
                if (!word(ch)) {
                    if (length > 0) {
                        out.add(run.toString());
                        run.setLength(0);
                        length = 0;
                    }
                    continue;
                }
                if (this == NON_ALPHA && length == MAX_TOKEN_CHARS) {
                    out.add(run.toString());
                    run.setLength(0);
                    length = 0;
                }
                run.appendCodePoint(fold(ch));
                length++;
            }
            if (length > 0) {
                out.add(run.toString());
            }
            return out;
        }

        /** Whether {@code term} is one token the analyzer may make: non-empty, of token characters it does not fold, and within its length. */
        boolean token(String term) {
            if (term.isEmpty() || (this == NON_ALPHA && term.codePointCount(0, term.length()) > MAX_TOKEN_CHARS)) {
                return false;
            }
            return term.codePoints().allMatch(ch -> word(ch) && fold(ch) == ch);
        }
    }

    /** The most characters in one {@code split_by_non_alpha} token, as in one {@code char_group} token by default. */
    static final int MAX_TOKEN_CHARS = 255;
    /** The Kelvin sign, which the engine's {@code split_by_non_alpha} analyzer lowercases to {@code k}. */
    static final int KELVIN_SIGN = 0x212A;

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
    private static final String CHAR_GROUP = "char_group";
    private static final String MAX_TOKEN_LENGTH = "max_token_length";
    private static final String TOKENIZE_ON_CHARS = "tokenize_on_chars";
    /** The classes of characters a {@code char_group} tokenizer's {@code tokenize_on_chars} may name. */
    private static final Set<String> CHAR_CLASSES = Set.of("letter", "digit", "whitespace", "punctuation", "symbol");
    private static final String TEXT = "text";
    private static final String MATCH_ONLY_TEXT = "match_only_text";
    /** What a refusal says is served. */
    private static final String SERVED = "only OpenSearch's default pattern analyzer is served (pattern \\W+, no flags, lowercase, no stopwords): "
        + "the built-in [pattern] analyzer, a [pattern] analyzer with its defaults, or a [custom] analyzer with the default [pattern] tokenizer "
        + "and only the [lowercase] filter";
    /** What a refusal of a custom analyzer says is served. */
    private static final String SERVED_CUSTOM = "the table indexes text with a few fixed analyzers, so a [custom] analyzer is served only with "
        + "the default [pattern] tokenizer, a [char_group] tokenizer on exactly [whitespace, punctuation, symbol], or the [standard] tokenizer, "
        + "each with only the [lowercase] filter";

    private InfinoPatternAnalyzer() {}

    /**
     * The text fields of {@code properties} (a mapping's, at any depth) served
     * with the engine's {@code pattern} analyzer under {@code settings}, the
     * index's settings: the dotted path of each, in the mapping's order. A
     * multi-field has no column of its own and is not listed.
     */
    static List<String> fields(Map<String, Object> properties, Settings settings) {
        return fields(properties, settings, Split.PATTERN);
    }

    /** {@link #fields(Map, Settings)}, of the fields served with the engine analyzer {@code split}. */
    static List<String> fields(Map<String, Object> properties, Settings settings, Split split) {
        List<String> out = new ArrayList<>();
        if (properties != null) {
            walk(properties, "", settings, out, null, split);
        }
        return out;
    }

    /**
     * Why a mapping cannot be served under {@code settings}, the index's
     * settings: the first text field or dynamic template that names a
     * pattern analyzer other than the default one, or that is indexed and
     * searched with different analyzers where one of them is a pattern
     * analyzer. Null when nothing is refused. A multi-field is never
     * refused here: the table keeps no column of a text multi-field, so a
     * query on one is refused instead, whatever its analyzer.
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
            walk((Map<String, Object>) properties, "", settings, new ArrayList<>(), refused, null);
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
     * serve the engine's {@code pattern} or {@code split_by_non_alpha}
     * analyzer yet: the first field it would index with one. Null when there
     * is none.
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
        Map<String, Object> props = properties instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        List<String> served = fields(props, settings, Split.PATTERN);
        if (!served.isEmpty()) {
            return "[infino] field [" + served.get(0) + "] uses the pattern analyzer, which tables on the hosted service do not serve yet";
        }
        served = fields(props, settings, Split.NON_ALPHA);
        return served.isEmpty()
            ? null
            : "[infino] field [" + served.get(0) + "] uses a char_group analyzer, which tables on the hosted service do not serve yet";
    }

    @SuppressWarnings("unchecked")
    private static void walk(
        Map<String, Object> properties,
        String prefix,
        Settings settings,
        List<String> out,
        List<String> refused,
        Split split
    ) {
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
            } else if (text(field.get("type")) && served(field, settings, split)) {
                out.add(path);
            }
            if (field.get("properties") instanceof Map<?, ?> inner) {
                walk((Map<String, Object>) inner, path, settings, out, refused, split);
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

    /**
     * Whether a text field naming the index analyzer {@code named} (null for
     * none) is indexed with the built-in {@code standard} analyzer under
     * {@code settings}, the index's: the one it names, or the index's
     * {@code default} when it names none, is {@code standard} and the index
     * does not declare an analyzer of that name. Any other analyzer, one the
     * index declares included, is not.
     */
    static boolean standardIndexed(String named, Settings settings) {
        String name = named != null ? named : defined(settings, DEFAULT) ? DEFAULT : STANDARD;
        return STANDARD.equals(name) && !defined(settings, STANDARD);
    }

    /** Whether a text field is served with the engine analyzer {@code split}: all three of its analyzers are served with it. */
    private static boolean served(Map<String, Object> field, Settings settings, Split split) {
        for (String a : analyzers(field, settings)) {
            if (kind(a, settings).split != split) {
                return false;
            }
        }
        return true;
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
        Split named = null;
        boolean same = true;
        for (int i = 0; i < names.length; i++) {
            Kind k = kind(names[i], settings);
            if (k.refused != null) {
                return "uses " + roles[i] + " [" + names[i] + "], " + k.refused;
            }
            if (k.split != null && named == null) {
                named = k.split;
            }
            same &= k.split == kind(names[0], settings).split;
        }
        if (named != null && !same) {
            return "is indexed with analyzer ["
                + names[0]
                + "] and searched with ["
                + names[1]
                + "] (quoted: ["
                + names[2]
                + "]): "
                + (named == Split.PATTERN ? "a pattern analyzer" : "a char_group analyzer")
                + " is served only when it both indexes and searches the field";
        }
        return null;
    }

    /**
     * What an analyzer is to this class: one served with an engine analyzer
     * other than {@code standard} ({@code split} set), a refused one
     * ({@code refused} set, the whole reason), or neither.
     */
    record Kind(Split split, String refused) {
        static final Kind OTHER = new Kind(null, null);

        static Kind refused(String why) {
            return new Kind(null, why);
        }

        /** A refused pattern analyzer: {@code why}, and what is served of one. */
        static Kind refusedPattern(String why) {
            return refused(why + "; " + SERVED);
        }

        /** A refused custom analyzer: {@code why}, and what is served of one. */
        static Kind refusedCustom(String why) {
            return refused(why + "; " + SERVED_CUSTOM);
        }
    }

    private static final Kind SERVED_PATTERN = new Kind(Split.PATTERN, null);
    private static final Kind SERVED_NON_ALPHA = new Kind(Split.NON_ALPHA, null);

    private static boolean defined(Settings settings, String analyzer) {
        return !settings.getByPrefix(ANALYZERS + analyzer + ".").isEmpty();
    }

    /** Whether the analyzer named {@code name} is the default pattern analyzer under {@code settings}, the index's. */
    static boolean servedPattern(String name, Settings settings) {
        return served(name, settings, Split.PATTERN);
    }

    /** Whether the analyzer named {@code name} is served with the engine analyzer {@code split} under {@code settings}, the index's. */
    static boolean served(String name, Settings settings, Split split) {
        return name != null && kind(name, settings).split == split;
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
            return why == null ? SERVED_PATTERN : Kind.refusedPattern(why);
        }
        if (CUSTOM.equals(type)) {
            String tokenizer = a.get("tokenizer");
            String tokenizerWhy = patternTokenizer(tokenizer, settings);
            if (tokenizerWhy == null) {
                return custom(tokenizer, a, settings);
            }
            if (!tokenizerWhy.isEmpty()) {
                return Kind.refusedPattern(tokenizerWhy);
            }
            List<String> chars = a.getAsList("char_filter");
            if (!chars.isEmpty()) {
                return Kind.refusedPattern("a pattern analyzer with [char_filter: " + chars + "]");
            }
            List<String> filters = a.getAsList("filter");
            if (!(filters.size() == 1 && lowercaseFilter(filters.get(0), settings))) {
                return Kind.refusedPattern("a pattern analyzer with [filter: " + filters + "], where only a [lowercase] filter with no [language] is served");
            }
            return SERVED_PATTERN;
        }
        return Kind.OTHER;
    }

    /**
     * What a {@code custom} analyzer {@code a} whose tokenizer, named
     * {@code tokenizer}, is no pattern tokenizer is: served with the engine's
     * {@code split_by_non_alpha} analyzer when the tokenizer is such a
     * {@code char_group} one ({@link #charGroup}); the {@code standard}
     * analyzer when it is the {@code standard} tokenizer with its defaults;
     * either only with a plain {@code lowercase} filter and no char filter.
     * Any other is refused.
     */
    private static Kind custom(String tokenizer, Settings a, Settings settings) {
        String what = "a custom analyzer with tokenizer [" + tokenizer + "]";
        Settings t = tokenizer == null ? Settings.EMPTY : settings.getByPrefix(TOKENIZERS + tokenizer + ".");
        boolean charGroup = CHAR_GROUP.equals(t.get("type"));
        boolean standard = t.isEmpty() ? STANDARD.equals(tokenizer)
            : STANDARD.equals(t.get("type")) && t.getAsInt(MAX_TOKEN_LENGTH, MAX_TOKEN_CHARS) == MAX_TOKEN_CHARS;
        if (!charGroup && !standard) {
            return Kind.refusedCustom(what);
        }
        List<String> chars = a.getAsList("char_filter");
        if (!chars.isEmpty()) {
            return Kind.refusedCustom(what + " and [char_filter: " + chars + "]");
        }
        List<String> filters = a.getAsList("filter");
        if (!(filters.size() == 1 && lowercaseFilter(filters.get(0), settings))) {
            return Kind.refusedCustom(what + " and [filter: " + filters + "], where only a [lowercase] filter with no [language] is served");
        }
        if (standard) {
            return Kind.OTHER;
        }
        String why = charGroup(t);
        return why == null ? SERVED_NON_ALPHA : Kind.refusedCustom(what + " that " + why);
    }

    /**
     * Why the {@code char_group} tokenizer declared with {@code t} cannot be
     * served with the engine's {@code split_by_non_alpha} analyzer; null when
     * it can: it splits each ASCII letter or digit into no token and every
     * other ASCII character stock splits on with {@code whitespace},
     * {@code punctuation} and {@code symbol}, as that analyzer splits them,
     * and cuts a token at the default 255 characters. Read as OpenSearch
     * reads {@code tokenize_on_chars}: a class name, one character, or an
     * escape of one.
     */
    private static String charGroup(Settings t) {
        if (t.getAsInt(MAX_TOKEN_LENGTH, MAX_TOKEN_CHARS) != MAX_TOKEN_CHARS) {
            return "has [max_token_length: " + t.get(MAX_TOKEN_LENGTH) + "]";
        }
        List<String> on = t.getAsList(TOKENIZE_ON_CHARS);
        Set<String> classes = new HashSet<>();
        Set<Integer> chars = new HashSet<>();
        for (String c : on) {
            if (c.length() == 1) {
                chars.add((int) c.charAt(0));
            } else if (c.startsWith("\\")) {
                int escaped = escapedChar(c);
                if (escaped < 0) {
                    return "splits on [" + c + "], which it does not read";
                }
                chars.add(escaped);
            } else if (CHAR_CLASSES.contains(c)) {
                classes.add(c);
            } else {
                return "splits on [" + c + "], which it does not read";
            }
        }
        for (int ch = 0; ch < 0x80; ch++) {
            boolean splits = chars.contains(ch)
                || (classes.contains("whitespace") && Character.isWhitespace(ch))
                || (classes.contains("letter") && Character.isLetter(ch))
                || (classes.contains("digit") && Character.isDigit(ch))
                || (classes.contains("punctuation") && punctuation(ch))
                || (classes.contains("symbol") && symbol(ch));
            boolean word = Split.NON_ALPHA.word(ch);
            // A control character that is no white space is split on by the engine and kept by stock's default classes; no query names one.
            boolean either = !word && !Character.isWhitespace(ch) && !punctuation(ch) && !symbol(ch);
            if (splits == word && !either) {
                return "splits on " + on + ", which on ASCII text is not exactly [whitespace, punctuation, symbol]";
            }
        }
        return null;
    }

    /** The character an escape in {@code tokenize_on_chars} names (a backslash and {@code n}, or a backslash, {@code u} and four hex digits), or -1 for one OpenSearch does not read. */
    private static int escapedChar(String c) {
        if (c.length() == 2) {
            return switch (c.charAt(1)) {
                case '\\' -> '\\';
                case '\'' -> '\'';
                case '"' -> '"';
                case 'n' -> '\n';
                case 't' -> '\t';
                case 'r' -> '\r';
                case 'b' -> '\b';
                case 'f' -> '\f';
                default -> -1;
            };
        }
        if (c.length() == 6 && c.charAt(1) == 'u') {
            try {
                return Integer.parseInt(c.substring(2), 16);
            } catch (NumberFormatException e) {
                return -1;
            }
        }
        return -1;
    }

    /** Whether {@code ch} is punctuation as a {@code char_group} tokenizer's {@code punctuation} class reads it. */
    private static boolean punctuation(int ch) {
        return switch (Character.getType(ch)) {
            case Character.START_PUNCTUATION, Character.END_PUNCTUATION, Character.OTHER_PUNCTUATION, Character.CONNECTOR_PUNCTUATION,
                Character.DASH_PUNCTUATION, Character.INITIAL_QUOTE_PUNCTUATION, Character.FINAL_QUOTE_PUNCTUATION -> true;
            default -> false;
        };
    }

    /** Whether {@code ch} is a symbol as a {@code char_group} tokenizer's {@code symbol} class reads it. */
    private static boolean symbol(int ch) {
        return switch (Character.getType(ch)) {
            case Character.CURRENCY_SYMBOL, Character.MATH_SYMBOL, Character.OTHER_SYMBOL, Character.MODIFIER_SYMBOL -> true;
            default -> false;
        };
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
