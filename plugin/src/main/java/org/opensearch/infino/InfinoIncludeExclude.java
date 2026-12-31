/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.common.network.NetworkAddress;
import org.opensearch.infino.InfinoAggregationProcessor.Unsupported;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.AggregationExecutionException;
import org.opensearch.search.aggregations.bucket.terms.IncludeExclude;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.opensearch.infino.InfinoQueryTranslator.literal;

/**
 * A terms aggregation's {@code include} and {@code exclude} as a test over
 * its bucket key, read as stock reads them (its {@code IncludeExclude}), so
 * the level keeps only the keys the test passes, before its top-N cut: a key
 * that fails is no bucket and no part of {@code sum_other_doc_count}, as in
 * stock, where such a term is never collected.
 *
 * <p>Two forms are served. An array of exact values is the key in (or not in)
 * that set, each value read as the field reads it: a keyword's text as
 * written, an ip's address (any way it is written), a number's value, a
 * boolean's truth. A string is a Lucene regular expression over a keyword's
 * whole value, translated to the engine's regular expressions construct by
 * construct. Stock's own automaton for the pattern, built by the Lucene of
 * the running release, is the reference: an include that keeps every string
 * is no test at all, and a translation whose language differs from it (a
 * construct this release's Lucene reads in a way the translation does not,
 * such as {@code ~} on a release where it is a complement) is refused, never
 * approximated. The partitioned form ({@code partition}, {@code num_partitions}) splits
 * terms by a hash the engine has no function for, and is refused.
 */
final class InfinoIncludeExclude {

    private InfinoIncludeExclude() {}

    /**
     * The most characters a pattern may stand for once its repetitions are
     * written out ({@code (a{100}){100}} stands for 10000), a class counting
     * as one character per range it keeps ({@code \W} as five) and an
     * interval as the states Lucene builds for it: the engine
     * compiles each repetition as a copy, and past this its compiled pattern
     * nears the engine's size limit.
     */
    static final long MAX_EXPANDED_SIZE = 10_000;

    /**
     * The most pairs of a pattern's characters Lucene may have to join: every
     * two under a repetition of something that can match nothing
     * ({@code (a?){1000}} joins each {@code a} to all after it), and every
     * character of an include with every one of its exclude. Each takes tens
     * of bytes of heap, so this keeps a pattern to tens of megabytes.
     */
    static final long MAX_PAIRS = 1_000_000;

    /** How much work Lucene may spend determinizing a pattern's automaton, as stock's include spends. */
    private static final int DETERMINIZE_WORK_LIMIT = Operations.DEFAULT_DETERMINIZE_WORK_LIMIT;

    /**
     * How deep the translation of a pattern may nest its groups (each
     * repetition is one too): the engine refuses a pattern nested past a
     * limit of its own, which a group and its repetition count against
     * twice, so this keeps well inside it.
     */
    static final int MAX_GROUP_DEPTH = 100;

    /** The largest Unicode code point. */
    private static final int MAX_CODE_POINT = Character.MAX_CODE_POINT;

    /** How a level's key is read when an include or exclude value is compared to it. */
    enum KeyType {
        KEYWORD,
        IP,
        LONG,
        DOUBLE,
        BOOLEAN,
        DATE
    }

    /**
     * What a terms level's include/exclude makes of its key. {@code test} is a
     * SQL predicate over a key expression, true where the key is kept; null
     * when every key is kept, so the level reads as one with no
     * include/exclude. {@code strings} is stock's own filter over a keyword
     * key's bytes, for keys read outside a statement; null for keys of other
     * types. {@code keeps} is the same test over a key as a row gives it, of
     * every type but a double, whose keys are not read so (null).
     */
    record KeyFilter(UnaryOperator<String> test, IncludeExclude.StringFilter strings, Predicate<Object> keeps) {
        /** Every key kept: no test at all. */
        static final KeyFilter ALL = new KeyFilter(null, null, null);
    }

    /**
     * What {@code body}'s include and exclude make of a key of {@code type},
     * for aggregation {@code agg} ({@link KeyFilter}). {@code body} is the
     * terms aggregation's own JSON body.
     */
    static KeyFilter keyTest(String agg, Map<String, Object> body, KeyType type) {
        Object include = body.get("include");
        Object exclude = body.get("exclude");
        if (include instanceof Map<?, ?>) {
            throw new Unsupported(
                "aggregation [" + agg + "] has an include with partition and num_partitions, which splits terms by a hash the table cannot compute; it is not served"
            );
        }
        if (include instanceof String || exclude instanceof String) {
            if (type != KeyType.KEYWORD) {
                // Stock's own exception, so its status (500) too.
                throw new AggregationExecutionException(regexOnNonString(agg, type));
            }
            return regexTest(agg, (String) include, (String) exclude);
        }
        List<?> in = (List<?>) include;
        List<?> out = (List<?>) exclude;
        // As stock: an empty list of numbers, booleans or dates is no list at
        // all (its long filter keeps every value), while an empty include of
        // strings or addresses keeps no term. An empty exclude drops none.
        if (in != null && in.isEmpty() && type != KeyType.KEYWORD && type != KeyType.IP) {
            in = null;
        }
        if (out != null && out.isEmpty()) {
            out = null;
        }
        if (in == null && out == null) {
            return KeyFilter.ALL;
        }
        if (type == KeyType.DATE) {
            throw new Unsupported("aggregation [" + agg + "] has include/exclude values on a date field, which are not served");
        }
        UnaryOperator<String> inTest = in == null ? null : valueTest(agg, in, type);
        UnaryOperator<String> outTest = out == null ? null : valueTest(agg, out, type);
        IncludeExclude.StringFilter strings = type == KeyType.KEYWORD
            ? new IncludeExclude(texts(in), texts(out)).convertToStringFilter(DocValueFormat.RAW)
            : null;
        return new KeyFilter(key -> {
            List<String> ands = new ArrayList<>();
            if (inTest != null) {
                ands.add(inTest.apply(key));
            }
            if (outTest != null) {
                ands.add("NOT " + outTest.apply(key));
            }
            return "(" + String.join(" AND ", ands) + ")";
        }, strings, strings != null ? keptBy(strings) : keptOf(in, out, type));
    }

    /** {@code strings} over a key as a row gives it. */
    private static Predicate<Object> keptBy(IncludeExclude.StringFilter strings) {
        return key -> strings.accept(new BytesRef(key.toString()));
    }

    /** Whether a key of {@code type}, as a row gives it, is one of {@code in} (null: any) and none of {@code out} (null: none). */
    private static Predicate<Object> keptOf(List<?> in, List<?> out, KeyType type) {
        Function<String, Object> read = switch (type) {
            case IP -> InfinoIncludeExclude::spelledAsStored;
            case LONG -> InfinoIncludeExclude::parseLong;
            case BOOLEAN -> InfinoIncludeExclude::parseBoolean;
            default -> null;
        };
        if (read == null) {
            return null;
        }
        Set<Object> include = in == null ? null : in.stream().map(v -> read.apply(String.valueOf(v))).collect(Collectors.toSet());
        Set<Object> exclude = out == null ? Set.of() : out.stream().map(v -> read.apply(String.valueOf(v))).collect(Collectors.toSet());
        return key -> {
            Object value = key instanceof Number n ? (Object) n.longValue() : key;
            return (include == null || include.contains(value)) && !exclude.contains(value);
        };
    }

    /** The one spelling the column keeps the address {@code text} in, which is the one stock prints it in (InfinoIp#canonical). */
    private static String spelledAsStored(String text) {
        return NetworkAddress.format(InetAddresses.forString(text));
    }

    /** {@code values} as text, as stock reads an include or exclude value; null for none. */
    private static String[] texts(List<?> values) {
        if (values == null) {
            return null;
        }
        String[] out = new String[values.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = String.valueOf(values.get(i));
        }
        return out;
    }

    /**
     * A regular expression include and exclude over a keyword key. Stock's
     * automaton for them, built as stock builds it by this release's Lucene,
     * decides: a pattern it refuses is refused with its own exception, an
     * include that keeps every string is no test, and the translation is used
     * only where its language is exactly that automaton's.
     */
    private static KeyFilter regexTest(String agg, String include, String exclude) {
        Automaton stock;
        try {
            stock = stockAutomaton(include, exclude);
        } catch (TooComplexToDeterminizeException e) {
            throw new Unsupported("aggregation [" + agg + "] has an include/exclude too complex to read: " + e.getMessage());
        }
        if (Operations.isEmpty(Operations.minus(Automata.makeAnyString(), stock, DETERMINIZE_WORK_LIMIT))) {
            // Dashboards' suggestion request for an empty box (".*"): every key is kept.
            return KeyFilter.ALL;
        }
        Reading in = include == null ? null : read(include);
        Reading out = exclude == null ? null : read(exclude);
        Automaton ours = in == null ? Automata.makeAnyString() : in.automaton();
        try {
            if (out != null) {
                ours = Operations.minus(ours, out.automaton(), DETERMINIZE_WORK_LIMIT);
            }
            if (sameLanguage(ours, stock) == false) {
                throw new Unsupported(
                    "aggregation ["
                        + agg
                        + "] has an include/exclude regular expression that this release's Lucene reads differently from the table's"
                        + " regular expressions (such as ~ as a complement, or a range from an escaped character in a class), which is not served"
                );
            }
        } catch (TooComplexToDeterminizeException e) {
            throw new Unsupported("aggregation [" + agg + "] has an include/exclude too complex to read: " + e.getMessage());
        }
        String inc = in == null ? null : in.anchored();
        String exc = out == null ? null : out.anchored();
        // No limit on the length here (stock skips the check for 0): the index's
        // index.max_regex_length is checked before, as a shard checks it (InfinoSearchChecks).
        IncludeExclude.StringFilter strings = new IncludeExclude(include, exclude).convertToStringFilter(DocValueFormat.RAW, 0);
        return new KeyFilter(key -> {
            List<String> ands = new ArrayList<>();
            if (inc != null) {
                ands.add("regexp_like(" + key + ", " + literal(inc) + ")");
            }
            if (exc != null) {
                ands.add("NOT regexp_like(" + key + ", " + literal(exc) + ")");
            }
            return "(" + String.join(" AND ", ands) + ")";
        }, strings, keptBy(strings));
    }

    /**
     * Stock's automaton for an include and exclude pattern, as its
     * {@code IncludeExclude} builds it: the include (every string when there
     * is none) less the exclude, determinized. Refuses what {@link #checkPatterns} does.
     */
    static Automaton stockAutomaton(String include, String exclude) {
        checkPatterns(include, exclude);
        Automaton a = include == null ? Automata.makeAnyString() : new RegExp(include).toAutomaton();
        if (exclude != null) {
            a = Operations.minus(a, new RegExp(exclude).toAutomaton(), DETERMINIZE_WORK_LIMIT);
        }
        return a.isDeterministic() ? a : Operations.determinize(a, DETERMINIZE_WORK_LIMIT);
    }

    /**
     * Refuses an include and exclude too large to build, from their parsed
     * form: a short pattern can take all of a node's heap. One Lucene cannot
     * parse fails with Lucene's own error.
     */
    static void checkPatterns(String include, String exclude) {
        RegExp in = include == null ? null : new RegExp(include);
        RegExp out = exclude == null ? null : new RegExp(exclude);
        long inSize = in == null ? 0 : extent(in, include).size();
        long outSize = out == null ? 0 : extent(out, exclude).size();
        if (inSize * outSize > MAX_PAIRS) {
            throw new Unsupported("the regular expressions [" + include + "] and [" + exclude + "] are too large to read together, which is not served");
        }
    }

    /**
     * How large a parsed pattern's automaton may get: the characters it stands
     * for once its repetitions are written out, whether it can match nothing,
     * and the pairs it joins ({@link #MAX_PAIRS}).
     */
    record Extent(long size, boolean empty, long pairs) {}

    /** The {@link Extent} of {@code e}, part of {@code pattern}; refused past {@link #MAX_EXPANDED_SIZE} or {@link #MAX_PAIRS}. */
    static Extent extent(RegExp e, String pattern) {
        Extent out = switch (e.kind) {
            case REGEXP_UNION -> {
                // Both sides stand side by side, and either may be the one matched.
                Extent a = extent(e.exp1, pattern);
                Extent b = extent(e.exp2, pattern);
                yield new Extent(a.size + b.size, a.empty || b.empty, a.pairs + b.pairs);
            }
            case REGEXP_CONCATENATION -> {
                // Each end of the first is joined to the second, and to all after it where both can match nothing.
                Extent a = extent(e.exp1, pattern);
                Extent b = extent(e.exp2, pattern);
                yield new Extent(a.size + b.size, a.empty && b.empty, a.pairs + b.pairs + (a.empty && b.empty ? a.size * b.size : 0));
            }
            case REGEXP_INTERSECTION -> {
                // Lucene walks both sides in step, a state for every pair of theirs, and a string must match both.
                Extent a = extent(e.exp1, pattern);
                Extent b = extent(e.exp2, pattern);
                yield new Extent(a.size * b.size, a.empty && b.empty, a.pairs + b.pairs);
            }
            case REGEXP_OPTIONAL, REGEXP_REPEAT -> {
                Extent a = extent(e.exp1, pattern);
                yield new Extent(a.size, true, a.pairs);
            }
            case REGEXP_REPEAT_MIN -> repeated(extent(e.exp1, pattern), e.min, e.min + 1L, pattern);
            case REGEXP_REPEAT_MINMAX -> repeated(extent(e.exp1, pattern), e.min, e.max, pattern);
            case REGEXP_COMPLEMENT, REGEXP_DEPRECATED_COMPLEMENT -> {
                // The same automaton with what it accepts swapped, so it matches nothing just where the part does not.
                Extent a = extent(e.exp1, pattern);
                yield new Extent(a.size, !a.empty, a.pairs);
            }
            case REGEXP_STRING -> new Extent(e.s.codePointCount(0, e.s.length()), e.s.isEmpty(), 0);
            case REGEXP_ANYSTRING -> new Extent(1, true, 0);
            // About a hundred states for nine digits: few enough to build one and count them.
            case REGEXP_INTERVAL -> new Extent(e.toAutomaton().getNumStates(), false, 0);
            default -> new Extent(1, false, 0);
        };
        checkSize(out.size, pattern);
        if (out.pairs > MAX_PAIRS) {
            throw new Unsupported("the regular expression [" + pattern + "] repeats a part that can match nothing too many times, which is not served");
        }
        return out;
    }

    /** {@code copies} of {@code a}, at least {@code min} of them matched. */
    private static Extent repeated(Extent a, int min, long copies, String pattern) {
        // Lucene copies even a part that stands for nothing, so the count is bounded too.
        long size = Math.max(a.size, 1) * copies;
        checkSize(size, pattern);
        return new Extent(size, a.empty || min == 0, a.pairs * copies + (a.empty ? size * size : 0));
    }

    /** Refuses {@code pattern} when {@code size}, of a part of it, is past {@link #MAX_EXPANDED_SIZE}. */
    private static void checkSize(long size, String pattern) {
        if (size > MAX_EXPANDED_SIZE) {
            throw new Unsupported(
                "the regular expression ["
                    + pattern
                    + "] stands for more than "
                    + MAX_EXPANDED_SIZE
                    + " characters once its repetitions are written out, which is not served"
            );
        }
    }

    /** Whether two automata accept the same strings. */
    static boolean sameLanguage(Automaton a, Automaton b) {
        return Operations.isEmpty(Operations.minus(a, b, DETERMINIZE_WORK_LIMIT))
            && Operations.isEmpty(Operations.minus(b, a, DETERMINIZE_WORK_LIMIT));
    }

    /** Stock's refusal of a regular expression on a field whose terms are not strings. */
    static String regexOnNonString(String agg, KeyType type) {
        String use = type == KeyType.IP
            ? "Use an array of values for include/exclude clauses"
            : "Use an array of numeric values for include/exclude clauses used to filter numeric fields";
        return "Aggregation ["
            + agg
            + "] cannot support regular expression style include/exclude settings as they can only be applied to string fields. "
            + use;
    }

    /**
     * Whether a key is one of {@code values}, each read as stock reads an
     * include or exclude value on a field of {@code type}: a malformed one is
     * refused with stock's own exception (a number that does not parse, an ip
     * that is not an address, a boolean that is neither true nor false).
     */
    private static UnaryOperator<String> valueTest(String agg, List<?> values, KeyType type) {
        if (values.isEmpty()) {
            return key -> "FALSE";
        }
        List<String> texts = new ArrayList<>(values.size());
        for (Object v : values) {
            texts.add(String.valueOf(v));
        }
        if (type == KeyType.IP) {
            // An address is its stored spelling, as a term on the field reads it.
            Set<String> spellings = new LinkedHashSet<>();
            for (String text : texts) {
                spellings.add(literal(spelledAsStored(text)));
            }
            String list = String.join(", ", spellings);
            return key -> key + " IN (" + list + ")";
        }
        List<String> lits = new ArrayList<>(texts.size());
        for (String text : texts) {
            lits.add(switch (type) {
                case KEYWORD -> literal(text);
                case LONG -> Long.toString(parseLong(text));
                case DOUBLE -> doubleLiteral(agg, Double.parseDouble(text));
                case BOOLEAN -> Boolean.toString(parseBoolean(text));
                default -> throw new IllegalStateException("no values of " + type);
            });
        }
        String list = String.join(", ", lits);
        // A double key is compared as a double, as stock compares it, whatever width the column keeps it in.
        return type == KeyType.DOUBLE ? key -> "CAST(" + key + " AS DOUBLE) IN (" + list + ")" : key -> key + " IN (" + list + ")";
    }

    /** A long field's include or exclude value as stock's raw format reads it: a long, else a number rounded down. */
    static long parseLong(String text) {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            // As stock: retried as a double, rounded down.
        }
        return Math.round(Math.floor(Double.parseDouble(text)));
    }

    /** A boolean field's include or exclude value as stock's boolean format reads it. */
    static boolean parseBoolean(String text) {
        return switch (text) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException("Cannot parse boolean [" + text + "], expected either [true] or [false]");
        };
    }

    private static String doubleLiteral(String agg, double d) {
        if (Double.isFinite(d) == false) {
            throw new Unsupported("aggregation [" + agg + "] has the include/exclude value [" + d + "], which is not served");
        }
        return Double.toString(d);
    }

    // ---- a Lucene regular expression in the engine's dialect ----

    /**
     * A Lucene regular expression as the translation reads it: the engine's
     * pattern for it, anchored at both ends, and the automaton of the strings
     * that pattern matches, to compare with Lucene's own reading.
     */
    record Reading(String anchored, Automaton automaton) {}

    /** {@code lucene} as the translation reads it ({@link Reading}); a construct with no counterpart is refused by name. */
    static Reading read(String lucene) {
        Node node;
        try {
            node = new LuceneRegex(lucene).translate();
        } catch (Unsupported e) {
            throw e;
        } catch (IllegalArgumentException e) {
            // Only reached for a pattern this release's Lucene reads (stock's own reading refuses the rest first).
            throw new Unsupported("the regular expression [" + lucene + "] cannot be read as this release's Lucene reads it (" + e.getMessage() + "), which is not served");
        }
        // Every character the translation writes is escaped, so a bare parenthesis is one of its groups.
        int depth = 0;
        for (int i = 0; i < node.re().length(); i++) {
            char ch = node.re().charAt(i);
            depth += ch == '(' ? 1 : 0;
            if (depth > MAX_GROUP_DEPTH) {
                throw new Unsupported("the regular expression [" + lucene + "] nests groups and repetitions more than " + MAX_GROUP_DEPTH + " deep, which is not served");
            }
            depth -= ch == ')' ? 1 : 0;
        }
        return new Reading("^(?:" + node.re() + ")$", node.automaton());
    }

    /** A Lucene regular expression over a whole value, as the engine's pattern for the same strings, anchored at both ends. */
    static String anchored(String lucene) {
        return read(lucene).anchored();
    }

    /**
     * One construct of a pattern: the engine's pattern for it ({@code re}), the
     * automaton of what that matches, and {@code size}, how many characters,
     * classes and wildcards it stands for once its repetitions are written out.
     */
    private record Node(String re, Automaton automaton, long size) {}

    /**
     * A recursive-descent reading of Lucene's {@code RegExp} syntax with its
     * default flags (as {@code IncludeExclude} builds it), mirroring the newer
     * Lucene parser step for step, quirks included: an operator character
     * where no operator can stand is that character ({@code *a} is the text
     * {@code *a}), {@code ^} and {@code $} are plain characters, and {@code \}
     * before a character other than a letter or backslash is that character.
     * It writes the same language in the engine's syntax: every character as
     * a code-point escape, every group non-capturing, {@code .} matching any
     * character, newlines included, as Lucene's does. Intersection
     * ({@code &}), the empty language ({@code #}) and named automata or
     * numeric intervals ({@code <...>}) have no counterpart there and are
     * refused. Where a release's Lucene reads a pattern otherwise (an older
     * one reads {@code ~} as a complement), the automaton this builds differs
     * from Lucene's and {@link #regexTest} refuses the pattern.
     */
    static final class LuceneRegex {
        private final String s;
        private int pos;

        LuceneRegex(String s) {
            this.s = s;
        }

        Node translate() {
            if (s.isEmpty()) {
                return new Node("", Automata.makeEmptyString(), 0);
            }
            Node e = union();
            if (pos < s.length()) {
                throw new IllegalArgumentException("end-of-string expected at position " + pos);
            }
            return e;
        }

        private Node union() {
            List<Node> alts = new ArrayList<>();
            alts.add(inter());
            while (match('|')) {
                alts.add(inter());
            }
            if (alts.size() == 1) {
                return alts.get(0);
            }
            List<String> res = new ArrayList<>();
            List<Automaton> automata = new ArrayList<>();
            long size = 0;
            for (Node alt : alts) {
                res.add(alt.re());
                automata.add(alt.automaton());
                size += alt.size();
            }
            return node("(?:" + String.join("|", res) + ")", Operations.union(automata), size);
        }

        private Node inter() {
            Node e = concat();
            if (match('&')) {
                throw new Unsupported("the regular expression [" + s + "] has an intersection (&), which is not served");
            }
            return e;
        }

        private Node concat() {
            List<Node> parts = new ArrayList<>();
            parts.add(repeat());
            while (more() && !peek(")|&")) {
                parts.add(repeat());
            }
            if (parts.size() == 1) {
                return parts.get(0);
            }
            StringBuilder re = new StringBuilder();
            List<Automaton> automata = new ArrayList<>();
            long size = 0;
            for (Node part : parts) {
                re.append(part.re());
                automata.add(part.automaton());
                size += part.size();
            }
            return node(re.toString(), Operations.concatenate(automata), size);
        }

        private Node repeat() {
            Node e = charClassExp();
            while (peek("?*+{")) {
                if (match('?')) {
                    e = node("(?:" + e.re() + ")?", Operations.optional(e.automaton()), e.size());
                } else if (match('*')) {
                    e = node("(?:" + e.re() + ")*", Operations.repeat(e.automaton()), e.size());
                } else if (match('+')) {
                    e = node("(?:" + e.re() + ")+", Operations.repeat(e.automaton(), 1), e.size());
                } else if (match('{')) {
                    int n = count();
                    int m;
                    if (match(',')) {
                        m = peek("0123456789") ? count() : -1;
                    } else {
                        m = n;
                    }
                    if (!match('}')) {
                        throw new IllegalArgumentException("expected '}' at position " + pos);
                    }
                    if (m != -1 && n > m) {
                        throw new IllegalArgumentException("invalid repetition range(out of order): " + n + ".." + m);
                    }
                    // Checked before the automaton is built: the engine writes {n,} as n copies and a star, {n,m} as m copies.
                    long size = e.size() * (m == -1 ? n + 1L : m);
                    checkSize(size, s);
                    Automaton a = m == -1 ? Operations.repeat(e.automaton(), n) : Operations.repeat(e.automaton(), n, m);
                    e = node("(?:" + e.re() + "){" + n + (m == n ? "" : m == -1 ? "," : "," + m) + "}", a, size);
                }
            }
            return e;
        }

        /** The digits of a repetition count. */
        private int count() {
            int start = pos;
            while (peek("0123456789")) {
                next();
            }
            if (start == pos) {
                throw new IllegalArgumentException("integer expected at position " + pos);
            }
            String digits = s.substring(start, pos);
            // Compared as text first: a count past an int is past the limit too.
            if (digits.length() > Long.toString(MAX_EXPANDED_SIZE).length() || Integer.parseInt(digits) > MAX_EXPANDED_SIZE) {
                checkSize(MAX_EXPANDED_SIZE + 1, s);
            }
            return Integer.parseInt(digits);
        }

        /** A construct, its size checked against {@link #MAX_EXPANDED_SIZE}. */
        private Node node(String re, Automaton automaton, long size) {
            checkSize(size, s);
            return new Node(re, automaton, size);
        }

        private Node charClassExp() {
            if (!match('[')) {
                return simple();
            }
            boolean negate = match('^');
            List<int[]> ranges = new ArrayList<>();
            do {
                if (match('\\')) {
                    if (peek("\\ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")) {
                        predefined(ranges);
                    } else {
                        int c = next();
                        ranges.add(new int[] { c, c });
                    }
                } else {
                    int c = charExp();
                    if (match('-')) {
                        ranges.add(range(c, charExp()));
                    } else {
                        ranges.add(new int[] { c, c });
                    }
                }
            } while (more() && !peek("]"));
            if (!match(']')) {
                throw new IllegalArgumentException("expected ']' at position " + pos);
            }
            return charClass(ranges, negate);
        }

        private static int[] range(int from, int to) {
            if (from > to) {
                throw new IllegalArgumentException("invalid range: from (" + from + ") cannot be > to (" + to + ")");
            }
            return new int[] { from, to };
        }

        /** Lucene's predefined classes after a backslash ({@code \d \D \s \S \w \W}, and {@code \\}); any other letter is an error. */
        private void predefined(List<int[]> ranges) {
            int c = next();
            switch (c) {
                case '\\' -> ranges.add(new int[] { '\\', '\\' });
                case 'd' -> ranges.add(new int[] { '0', '9' });
                case 'D' -> {
                    ranges.add(new int[] { Character.MIN_CODE_POINT, '0' - 1 });
                    ranges.add(new int[] { '9' + 1, MAX_CODE_POINT });
                }
                case 's' -> {
                    ranges.add(new int[] { '\t', '\n' });
                    ranges.add(new int[] { '\r', '\r' });
                    ranges.add(new int[] { ' ', ' ' });
                }
                case 'S' -> {
                    ranges.add(new int[] { Character.MIN_CODE_POINT, '\t' - 1 });
                    ranges.add(new int[] { '\n' + 1, '\r' - 1 });
                    ranges.add(new int[] { '\r' + 1, ' ' - 1 });
                    ranges.add(new int[] { ' ' + 1, MAX_CODE_POINT });
                }
                case 'w' -> {
                    ranges.add(new int[] { '0', '9' });
                    ranges.add(new int[] { 'A', 'Z' });
                    ranges.add(new int[] { '_', '_' });
                    ranges.add(new int[] { 'a', 'z' });
                }
                case 'W' -> {
                    ranges.add(new int[] { Character.MIN_CODE_POINT, '0' - 1 });
                    ranges.add(new int[] { '9' + 1, 'A' - 1 });
                    ranges.add(new int[] { 'Z' + 1, '_' - 1 });
                    ranges.add(new int[] { '_' + 1, 'a' - 1 });
                    ranges.add(new int[] { 'z' + 1, MAX_CODE_POINT });
                }
                default -> throw new IllegalArgumentException("invalid character class \\" + Character.toString(c));
            }
        }

        private Node simple() {
            if (match('.')) {
                return node("(?s:.)", Automata.makeAnyChar(), 1);
            }
            if (match('#')) {
                throw new Unsupported("the regular expression [" + s + "] has the empty language (#), which is not served");
            }
            if (match('@')) {
                return node("(?s:.*)", Automata.makeAnyString(), 1);
            }
            if (match('"')) {
                StringBuilder re = new StringBuilder();
                StringBuilder text = new StringBuilder();
                while (more() && !peek("\"")) {
                    int c = next();
                    re.append(escape(c));
                    text.appendCodePoint(c);
                }
                if (!match('"')) {
                    throw new IllegalArgumentException("expected '\"' at position " + pos);
                }
                return node("(?:" + re + ")", Automata.makeString(text.toString()), text.codePointCount(0, text.length()));
            }
            if (match('(')) {
                if (match(')')) {
                    return node("(?:)", Automata.makeEmptyString(), 0);
                }
                Node e = union();
                if (!match(')')) {
                    throw new IllegalArgumentException("expected ')' at position " + pos);
                }
                return node("(?:" + e.re() + ")", e.automaton(), e.size());
            }
            if (match('<')) {
                throw new Unsupported("the regular expression [" + s + "] has a named automaton or numeric interval (<...>), which is not served");
            }
            // As Lucene: the backslash is taken here whatever follows it; only a
            // letter or a backslash after it is a predefined class.
            if (match('\\') && peek("\\ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")) {
                List<int[]> ranges = new ArrayList<>();
                predefined(ranges);
                return charClass(ranges, false);
            }
            int c = charExp();
            return node(escape(c), Automata.makeChar(c), 1);
        }

        private int charExp() {
            match('\\');
            return next();
        }

        private Node charClass(List<int[]> ranges, boolean negate) {
            StringBuilder out = new StringBuilder("[");
            if (negate) {
                out.append('^');
            }
            for (int[] r : ranges) {
                out.append(escape(r[0]));
                if (r[1] != r[0]) {
                    out.append('-').append(escape(r[1]));
                }
            }
            List<int[]> kept = negate ? complement(ranges) : ranges;
            List<Automaton> automata = new ArrayList<>();
            for (int[] r : kept) {
                automata.add(Automata.makeCharRange(r[0], r[1]));
            }
            // A class compiles to a branch per range it keeps, so it counts as that many characters.
            return node(out.append(']').toString(), automata.isEmpty() ? Automata.makeEmpty() : Operations.union(automata), Math.max(1, kept.size()));
        }

        /** The code points none of {@code ranges} holds, as ranges. */
        private static List<int[]> complement(List<int[]> ranges) {
            List<int[]> sorted = new ArrayList<>(ranges);
            sorted.sort(Comparator.comparingInt(r -> r[0]));
            List<int[]> out = new ArrayList<>();
            int next = Character.MIN_CODE_POINT;
            for (int[] r : sorted) {
                if (r[0] > next) {
                    out.add(new int[] { next, r[0] - 1 });
                }
                next = Math.max(next, r[1] + 1);
            }
            if (next <= MAX_CODE_POINT) {
                out.add(new int[] { next, MAX_CODE_POINT });
            }
            return out;
        }

        /** One character as the engine's pattern writes it: a letter or digit as itself, anything else as a code-point escape. */
        private static String escape(int c) {
            if (c < 0x80 && Character.isLetterOrDigit(c)) {
                return Character.toString(c);
            }
            if (c <= Character.MAX_VALUE && Character.isSurrogate((char) c)) {
                throw new Unsupported("a regular expression with an unpaired surrogate is not served");
            }
            return "\\x{" + Integer.toHexString(c) + "}";
        }

        private boolean peek(String chars) {
            return more() && chars.indexOf(s.codePointAt(pos)) != -1;
        }

        private boolean match(int c) {
            if (pos >= s.length()) {
                return false;
            }
            if (s.codePointAt(pos) == c) {
                pos += Character.charCount(c);
                return true;
            }
            return false;
        }

        private boolean more() {
            return pos < s.length();
        }

        private int next() {
            if (!more()) {
                throw new IllegalArgumentException("unexpected end-of-string");
            }
            int ch = s.codePointAt(pos);
            pos += Character.charCount(ch);
            return ch;
        }
    }
}
