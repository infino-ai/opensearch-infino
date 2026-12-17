/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.queryparser.simple.SimpleQueryParser;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.opensearch.index.query.Operator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Reads the Lucene query-string syntax into a boolean tree: terms and
 * phrases (with {@code ~slop}), wildcards ({@code *}, {@code ?}),
 * regular expressions ({@code /…/}), ranges ({@code [a TO b]},
 * {@code {a TO b}}, {@code >=n} and the other comparisons), field prefixes
 * ({@code field:term}, {@code field:(a OR b)}), {@code AND}/{@code OR}/
 * {@code NOT} (also {@code &&}, {@code ||}, {@code !}), the {@code +} and
 * {@code -} sigils, parentheses, {@code ^boost}, {@code ~fuzziness} and
 * backslash escapes. The tree says what the query means; the translator
 * decides what the table can serve of it.
 *
 * <p>Clauses combine as Lucene's classic parser combines them: a group is
 * a flat list of clauses, each required, optional or prohibited. A clause
 * introduced by {@code AND} is required and makes the clause before it
 * required; one introduced by {@code OR} is optional and, under a default
 * operator of AND, makes the clause before it optional; {@code +} and
 * {@code -} (or {@code NOT}) fix a clause regardless; a clause with no
 * operator takes the default operator. A group with any required clause
 * matches on its required clauses alone, its optional clauses then only
 * affecting the score; a group with none needs at least one optional
 * clause. That is not operator precedence, and it is what the syntax has
 * always meant.
 */
final class InfinoLuceneQuery {
    private InfinoLuceneQuery() {}

    /** A syntax error; the request fails with the text named. */
    static final class Malformed extends IllegalArgumentException {
        Malformed(String message) {
            super("[infino] query_string " + message);
        }
    }

    sealed interface Node permits Term, Wildcard, Regex, Range, All, None, Bool {}

    /**
     * A term or phrase; {@code field} is null for the default fields. {@code fuzzy} is the edit distance asked for (0 when none):
     * the number after a {@code ~} as written ({@code disk~1}), or {@link #QUERY_FUZZINESS} for a {@code ~} with no number,
     * which asks for the query's own {@code fuzziness} read against the term, as stock's parser reads it. {@code slop} is a phrase's,
     * read the same way: the number as written ({@code "disk full"~2}), or {@link #QUERY_SLOP} where it has none.
     * {@code run} when the term is a run of bare words with no operator between them, joined by a space, which stock's
     * parser (not splitting on whitespace) reads as one text for each field: on a field that keeps a value whole,
     * such as {@code _index}, the run is one value with spaces in it, never one of its words.
     */
    record Term(String field, String text, boolean quoted, int slop, int fuzzy, boolean run) implements Node {
        /** {@link #fuzzy} of a {@code ~} with no number: the query's own {@code fuzziness} (AUTO unless it sets one), read against the term. */
        static final int QUERY_FUZZINESS = -1;

        /** {@link #slop} of a phrase with no number after it: the query's own {@code phrase_slop} (0 unless it sets one). */
        static final int QUERY_SLOP = Integer.MIN_VALUE;

        Term(String field, String text, boolean quoted, int slop, int fuzzy) {
            this(field, text, quoted, slop, fuzzy, false);
        }
    }

    /**
     * A term with {@code *} or {@code ?} in it. With {@code escapes}, a
     * backslash makes the character after it literal, as a wildcard query
     * reads it: a simple_query_string's prefix is written that way.
     */
    record Wildcard(String field, String pattern, boolean escapes) implements Node {
        Wildcard(String field, String pattern) {
            this(field, pattern, false);
        }
    }

    /** A {@code /pattern/}. */
    record Regex(String field, String pattern) implements Node {}

    /** A range; a null bound is open. */
    record Range(String field, String from, String to, boolean includeFrom, boolean includeTo) implements Node {}

    /** {@code *} or {@code *:*}: everything. */
    record All() implements Node {}

    /** A query with no clauses, such as an empty string; stock's parser makes it match nothing. */
    record None() implements Node {}

    /** A clause list: the required, the optional and the prohibited clauses. */
    record Bool(List<Node> must, List<Node> should, List<Node> mustNot) implements Node {}

    /** The tree of {@code query}; {@code op} is the operator for clauses with none between them. */
    static Node parse(String query, Operator op) {
        return parseTop(query, op, false).node();
    }

    /**
     * Whether a clause of {@code n}, at any depth, names no field and so
     * searches the query's default fields; the fields the other clauses
     * name are added to {@code named}. {@code *} and {@code *:*} name none
     * and search none: they match every document.
     */
    static boolean searchesDefaultFields(Node n, List<String> named) {
        String field;
        if (n instanceof Bool b) {
            boolean any = false;
            for (List<Node> clauses : List.of(b.must(), b.should(), b.mustNot())) {
                for (Node c : clauses) {
                    any |= searchesDefaultFields(c, named);
                }
            }
            return any;
        } else if (n instanceof Term t) {
            field = t.field();
        } else if (n instanceof Wildcard w) {
            field = w.field();
        } else if (n instanceof Regex r) {
            field = r.field();
        } else if (n instanceof Range r) {
            if ("*".equals(r.field()) && r.from() == null && r.to() == null) {
                return false; // *:* inside a larger query
            }
            field = r.field();
        } else {
            return false;
        }
        if (field == null) {
            return true;
        }
        named.add(field);
        return false;
    }

    /**
     * The tree of a whole query string, and whether Lucene reads it as a
     * clause list of one required clause: a lone clause with {@code +}
     * ({@code +alpha}, {@code +(alpha beta)}) is a list where the same
     * clause without it is the clause itself. The tree is the clause either
     * way; the difference shows only where something counts the list's
     * optional clauses.
     */
    record Parsed(Node node, boolean requiredAlone, boolean emptyGroup) {}

    /** As {@link #parse}, with {@link Parsed#requiredAlone()}. */
    static Parsed parseTop(String query, Operator op) {
        return parseTop(query, op, false);
    }

    /**
     * As {@link #parseTop(String, Operator)}; with {@code runs}, each run
     * ({@link #hasRun}) is one term of its words joined by a space, as
     * Lucene's parser reads it, rather than a term per word. The two read
     * alike on text fields, where the run's words are analyzed together;
     * on a keyword field, and on {@code _index}, the run is one value. The
     * run's term is marked {@link Term#run}.
     */
    static Parsed parseTop(String query, Operator op, boolean runs) {
        Parser p = new Parser(query, op, runs);
        Node n = p.group();
        if (p.pos < p.tokens.size() - 1) {
            throw new Malformed("[" + query + "] has text after the end of the query: [" + p.tokens.get(p.pos).text() + "]");
        }
        return new Parsed(n, p.requiredAlone, p.emptyGroup);
    }

    /**
     * The tree of a simple_query_string, read in its own syntax by Lucene's
     * {@link SimpleQueryParser}, as stock reads it, with the operators
     * {@code flags} turns on (stock's {@code flags} bits; -1 for all). Only
     * {@code + | - " * ( ) ~}, a backslash and white space are operators:
     * {@code [ ] { } : ^} and the words AND, OR and NOT are plain text, and
     * there are no field prefixes or ranges. {@code +} and {@code |} join
     * the clauses on either side (the default operator joins the rest), each
     * operator taking over the clauses before it, and {@code -x} is the
     * documents without x: under OR, {@code a -b} is a, or not b. A
     * clause whose text the standard analyzer makes no word of ({@code %},
     * and {@code *} beside other clauses) becomes what {@code wordless}
     * says; under {@link Wordless#KEPT} it stays a term only where
     * {@code readsWhole} says one of the fields reads its text whole.
     * With {@code prune} (no minimum_should_match counts the clauses), a
     * clause that matches nothing is folded into the list around it. A
     * query with no clause left matches nothing. A prefix ({@code dis*}) is
     * its text taken literally: simple syntax has no {@code ?} operator, and
     * an escaped star is a star.
     */
    static Parsed parseSimple(String query, Operator op, int flags, Wordless wordless, Predicate<String> readsWhole, boolean prune) {
        SimpleTree tree = new SimpleTree(flags, op, wordless, readsWhole);
        return new Parsed(simpleNode(tree.parse(query), prune && wordless == Wordless.KEPT), false, false);
    }

    /** What a simple_query_string clause with no word becomes. */
    enum Wordless {
        /** Dropped: every field the query reaches is a text field, and stock adds nothing for it. */
        DROPPED,
        /**
         * Kept as a term where a field reads its text whole: stock reads it on
         * a keyword field with that field's analyzer, which keeps the whole
         * value, and on a number, date, boolean or ip field, or {@code _index},
         * as one value. Where none of the fields reads it (the text fields
         * make nothing of it, a number field cannot read it under
         * {@code lenient}, a keyword field was left out because no row
         * matches there) the clause matches nothing: under {@code +} it fails
         * the whole list, as stock's clause on those fields does.
         */
        KEPT
    }

    /** The field name the simple parser is given; the leaves it makes name no field of their own. */
    private static final String SIMPLE_FIELD = "f";

    /** The analyzer that decides whether a simple clause has any word, as the table's text columns read it. */
    private static final Analyzer STANDARD = new StandardAnalyzer();

    /** Matches nothing: no clause is required or optional, and every row is prohibited. */
    private static final Node NOTHING = new Bool(List.of(), List.of(), List.of(new All()));

    /** Lucene's simple parser, its leaves made into this tree's nodes rather than Lucene queries. */
    private static final class SimpleTree extends SimpleQueryParser {
        /** What a clause with no word becomes. */
        private final Wordless wordless;

        /** Whether one of the fields reads a clause's text whole, so a clause with no word is kept there. */
        private final Predicate<String> readsWhole;

        SimpleTree(int flags, Operator op, Wordless wordless, Predicate<String> readsWhole) {
            super(STANDARD, Map.of(SIMPLE_FIELD, 1f), flags);
            this.wordless = wordless;
            this.readsWhole = readsWhole;
            setDefaultOperator(op == Operator.AND ? BooleanClause.Occur.MUST : BooleanClause.Occur.SHOULD);
        }

        @Override
        protected Query newDefaultQuery(String text) {
            return clause(text, new Term(null, text, false, 0, 0));
        }

        @Override
        protected Query newFuzzyQuery(String text, int fuzziness) {
            return clause(text, new Term(null, text, false, 0, fuzziness));
        }

        @Override
        protected Query newPhraseQuery(String text, int slop) {
            return clause(text, new Term(null, text, true, slop, 0));
        }

        @Override
        protected Query newPrefixQuery(String text) {
            return new Leaf(new Wildcard(null, escapeWildcard(text) + "*", true));
        }

        /** The clause {@code term} of {@code text}, or what {@link #wordless} makes of it when {@code text} has no word; null when dropped. */
        private Query clause(String text, Term term) {
            if (hasWord(text)) {
                return new Leaf(term);
            }
            if (wordless == Wordless.DROPPED) {
                return null;
            }
            // A blank phrase stays for the translator to read (it is not counted).
            return new Leaf(text.isBlank() || readsWhole.test(text) ? term : NOTHING);
        }
    }

    /** {@code text} as a wildcard pattern that matches it literally: each backslash, star and question mark escaped. */
    static String escapeWildcard(String text) {
        StringBuilder out = new StringBuilder(text.length() + 1);
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch == '\\' || ch == '*' || ch == '?') {
                out.append('\\');
            }
            out.append(ch);
        }
        return out.toString();
    }

    /** Whether the standard analyzer makes a word of {@code text}. */
    private static boolean hasWord(String text) {
        return !standardTokens(text).isEmpty();
    }

    /** The words the standard analyzer makes of {@code text}, lowercased, in order, as a text column's index holds them. */
    static List<String> standardTokens(String text) {
        List<String> tokens = new ArrayList<>();
        try (TokenStream ts = STANDARD.tokenStream(SIMPLE_FIELD, text)) {
            CharTermAttribute term = ts.addAttribute(CharTermAttribute.class);
            ts.reset();
            while (ts.incrementToken()) {
                tokens.add(term.toString());
            }
            ts.end();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return tokens;
    }

    /** A leaf of the simple parser's tree, carrying its node. */
    private static final class Leaf extends Query {
        final Node node;

        Leaf(Node node) {
            this.node = node;
        }

        @Override
        public String toString(String field) {
            return node.toString();
        }

        @Override
        public void visit(QueryVisitor visitor) {}

        @Override
        public boolean equals(Object o) {
            return o instanceof Leaf l && l.node.equals(node);
        }

        @Override
        public int hashCode() {
            return node.hashCode();
        }
    }

    /**
     * The simple parser's query as a tree. Its {@code -x} is x prohibited
     * beside an optional match-all; that is the prohibited x alone, and
     * among required clauses it is x prohibited there, as the query_string
     * tree writes it.
     */
    private static Node simpleNode(Query q, boolean pruned) {
        if (q instanceof Leaf l) {
            return l.node;
        }
        if (q instanceof MatchAllDocsQuery) {
            return new All();
        }
        if (q instanceof MatchNoDocsQuery) {
            return NOTHING;
        }
        if (!(q instanceof BooleanQuery b)) {
            throw new IllegalStateException("simple_query_string parsed to an unexpected [" + q.getClass().getSimpleName() + "]");
        }
        List<Node> must = new ArrayList<>();
        List<Node> should = new ArrayList<>();
        List<Node> mustNot = new ArrayList<>();
        boolean nothingOptional = false;
        boolean allRequired = false;
        for (BooleanClause c : b.clauses()) {
            Node n = simpleNode(c.query(), pruned);
            if (pruned && n instanceof All && (c.occur() == BooleanClause.Occur.MUST || c.occur() == BooleanClause.Occur.FILTER)) {
                // What is left of `-x` once x matches nothing: every row, which
                // beside another required clause asks nothing more.
                allRequired = true;
                continue;
            }
            if (pruned && NOTHING.equals(n)) {
                // A clause that matches nothing: required, the list matches nothing;
                // prohibited, it excludes no row; optional, it adds no row and no
                // score. Without minimum_should_match (pruning is off when it is
                // set) leaving it out keeps the rest one ranked engine query.
                switch (c.occur()) {
                    case MUST, FILTER -> {
                        return NOTHING;
                    }
                    case SHOULD -> nothingOptional = true;
                    case MUST_NOT -> {}
                }
                continue;
            }
            switch (c.occur()) {
                case MUST, FILTER -> {
                    if (n instanceof Bool not && not.must().isEmpty() && not.should().isEmpty()) {
                        mustNot.addAll(not.mustNot());
                    } else {
                        must.add(n);
                    }
                }
                case SHOULD -> should.add(n);
                case MUST_NOT -> mustNot.add(n);
            }
        }
        if (allRequired && must.isEmpty()) {
            must.add(new All());
        }
        if (must.isEmpty() && should.isEmpty() && nothingOptional) {
            // Its optional clauses all match nothing, and with none required one must match.
            return NOTHING;
        }
        if (pruned && must.isEmpty() && mustNot.isEmpty() && should.size() == 1 && should.get(0) instanceof All) {
            // `-x` alone, x matching nothing: every row.
            return new All();
        }
        if (must.isEmpty() && should.size() == 1 && should.get(0) instanceof All && !mustNot.isEmpty()) {
            return new Bool(List.of(), List.of(), mustNot);
        }
        return new Bool(must, should, mustNot);
    }

    /**
     * Whether {@code query} holds a run: two or more plain words with no
     * operator between them, which Lucene's parser (splitting on operators,
     * not on white space) reads as one clause, its words analyzed together.
     * A run starts at a word that no sigil, {@code AND}, {@code OR} or field
     * prefix comes right before (the word right after an {@code OR} is a
     * clause of its own), and a word right before a field prefix, an
     * {@code AND} or an {@code OR}, or one with a boost or a fuzziness, is
     * no part of it. The tree ({@link #parse}) has a clause per word either
     * way.
     */
    static boolean hasRun(String query) {
        List<Token> tokens = tokenize(query);
        for (int i = 0; i + 2 < tokens.size(); i++) {
            Kind before = i == 0 ? null : tokens.get(i - 1).kind();
            if (before == Kind.PLUS || before == Kind.MINUS || before == Kind.NOT || before == Kind.COLON || before == Kind.AND || before == Kind.OR) {
                continue;
            }
            if (plainWord(tokens.get(i)) && inRun(tokens, i + 1)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the word at {@code i} joins the run before it: a plain word
     * with no field prefix, {@code AND} or {@code OR} right after it, which
     * would make it the start of a clause of its own.
     */
    private static boolean inRun(List<Token> tokens, int i) {
        if (i + 1 >= tokens.size() || !plainWord(tokens.get(i))) {
            return false;
        }
        Kind after = tokens.get(i + 1).kind();
        return after != Kind.COLON && after != Kind.AND && after != Kind.OR;
    }

    /** Whether a token is a plain word, one a run may hold: no pattern, comparison, boost or fuzziness. */
    private static boolean plainWord(Token t) {
        String w = t.text();
        return t.kind() == Kind.WORD && t.suffix() == null && w.indexOf('*') < 0 && w.indexOf('?') < 0 && !w.startsWith(">") && !w.startsWith("<");
    }

    // ---- tokens ----

    private enum Kind {
        WORD,
        PHRASE,
        REGEX,
        LPAREN,
        RPAREN,
        LBRACKET, // [ or {, text says which
        RBRACKET, // ] or }
        AND,
        OR,
        NOT,
        PLUS,
        MINUS,
        COLON,
        TO,
        END
    }

    /** A token; {@code suffix} carries the {@code ~n} / {@code ^n} modifiers that followed it, if any. */
    private record Token(Kind kind, String text, String suffix) {}

    private static boolean isSpecial(char c) {
        return c == '(' || c == ')' || c == '[' || c == ']' || c == '{' || c == '}' || c == '"' || c == ':' || Character.isWhitespace(c);
    }

    private static List<Token> tokenize(String q) {
        List<Token> out = new ArrayList<>();
        int i = 0;
        int n = q.length();
        // Inside a range's brackets a leading sign belongs to the bound, not a clause.
        boolean inRange = false;
        while (i < n) {
            char c = q.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            switch (c) {
                case '(' -> {
                    out.add(new Token(Kind.LPAREN, "(", null));
                    i++;
                    continue;
                }
                case ')' -> {
                    i++;
                    out.add(new Token(Kind.RPAREN, ")", modifiers(q, i)));
                    i = skipModifiers(q, i);
                    continue;
                }
                case '[', '{' -> {
                    out.add(new Token(Kind.LBRACKET, String.valueOf(c), null));
                    inRange = true;
                    i++;
                    continue;
                }
                case ']', '}' -> {
                    i++;
                    inRange = false;
                    out.add(new Token(Kind.RBRACKET, String.valueOf(c), modifiers(q, i)));
                    i = skipModifiers(q, i);
                    continue;
                }
                case ':' -> {
                    out.add(new Token(Kind.COLON, ":", null));
                    i++;
                    continue;
                }
                case '"' -> {
                    StringBuilder sb = new StringBuilder();
                    i++;
                    while (i < n && q.charAt(i) != '"') {
                        if (q.charAt(i) == '\\' && i + 1 < n) {
                            i++;
                        }
                        sb.append(q.charAt(i));
                        i++;
                    }
                    if (i >= n) {
                        throw new Malformed("[" + q + "] has an unterminated phrase");
                    }
                    i++;
                    out.add(new Token(Kind.PHRASE, sb.toString(), modifiers(q, i)));
                    i = skipModifiers(q, i);
                    continue;
                }
                case '/' -> {
                    StringBuilder sb = new StringBuilder();
                    i++;
                    while (i < n && q.charAt(i) != '/') {
                        if (q.charAt(i) == '\\' && i + 1 < n && q.charAt(i + 1) == '/') {
                            i++;
                        }
                        sb.append(q.charAt(i));
                        i++;
                    }
                    if (i >= n) {
                        throw new Malformed("[" + q + "] has an unterminated regular expression");
                    }
                    i++;
                    out.add(new Token(Kind.REGEX, sb.toString(), modifiers(q, i)));
                    i = skipModifiers(q, i);
                    continue;
                }
                default -> {
                }
            }
            // A sigil at the start of a clause.
            if (!inRange && (c == '+' || c == '-' || c == '!') && i + 1 < n && !Character.isWhitespace(q.charAt(i + 1))) {
                out.add(new Token(c == '+' ? Kind.PLUS : c == '-' ? Kind.MINUS : Kind.NOT, String.valueOf(c), null));
                i++;
                continue;
            }
            // A word: up to whitespace or a special character; a backslash escapes the next character.
            StringBuilder sb = new StringBuilder();
            while (i < n && !isSpecial(q.charAt(i))) {
                char ch = q.charAt(i);
                if (ch == '\\' && i + 1 < n) {
                    sb.append(q.charAt(i + 1));
                    i += 2;
                    continue;
                }
                if ((ch == '~' || ch == '^') && sb.length() > 0) {
                    break;
                }
                sb.append(ch);
                i++;
            }
            String word = sb.toString();
            String suffix = modifiers(q, i);
            i = skipModifiers(q, i);
            switch (word) {
                case "AND", "&&" -> out.add(new Token(Kind.AND, word, null));
                case "OR", "||" -> out.add(new Token(Kind.OR, word, null));
                case "NOT" -> out.add(new Token(Kind.NOT, word, null));
                case "TO" -> out.add(new Token(Kind.TO, word, null));
                default -> {
                    if (word.isEmpty()) {
                        throw new Malformed("[" + q + "] has a modifier with nothing before it at offset " + i);
                    }
                    out.add(new Token(Kind.WORD, word, suffix));
                }
            }
        }
        out.add(new Token(Kind.END, "", null));
        return out;
    }

    /** The {@code ~n} / {@code ^n} modifiers at {@code i}, as text, or null. */
    private static String modifiers(String q, int i) {
        int end = skipModifiers(q, i);
        return end > i ? q.substring(i, end) : null;
    }

    private static int skipModifiers(String q, int i) {
        int n = q.length();
        while (i < n && (q.charAt(i) == '~' || q.charAt(i) == '^')) {
            i++;
            while (i < n && (Character.isDigit(q.charAt(i)) || q.charAt(i) == '.')) {
                i++;
            }
        }
        return i;
    }

    // ---- parser ----

    /** How a clause sits in its group. */
    private enum Occur {
        MUST,
        SHOULD,
        MUST_NOT
    }

    /** One clause of a group with how it sits, settled once the next clause's operator is known. */
    private static final class Clause {
        final Node node;
        Occur occur;
        /** Written with {@code +}. */
        final boolean plus;
        /** A parenthesized group, with or without a field prefix. */
        final boolean group;

        Clause(Node node, Occur occur, boolean plus, boolean group) {
            this.node = node;
            this.occur = occur;
            this.plus = plus;
            this.group = group;
        }
    }

    private static final class Parser {
        final List<Token> tokens;
        final Operator op;
        final String query;
        /** Whether a run is one term ({@link #parseTop(String, Operator, boolean)}). */
        final boolean runs;
        int pos;
        /**
         * Whether the group last read is, as Lucene reads it, a list of one
         * required clause; a lone unmarked parenthesized group leaves it as
         * its inner group set it, since Lucene returns that inner list.
         * The outermost group is read last, so after parsing it describes
         * the whole query.
         */
        boolean requiredAlone;
        /** Whether the query holds {@code ()}, which the classic parser refuses and the simple one drops. */
        boolean emptyGroup;

        Parser(String query, Operator op, boolean runs) {
            this.query = query;
            this.tokens = tokenize(query);
            this.op = op;
            this.runs = runs;
        }

        private Token peek() {
            return tokens.get(pos);
        }

        private boolean at(Kind k) {
            return peek().kind() == k;
        }

        private Token take() {
            return tokens.get(pos++);
        }

        private Malformed malformed(String what) {
            return new Malformed("[" + query + "] " + what);
        }

        /** A clause list up to the end or a closing parenthesis, combined as Lucene's parser combines it. */
        Node group() {
            List<Clause> clauses = new ArrayList<>();
            while (!at(Kind.END) && !at(Kind.RPAREN)) {
                Kind conj = null;
                if (at(Kind.AND) || at(Kind.OR)) {
                    conj = take().kind();
                    if (at(Kind.END) || at(Kind.RPAREN)) {
                        throw malformed("ends with an operator");
                    }
                }
                Kind mod = null;
                while (at(Kind.PLUS) || at(Kind.MINUS) || at(Kind.NOT)) {
                    Kind k = take().kind();
                    mod = k == Kind.PLUS ? Kind.PLUS : (mod == Kind.NOT ? null : Kind.NOT);
                }
                int at = pos;
                if (tokens.get(at).kind() == Kind.WORD && tokens.get(at + 1).kind() == Kind.COLON) {
                    at += 2;
                }
                boolean paren = tokens.get(at).kind() == Kind.LPAREN;
                // A run starts at a plain word no operator or sigil comes before.
                Node value = runs && conj == null && mod == null && plainWord(peek()) && inRun(tokens, pos + 1) ? run() : clauseValue();
                if (value instanceof None) {
                    // The simple parser drops an empty group: it is no clause, required or not.
                    continue;
                }
                // The operator before this clause settles the clause before it.
                if (!clauses.isEmpty() && conj == Kind.AND) {
                    Clause last = clauses.get(clauses.size() - 1);
                    if (last.occur != Occur.MUST_NOT) {
                        last.occur = Occur.MUST;
                    }
                }
                if (!clauses.isEmpty() && op == Operator.AND && conj == Kind.OR) {
                    Clause last = clauses.get(clauses.size() - 1);
                    if (last.occur != Occur.MUST_NOT) {
                        last.occur = Occur.SHOULD;
                    }
                }
                Occur occur;
                if (mod == Kind.NOT) {
                    occur = Occur.MUST_NOT;
                } else if (op == Operator.OR) {
                    occur = conj == Kind.AND || mod == Kind.PLUS ? Occur.MUST : Occur.SHOULD;
                } else {
                    occur = conj == Kind.OR && mod != Kind.PLUS ? Occur.SHOULD : Occur.MUST;
                }
                clauses.add(new Clause(value, occur, mod == Kind.PLUS, paren));
            }
            if (clauses.isEmpty()) {
                requiredAlone = false;
                return new None();
            }
            if (clauses.size() == 1 && clauses.get(0).occur != Occur.MUST_NOT) {
                Clause only = clauses.get(0);
                if (only.plus) {
                    requiredAlone = true;
                } else if (!only.group) {
                    requiredAlone = false;
                }
                return only.node;
            }
            requiredAlone = false;
            List<Node> must = new ArrayList<>();
            List<Node> should = new ArrayList<>();
            List<Node> mustNot = new ArrayList<>();
            for (Clause c : clauses) {
                switch (c.occur) {
                    case MUST -> must.add(c.node);
                    case SHOULD -> should.add(c.node);
                    case MUST_NOT -> mustNot.add(c.node);
                }
            }
            return new Bool(must, should, mustNot);
        }

        /** A run's words, as one term on the default fields: Lucene joins them with a space and analyzes them together. */
        private Node run() {
            StringBuilder words = new StringBuilder(take().text());
            while (inRun(tokens, pos)) {
                words.append(' ').append(take().text());
            }
            return new Term(null, words.toString(), false, 0, 0, true);
        }

        /** A field prefix, then a group, range, phrase, regex or term. */
        private Node clauseValue() {
            String field = null;
            if (at(Kind.WORD) && tokens.get(pos + 1).kind() == Kind.COLON) {
                field = take().text();
                take();
            }
            Token t = take();
            switch (t.kind()) {
                case LPAREN -> {
                    Node inner = group();
                    if (!at(Kind.RPAREN)) {
                        throw malformed("has an unclosed parenthesis");
                    }
                    take();
                    if (inner instanceof None) {
                        emptyGroup = true;
                        return inner;
                    }
                    return field == null ? inner : scoped(inner, field);
                }
                case LBRACKET -> {
                    boolean includeFrom = t.text().equals("[");
                    String from = bound();
                    if (!at(Kind.TO)) {
                        throw malformed("has a range without TO");
                    }
                    take();
                    String to = bound();
                    if (!at(Kind.RBRACKET)) {
                        throw malformed("has an unclosed range");
                    }
                    boolean includeTo = take().text().equals("]");
                    return new Range(field, from, to, includeFrom, includeTo);
                }
                case PHRASE -> {
                    return new Term(field, t.text(), true, slop(t.suffix()), 0);
                }
                case REGEX -> {
                    return new Regex(field, t.text());
                }
                case WORD -> {
                    String w = t.text();
                    if (w.equals("*")) {
                        // `*` matches everything; `field:*` the rows with a value.
                        return field == null ? new All() : new Range(field, null, null, true, true);
                    }
                    if (w.startsWith(">=")) {
                        return new Range(field, w.substring(2), null, true, true);
                    }
                    if (w.startsWith("<=")) {
                        return new Range(field, null, w.substring(2), true, true);
                    }
                    if (w.startsWith(">")) {
                        return new Range(field, w.substring(1), null, false, true);
                    }
                    if (w.startsWith("<")) {
                        return new Range(field, null, w.substring(1), true, false);
                    }
                    if (w.indexOf('*') >= 0 || w.indexOf('?') >= 0) {
                        return new Wildcard(field, w);
                    }
                    return new Term(field, w, false, 0, fuzzy(t.suffix()));
                }
                case END -> throw malformed("ends where a value should be");
                default -> throw malformed("reads [" + t.text() + "] where a value should be");
            }
        }

        /** One bound of a range: a word, a phrase, or {@code *} for open. */
        private String bound() {
            Token t = take();
            if (t.kind() == Kind.WORD || t.kind() == Kind.PHRASE) {
                return t.text().equals("*") ? null : t.text();
            }
            throw malformed("has a range bound that is not a value: [" + t.text() + "]");
        }

        /** The field pushed down to every leaf of a group: {@code field:(a OR b)}. */
        private Node scoped(Node n, String field) {
            if (n instanceof Term t) {
                return new Term(field, t.text(), t.quoted(), t.slop(), t.fuzzy(), t.run());
            }
            if (n instanceof Wildcard w) {
                return new Wildcard(field, w.pattern(), w.escapes());
            }
            if (n instanceof Regex r) {
                return new Regex(field, r.pattern());
            }
            if (n instanceof Range r) {
                return new Range(field, r.from(), r.to(), r.includeFrom(), r.includeTo());
            }
            if (n instanceof Bool b) {
                return new Bool(scopedAll(b.must(), field), scopedAll(b.should(), field), scopedAll(b.mustNot(), field));
            }
            return n;
        }

        private List<Node> scopedAll(List<Node> nodes, String field) {
            List<Node> out = new ArrayList<>();
            for (Node c : nodes) {
                out.add(scoped(c, field));
            }
            return out;
        }

        /** The slop a phrase asks for: the number's whole part, {@link Term#QUERY_SLOP} with none (no {@code ~}, or one with no number, as in stock). */
        private static int slop(String suffix) {
            int tilde = suffix == null ? -1 : suffix.indexOf('~');
            if (tilde < 0) {
                return Term.QUERY_SLOP;
            }
            String digits = suffix.substring(tilde + 1).split("\\^")[0];
            return digits.isEmpty() ? Term.QUERY_SLOP : (int) Double.parseDouble(digits);
        }

        /**
         * The edits a word's {@code ~} asks for: none without one, the number's whole part with one ({@code ~1.5} is 1,
         * {@code ~0.5} is 0, as stock reads a fraction), and {@link Term#QUERY_FUZZINESS} with no number.
         */
        private static int fuzzy(String suffix) {
            int tilde = suffix == null ? -1 : suffix.indexOf('~');
            if (tilde < 0) {
                return 0;
            }
            String digits = suffix.substring(tilde + 1).split("\\^")[0];
            return digits.isEmpty() ? Term.QUERY_FUZZINESS : (int) Double.parseDouble(digits);
        }
    }
}
