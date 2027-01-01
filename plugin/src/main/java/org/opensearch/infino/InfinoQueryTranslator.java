/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.automaton.RegExp;
import org.opensearch.infino.InfinoPatternAnalyzer.Split;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchParseException;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.time.DateFormatter;
import org.opensearch.common.time.DateMathParser;
import org.opensearch.common.unit.Fuzziness;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.ExistsQueryBuilder;
import org.opensearch.index.query.FuzzyQueryBuilder;
import org.opensearch.index.query.IdsQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.MatchPhrasePrefixQueryBuilder;
import org.opensearch.index.query.MatchPhraseQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.PrefixQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryShardException;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.RegexpQueryBuilder;
import org.opensearch.index.query.ScriptQueryBuilder;
import org.opensearch.index.query.SimpleQueryStringBuilder;
import org.opensearch.index.query.SimpleQueryStringFlag;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;
import org.opensearch.index.search.MatchQuery.ZeroTermsQuery;
import org.opensearch.index.search.QueryParserHelper;
import org.opensearch.infino.InfinoLuceneQuery.All;
import org.opensearch.infino.InfinoLuceneQuery.Bool;
import org.opensearch.infino.InfinoLuceneQuery.Node;
import org.opensearch.infino.InfinoLuceneQuery.None;
import org.opensearch.infino.InfinoLuceneQuery.Range;
import org.opensearch.infino.InfinoLuceneQuery.Regex;
import org.opensearch.infino.InfinoLuceneQuery.Term;
import org.opensearch.infino.InfinoLuceneQuery.Wildcard;
import org.opensearch.infino.InfinoLuceneQuery.Wordless;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoScriptTranslator.Sql;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Translates an OpenSearch query-DSL builder tree into the SQL the Infino
 * table answers it with: a {@code FROM} source and a {@code WHERE} predicate.
 *
 * <p>Filters (term / terms / range / exists / prefix / wildcard / regexp /
 * ids, combined by bool) become a predicate over the table's columns. A
 * mapped date is a timestamp column, so a date range (with date math such
 * as {@code now-15m}) is a timestamp comparison. A field named with a
 * {@code .keyword} suffix resolves to the string column itself.
 *
 * <p>Full-text clauses (match / match_phrase / multi_match / query_string
 * / simple_query_string on a text-indexed column) are answered by the
 * engine's own token index: the first such clause in a required position
 * becomes the {@code FROM} source (the {@code token_match} table function,
 * or {@code bm25_search} when hits are ranked by it), every other one is
 * an {@code osid IN (SELECT ...)} subquery over the same function. A phrase
 * goes to the engine quoted, which it matches as adjacent terms in order; a
 * query string is read as Lucene reads it ({@link InfinoLuceneQuery}): its
 * terms and phrases on the default fields go to the engine with the
 * clause occurrences as {@code +} / {@code -} sigils, and its field
 * clauses, ranges, wildcards and regular expressions become predicates on
 * those columns. None of these materializes a match set in Java; only a
 * nested query reads rows into Java, its candidates' sources, up to
 * {@link #NESTED_CANDIDATES_MAX}.
 *
 * <p>A nested query (an entry of an array of objects matching, every
 * clause on that one entry) is checked entry by entry: the table's columns
 * hold each member field's values flattened across the entries, so they
 * narrow the documents to those that may match, and each of those
 * document's source is read to find an entry that does. See
 * {@link #nested}.
 *
 * <p>A query the table cannot answer translates to {@code null}; the
 * caller then falls back to the stock query phase.
 */
final class InfinoQueryTranslator {
    /** The OpenSearch {@code _id} column. */
    static final String OSID = "osid";
    /** The reserved column holding each document's JSON source. */
    static final String SOURCE = "source";
    /** The reserved column holding the routing value a shard-mode document was written with, when it was. */
    static final String ROUTING = "osrouting";
    /**
     * The reserved column holding the sequence number each document was written under: the plugin's in proxy mode
     * (see {@link InfinoDocumentVersion}), the shard's own in shard mode, stamped by its writer.
     */
    static final String SEQ = "osseq";
    /**
     * The reserved column holding each document's {@code _version} in proxy mode (see
     * {@link InfinoDocumentVersion}); null for a row written without one, which reads as version 1.
     */
    static final String VER = "osver";
    /** The reserved column holding the sequence number of the operation that wrote each shard-mode commit's newest row. */
    static final String OP = "osop";
    /**
     * The reserved column naming the index whose write stamped a row's {@link #SEQ} and {@link #OP}: sequence
     * numbers compare within one index's history only.
     */
    static final String GEN = "osgen";
    /**
     * The reserved list column holding the paths of a document's fields that OpenSearch's mapper ignored for a
     * malformed value ({@link InfinoIgnored}), served as {@code _ignored}; null for a document with none.
     */
    static final String IGNORED = "osignored";
    /** The metadata field listing a document's ignored fields. */
    static final String IGNORED_FIELD = "_ignored";
    /**
     * What the bridge adds to a field's column name for the list column that
     * holds the field's values for a document that gives it several; the
     * field's own column is then null for that document (a string field's
     * keeps the values joined, for its text index).
     */
    static final String LIST_SUFFIX = "[]";
    /**
     * What the bridge puts before the name of a field named like {@link #OSID}, {@link #SOURCE}, {@link #SEQ},
     * {@link #VER}, {@link #IGNORED} or {@code score} (the column the engine's search functions add to every row)
     * for the column holding it: no mapping names a field so.
     */
    static final String OWN_COLUMN_PREFIX = ".";
    /**
     * The names a list's subquery gives a document's id and each of its
     * values, and the aliases of the table it reads and of its rows. The
     * engine plans the subquery only with both relations aliased.
     */
    private static final String LIST_ID = "list_id";
    private static final String LIST_VALUE = "list_value";
    private static final String LIST_SOURCE = "list_source";
    private static final String LIST_ROWS = "list_rows";
    /** Mapping suffix OpenSearch clients use for the exact form of a text field. */
    private static final String KEYWORD_SUFFIX = ".keyword";
    /** How a date range or histogram bound is read when the request names no format. */
    private static final String DEFAULT_DATE_FORMAT = "strict_date_optional_time||epoch_millis";
    /** The table's own columns, which hold no field of the documents: a field pattern never names one. */
    private static final Set<String> RESERVED_COLUMNS = Set.of(OSID, SOURCE, SEQ, VER, OP, GEN, IGNORED, ROUTING);
    /** The pattern naming every field ({@code index.query.default_field}'s default). */
    private static final String ALL_FIELDS = "*";

    /**
     * ASCII characters the standard analyzer never keeps inside a word: it
     * splits a text at each of them, so no word of a text column holds one.
     * Those it may keep inside a word ({@code _ ' . : , ;}, and {@code "}
     * between Hebrew letters) are not here.
     */
    private static final String NEVER_IN_A_WORD = "!#$%&()*+-/<=>?@[\\]^`{|}~";
    /** What starts the name of a metadata field, which the pattern naming every field leaves out, as stock does. */
    private static final String METADATA_PREFIX = "_";
    /**
     * How a multi_match's or simple_query_string's JSON names {@code lenient}
     * when the request set it: neither builder has a getter that tells an
     * unset value from false, and stock reads them differently over every
     * field (unset is lenient there).
     */
    private static final Pattern LENIENT_SET = Pattern.compile("\"lenient\"\\s*:");
    /**
     * A simple_query_string's {@code flags} as its JSON writes them: the
     * builder has no public getter for the bits.
     */
    private static final Pattern SIMPLE_FLAGS = Pattern.compile("\"flags\"\\s*:\\s*(-?\\d+)");
    /**
     * How a clause joins the relation by id, through a subquery: a text
     * clause other than the ranked one over its token index, or a field's
     * values over its list column.
     */
    static final String ID_SUBQUERY = " IN (SELECT ";
    /** How a text clause that is not the FROM source reads the token index: a subquery over its ids. */
    private static final String TEXT_SUBQUERY = OSID + ID_SUBQUERY + OSID + " FROM token_match(";
    /**
     * How a text clause of plain terms that is not the FROM source reads the
     * token index: the engine's row predicate, which the scan answers from
     * the term dictionary and the postings of a {@code standard} column (as
     * the bridge declares every text column), so the clause neither collects
     * every matching id before the outer query starts nor joins on them.
     */
    private static final String TEXT_PREDICATE = "text_match(";
    /**
     * What {@link #wordsAtLeast} answers when the count asks for every word:
     * the same hits and scores as operator AND, which the engine reads from
     * the token index in one search.
     */
    private static final String EVERY_WORD = "every word";
    /** How every id subquery over the token index reads it ({@link #TEXT_SUBQUERY}, {@link #idsOf}). */
    private static final String TOKEN_LOOKUP = " FROM token_match(";
    /** {@link #groupKey} tag of clauses that are one term on one field each, read as one IN list. */
    private static final String IN_GROUP = "in";
    /** {@link #groupKey} tag of clauses that are a term on each of the same columns, read as one IN list of tuples. */
    private static final String TUPLE_GROUP = "tuple";
    /** Predicate that keeps every row. */
    static final String ALL = "TRUE";
    /** Predicate that keeps no row. */
    static final String NONE = "1=0";
    /**
     * How many documents a nested query's columns may leave to be checked
     * entry by entry, each by its source; past this the query is refused
     * rather than read whole. {@code -Dinfino.nested.candidates.max}.
     */
    static final int NESTED_CANDIDATES_MAX = Integer.getInteger("infino.nested.candidates.max", 10_000);

    /** One full-text clause on a text-indexed column. */
    record TextClause(String column, String query, String mode) {}

    /**
     * The rows of a date column from {@code fromMillis}, inclusive, to
     * {@code untilMillis}, exclusive: what a query that is one range on that
     * column keeps, read from the range's own bounds.
     */
    record Span(String column, long fromMillis, long untilMillis) {}

    /**
     * One clause's share of a hit's score beyond a text clause's BM25:
     * {@code expr} a SQL number per row (0 where the clause does not match),
     * {@code values} the scores it takes where it does. {@code join} is
     * the relation {@code expr} reads, joined to the hits' rows by id (null
     * for none): a clause whose predicate holds a subquery by id, which the
     * engine plans only in a filter, matches where the join finds the row.
     */
    record Bonus(String expr, List<Double> values, String join) {
        Bonus(String expr, List<Double> values) {
            this(expr, values, null);
        }
    }

    /**
     * A full-text query that is one clause over one text column and some
     * columns that read a value whole (keyword, number, date): {@code text}
     * the clause on the text column, {@code values} the predicates of the
     * others, and {@code match} the predicate the query translated to, any
     * of them; {@code columns} the columns of {@code values}, in order.
     * Stock scores such a clause as a {@code dis_max} of its fields: the
     * text field's BM25, and on another field the boost (1) where the value
     * matches, as a term query there scores. So the hits rank by the text's
     * BM25 with a value match as a bonus ({@link #valueRanking}), combined
     * by the query's tie_breaker: {@code best} (0) takes the greater,
     * otherwise (1) the sum, each value field that matches adding its own.
     * TODO(engine): one multi-column search with per-column scoring
     * (infino-ai/infino#1540), see {@link #liveTargets}. The reread when a
     * value's band is empty beside a text ranking is tracked in
     * https://github.com/infino-ai/opensearch-infino/issues/377.
     */
    record ValueRanking(TextClause text, List<String> values, List<Column> columns, String match, boolean best) {
        /**
         * What a hit adds where {@link #values} match it: 1 where any does under {@code best}, else 1 for each.
         * {@code table} is the table the hits are read from ({@link #matchBonus}).
         */
        List<Bonus> bonuses(String table) {
            List<Bonus> out = new ArrayList<>();
            for (List<String> each : best ? List.of(values) : values.stream().map(List::of).toList()) {
                out.add(matchBonus("(" + String.join(" OR ", each) + ")", VALUE_MATCH_SCORE, table, "infino_value" + out.size()));
            }
            return List.copyOf(out);
        }
    }

    /** What a term query on a field other than a text one scores in stock: its boost, 1 (a constant-score query). */
    private static final double VALUE_MATCH_SCORE = 1.0;

    /**
     * A query string's or a multi_match's BM25 over several text columns, as
     * stock scores it: each of {@code clauses} scores the best of its
     * columns' BM25, each times its column's weight in {@code weights} (a
     * {@code dis_max} with tie_breaker 0, one {@link TextClause} per column),
     * and a hit scores the sum over the clauses it matches (a bool's should
     * clauses). Under {@code mode} {@code or} a hit matches any clause and
     * any of a clause's words; under {@code and}, one clause alone, all its
     * words on one column. A column not in {@code weights} weighs 1.
     * {@code match} is the predicate the query translated to, every row the
     * clauses match; the ranked clauses read the same rows. {@code match} is
     * null for a bool's match clauses beside a ranked principal, each on one
     * column ({@link #summedClauses}): the translation's predicate and the
     * principal's own keep the rows they match, and the clauses only score them.
     * {@code ranks} is the predicate of the rows the clauses score, when
     * {@code match} keeps others too: those a field weighing 0 matches
     * alone ({@code title^0}), which score 0 in stock, after every ranked
     * row. Null when the clauses score every row {@code match} keeps.
     */
    record Across(List<List<TextClause>> clauses, String match, String mode, Map<String, Float> weights, String ranks) {
        /** The columns of a clause share its query, every clause reads {@code mode}, and {@code and} holds one clause. */
        Across {
            if ("and".equals(mode) ? clauses.size() != 1 : !"or".equals(mode)) {
                throw new IllegalArgumentException("ranked clauses under mode [" + mode + "]: " + clauses);
            }
            for (List<TextClause> clause : clauses) {
                for (TextClause c : clause) {
                    if (!c.query().equals(clause.get(0).query()) || !mode.equals(c.mode())) {
                        throw new IllegalArgumentException("a ranked clause's columns differ in query or mode: " + clause);
                    }
                }
            }
            weights = Map.copyOf(weights);
        }

        /** Clauses that match any of their words, every column weighing 1. */
        Across(List<List<TextClause>> clauses, String match) {
            this(clauses, match, "or", Map.of());
        }

        /** Clauses that score every row {@code match} keeps. */
        Across(List<List<TextClause>> clauses, String match, String mode, Map<String, Float> weights) {
            this(clauses, match, mode, weights, null);
        }

        /**
         * The weights as {@code bm25_search_fields} reads them, a JSON object
         * of column to factor, sorted by column name; null when every column weighs 1.
         */
        String weightsJson() {
            if (weights.isEmpty()) {
                return null;
            }
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startObject();
                for (Map.Entry<String, Float> w : new java.util.TreeMap<>(weights).entrySet()) {
                    b.field(w.getKey(), w.getValue());
                }
                b.endObject();
                return BytesReference.bytes(b).utf8ToString();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /**
         * The clauses as {@code bm25_search_fields} reads them: a JSON array
         * of {@code {"query", "fields"}}, one per clause, its columns in
         * {@code fields}. The columns of a clause share its query.
         */
        String clausesJson() {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startArray();
                for (List<TextClause> clause : clauses) {
                    b.startObject().field("query", clause.get(0).query()).startArray("fields");
                    for (TextClause c : clause) {
                        b.value(c.column());
                    }
                    b.endArray().endObject();
                }
                b.endArray();
                return BytesReference.bytes(b).utf8ToString();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /**
     * How a hit scores, as Lucene sums a bool's scoring clauses: the BM25 of
     * a text clause, {@code offset} from the clauses every hit matches with
     * one score (a term, terms, range or exists in must scores its boost),
     * and each {@code bonuses} entry where its clause matches (such a clause
     * in should, or a nested clause, whose score is its entries'). The text
     * clause is the principal when there is one; otherwise {@code text}, a
     * text clause in should, whose BM25 counts where it matches.
     * {@code ascending} when the request sorts by the score ascending: the
     * least sums come first. {@code unrankable} when the query scores its
     * hits apart in stock but no one ranked read here can: a should clause
     * the table cannot score, or several text clauses with no principal. Its
     * hits then all carry {@code offset}. {@code zero} when no clause of the
     * query scores at all (a bool of filter and must_not clauses alone,
     * {@link #scoresNothing}), or every clause that scores adds one constant
     * and they sum to 0 (a boost of 0): every hit scores 0, as in stock.
     * {@code across} when a required query string over several text columns
     * is the one scoring clause, or when a ranked principal shares the score
     * with other match clauses: its hits rank by the sum of the clauses'
     * BM25 ({@link Across}), beside {@code offset}. {@code refused}, set on
     * an unrankable scoring, is why: the one clause that would rank the hits
     * is a multi_match whose score the table cannot give
     * ({@link #unscorable}). A request that reads the hits by their score
     * is refused with it; one that pages them in another order is served.
     * {@code best} when {@code text}'s BM25 and the bonuses compete rather
     * than add: a hit scores the greater of the two, as stock's
     * {@code dis_max} with tie_breaker 0 scores a clause over a text field
     * and a keyword field by the better of its fields ({@link ValueRanking}).
     */
    record Scoring(
        TextClause text,
        double offset,
        List<Bonus> bonuses,
        boolean ascending,
        boolean unrankable,
        boolean zero,
        Across across,
        boolean best,
        String refused
    ) {
        static final Scoring NONE = new Scoring(null, 0, List.of());
        static final Scoring ZERO = new Scoring(null, 0, List.of(), false, false, true, null, false, null);

        Scoring(TextClause text, double offset, List<Bonus> bonuses) {
            this(text, offset, bonuses, false, false, false, null, false, null);
        }

        Scoring(TextClause text, double offset, List<Bonus> bonuses, boolean ascending) {
            this(text, offset, bonuses, ascending, false, false, null, false, null);
        }

        Scoring(TextClause text, double offset, List<Bonus> bonuses, boolean ascending, boolean unrankable) {
            this(text, offset, bonuses, ascending, unrankable, false, null, false, null);
        }

        Scoring(TextClause text, double offset, List<Bonus> bonuses, boolean ascending, boolean unrankable, boolean zero) {
            this(text, offset, bonuses, ascending, unrankable, zero, null, false, null);
        }

        /** Whether hits rank by more than the principal's BM25 alone: then {@code offset} only shifts every score alike. */
        boolean reorders() {
            return text != null || !bonuses.isEmpty();
        }
    }

    /**
     * What a query translates to. {@code principal} is the text clause the
     * rows are read through ({@link #from}), and {@code ranks} whether its
     * BM25 scores the hits: false for a clause in filter context, which
     * scores nothing in stock ({@link #ranked}). {@code span} is set when
     * the query is one range on a date column with both bounds, and is then
     * exactly the rows {@code where} keeps; null otherwise.
     */
    record Translation(String table, String where, TextClause principal, boolean ranks, Scoring scoring, Span span) {
        Translation(String table, String where, TextClause principal) {
            this(table, where, principal, true, Scoring.NONE, null);
        }

        /** The principal when its BM25 scores the hits, else null. */
        TextClause ranked() {
            return ranks ? principal : null;
        }

        /** This translation with {@code where} as its predicate, scored as before; no longer one span. */
        Translation withWhere(String where) {
            return new Translation(table, where, principal, ranks, scoring, null);
        }

        /** This translation with no clause but the principal's BM25 scoring the hits. */
        Translation unscored() {
            return new Translation(table, where, principal, ranks, scoring.zero() ? Scoring.ZERO : Scoring.NONE, span);
        }

        /**
         * This translation with its hits in ascending score. Only the bonuses
         * of a query with no text clause are summed over every hit; a text
         * clause's BM25 ranks its best hits only, so such a query is unscored.
         */
        Translation ascending() {
            if (ranked() != null || scoring.text() != null || scoring.across() != null) {
                return unscored();
            }
            Scoring up = new Scoring(null, scoring.offset(), scoring.bonuses(), true, scoring.unrankable(), scoring.zero(), null, false, scoring.refused());
            return new Translation(table, where, principal, ranks, up, span);
        }

        /** The relation the predicate applies to: the table, or its token-match set. */
        String from() {
            if (principal == null) {
                return quoteIdent(table);
            }
            return "token_match("
                + literal(table)
                + ", "
                + literal(principal.column())
                + ", "
                + literal(principal.query())
                + ", "
                + literal(principal.mode())
                + ")";
        }

        /**
         * The principal clause as a predicate on the table's rows, for a page
         * that needs no score: {@code text_match} on its column when it is plain
         * words ({@link #plainQuery}), null when there is none or it needs the
         * token index (a phrase, a required or an excluded word).
         */
        String principalPredicate() {
            return principal == null || !plainQuery(principal.query()) ? null : textPredicate(table, principal);
        }

        /** The ranked relation for hits: BM25 over the ranked principal clause ({@link #ranked}), {@code k} candidates. */
        String rankedFrom(int k) {
            return rankedFrom(ranked(), k);
        }

        /** The ranked relation for hits: BM25 over {@code text}, {@code k} candidates. */
        String rankedFrom(TextClause text, int k) {
            return "bm25_search("
                + literal(table)
                + ", "
                + literal(text.column())
                + ", "
                + literal(text.query())
                + ", "
                + k
                + ", "
                + literal(text.mode())
                + ")";
        }

        /**
         * The ranked relation for a query across several text columns: the
         * engine's {@code bm25_search_fields}, which scores each clause by its
         * best weighted column and sums the clauses a row matches, {@code k}
         * candidates.
         */
        String rankedFrom(Across across, int k) {
            String weights = across.weightsJson();
            return "bm25_search_fields("
                + literal(table)
                + ", "
                + literal(across.clausesJson())
                + ", "
                + k
                + ", "
                + literal(across.mode())
                + (weights == null ? "" : ", " + literal(weights))
                + ")";
        }

        /**
         * The predicate {@code text} is as a clause other than the ranked one,
         * exactly as the translator wrote it into {@link #where} (see
         * {@link #textPredicate}).
         */
        String textMatch(TextClause text) {
            return textPredicate(table, text);
        }
    }

    /**
     * The predicate a text clause other than the ranked one is: the engine's
     * {@code text_match} on the column for plain words ({@link #plainQuery}),
     * otherwise the ids its token match holds, as a subquery over the token
     * index of {@code table}.
     */
    private static String textPredicate(String table, TextClause text) {
        if (plainQuery(text.query())) {
            return TEXT_PREDICATE + quoteIdent(text.column()) + ", " + literal(text.query()) + ", " + literal(text.mode()) + ")";
        }
        return textSubquery(table, text);
    }

    /** The ids the token index of {@code table} matches for {@code text}, as a subquery by id. */
    private static String textSubquery(String table, TextClause text) {
        return TEXT_SUBQUERY + literal(table) + ", " + literal(text.column()) + ", " + literal(text.query()) + ", " + literal(text.mode()) + "))";
    }

    private final Map<String, Column> cols;
    private final String table;
    private final long nowMillis;
    /** The span of the last range translated over a date column with both bounds ({@link Span}). */
    private Span span;
    /**
     * Whether a terms lookup may be read from its index's table directly:
     * true for a security rule, which is the security plugin's own; false
     * for a user's query, whose lookup would pass no authorization here.
     */
    private final boolean trusted;
    /**
     * Whether the predicate may compare column values only: true for a knn
     * query's filter and a security rule over a vector query, which the
     * engine pushes into its vector search, where a text clause's subquery
     * over the token index cannot go.
     */
    private final boolean columnValuesOnly;
    /** How the translator reads rows of the table: a nested query's candidates, with their sources. */
    private final Function<String, List<Map<String, Object>>> rows;
    private TextClause principal;
    /**
     * The fields the query string last translated searched on its default
     * fields, as {@link #liveTargets} left them; null before one.
     */
    private List<String> searched;
    /** Whether {@link #principal} came from a clause that scores, not one in filter context. */
    private boolean principalRanks;
    /** How many filter and must_not clauses enclose the clause being translated: within any, a clause scores nothing. */
    private int filtering;
    /**
     * Whether the full-text query being translated (a multi_match or a query
     * string) is lenient: a field its value cannot be read on (a word on a
     * number field) adds nothing to it, where it would otherwise fail the
     * request, as stock's does.
     */
    private boolean lenient;
    /**
     * The time zone a query string's word on a date field is read in, where
     * stock reads it there: the query's {@code default_field} names that one
     * field (stock's parser then reads the word as a range in the query's
     * {@code time_zone}). Null otherwise: over several fields, or a pattern,
     * stock reads the word through the field's term query, in UTC.
     */
    private ZoneId wordZone;
    /** The operators the simple_query_string being translated turns on: its {@code flags} bits, all (-1) by default. */
    private int simpleFlags = SimpleQueryStringFlag.ALL.value();
    /**
     * The query string's {@code time_zone}, null when it sets none: a word
     * on a date field the string names ({@code @timestamp:2026-10-24}) is
     * read in it, as stock reads such a word as a range in that zone.
     */
    private ZoneId fieldZone;
    /**
     * Whether a text clause in filter context is a predicate rather than the
     * principal: so when another text clause scores the hits, which must
     * then be the ranked one, read with the filter's restriction on its rows.
     */
    private boolean filterTextIsPredicate;
    /** A required query string's ranking across its columns ({@link #across(QueryStringQueryBuilder)}), found while scoring. */
    private Across across;
    /**
     * Why the query cannot be read by its score: a query string's clause list
     * that a split word kept from being one ranked engine query
     * ({@link #noteSplitScoring}), found while translating. Null otherwise.
     */
    private String splitScored;
    /**
     * The refusals of the required multi_match clauses that would rank the
     * hits but whose score the table cannot give ({@link #unscorable}), found
     * while scoring.
     */
    private final List<String> unscorable = new ArrayList<>();
    /** Whether a clause every hit matches scored them all one constant ({@link #constantScore}), found while scoring. */
    private boolean constantScored;
    /** A required full-text query's ranking by its text column and value matches ({@link #valueRanking}), found while scoring. */
    private ValueRanking valueRanking;
    /**
     * The clause the last {@link #textOnFields} call wrote when it was one
     * clause over one text column and value columns, ranked (positive, in
     * no filter): what {@link #valueRanking} reads it as. Null otherwise.
     */
    private ValueRanking onFields;
    /**
     * The bool clauses enclosing the clause being translated, each with its
     * child on the way to it: every hit of that clause that the query
     * returns also matches each such bool's other must and filter clauses
     * ({@link #enclosingConstraints}).
     */
    private final List<Enclosing> enclosing = new ArrayList<>();

    /** A bool enclosing the clause being translated, and its clause that holds it. */
    private record Enclosing(BoolQueryBuilder bool, QueryBuilder child) {}
    /** Each nested clause's matching documents with their scores, read once whether it filters, scores or both. */
    private final Map<NestedQueryBuilder, Map<String, Double>> nestedScores = new java.util.IdentityHashMap<>();
    /** Each BM25-scored term clause's score ({@link #bm25TermScore}), read once per clause. */
    private final Map<QueryBuilder, Double> termScores = new java.util.IdentityHashMap<>();
    /** Whether each value given to a clause on {@code _index} matches the table's index, resolved once per value ({@link #onIndex}). */
    private final Map<String, Boolean> indexMatched = new java.util.HashMap<>();

    private InfinoQueryTranslator(Map<String, Column> cols, String table, long nowMillis, boolean trusted) {
        this(cols, table, nowMillis, trusted, false);
    }

    private InfinoQueryTranslator(Map<String, Column> cols, String table, long nowMillis, boolean trusted, boolean columnValuesOnly) {
        this(cols, table, nowMillis, trusted, columnValuesOnly, InfinoNative::sqlRows);
    }

    private InfinoQueryTranslator(
        Map<String, Column> cols,
        String table,
        long nowMillis,
        boolean trusted,
        boolean columnValuesOnly,
        Function<String, List<Map<String, Object>>> rows
    ) {
        this.cols = cols;
        this.table = table;
        this.nowMillis = nowMillis;
        this.trusted = trusted;
        this.columnValuesOnly = columnValuesOnly;
        this.rows = rows;
    }

    /** Translate, or {@code null} when the query is not answerable over the table's columns. */
    static Translation translate(QueryBuilder qb, Map<String, Column> cols, String table, long nowMillis) {
        return translate(qb, cols, table, nowMillis, InfinoNative::sqlRows);
    }

    /** {@link #translate(QueryBuilder, Map, String, long)}, reading the table's rows through {@code rows}. */
    static Translation translate(QueryBuilder qb, Map<String, Column> cols, String table, long nowMillis, Function<String, List<Map<String, Object>>> rows) {
        // The query is read more than once (what scores it, how it ranks): each read of the table is made once.
        Map<String, List<Map<String, Object>>> read = new HashMap<>();
        InfinoQueryTranslator t = new InfinoQueryTranslator(cols, table, nowMillis, false, false, sql -> read.computeIfAbsent(sql, rows));
        t.filterTextIsPredicate = t.scoresText(qb);
        t.scoredAlone = scoredAlone(qb);
        String where = t.predicate(qb, true);
        if (where == null) {
            return null;
        }
        return new Translation(table, where, t.principal, t.principalRanks, t.scoring(qb), qb instanceof RangeQueryBuilder ? t.span : null);
    }

    /**
     * Whether a text clause scores the hits of {@code qb}: one reached
     * through must and should clauses alone (filter and must_not clauses
     * score nothing) that reads the token index as a principal would.
     */
    private boolean scoresText(QueryBuilder qb) {
        if (qb instanceof BoolQueryBuilder b) {
            for (QueryBuilder c : b.must()) {
                if (within(b, c, () -> scoresText(c))) {
                    return true;
                }
            }
            for (QueryBuilder c : b.should()) {
                if (within(b, c, () -> scoresText(c))) {
                    return true;
                }
            }
            return false;
        }
        if (!(qb instanceof MatchQueryBuilder
            || qb instanceof MatchPhraseQueryBuilder
            || qb instanceof FuzzyQueryBuilder
            || qb instanceof MultiMatchQueryBuilder
            || qb instanceof QueryStringQueryBuilder
            || qb instanceof SimpleQueryStringBuilder)) {
            return false;
        }
        InfinoQueryTranslator alone = alone();
        try {
            alone.predicate(qb, true);
        } catch (RuntimeException e) {
            // A clause the table cannot read is refused when the query is translated.
            return false;
        }
        // A clause weighing 0 reads its principal as a filter clause does, scoring nothing (scoresZero).
        return alone.principal != null && alone.principalRanks;
    }

    /**
     * Whether full-text query {@code qb} scores 0 on every document it
     * matches, as stock scores it: its {@code boost} is 0, or every column a
     * multi_match reaches weighs 0 ({@link #weightedColumns}), as with
     * {@code title^0}, {@code ["*^0", "body"]} (body weighs 0 × 1) or
     * {@code ["title^0", "nosuch"]} (a field the mapping does not have adds
     * nothing). Each field's score is its BM25 times its weight and the
     * query's boost, so every one is 0. Such a clause matches as before and
     * is read as a filter clause is: it adds nothing to a hit's score. A
     * multi_match whose fields cannot be weighed (one masked for the user)
     * is not read so; its translation refuses it.
     */
    private boolean scoresZero(QueryBuilder qb) {
        if (!(qb instanceof MatchQueryBuilder
            || qb instanceof MatchPhraseQueryBuilder
            || qb instanceof MatchPhrasePrefixQueryBuilder
            || qb instanceof FuzzyQueryBuilder
            || qb instanceof MultiMatchQueryBuilder
            || qb instanceof QueryStringQueryBuilder
            || qb instanceof SimpleQueryStringBuilder)) {
            return false;
        }
        if (qb.boost() == 0f) {
            return true;
        }
        if (!(qb instanceof MultiMatchQueryBuilder mm)) {
            return false;
        }
        try {
            List<Weighted> columns = weightedColumns(mm);
            return !columns.isEmpty() && columns.stream().allMatch(w -> w.weight() == 0f);
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return false;
        }
    }

    /** A translator of a clause of this query on its own, within the same enclosing bools ({@link #enclosing}). */
    private InfinoQueryTranslator alone() {
        InfinoQueryTranslator t = new InfinoQueryTranslator(cols, table, nowMillis, trusted, columnValuesOnly, rows);
        t.enclosing.addAll(enclosing);
        return t;
    }

    /** {@code read}, with {@code child} of {@code bool} the clause being translated ({@link #enclosing}). */
    private <T> T within(BoolQueryBuilder bool, QueryBuilder child, Supplier<T> read) {
        enclosing.add(new Enclosing(bool, child));
        try {
            return read.get();
        } finally {
            enclosing.remove(enclosing.size() - 1);
        }
    }

    /**
     * What every hit of the clause being translated that the query returns
     * also matches: each enclosing bool's other must and filter clauses
     * ({@link #enclosing}), those the table reads by column values alone. A
     * clause read by its text, a nested one (read entry by entry) or one the
     * table cannot take is left out, which only narrows less.
     */
    private List<String> enclosingConstraints() {
        List<String> out = new ArrayList<>();
        for (Enclosing e : enclosing) {
            List<QueryBuilder> clauses = new ArrayList<>(e.bool().must());
            clauses.addAll(e.bool().filter());
            for (QueryBuilder c : clauses) {
                if (c == e.child() || c instanceof NestedQueryBuilder) {
                    continue;
                }
                InfinoQueryTranslator values = new InfinoQueryTranslator(cols, table, nowMillis, trusted, true, rows);
                String p;
                try {
                    p = values.predicate(c, false);
                } catch (IllegalArgumentException | OpenSearchException ignored) {
                    continue;
                }
                if (p != null && !ALL.equals(p) && !out.contains(p)) {
                    out.add(p);
                }
            }
        }
        return out;
    }

    /**
     * Whether no clause of {@code qb} scores: a bool whose clauses are all
     * filter and must_not ones, or must and should ones that score nothing
     * themselves. Lucene scores its hits 0.
     */
    static boolean scoresNothing(QueryBuilder qb) {
        if (!(qb instanceof BoolQueryBuilder b) || !b.hasClauses()) {
            return false;
        }
        for (QueryBuilder c : b.should()) {
            if (!scoresNothing(c)) {
                return false;
            }
        }
        for (QueryBuilder c : b.must()) {
            if (!scoresNothing(c)) {
                return false;
            }
        }
        return true;
    }

    // ---- scoring ----

    /**
     * How the hits of {@code root} score, as Lucene scores them, beyond the
     * principal's BM25: what the clauses every hit matches add, and what the
     * optional ones add where they match. See {@link Scoring}.
     */
    private Scoring scoring(QueryBuilder root) {
        double[] offset = { 0 };
        List<Bonus> bonuses = new ArrayList<>();
        List<TextClause> texts = new ArrayList<>();
        List<TextClause> summed = new ArrayList<>();
        boolean[] unscored = { false };
        boolean[] stray = { false };
        if (scoresNothing(root)) {
            return Scoring.ZERO;
        }
        unscorable.clear();
        constantScored = false;
        required(root, offset, bonuses, texts, summed, unscored, stray);
        if (splitScored != null) {
            // Its clauses are read one by one: no ranked read here scores the hits as stock sums them.
            return new Scoring(null, offset[0], List.of(), false, true, false, null, false, splitScored);
        }
        String refused = null;
        if (!unscorable.isEmpty()) {
            // Such a multi_match is refused only when it alone would rank the
            // hits; beside another scoring clause the hits are unranked, as
            // they are beside any clause the table cannot score.
            if (unscorable.size() == 1 && across == null && valueRanking == null && !unscored[0] && texts.isEmpty() && bonuses.isEmpty()) {
                refused = unscorable.get(0);
            }
            unscored[0] = true;
        }
        TextClause ranked = principalRanks ? principal : null;
        Across clauses = ranked == null || across != null || stray[0] || !bonuses.isEmpty() ? null : summedClauses(summed);
        if (clauses != null) {
            // The principal's BM25 and every other match clause's, summed where each matches.
            return new Scoring(null, offset[0], List.of(), false, false, false, clauses, false, null);
        }
        if (valueRanking != null) {
            if (principal == null && across == null && !unscored[0] && texts.isEmpty() && bonuses.isEmpty()) {
                // The text column's BM25 and a value match, combined as stock's dis_max combines its fields.
                return new Scoring(valueRanking.text(), offset[0], valueRanking.bonuses(table), false, false, false, null, valueRanking.best(), null);
            }
            // Beside another scoring clause the hits no longer score by this one alone.
            unscored[0] = true;
        }
        if (across != null) {
            if (principal == null && !unscored[0] && texts.isEmpty() && bonuses.isEmpty()) {
                // The query string's BM25 across its columns is the only score beside the offset.
                return new Scoring(null, offset[0], List.of(), false, false, false, across, false, null);
            }
            // Beside another scoring clause the sum is no longer the query string's alone.
            unscored[0] = true;
        }
        Across shoulds = ranked == null && principal == null && !unscored[0] && !stray[0] && bonuses.isEmpty() && texts.size() > 1
            ? requiredShoulds(root, summed)
            : null;
        if (shoulds != null) {
            // A bool whose should clauses are its only text clauses and one of them
            // must match: each clause's BM25, summed where each matches, as stock sums them.
            return new Scoring(null, offset[0], List.of(), false, false, false, shoulds, false, null);
        }
        if (ranked == null && (unscored[0] || texts.size() > 1)) {
            // A should clause the table cannot score (or a second text clause,
            // which would add its BM25 beside the first) would leave some of the
            // hits it matches at 0, under hits it outscores in stock: with no
            // ranked clause, the hits keep the one score they all had.
            return new Scoring(null, offset[0], List.of(), false, true, false, null, false, refused);
        }
        // Beside a ranked clause a should clause the table cannot score adds
        // nothing, as before; the others add theirs.
        TextClause text = ranked == null && texts.size() == 1 ? texts.get(0) : null;
        if (constantScored && offset[0] == 0 && bonuses.isEmpty() && text == null && ranked == null) {
            // Every clause that scores adds one constant, and they sum to 0
            // (a boost of 0): stock scores each hit 0, as when none scores.
            return Scoring.ZERO;
        }
        return offset[0] == 0 && bonuses.isEmpty() && text == null ? Scoring.NONE : new Scoring(text, offset[0], List.copyOf(bonuses));
    }

    /**
     * A clause every hit matches: the root, or a must clause of a bool every
     * hit matches. {@code summed} gathers the text clauses whose BM25 the
     * hits may sum ({@link #summedClauses}), required and optional, null for
     * one that scores otherwise than plain BM25 ({@link #summable});
     * {@code stray} is set by a clause that scores and is no text clause,
     * which no sum of them holds.
     */
    private void required(
        QueryBuilder qb,
        double[] offset,
        List<Bonus> bonuses,
        List<TextClause> texts,
        List<TextClause> summed,
        boolean[] unscored,
        boolean[] stray
    ) {
        if (qb == oneSearch) {
            // Its text clauses are the principal's one search, whose BM25 scores them as stock sums them.
            return;
        }
        // A bool with no clause is a match_all: it scores its boost (constantScore).
        if (qb instanceof BoolQueryBuilder b && b.hasClauses()) {
            if (b.boost() != 1f) {
                // A boosted bool weighs its clauses' sum, which no sum of them keeps.
                summed.add(null);
            }
            // A filter or must_not clause scores nothing.
            for (QueryBuilder c : b.must()) {
                within(b, c, () -> {
                    required(c, offset, bonuses, texts, summed, unscored, stray);
                    return null;
                });
            }
            for (QueryBuilder c : b.should()) {
                int known = texts.size();
                if (!optional(c, bonuses, texts)) {
                    unscored[0] = true;
                    stray[0] = true;
                } else if (texts.size() == known + 1) {
                    // An optional clause scores where it matches: all its words
                    // under operator and, which a sum over any of them would not keep.
                    TextClause t = texts.get(known);
                    summed.add(summable(c) && "or".equals(t.mode()) ? t : null);
                } else if (texts.size() > known) {
                    // A clause that reads as several text clauses scores as their
                    // combination, which no plain sum of them keeps.
                    summed.add(null);
                }
            }
            return;
        }
        Double w = constantScore(qb);
        if (w != null) {
            offset[0] += w;
            constantScored = true;
        } else if (qb instanceof NestedQueryBuilder n && !entriesScoredApart(n.query())) {
            Bonus nb = nestedBonus(n);
            if (nb != null) {
                bonuses.add(nb);
            }
        } else {
            // A text clause here ranks the hits when it is the principal; any
            // other (a text clause on a second column, a query string over
            // several, a script) scores nothing here, where stock scores it.
            TextClause t = textOnly(qb);
            if (t != null) {
                summed.add(summable(qb) ? t : null);
            } else {
                stray[0] = true;
            }
            if (t == null || !principalRanks || !t.equals(principal)) {
                // A query string or a multi_match over several text columns ranks across them when it is the one text clause;
                // a query string or multi_match over one text column and value columns, by that column.
                boolean ranks = principal == null && across == null && valueRanking == null;
                String why = ranks && qb instanceof MultiMatchQueryBuilder mm ? unscorable(mm) : null;
                Across a = ranks && why == null ? across(qb) : null;
                ValueRanking v = ranks && why == null && a == null ? valueRanking(qb) : null;
                if (why != null) {
                    // Whether it is the one clause ranking the hits is known once every clause is read (scoring).
                    unscorable.add(why);
                } else if (a != null) {
                    across = a;
                } else if (v != null) {
                    valueRanking = v;
                } else {
                    unscored[0] = true;
                }
            }
        }
    }

    /**
     * How the hits rank when a bool's match clauses each score, as Lucene
     * sums a bool's scoring clauses: the ranked principal and the other
     * text clauses in {@code summed} (required ones, which the predicate
     * keeps, and optional ones, which score where they match), each on its
     * one column ({@link Across}). Null when the principal's BM25 alone is
     * the score: no other text clause, one that scores otherwise
     * ({@link #summable}), one past plain words or the principal's own
     * predicate ({@link #plainQuery}), or past {@link #MAX_ACROSS_SEARCHES}.
     * A clause scores in {@code or}: within the rows a required clause's
     * predicate keeps, all of its words, the sum is the same.
     */
    private Across summedClauses(List<TextClause> summed) {
        List<TextClause> others = new ArrayList<>(summed);
        if (others.contains(null) || !others.remove(principal) || others.isEmpty() || summed.size() > MAX_ACROSS_SEARCHES) {
            return null;
        }
        others.add(0, principal);
        List<List<TextClause>> clauses = new ArrayList<>();
        for (TextClause t : others) {
            if (!plainQuery(t.query())) {
                return null;
            }
            clauses.add(List.of(new TextClause(t.column(), t.query(), "or")));
        }
        return new Across(List.copyOf(clauses), null);
    }

    /**
     * How the hits of {@code root} rank when it is a bool whose should clauses
     * are text clauses that each score as the plain BM25 of their words
     * ({@code summed}, one per should clause, {@link #summable}) and at least
     * one of them must match (minimum_should_match 1, or no must or filter
     * clause): the sum over the clauses a hit matches, the clauses on one
     * column read as one search of their words ({@link Across}), within the
     * rows the query keeps. {@code match} is the
     * predicate the should clauses are in the translation, which the summed
     * search keeps by itself. Null when that does not hold: then no ranked
     * read scores the hits as stock sums them, and they are left unranked.
     */
    private Across requiredShoulds(QueryBuilder root, List<TextClause> summed) {
        if (!(root instanceof BoolQueryBuilder b)
            || b.boost() != 1f
            || summed.size() != b.should().size()
            || summed.contains(null)
            || summed.size() > MAX_ACROSS_SEARCHES) {
            return null;
        }
        boolean nothingRequired = b.must().isEmpty() && b.filter().isEmpty();
        if (minimumShouldMatch(b.minimumShouldMatch(), b.should().size(), nothingRequired) != 1) {
            return null;
        }
        // One clause per column, its should clauses' words joined: under or, a
        // hit matches any of them and scores the sum of its words' BM25, which
        // is the sum over the clauses it matches (a word in two clauses counts
        // twice, as the engine weighs a repeated word). One search per column
        // ranks them, rather than one per clause.
        Map<String, List<String>> words = new LinkedHashMap<>();
        for (TextClause t : summed) {
            if (!plainQuery(t.query())) {
                return null;
            }
            words.computeIfAbsent(t.column(), c -> new ArrayList<>()).add(t.query());
        }
        List<List<TextClause>> clauses = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : words.entrySet()) {
            clauses.add(List.of(new TextClause(e.getKey(), String.join(" ", e.getValue()), "or")));
        }
        String match;
        try {
            match = alone().anyOf(b.should());
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return null;
        }
        if (match == null || ALL.equals(match) || NONE.equals(match)) {
            return null;
        }
        return new Across(List.copyOf(clauses), match);
    }

    /**
     * Whether {@code qb} scores as the plain BM25 of its words: a match with
     * boost 1 and no option that changes which words it reads or how they
     * score (minimum_should_match, fuzziness, an analyzer).
     */
    private static boolean summable(QueryBuilder qb) {
        return qb instanceof MatchQueryBuilder m
            && m.boost() == 1f
            && m.minimumShouldMatch() == null
            && m.fuzziness() == null
            && m.analyzer() == null;
    }

    /** How {@code qb} ranks across its text columns ({@link Across}): a query string's or a multi_match's, else null. */
    private Across across(QueryBuilder qb) {
        if (qb instanceof QueryStringQueryBuilder qs) {
            return across(qs);
        }
        if (qb instanceof MultiMatchQueryBuilder mm) {
            return across(mm);
        }
        return null;
    }

    /**
     * How stock ranks {@code mm} across its text columns ({@link Across}), or
     * null when the plugin does not rank it that way: it reaches one text
     * column (then it is the principal), a column with no text index that
     * weighs more than 0, or it sets an option that changes which words it
     * reads. A pattern reaches the columns it matches ({@link #weightedColumns}).
     *
     * <p>Stock scores each field's match of the words, times the field's
     * weight ({@link #weightedColumns}), and combines the fields as a {@code dis_max}
     * with the query's tie_breaker ({@link #tieBreaker}): the best field's
     * score plus tie_breaker times the others'. Tie_breaker 0 is one clause
     * over every column, scored by the best; 1 is a clause per column,
     * summed. Under operator and every field must match all the words, which
     * one clause in mode {@code and} reads; a sum of such fields is past the
     * engine's modes, and is left unranked. A phrase is one run of words, so
     * the operator changes nothing for it, as in stock. A field weighing 0
     * adds 0 to the dis_max: the others rank, and a hit only it matches
     * scores 0 ({@link Across#ranks}), so one text column weighing more than
     * 0 is ranked here too.
     */
    private Across across(MultiMatchQueryBuilder mm) {
        MultiMatchQueryBuilder.Type type = mm.type();
        if ((type != MultiMatchQueryBuilder.Type.BEST_FIELDS
            && type != MultiMatchQueryBuilder.Type.MOST_FIELDS
            && type != MultiMatchQueryBuilder.Type.PHRASE)
            || mm.minimumShouldMatch() != null
            || mm.analyzer() != null
            || mm.cutoffFrequency() != null) {
            return null;
        }
        float tieBreaker = tieBreaker(mm);
        boolean all = type != MultiMatchQueryBuilder.Type.PHRASE && mm.operator() == Operator.AND;
        // The predicate the multi_match is; one that set a principal is ranked by it.
        InfinoQueryTranslator alone = alone();
        String match;
        try {
            match = alone.predicate(mm, true);
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return null;
        }
        if (match == null || alone.principal != null || ALL.equals(match) || NONE.equals(match)) {
            return null;
        }
        List<String> columns = new ArrayList<>();
        Map<String, Float> weights = new LinkedHashMap<>();
        // Whether a field weighing 0 matches: its hits score 0 there.
        boolean zero = false;
        String value = String.valueOf(mm.value());
        // The words every column reads with the fuzziness, as fuzzyRuns makes them; null without one.
        List<String> fuzzy = null;
        try {
            // A field the mapping does not have adds no score to stock's dis_max.
            for (Weighted w : weightedColumns(mm)) {
                if (!Float.isFinite(w.weight()) || w.weight() < 0) {
                    return null;
                }
                if (w.weight() == 0) {
                    zero = true;
                    continue;
                }
                if (!w.column().fts()) {
                    return null; // a value column, whose match scores a constant beside the text's BM25
                }
                if (mm.fuzziness() != null && type != MultiMatchQueryBuilder.Type.PHRASE) {
                    List<String> runs = fuzzyRuns(w.column(), value, mm.fuzziness(), "multi_match");
                    if (fuzzy != null && !fuzzy.equals(runs)) {
                        return null; // the columns' analyzers read the words apart: no one query ranks them all
                    }
                    fuzzy = runs;
                }
                columns.add(w.column().name());
                if (w.weight() != 1f) {
                    weights.put(w.column().name(), w.weight());
                }
            }
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return null; // a field the table serves no column of, or one masked for the user
        }
        // One text column is the principal, unless a field weighing 0 matches beside it.
        if (columns.size() < (zero ? 1 : 2) || columns.size() > MAX_ACROSS_SEARCHES) {
            return null;
        }
        // Over one column that weighs more than 0 the tie_breaker weighs only 0s: the column's BM25 is the score.
        boolean summed = columns.size() > 1 && tieBreaker == 1f;
        if (columns.size() > 1 && ((!summed && tieBreaker != 0f) || (summed && all))) {
            return null;
        }
        String query = type == MultiMatchQueryBuilder.Type.PHRASE ? phrase(value, mm.slop()) : plainTerms(value);
        if (fuzzy != null && fuzzyQuery(String.join(" ", fuzzy))) {
            if (all && fuzzy.size() > 1) {
                // All of several words, one of them fuzzy: the engine's search refuses it (unsearchable).
                return null;
            }
            query = String.join(" ", fuzzy);
        }
        String mode = all ? "and" : "or";
        List<TextClause> each = new ArrayList<>();
        List<String> ranks = new ArrayList<>();
        for (String c : columns) {
            each.add(new TextClause(c, query, mode));
            ranks.add(textPredicate(table, new TextClause(c, query, mode)));
        }
        List<List<TextClause>> clauses = new ArrayList<>();
        if (summed) {
            for (TextClause c : each) {
                clauses.add(List.of(c));
            }
        } else {
            clauses.add(List.copyOf(each));
        }
        // The rows only a field weighing 0 matches score 0, past the ranked ones.
        String ranked = zero ? (ranks.size() == 1 ? ranks.get(0) : "(" + String.join(" OR ", ranks) + ")") : null;
        return new Across(List.copyOf(clauses), match, mode, weights, ranked);
    }

    /**
     * The tie_breaker stock combines a multi_match's fields with: the one it
     * names, else its type's (0 for best_fields and the phrase types, 1 for
     * most_fields, the sum of the fields' scores).
     */
    private static float tieBreaker(MultiMatchQueryBuilder mm) {
        return mm.tieBreaker() != null ? mm.tieBreaker() : mm.type().tieBreaker();
    }

    /**
     * Why a scored multi_match over several text columns has a score the
     * table cannot give, to refuse it rather than leave its hits unranked
     * ({@link Scoring#refused}): cross_fields,
     * which scores each word as if the fields were one, blending their term
     * statistics, and a tie_breaker between 0 and 1, which adds that share
     * of the other fields' scores to the best field's. The engine scores a
     * clause by its best column or sums the columns, nothing between. Null
     * when the table gives its score.
     */
    private String unscorable(MultiMatchQueryBuilder mm) {
        if (textColumns(mm) < 2) {
            return null;
        }
        if (mm.type() == MultiMatchQueryBuilder.Type.CROSS_FIELDS) {
            return crossFieldsRefused(mm).getMessage();
        }
        if (scoringTextColumns(mm) < 2) {
            // The tie_breaker weighs the other columns' scores, each 0.
            return null;
        }
        float tieBreaker = tieBreaker(mm);
        if (tieBreaker != 0f && tieBreaker != 1f) {
            return "[infino] multi_match on ["
                + searchedNames(mm)
                + "] with tie_breaker ["
                + tieBreaker
                + "] is not served: the table scores several text fields by the best one (tie_breaker 0) or by their sum (tie_breaker 1)";
        }
        if (fuzzyApart(mm)) {
            return "[infino] multi_match on ["
                + searchedNames(mm)
                + "] with fuzziness ["
                + mm.fuzziness().asString()
                + "] is not served read by its score: under operator and, or where the fields' analyzers read its words apart, the table matches each field's fuzzy terms one by one"
                + " and cannot score them across the fields as stock does; a request sorted by a field is served";
        }
        return null;
    }

    /**
     * Whether multi_match {@code mm} asks for fuzzy terms on its scoring text
     * columns that no one search across them ranks ({@link #across}): all of
     * several words under operator {@code and}, one of them fuzzy, which
     * the engine's search refuses ({@link #unsearchable}); or words the
     * columns' analyzers read apart, so the columns would search different queries.
     */
    private boolean fuzzyApart(MultiMatchQueryBuilder mm) {
        if (mm.fuzziness() == null || mm.type() == MultiMatchQueryBuilder.Type.PHRASE) {
            return false;
        }
        String value = String.valueOf(mm.value());
        List<List<String>> queries = new ArrayList<>();
        boolean fuzzy = false;
        try {
            for (Weighted w : weightedColumns(mm)) {
                if (w.weight() == 0 || !w.column().fts()) {
                    continue;
                }
                List<String> runs = fuzzyRuns(w.column(), value, mm.fuzziness(), "multi_match");
                fuzzy |= fuzzyQuery(String.join(" ", runs));
                if (!queries.contains(runs)) {
                    queries.add(runs);
                }
            }
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return false; // refused where the query is read
        }
        return fuzzy && (queries.size() > 1 || (mm.operator() == Operator.AND && queries.get(0).size() > 1));
    }

    /** A cross_fields multi_match over several text fields, refused: the table scores and matches each field apart. */
    private IllegalArgumentException crossFieldsRefused(MultiMatchQueryBuilder mm) {
        return new IllegalArgumentException(
            "[infino] multi_match of type [cross_fields] on ["
                + searchedNames(mm)
                + "] is not served: the table matches and scores each text field apart, not as one field"
        );
    }

    /**
     * The text fields {@code mm} searches, for a refusal about them: each
     * name or pattern resolved to the fields it reaches
     * ({@link #resolvedFields}), so a query naming none lists the index's
     * default fields it read, not {@code []}. The names as written when
     * they cannot be resolved.
     */
    private String searchedNames(MultiMatchQueryBuilder mm) {
        try {
            List<String> text = new ArrayList<>();
            for (String f : resolvedFields(mm).keySet()) {
                if (column(f).fts()) {
                    text.add(f);
                }
            }
            return String.join(", ", text);
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return String.join(", ", mm.fields().keySet());
        }
    }

    /**
     * How many distinct text columns the fields of {@code mm} reach
     * ({@link #weightedColumns}): the index's default ones when it names
     * none, a pattern ({@code *}) reaching every one it matches. When the
     * fields cannot be weighed (a field masked for the user, or one the
     * table keeps no column of), each one named is counted by the column it
     * reads, as the match reads it.
     */
    private int textColumns(MultiMatchQueryBuilder mm) {
        try {
            return (int) weightedColumns(mm).stream().filter(w -> w.column().fts()).count();
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            List<String> text = new ArrayList<>();
            for (String f : searchedFields(new ArrayList<>(weighted(mm.fields()).keySet()), mm.fields().isEmpty())) {
                Column c = InfinoIndexField.NAME.equals(f) ? null : resolve(f);
                if (c != null && c.fts() && !text.contains(c.name())) {
                    text.add(c.name());
                }
            }
            return text.size();
        }
    }

    /**
     * How many distinct text columns the fields of {@code mm} reach with a
     * weight above 0 ({@link #weightedColumns}); as {@link #textColumns}
     * when the weights cannot be read.
     */
    private int scoringTextColumns(MultiMatchQueryBuilder mm) {
        try {
            return (int) weightedColumns(mm).stream().filter(w -> w.column().fts() && w.weight() != 0).count();
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return textColumns(mm);
        }
    }

    /** A column a multi_match searches, with its weight: what the fields that reach it add, per unit of the column's score. */
    private record Weighted(Column column, float weight) {}

    /**
     * The fields {@code mm} searches, each with its weight, keyed as stock
     * keys them (OpenSearch's {@code QueryParserHelper.resolveMappingFields}),
     * in the order first reached. Stock builds one clause per key and
     * combines them by the query's type.
     *
     * <ul>
     *   <li>Each name or pattern written (the index's default ones when none
     *   is, {@link #defaultFieldWeights}) is expanded on its own: a name is
     *   that field, a pattern every field it matches ({@link #matching}),
     *   aliases and keyword multi-fields ({@code title.keyword}) included.</li>
     *   <li>Within one expansion an alias whose field the same pattern also
     *   matched is keyed by that field, and the pattern's boost multiplies
     *   in again: {@code t*^2} over {@code title} and its alias {@code t}
     *   gives {@code title} 4. An alias matched alone keeps its own name, so
     *   {@code ["title^2", "t^3"]} are two keys reading one column.</li>
     *   <li>A key two of the names or patterns reach weighs the product of
     *   their weights ({@code ["title^2", "ti*^3"]} gives {@code title} 6).</li>
     *   <li>A field the mapping does not have (and {@code _index}) adds no key.</li>
     * </ul>
     *
     * The builder already keeps one boost per name written twice (the last),
     * as stock's does.
     */
    private Map<String, Float> resolvedFields(MultiMatchQueryBuilder mm) {
        boolean byDefault = mm.fields().isEmpty();
        Map<String, Float> out = new LinkedHashMap<>();
        for (Map.Entry<String, Float> named : weighted(mm.fields()).entrySet()) {
            float weight = named.getValue() == null ? 1f : named.getValue();
            List<String> reached = isPattern(named.getKey()) ? matching(named.getKey(), byDefault) : List.of(named.getKey());
            Map<String, Float> one = new LinkedHashMap<>();
            for (String f : reached) {
                Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
                if (c == null) {
                    continue;
                }
                String field = fieldOfColumn(f, c);
                one.merge(reached.contains(field) ? field : f, weight, (a, b) -> a * b);
            }
            one.forEach((key, w) -> out.merge(key, w, (a, b) -> a * b));
        }
        return out;
    }

    /**
     * The field whose column {@code c}, read under the name {@code f}, is:
     * the column's own field when that name reads this same column (so an
     * alias gives its target), else {@code f} (a keyword multi-field such
     * as {@code title.keyword} is a field of its own).
     */
    private String fieldOfColumn(String f, Column c) {
        String own = keyOf(c.name());
        return c.equals(cols.get(own)) ? own : f;
    }

    /**
     * The columns the fields of {@code mm} search ({@link #resolvedFields}),
     * each once, with the weight stock gives its score, times the query's
     * boost. Stock scores each key's clause on its column and combines the
     * clauses as a dis_max with the query's tie_breaker ({@link #tieBreaker}):
     * the best plus tie_breaker times the others. Keys that read one column
     * (a field and its alias named apart) all score that column's BM25
     * times their weights, so their share of the dis_max is the column's
     * BM25 times the greatest weight plus tie_breaker times the rest:
     * exactly the weight given here, whatever the other columns score.
     */
    private List<Weighted> weightedColumns(MultiMatchQueryBuilder mm) {
        float tieBreaker = tieBreaker(mm);
        Map<String, Column> columns = new LinkedHashMap<>();
        Map<String, List<Float>> weights = new LinkedHashMap<>();
        for (Map.Entry<String, Float> key : resolvedFields(mm).entrySet()) {
            Column c = column(key.getKey());
            String id = c.name() + "|" + c.fts();
            columns.putIfAbsent(id, c);
            weights.computeIfAbsent(id, k -> new ArrayList<>()).add(key.getValue());
        }
        List<Weighted> out = new ArrayList<>();
        for (Map.Entry<String, Column> c : columns.entrySet()) {
            List<Float> each = weights.get(c.getKey());
            float best = Collections.max(each);
            float sum = 0;
            for (float w : each) {
                sum += w;
            }
            out.add(new Weighted(c.getValue(), (best + tieBreaker * (sum - best)) * mm.boost()));
        }
        return out;
    }

    /**
     * The text columns a field pattern ({@code ti*}, {@code *}) names, each
     * once: those whose field or alias it matches, as stock expands a
     * pattern to the mapped fields. The id column is no field of the
     * documents, and a field masked for the user is left out rather than
     * matched by its clear values. Empty when {@code field} is no pattern.
     */
    private List<String> textColumnsMatching(String field) {
        List<String> names = new ArrayList<>();
        if (!org.opensearch.common.regex.Regex.isSimpleMatchPattern(field)) {
            return names;
        }
        for (Map.Entry<String, Column> entry : cols.entrySet()) {
            Column c = entry.getValue();
            if (c.fts()
                && !c.name().equals(OSID)
                && (trusted || !c.masked())
                && !names.contains(c.name())
                && org.opensearch.common.regex.Regex.simpleMatch(field, fieldOf(entry.getKey()))) {
                names.add(c.name());
            }
        }
        return names;
    }

    /**
     * How stock ranks {@code qb} when it is one clause over one text column
     * and columns that read a value whole ({@link ValueRanking}), or null
     * when the plugin does not rank it that way. Stock combines the
     * clause's fields by the query's tie_breaker: a query string's (0
     * unless set), a multi_match's (its type's unless set: 0 for
     * best_fields and phrase, 1 for most_fields). Read here: tie_breaker 0
     * or 1, no boost on the query or its fields, and no option that changes
     * which words it reads (an analyzer, and on a query string
     * minimum_should_match; on a multi_match the count only narrows the hits,
     * and each one left scores as it would without it).
     */
    private ValueRanking valueRanking(QueryBuilder qb) {
        Float tieBreaker = null;
        if (qb instanceof QueryStringQueryBuilder qs) {
            if (qs.minimumShouldMatch() == null
                && BEST_FIELDS.matcher(qs.toString()).find()
                && qs.analyzer() == null
                && qs.boost() == 1f
                && (qs.defaultField() != null || unboosted(weighted(qs.fields())))) {
                tieBreaker = qs.tieBreaker() == null ? 0f : qs.tieBreaker();
            }
        } else if (qb instanceof MultiMatchQueryBuilder mm) {
            MultiMatchQueryBuilder.Type type = mm.type();
            if ((type == MultiMatchQueryBuilder.Type.BEST_FIELDS || type == MultiMatchQueryBuilder.Type.MOST_FIELDS || type == MultiMatchQueryBuilder.Type.PHRASE)
                && mm.analyzer() == null
                && mm.cutoffFrequency() == null
                && mm.boost() == 1f
                && unboosted(weighted(mm.fields()))) {
                tieBreaker = mm.tieBreaker() != null ? mm.tieBreaker() : type.tieBreaker();
            }
        }
        if (tieBreaker == null || (tieBreaker != 0f && tieBreaker != 1f)) {
            return null;
        }
        InfinoQueryTranslator alone = alone();
        String match;
        try {
            match = alone.predicate(qb, true);
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return null;
        }
        ValueRanking v = alone.onFields;
        // The query is that one clause, not one of several (each would score its own dis_max, summed).
        if (v == null || alone.principal != null || !v.match().equals(match)) {
            return null;
        }
        // A boolean field, or a keyword field with use_similarity, scores a match by BM25 in stock, not by 1.
        if (v.columns().stream().anyMatch(Column::scoresTermsByBm25)) {
            return null;
        }
        return new ValueRanking(v.text(), v.values(), v.columns(), v.match(), tieBreaker == 0f);
    }

    /** Whether every field of a query weighs 1 (no {@code field^boost}). */
    private static boolean unboosted(Map<String, Float> fields) {
        return fields.values().stream().allMatch(b -> b == 1f);
    }

    /** How a query string's JSON names its default type, best_fields: the builder has no getter for it. */
    private static final Pattern BEST_FIELDS = Pattern.compile("\"type\"\\s*:\\s*\"best_fields\"");

    /** As {@link #BEST_FIELDS}, the types under which stock reads a query string's unquoted words as a phrase. */
    private static final Pattern PHRASE_TYPE = Pattern.compile("\"type\"\\s*:\\s*\"phrase(_prefix)?\"");

    /**
     * The most BM25 searches (clauses times columns) a query string ranks
     * across before it is left unranked: the engine runs one search per
     * clause and column, so this bounds the work one query string asks for.
     */
    static final int MAX_ACROSS_SEARCHES = 64;

    /**
     * How stock ranks {@code qs} across its text columns ({@link Across}), or
     * null when the plugin does not rank it that way: it is on one column
     * (then it is the principal), or its form is outside what is read here.
     *
     * <p>Stock's parser (Lucene's, not splitting on whitespace) makes a
     * clause of each {@code field:word}, and one clause of each run of words
     * with no operator between them, on the default fields; a word before a
     * {@code field:} or an {@code OR} ends the run, and the word right after
     * an {@code OR} is a clause of its own, the run starting at the word
     * after it ({@code a OR b c d} is {@code a}, {@code b} and {@code c d}).
     * A field the mapping does not have adds nothing. Over several fields a
     * clause is a {@code dis_max} of each field's BM25 for its words
     * (best_fields, tie_breaker 0), and the clauses are summed. Read here:
     * plain words (one token each, no word twice in a run), {@code field:word}
     * on a text column and {@code OR}, under the default operator OR, every
     * mapped field a text column with boost 1, and no option that changes
     * the scoring.
     */
    private Across across(QueryStringQueryBuilder qs) {
        if (qs.defaultOperator() != Operator.OR
            || qs.minimumShouldMatch() != null
            || !BEST_FIELDS.matcher(qs.toString()).find()
            || (qs.tieBreaker() != null && qs.tieBreaker() != 0f)
            || qs.analyzer() != null
            || qs.boost() != 1f
            || qs.queryString() == null) {
            return null;
        }
        if (qs.defaultField() == null && !unboosted(weighted(qs.fields()))) {
            return null;
        }
        // The predicate the query string is; one that set a principal is ranked by it.
        InfinoQueryTranslator alone = alone();
        String match;
        try {
            match = alone.predicate(qs, true);
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return null;
        }
        if (match == null || alone.principal != null || ALL.equals(match) || NONE.equals(match)) {
            return null;
        }
        List<String> defaults = new ArrayList<>();
        try {
            // The fields its translation searched: a keyword field no clause matches in any row is no part of the dis_max.
            for (String f : alone.searched) {
                Column c = column(f);
                if (c == null && f.indexOf('*') < 0) {
                    continue; // stock's dis_max has no clause for a field the mapping does not have
                }
                if (c == null || !c.fts()) {
                    return null; // a pattern, or a column with no text index
                }
                if (!defaults.contains(c.name())) {
                    defaults.add(c.name());
                }
            }
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return null; // a field the table serves no column of, or one masked for the user
        }
        List<String> tokens = new ArrayList<>();
        for (String piece : QUERY_WHITESPACE.split(qs.queryString().trim())) {
            // A colon is a token of its own, with or without spaces around it.
            int start = 0;
            for (int i = 0; i < piece.length(); i++) {
                if (piece.charAt(i) == ':') {
                    if (i > start) {
                        tokens.add(piece.substring(start, i));
                    }
                    tokens.add(":");
                    start = i + 1;
                }
            }
            if (start < piece.length()) {
                tokens.add(piece.substring(start));
            }
        }
        List<List<TextClause>> clauses = new ArrayList<>();
        int searches = 0;
        boolean afterOr = true; // nothing may start or follow an OR but a clause
        for (int i = 0; i < tokens.size();) {
            String t = tokens.get(i);
            if ("OR".equals(t)) {
                if (afterOr) {
                    return null;
                }
                afterOr = true;
                i++;
                continue;
            }
            boolean single = afterOr && i > 0; // the token before this one is an OR
            afterOr = false;
            if (i + 1 < tokens.size() && ":".equals(tokens.get(i + 1))) {
                // field:word, one clause on that field's column.
                if (!fieldName(t) || i + 2 >= tokens.size() || !plainWord(tokens.get(i + 2))
                    || (i + 3 < tokens.size() && ":".equals(tokens.get(i + 3)))) {
                    return null;
                }
                Column c = column(t);
                if (c != null && (!c.fts() || (!trusted && c.masked()))) {
                    return null;
                }
                if (c != null) {
                    // A field the mapping does not have matches nothing and adds nothing.
                    clauses.add(List.of(new TextClause(c.name(), tokens.get(i + 2), "or")));
                    searches++;
                }
                i += 3;
                continue;
            }
            if (!plainWord(t)) {
                return null;
            }
            // A run: the words that follow while the word after each is no
            // field's colon or OR. The word right after an OR is alone.
            List<String> run = new ArrayList<>(List.of(t));
            int j = i + 1;
            while (!single && j < tokens.size() && plainWord(tokens.get(j))
                && (j + 1 >= tokens.size() || !(":".equals(tokens.get(j + 1)) || "OR".equals(tokens.get(j + 1))))) {
                run.add(tokens.get(j));
                j++;
            }
            if (run.stream().map(w -> w.toLowerCase(Locale.ROOT)).distinct().count() < run.size() || defaults.isEmpty()) {
                return null;
            }
            List<TextClause> perColumn = new ArrayList<>();
            for (String c : defaults) {
                perColumn.add(new TextClause(c, String.join(" ", run), "or"));
            }
            clauses.add(List.copyOf(perColumn));
            searches += perColumn.size();
            i = j;
        }
        if (afterOr || clauses.isEmpty() || searches < 2 || searches > MAX_ACROSS_SEARCHES) {
            // One search alone is a principal's ranking, which the translation would have set.
            return null;
        }
        return new Across(List.copyOf(clauses), match);
    }

    /**
     * A word both analyzers keep as one token and the query syntax reads as a
     * word: ASCII letters and digits only (the engine's segmenter splits some
     * other scripts where Lucene's does not), and no operator.
     */
    private static boolean plainWord(String w) {
        String lower = w.toLowerCase(Locale.ROOT);
        return !w.isEmpty()
            && w.length() <= 255
            && w.chars().allMatch(c -> (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'))
            && !lower.equals("and")
            && !lower.equals("or")
            && !lower.equals("not")
            && !lower.equals("to");
    }

    /** A field name as a query string names one: no pattern, no escape. */
    private static boolean fieldName(String f) {
        return !f.isEmpty() && f.codePoints().allMatch(c -> Character.isLetterOrDigit(c) || c == '.' || c == '_' || c == '-');
    }

    /**
     * A should clause of a bool every hit matches: it adds its score to the
     * hits it matches. Beside a must or filter clause it does not narrow the
     * hits, so it was never read as a predicate: one the table cannot read
     * (or that names a field masked for the user, whose values a score would
     * tell) is left unscored, and the query is served as before.
     */
    private boolean optional(QueryBuilder qb, List<Bonus> bonuses, List<TextClause> texts) {
        try {
            return scoreOptional(qb, bonuses, texts);
        } catch (IllegalArgumentException | OpenSearchSecurityException e) {
            return false;
        }
    }

    /** Scores a should clause; false when the table cannot score it as stock does. */
    private boolean scoreOptional(QueryBuilder qb, List<Bonus> bonuses, List<TextClause> texts) {
        Double w = constantScore(qb);
        if (w != null && w == 0) {
            // It adds 0 where it matches: no bonus to read. Every hit still
            // scores what the clause adds, so a bool whose one scoring clause
            // this is scores 0 (scoring), not 1.
            constantScored = true;
            return true;
        }
        if (w != null) {
            String p = predicate(qb, false);
            if (p == null) {
                return false;
            }
            if (!NONE.equals(p)) {
                bonuses.add(matchBonus(p, w, table, "infino_match" + bonuses.size()));
            }
            return true;
        }
        if (qb instanceof NestedQueryBuilder n) {
            if (entriesScoredApart(n.query())) {
                return false;
            }
            Bonus nb = nestedBonus(n);
            if (nb != null) {
                bonuses.add(nb);
            }
            return true;
        }
        TextClause t = textOnly(qb);
        if (t == null) {
            return false;
        }
        texts.add(t);
        return true;
    }

    /**
     * The score Lucene gives every document a clause matches, or null when it
     * scores documents apart: a terms, range, exists, ids or match_all query scores its
     * boost (a constant-score query in Lucene), as do a term, prefix,
     * wildcard or regexp query on a field other than a text one, and a match
     * or match_phrase on one, which is a term query there. A term, match or
     * match_phrase on a boolean field, or on a keyword field with
     * {@code use_similarity}, Lucene scores by BM25 instead: the same score
     * on every document it matches ({@link #bm25TermScore}) while each
     * document gives the field one value, and apart (null) once some give
     * several. A full-text query that weighs 0 ({@link #scoresZero}) scores
     * 0 on every document.
     */
    private Double constantScore(QueryBuilder qb) {
        if (scoresZero(qb)) {
            return 0.0;
        }
        if (qb instanceof TermsQueryBuilder
            || qb instanceof RangeQueryBuilder
            || qb instanceof ExistsQueryBuilder
            || qb instanceof IdsQueryBuilder
            || qb instanceof MatchAllQueryBuilder
            || qb instanceof BoolQueryBuilder b && !b.hasClauses()) {
            // A bool with no clause is a match_all in stock, which scores its boost.
            return (double) qb.boost();
        }
        String field = null;
        if (qb instanceof TermQueryBuilder t) {
            field = t.fieldName();
        } else if (qb instanceof MatchQueryBuilder m) {
            field = m.fieldName();
        } else if (qb instanceof MatchPhraseQueryBuilder mp) {
            field = mp.fieldName();
        } else if (qb instanceof PrefixQueryBuilder px) {
            field = px.fieldName();
        } else if (qb instanceof WildcardQueryBuilder w) {
            field = w.fieldName();
        } else if (qb instanceof RegexpQueryBuilder re) {
            field = re.fieldName();
        }
        if (field == null) {
            return null;
        }
        Column c = resolve(field);
        if (c != null && c.fts()) {
            return null;
        }
        if (c != null && c.scoresTermsByBm25() && isTermQuery(qb)) {
            return c.isList() || listOf(cols, c) != null ? null : bm25TermScore(qb, c);
        }
        return (double) qb.boost();
    }

    /** Whether Lucene reads {@code qb} on a field other than a text one as one term query. */
    private static boolean isTermQuery(QueryBuilder qb) {
        return qb instanceof TermQueryBuilder || qb instanceof MatchQueryBuilder || qb instanceof MatchPhraseQueryBuilder;
    }

    /** BM25's {@code k1} and {@code b}, Lucene's defaults, which an index keeps unless its similarity says otherwise. */
    private static final float BM25_K1 = 1.2f;
    private static final float BM25_B = 0.75f;

    /**
     * What Lucene's BM25 gives each document a term on {@code c} matches,
     * when every document gives the field one value. The field has no
     * norms, so every document's length is 1, as is the average, and the
     * score is {@code boost * idf * 1 / (1 + k1)}, with
     * {@code idf = ln(1 + (N - n + 0.5) / (n + 0.5))}: {@code N} the documents
     * holding the field, {@code n} those the term matches. Both are counted
     * over the whole table, as Lucene reads them from the shard's index
     * whatever a document-level rule hides. Computed in floats, as Lucene does.
     */
    private Double bm25TermScore(QueryBuilder qb, Column c) {
        Double known = termScores.get(qb);
        if (known != null) {
            return known;
        }
        String p = predicate(qb, false);
        if (p == null) {
            return null;
        }
        double score = qb.boost();
        if (!NONE.equals(p)) {
            List<Map<String, Object>> counted = rows.apply(
                "SELECT COUNT(" + quoteIdent(c.name()) + ") AS infino_docs, SUM(CASE WHEN " + p + " THEN 1 ELSE 0 END) AS infino_hits FROM "
                    + quoteIdent(table)
            );
            long docs = counted.isEmpty() ? 0 : asLong(counted.get(0).get("infino_docs"));
            long hits = counted.isEmpty() ? 0 : asLong(counted.get(0).get("infino_hits"));
            if (hits > 0) {
                float idf = (float) Math.log(1 + (docs - hits + 0.5D) / (hits + 0.5D));
                float weight = qb.boost() * idf;
                float normInverse = 1f / (BM25_K1 * ((1 - BM25_B) + BM25_B));
                score = weight - weight / (1f + normInverse);
            }
        }
        termScores.put(qb, score);
        return score;
    }

    private static long asLong(Object v) {
        return v instanceof Number n ? n.longValue() : 0;
    }

    /**
     * Whether the entries of a nested query score apart, as the table cannot
     * score them: a term on a boolean field or a keyword field with
     * {@code use_similarity} in a scoring place (a must or should clause, at
     * any depth), which Lucene scores by BM25 over the nested documents.
     */
    private boolean entriesScoredApart(QueryBuilder qb) {
        if (qb instanceof BoolQueryBuilder b) {
            for (QueryBuilder c : b.must()) {
                if (entriesScoredApart(c)) {
                    return true;
                }
            }
            for (QueryBuilder c : b.should()) {
                if (entriesScoredApart(c)) {
                    return true;
                }
            }
            return false;
        }
        if (qb instanceof NestedQueryBuilder n) {
            return entriesScoredApart(n.query());
        }
        String field = qb instanceof TermQueryBuilder t ? t.fieldName()
            : qb instanceof MatchQueryBuilder m ? m.fieldName()
            : qb instanceof MatchPhraseQueryBuilder mp ? mp.fieldName()
            : null;
        Column c = field == null ? null : resolve(field);
        return c != null && c.scoresTermsByBm25();
    }

    /**
     * The text clause {@code qb} is when it is one alone (a match, a
     * match_phrase or a fuzzy query on a text field), as it would rank: null for any other clause.
     */
    private TextClause textOnly(QueryBuilder qb) {
        if (!(qb instanceof MatchQueryBuilder || qb instanceof MatchPhraseQueryBuilder || qb instanceof FuzzyQueryBuilder)) {
            return null;
        }
        InfinoQueryTranslator alone = alone();
        String p = alone.predicate(qb, true);
        return ALL.equals(p) ? alone.principal : null;
    }

    /**
     * What a nested clause adds to the documents it matches: their entries'
     * scores read by its score_mode ({@link #nestedScores}), by id. Null when
     * it matches none, or scores them all 0.
     */
    private Bonus nestedBonus(NestedQueryBuilder n) {
        Map<String, Double> scores = nestedScores(n);
        Map<Double, List<String>> byScore = new java.util.TreeMap<>();
        for (Map.Entry<String, Double> e : scores.entrySet()) {
            if (e.getValue() != 0) {
                byScore.computeIfAbsent(e.getValue(), k -> new ArrayList<>()).add(literal(e.getKey()));
            }
        }
        if (byScore.isEmpty()) {
            return null;
        }
        StringBuilder expr = new StringBuilder("CASE");
        for (Map.Entry<Double, List<String>> e : byScore.entrySet()) {
            expr.append(" WHEN ").append(OSID).append(" IN (").append(String.join(", ", e.getValue())).append(") THEN ").append(scoreLiteral(e.getKey()));
        }
        expr.append(" ELSE 0.0 END");
        return new Bonus(expr.toString(), List.copyOf(byScore.keySet()));
    }

    /**
     * The bonus {@code w} where {@code predicate} matches a hit. A predicate
     * the engine applies above a ranked search ({@link #joinsAfterRanking}:
     * a subquery by id, such as a list field's values, it plans only in a
     * filter) is read in one over {@code table} and joined to the hits by
     * id, as {@code alias}.
     */
    static Bonus matchBonus(String predicate, double w, String table, String alias) {
        if (joinsAfterRanking(predicate)) {
            String join = " LEFT JOIN (SELECT " + OSID + " AS infino_hit FROM " + quoteIdent(table) + " WHERE " + predicate + ") AS " + alias + " ON " + OSID
                + " = " + alias + ".infino_hit";
            return new Bonus("CASE WHEN " + alias + ".infino_hit IS NOT NULL THEN " + scoreLiteral(w) + " ELSE 0.0 END", List.of(w), join);
        }
        return new Bonus("CASE WHEN " + predicate + " THEN " + scoreLiteral(w) + " ELSE 0.0 END", List.of(w));
    }

    /** A score as a SQL number: plain digits, never an exponent. */
    static String scoreLiteral(double v) {
        return BigDecimal.valueOf(v).toPlainString();
    }

    /**
     * A query as a predicate alone, never as a FROM source: for a filter
     * inside an aggregation, where text clauses become subqueries over the
     * table's token index. Null when not answerable.
     */
    static String predicate(QueryBuilder qb, Map<String, Column> cols, String table, long nowMillis) {
        InfinoQueryTranslator t = new InfinoQueryTranslator(cols, table, nowMillis, false);
        return t.predicate(qb, false);
    }

    /**
     * A knn query's filter as the predicate the engine narrows its vector
     * search with (the k nearest among the rows it keeps): as
     * {@link #predicate}, over column values only. A full-text clause would
     * be a subquery over the token index, which the engine does not push
     * into the vector search, so one is refused with the clause named.
     * Null when not answerable.
     */
    static String vectorFilter(QueryBuilder qb, Map<String, Column> cols, String table, long nowMillis) {
        InfinoQueryTranslator t = new InfinoQueryTranslator(cols, table, nowMillis, false, true);
        return t.predicate(qb, false);
    }

    /** A security plugin rule as a predicate: as {@link #predicate}, with a terms lookup read from its table. */
    static String rulePredicate(QueryBuilder qb, Map<String, Column> cols, String table, long nowMillis) {
        InfinoQueryTranslator t = new InfinoQueryTranslator(cols, table, nowMillis, true);
        return t.predicate(qb, false);
    }

    /**
     * A security plugin rule as a predicate a vector search narrows by: as
     * {@link #rulePredicate}, comparing column values only, as
     * {@link #vectorFilter} does, so the engine applies it inside the search.
     * A text match in it is refused, as in a knn filter.
     */
    static String vectorRulePredicate(QueryBuilder qb, Map<String, Column> cols, String table, long nowMillis) {
        InfinoQueryTranslator t = new InfinoQueryTranslator(cols, table, nowMillis, true, true);
        return t.predicate(qb, false);
    }

    /** Epoch milliseconds of a date, epoch number or date-math expression, or null when it is not a date. */
    static Long dateMathMillis(String text, String format, boolean roundUp, ZoneId zone, long nowMillis) {
        DateMathParser parser = DateFormatter.forPattern(format == null ? DEFAULT_DATE_FORMAT : format).toDateMathParser();
        try {
            return parser.parse(text, InfinoClock.of(nowMillis), roundUp, zone).toEpochMilli();
        } catch (RuntimeException e) {
            return null;
        }
    }

    // ---- columns ----

    /**
     * The column a query compares the values of, as {@link #resolve} finds
     * it. A masked field's column holds its clear values, so a user's query
     * comparing them (a term, a range, a pattern, a text match) would tell
     * the user what the mask hides: refused, as a sort on it is. A security
     * rule or an alias filter, which the user did not write, compares them.
     */
    Column column(String field) {
        if (InfinoIndexField.NAME.equals(field)) {
            // The field has no column: read as one, it would be unmapped and match nothing.
            throw new IllegalArgumentException(
                "[infino] this query on [" + field + "] is not served; term, terms, prefix, wildcard, match, match_phrase and exists are"
            );
        }
        refuseColumnless(field);
        Column c = resolve(field);
        if (c != null && c.masked() && !trusted) {
            throw InfinoAccess.refused("a query on [" + field + "], a field masked for this user, is not served");
        }
        return c;
    }

    /**
     * The column a query names, resolving {@code name.keyword} to the string
     * column {@code name}. A field's list column ({@link #LIST_SUFFIX}) is no
     * field of its own: a query naming one names an unmapped field. A
     * {@code name.keyword} over a text field is that field's whole value, as
     * a keyword subfield holds it: compared exactly, never through the text
     * field's terms ({@code term dept.keyword: Sales} matches "Sales", not
     * "Pre-Sales Ops").
     */
    Column resolve(String field) {
        if (field == null || field.endsWith(LIST_SUFFIX)) {
            return null;
        }
        Column c = cols.get(field);
        if (c == null && field.endsWith(KEYWORD_SUFFIX)) {
            Column base = cols.get(field.substring(0, field.length() - KEYWORD_SUFFIX.length()));
            if (base != null && base.isString()) {
                return base.exact();
            }
        }
        return c;
    }

    /**
     * The field a column holds: its own name, a list column's field ({@link #LIST_SUFFIX}), or the field named like
     * a reserved column ({@link #OWN_COLUMN_PREFIX}).
     */
    static String fieldOf(String column) {
        String field = column.endsWith(LIST_SUFFIX) ? column.substring(0, column.length() - LIST_SUFFIX.length()) : column;
        return field.startsWith(OWN_COLUMN_PREFIX) ? field.substring(OWN_COLUMN_PREFIX.length()) : field;
    }

    /** The name a column is looked up by: its field's, except a list column's, which is its own. */
    static String keyOf(String column) {
        return column.endsWith(LIST_SUFFIX) ? column : fieldOf(column);
    }

    /** The list column holding a field's values for the documents that give it several; null when no document has. */
    static Column listOf(Map<String, Column> cols, Column c) {
        return c.isList() ? null : cols.get(c.name() + LIST_SUFFIX);
    }

    /**
     * One value of field {@code c} for each document: its own value, or for a
     * document that gave the field several, which its list column
     * {@code values} holds (the field's own column when that is the list) with
     * its own column null, the least of them, or the greatest when
     * {@code greatest}. Values compare as doc values sort them: numbers and
     * dates by value, keywords by their UTF-8 bytes.
     */
    static String oneValue(Column c, Column values, boolean greatest) {
        String pick = (greatest ? "array_max(" : "array_min(") + quoteIdent(values.name()) + ")";
        return c.isList() ? pick : "CASE WHEN " + quoteIdent(values.name()) + " IS NULL THEN " + quoteIdent(c.name()) + " ELSE " + pick + " END";
    }

    /**
     * The rows where any value of a field passes {@code test}, a predicate
     * over a column expression of the field's own type: a document's own
     * value, or, where it gave the field several, any of the values its list
     * column holds, through a subquery over the list's values by id. Null
     * when {@code test} is (a value with no literal), and for a list in a
     * vector search's filter, which compares column values only.
     */
    private String anyValue(Column c, Function<String, String> test) {
        Column values = c.isList() ? c : listOf(cols, c);
        if (values == null) {
            return test.apply(quoteIdent(c.name()));
        }
        if (columnValuesOnly) {
            return null;
        }
        return anyValue(table, c.isList() ? null : quoteIdent(c.name()), quoteIdent(values.name()), test);
    }

    /**
     * {@link #anyValue(Column, Function)} over named columns: {@code own} the
     * field's own column (null when the field is its list), {@code list} its
     * list column, both quoted, in {@code table}. Null when {@code test} is.
     */
    static String anyValue(String table, String own, String list, Function<String, String> test) {
        String mine = own == null ? null : test.apply(own);
        String read = LIST_SOURCE + "." + list;
        String any = listValues(quoteIdent(table) + " " + LIST_SOURCE + " WHERE " + read + " IS NOT NULL", read, test);
        if (any == null || (own != null && mine == null)) {
            return null;
        }
        return own == null ? any : "((" + list + " IS NULL AND " + mine + ") OR " + any + ")";
    }

    /**
     * {@link #anyValue(String, String, String, Function)} over {@code read},
     * an expression of a row's own columns that is a list (a script's
     * values), read from the rows of {@code from} that {@code where} keeps
     * and from no other: the expression is evaluated on those rows only, as
     * stock runs a script on the documents the query matches, so one that
     * fails on a document the query leaves out fails nothing.
     */
    static String anyDerivedValue(String from, String where, String read, Function<String, String> test) {
        return listValues("(SELECT * FROM " + from + " WHERE " + where + ") " + LIST_SOURCE, read, test);
    }

    /**
     * The rows any value of {@code read}, a list over the rows of
     * {@code source} (a relation read as {@code list_source}, with any
     * condition on its rows), passes {@code test}: a subquery over the
     * list's values by id. Null when {@code test} is.
     */
    private static String listValues(String source, String read, Function<String, String> test) {
        String each = test.apply(LIST_ROWS + "." + LIST_VALUE);
        if (each == null) {
            return null;
        }
        return OSID + ID_SUBQUERY + LIST_ROWS + "." + LIST_ID + " FROM (SELECT " + LIST_SOURCE + "." + OSID + " AS " + LIST_ID + ", unnest(" + read + ") AS "
            + LIST_VALUE + " FROM " + source + ") " + LIST_ROWS + " WHERE " + each + ")";
    }

    /**
     * The rows where a field has a value. A field that is an object holds
     * its values in the columns under it, so it exists where any of them
     * holds one, as Lucene expands {@code exists} on an object over its
     * sub-fields; a pattern ({@code *}) names every column it matches. The
     * reserved columns are never a document's field. A field with a column
     * of its own exists where a column under it holds a value too: a table
     * written before a {@code geo_point} was kept whole holds the points
     * given as objects in {@code loc.lat} and {@code loc.lon}.
     */
    private String exists(String field) {
        String meta = metadataExists(field);
        if (meta != null) {
            return meta;
        }
        InfinoRangeField ranges = rangeField(field);
        if (ranges != null) {
            return ranges.exists();
        }
        // Whether a field has a value tells nothing of a masked one's: its hash is shown.
        Column c = resolve(field);
        List<String> present = new ArrayList<>();
        if (c != null) {
            present.add(quoteIdent(c.name()) + " IS NOT NULL");
            Column values = listOf(cols, c);
            if (values != null) {
                present.add(quoteIdent(values.name()) + " IS NOT NULL");
            }
        } else {
            refuseColumnless(field);
        }
        String under = field + ".";
        // OpenSearch's own field-pattern matcher, named in full: this class's Regex is a query node.
        boolean pattern = c == null && org.opensearch.common.regex.Regex.isSimpleMatchPattern(field);
        for (Column sub : pattern || InfinoNative.holdsUnder(cols, field) ? cols.values() : List.<Column>of()) {
            String name = sub.name();
            if (name.equals(OSID) || name.equals(SOURCE) || name.equals(SEQ) || name.equals(VER) || name.equals(IGNORED)) {
                continue;
            }
            String held = fieldOf(name);
            if (held.startsWith(under) || (pattern && org.opensearch.common.regex.Regex.simpleMatch(field, held))) {
                present.add(quoteIdent(name) + " IS NOT NULL");
            }
        }
        if (present.isEmpty()) {
            return NONE;
        }
        return c != null && present.size() == 1 ? present.get(0) : "(" + String.join(" OR ", present) + ")";
    }

    /**
     * The rows an exists on a metadata field matches, as stock's: every
     * document has an {@code _id}, {@code _index}, {@code _seq_no} and
     * {@code _version}; {@code _routing} is the documents written with a
     * routing value, which only a shard-mode table keeps; {@code _ignored}
     * is the documents with a field the mapper ignored. {@code _source}
     * cannot be searched, and stock says so. Null for any other field.
     */
    private String metadataExists(String field) {
        switch (field) {
            case "_id", "_index", "_seq_no", "_version" -> {
                return ALL;
            }
            case "_routing" -> {
                if (cols.get(ROUTING) == null) {
                    throw new IllegalArgumentException("[infino] exists on [_routing] is not served: the table keeps no routing values");
                }
                return quoteIdent(ROUTING) + " IS NOT NULL";
            }
            case IGNORED_FIELD -> {
                return ignoredColumn(cols) == null ? NONE : quoteIdent(IGNORED) + " IS NOT NULL";
            }
            case "_source" -> throw new QueryShardException((Index) null, "The _source field is not searchable", (Throwable) null);
            default -> {
                return null;
            }
        }
    }

    /**
     * The rows a clause on the {@code _index} metadata field matches, as
     * stock's: the field has one value over the table, its index's name
     * ({@link InfinoIndexField}), so a term, terms, prefix or wildcard
     * matches every row or none. A match or match_phrase reads the field
     * as a keyword reads it, as one term. Null for a clause on another
     * field; any other clause on the field is refused by {@link #column}.
     */
    private String indexField(QueryBuilder qb) {
        if (qb instanceof TermQueryBuilder t && InfinoIndexField.NAME.equals(t.fieldName())) {
            return indexMatches(t.value(), t.caseInsensitive());
        }
        if (qb instanceof TermsQueryBuilder ts && InfinoIndexField.NAME.equals(ts.fieldName())) {
            for (Object value : termsOf(ts)) {
                if (onIndex(String.valueOf(value), false)) {
                    return ALL;
                }
            }
            return NONE;
        }
        if (qb instanceof PrefixQueryBuilder p && InfinoIndexField.NAME.equals(p.fieldName())) {
            return indexMatches(p.value() + "*", p.caseInsensitive());
        }
        if (qb instanceof WildcardQueryBuilder w && InfinoIndexField.NAME.equals(w.fieldName())) {
            return indexMatches(w.value(), w.caseInsensitive());
        }
        if (qb instanceof MatchQueryBuilder m && InfinoIndexField.NAME.equals(m.fieldName())) {
            unfuzzy("match", m.fieldName(), m.fuzziness());
            return indexMatches(m.value(), false);
        }
        if (qb instanceof MatchPhraseQueryBuilder mp && InfinoIndexField.NAME.equals(mp.fieldName())) {
            return indexMatches(mp.value(), false);
        }
        return null;
    }

    /** Every row when {@code value} on {@code _index} matches the table's index ({@link InfinoIndexField#matches}), else none. */
    private String indexMatches(Object value, boolean caseInsensitive) {
        return onIndex(String.valueOf(value), caseInsensitive) ? ALL : NONE;
    }

    /** {@link InfinoIndexField#matches} for this table, each value resolved against the cluster's indices once. */
    private boolean onIndex(String value, boolean caseInsensitive) {
        return indexMatched.computeIfAbsent((caseInsensitive ? "i:" : "s:") + value, k -> InfinoIndexField.matches(table, value, caseInsensitive));
    }

    /** The values a terms query names: its own, or a terms lookup's, which only a trusted query (a security rule) reads. */
    private List<Object> termsOf(TermsQueryBuilder ts) {
        refuseBitmap(ts);
        if (ts.termsLookup() == null) {
            return ts.values();
        }
        if (!trusted) {
            throw new IllegalArgumentException("[infino] a terms lookup into [" + ts.termsLookup().index() + "] is not served by the table");
        }
        return InfinoTermsLookup.values(ts.termsLookup());
    }

    /**
     * Refuses a query on a field the index maps but the table keeps no
     * column of (a multi-field of another type or with a normalizer), or
     * whose values the mapping normalizes: answered over the raw values or
     * as unmapped, it would be a wrong answer.
     */
    private void refuseColumnless(String field) {
        String why = InfinoNative.unservedField(table, field);
        if (why != null) {
            throw new IllegalArgumentException("[infino] a query on [" + field + "], " + why + ", is not served");
        }
    }

    /**
     * Whether a predicate holds a subquery by id (a text clause on a column
     * other than the ranked one, or a field's list values) or a text_match
     * on such a column: one the engine applies above a ranked search, so the
     * rows it removes go after the ranking. A string literal that happens to
     * hold the same text only costs that search a wider candidate window.
     * The summed search of several text clauses ({@link Across}) takes a
     * text_match into the rows it ranks; only {@link #joinsById} falls after it.
     */
    static boolean joinsAfterRanking(String predicate) {
        return joinsById(predicate) || predicate.contains(TEXT_PREDICATE);
    }

    /**
     * Whether a predicate holds a subquery by id (a text clause the token
     * index answers, or a field's list values), which the engine plans as a
     * join that reads the whole table before it returns a row, and joins to
     * the rows above any search it ranks. A string literal that happens to
     * hold the same text only costs a page an order by row id.
     */
    static boolean joinsById(String predicate) {
        return predicate.contains(ID_SUBQUERY);
    }

    static String quoteIdent(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    static String literal(String s) {
        return "'" + s.replace("'", "''") + "'";
    }

    // ---- predicates ----

    /**
     * SQL boolean expression for a builder, or null if not translatable.
     * {@code positive} is true where a full-text clause may become the FROM
     * source: at the root and down must / filter chains, never under should
     * or must_not. A full-text clause that weighs 0 ({@link #scoresZero}) is
     * read as a filter clause is: it scores nothing, so it ranks nothing.
     */
    private String predicate(QueryBuilder qb, boolean positive) {
        if (scoresZero(qb)) {
            filtering++;
            try {
                return translatePredicate(qb, positive);
            } finally {
                filtering--;
            }
        }
        return translatePredicate(qb, positive);
    }

    /** {@link #predicate}, the clause's weight aside. */
    private String translatePredicate(QueryBuilder qb, boolean positive) {
        if (qb == null || qb instanceof MatchAllQueryBuilder) {
            return ALL;
        }
        if (qb instanceof MatchNoneQueryBuilder) {
            return NONE;
        }
        String onIndex = indexField(qb);
        if (onIndex != null) {
            return onIndex;
        }
        if (qb instanceof TermQueryBuilder t) {
            InfinoRangeField ranges = rangeField(t.fieldName());
            if (ranges != null) {
                return ranges.term(t.value(), nowMillis, columnValuesOnly);
            }
            // A term on a text column is one indexed term, as in Lucene; on an exact column the value.
            Column c = column(t.fieldName());
            if (c != null && c.fts() && pattern(c) && t.value() != null) {
                // The field's terms are its analyzer's lowercase tokens (InfinoPatternAnalyzer): no other value is one of them.
                String value = String.valueOf(t.value());
                if (!split(c).token(t.caseInsensitive() ? value.toLowerCase(Locale.ROOT) : value)) {
                    return NONE;
                }
            } else if (c != null && c.fts() && t.value() != null && standardText(c) && !standardTerm(String.valueOf(t.value()), t.caseInsensitive())) {
                // Stock looks the value up as one term, unanalyzed: web-03 or Web is no term of the field.
                return NONE;
            }
            if (c != null && c.fts()) {
                String terms = plainTerms(String.valueOf(t.value()));
                return terms.isEmpty() ? NONE : textClause(c.name(), terms, "and", false);
            }
            if (t.caseInsensitive() && c != null && t.value() != null) {
                String lit = literal(String.valueOf(t.value()));
                return anyValue(caseless(c, "term"), v -> "lower(" + v + ") = lower(" + lit + ")");
            }
            return equality(t.fieldName(), t.value());
        }
        if (qb instanceof TermsQueryBuilder ts) {
            List<Object> values = termsOf(ts);
            Column tc = patternField(ts.fieldName()) ? column(ts.fieldName()) : null;
            if (pattern(tc)) {
                // Each value is one term of the field, as in Lucene: those that are one of its tokens, under OR.
                List<String> tokens = new ArrayList<>();
                for (Object v : values) {
                    if (v != null && split(tc).token(String.valueOf(v))) {
                        tokens.add(String.valueOf(v));
                    }
                }
                return tokens.isEmpty() ? NONE : textClause(tc.name(), String.join(" ", tokens), "or", false);
            }
            InfinoRangeField ranges = rangeField(ts.fieldName());
            if (ranges != null) {
                return rangesHolding(ranges, values);
            }
            Column text = column(ts.fieldName());
            if (text != null && text.fts() && standardText(text)) {
                // On a text column too each value is one term: those the standard analyzer keeps whole, under OR.
                List<String> terms = new ArrayList<>();
                for (Object v : values) {
                    if (v != null && standardTerm(String.valueOf(v), false)) {
                        terms.add(String.valueOf(v));
                    }
                }
                return terms.isEmpty() ? NONE : textClause(text.name(), String.join(" ", terms), "or", false);
            }
            return inList(ts.fieldName(), values);
        }
        if (qb instanceof RangeQueryBuilder r) {
            return range(r);
        }
        if (qb instanceof ExistsQueryBuilder e) {
            return exists(e.fieldName());
        }
        if (qb instanceof PrefixQueryBuilder p) {
            // On a text column a prefix is a term's prefix; on an exact column the value's.
            Column c = column(p.fieldName());
            if (pattern(c)) {
                return patternTerm(c, split(c), p.value(), false, p.caseInsensitive());
            }
            if (c != null && c.fts()) {
                // A prefix is literal: its * and ? are characters, which no word holds.
                Wildcard literal = new Wildcard(p.fieldName(), InfinoLuceneQuery.escapeWildcard(p.value()), true);
                return inNoWord(literal)
                    ? NONE
                    : unanalyzedWordPattern(c, p.value(), literal.pattern() + "*", p.caseInsensitive());
            }
            if (p.caseInsensitive() && c != null) {
                return caselessLike(caseless(c, "prefix"), escapeLike(p.value()) + "%");
            }
            return like(p.fieldName(), escapeLike(p.value()) + "%");
        }
        if (qb instanceof WildcardQueryBuilder w) {
            Column c = column(w.fieldName());
            if (pattern(c)) {
                return patternTerm(c, split(c), w.value(), true, w.caseInsensitive());
            }
            if (c != null && c.fts()) {
                Wildcard dsl = new Wildcard(w.fieldName(), w.value(), true);
                return inNoWord(dsl)
                    ? NONE
                    : unanalyzedWordPattern(c, w.value(), w.value(), w.caseInsensitive());
            }
            // A backslash escapes the character after it, as Lucene's wildcard reads it.
            String pattern = escapedWildcardToLike(w.value());
            if (w.caseInsensitive() && c != null) {
                return caselessLike(caseless(c, "wildcard"), pattern);
            }
            return like(w.fieldName(), pattern);
        }
        if (qb instanceof RegexpQueryBuilder re) {
            Column c = column(re.fieldName());
            if (c == null || !c.element().isString()) {
                return c == null ? NONE : null;
            }
            if (pattern(c)) {
                return patternRegexp(c, split(c), re.value(), re.caseInsensitive(), re.flags());
            }
            if (c.fts()) {
                return wordRegexp(c, re.value(), re.caseInsensitive(), re.flags());
            }
            // A Lucene regexp is anchored to the whole value.
            String anchored = literal("^(?:" + re.value() + ")$");
            String flags = re.caseInsensitive() ? ", 'i'" : "";
            return anyValue(c, v -> "regexp_like(" + v + ", " + anchored + flags + ")");
        }
        if (qb instanceof IdsQueryBuilder ids) {
            if (ids.ids().isEmpty()) {
                return NONE;
            }
            List<String> lits = new ArrayList<>();
            for (String id : ids.ids()) {
                lits.add(literal(id));
            }
            return OSID + " IN (" + String.join(", ", lits) + ")";
        }
        if (qb instanceof MatchQueryBuilder m) {
            refuseOwnAnalyzer(m.fieldName(), m.analyzer());
            String value = String.valueOf(m.value());
            String atLeast = wordsAtLeast(List.of(m.fieldName()), value, m.operator(), m.minimumShouldMatch(), m.analyzer());
            Operator op = m.operator();
            if (EVERY_WORD.equals(atLeast)) {
                op = Operator.AND;
                atLeast = null;
            }
            String fuzzy = fuzzyOnFields(
                List.of(m.fieldName()),
                value,
                m.fuzziness(),
                op,
                m.lenient(),
                new FuzzyOptions(m.prefixLength(), m.maxExpansions(), m.fuzzyTranspositions(), m.fuzzyRewrite()),
                "match on [" + m.fieldName() + "]",
                "",
                positive
            );
            if (fuzzy != null) {
                return fuzzyWordsAtLeast(fuzzy, atLeast, m.minimumShouldMatch());
            }
            return withWordsAtLeast(text(m.fieldName(), value, op, positive), atLeast);
        }
        if (qb instanceof FuzzyQueryBuilder fz) {
            return fuzzy(fz, positive);
        }
        if (qb instanceof MatchPhraseQueryBuilder mp) {
            refuseOwnAnalyzer(mp.fieldName(), mp.analyzer());
            // A quoted query is a phrase to the engine: the terms adjacent and in order, or within the slop.
            return text(mp.fieldName(), String.valueOf(mp.value()), Operator.AND, positive, true, mp.slop());
        }
        if (qb instanceof MatchPhrasePrefixQueryBuilder mpp) {
            return phrasePrefix(mpp);
        }
        if (qb instanceof MultiMatchQueryBuilder mm) {
            if (mm.type() == MultiMatchQueryBuilder.Type.BOOL_PREFIX || mm.type() == MultiMatchQueryBuilder.Type.PHRASE_PREFIX) {
                // Their last term is a prefix, which the table's text match does not read; as
                // match_bool_prefix and match_phrase_prefix, they are refused, not answered as a match.
                throw new IllegalArgumentException(
                    "[infino] multi_match of type [" + mm.type().parseField().getPreferredName() + "] is not served"
                );
            }
            if (mm.fuzziness() != null
                && (mm.type() == MultiMatchQueryBuilder.Type.PHRASE || mm.type() == MultiMatchQueryBuilder.Type.CROSS_FIELDS)) {
                // Stock refuses the pair when it parses the query, with this message.
                throw new IllegalArgumentException("Fuzziness not allowed for type [" + mm.type().parseField().getPreferredName() + "]");
            }
            if (mm.type() == MultiMatchQueryBuilder.Type.CROSS_FIELDS && mm.operator() == Operator.AND && textColumns(mm) >= 2) {
                // Stock needs each word in some field; each field matching all of them keeps fewer rows.
                throw crossFieldsRefused(mm);
            }
            if (mm.type() == MultiMatchQueryBuilder.Type.CROSS_FIELDS
                && mm.minimumShouldMatch() != null
                && textColumns(mm) >= 2
                && countNarrows(
                    searchedFields(mm.fields().isEmpty() ? defaultFields() : new ArrayList<>(mm.fields().keySet()), mm.fields().isEmpty()),
                    String.valueOf(mm.value()),
                    mm.operator(),
                    mm.minimumShouldMatch(),
                    mm.analyzer()
                )) {
                // Stock counts each word once across the fields; the count here is per field.
                throw new IllegalArgumentException(
                    "[infino] multi_match of type [cross_fields] with minimum_should_match over several text fields is not served"
                );
            }
            boolean asPhrase = mm.type() == MultiMatchQueryBuilder.Type.PHRASE;
            // No fields: the index's default ones (index.query.default_field), as stock reads it.
            List<String> named = mm.fields().isEmpty() ? defaultFields() : new ArrayList<>(mm.fields().keySet());
            List<String> searched = searchedFields(named, mm.fields().isEmpty());
            for (String f : searched) {
                // Stock reads every field's words with the query's analyzer, a pattern one named by a wildcard too.
                refuseOwnAnalyzer(f, mm.analyzer());
            }
            boolean was = lenient;
            lenient = lenient(LENIENT_SET.matcher(mm.toString()).find() ? mm.lenient() : null, named, false);
            try {
                String value = String.valueOf(mm.value());
                // A phrase is one clause to stock, so minimum_should_match has nothing to count.
                String atLeast = asPhrase ? null : wordsAtLeast(searched, value, mm.operator(), mm.minimumShouldMatch(), mm.analyzer());
                Operator op = mm.operator();
                if (EVERY_WORD.equals(atLeast)) {
                    op = Operator.AND;
                    atLeast = null;
                }
                String fuzzy = fuzzyOnFields(
                    searched,
                    value,
                    mm.fuzziness(),
                    op,
                    lenient,
                    new FuzzyOptions(mm.prefixLength(), mm.maxExpansions(), mm.fuzzyTranspositions(), mm.fuzzyRewrite()),
                    "multi_match on [" + String.join(", ", searched) + "]",
                    "",
                    positive
                );
                if (fuzzy != null) {
                    return fuzzyWordsAtLeast(fuzzy, atLeast, mm.minimumShouldMatch());
                }
                String matched = withWordsAtLeast(textOnFields(searched, value, op, positive, asPhrase, asPhrase ? mm.slop() : 0, true, false), atLeast);
                if (onFields != null && atLeast != null) {
                    // The count only narrows the hits: each one left scores as it would without it.
                    onFields = new ValueRanking(onFields.text(), onFields.values(), onFields.columns(), matched, onFields.best());
                }
                return matched;
            } finally {
                lenient = was;
            }
        }
        if (qb instanceof QueryStringQueryBuilder qs) {
            if (!qs.fields().isEmpty() && qs.defaultField() != null) {
                // Stock refuses the pair, with this message.
                throw new IllegalArgumentException("cannot use [fields] parameter in conjunction with [default_field]");
            }
            if (qs.phraseSlop() > 0 && PHRASE_TYPE.matcher(qs.toString()).find()) {
                // Under these types stock reads words outside quotes as phrases too, within phrase_slop; the table reads them as words.
                throw new IllegalArgumentException("[infino] query_string with phrase_slop [" + qs.phraseSlop() + "] and type phrase or phrase_prefix is not served");
            }
            return queryString(
                qs.queryString(),
                qs.defaultField(),
                new ArrayList<>(qs.fields().keySet()),
                qs.defaultOperator(),
                qs.minimumShouldMatch(),
                false,
                qs.lenient(),
                positive,
                qs.timeZone(),
                new QueryAnalysis(
                    qs.analyzer(),
                    qs.quoteAnalyzer(),
                    qs.analyzeWildcard() != null && qs.analyzeWildcard(),
                    qs.fuzziness() == null ? Fuzziness.AUTO : qs.fuzziness(),
                    qs.phraseSlop(),
                    new FuzzyOptions(qs.fuzzyPrefixLength(), qs.fuzzyMaxExpansions(), qs.fuzzyTranspositions(), qs.fuzzyRewrite())
                )
            );
        }
        if (qb instanceof SimpleQueryStringBuilder sqs) {
            Boolean asked = LENIENT_SET.matcher(sqs.toString()).find() ? sqs.lenient() : null;
            int wasFlags = simpleFlags;
            Matcher flags = SIMPLE_FLAGS.matcher(sqs.toString());
            simpleFlags = flags.find() ? Integer.parseInt(flags.group(1)) : SimpleQueryStringFlag.ALL.value();
            try {
                return queryString(
                    sqs.value(),
                    null,
                    new ArrayList<>(sqs.fields().keySet()),
                    sqs.defaultOperator(),
                    sqs.minimumShouldMatch(),
                    true,
                    asked,
                    positive,
                    null,
                    new QueryAnalysis(
                        sqs.analyzer(),
                        null,
                        sqs.analyzeWildcard(),
                        Fuzziness.AUTO,
                        0, // simple_query_string has no phrase_slop
                        new FuzzyOptions(sqs.fuzzyPrefixLength(), sqs.fuzzyMaxExpansions(), sqs.fuzzyTranspositions(), null)
                    )
                );
            } finally {
                simpleFlags = wasFlags;
            }
        }
        if (qb instanceof BoolQueryBuilder b) {
            return bool(b, positive);
        }
        if (qb instanceof NestedQueryBuilder n) {
            return nested(n);
        }
        if (qb instanceof ScriptQueryBuilder sq) {
            // The script as a column expression; it must yield a boolean to filter.
            // A script reads values themselves, so a user's sees no masked column.
            Sql s = InfinoScriptTranslator.translateFilter(sq.script(), trusted ? cols : InfinoAccess.scriptColumns(cols), nowMillis);
            if (s.type() != SqlType.BOOL && s.type() != SqlType.UNKNOWN) {
                throw new InfinoScriptTranslator.Unsupported("[" + sq.script().getIdOrCode() + "] yields a " + s.type().name().toLowerCase(Locale.ROOT) + ", not the boolean a script query needs");
            }
            return "(" + s.expr() + ")";
        }
        if (qb instanceof InfinoKnnQueryBuilder || qb instanceof InfinoHybridQueryBuilder || InfinoStockKnn.is(qb)) {
            // The engine's vector search answers a whole request; as one clause
            // among others it would have to be a predicate, which it is not.
            throw new IllegalArgumentException("[infino] [" + qb.getWriteableName() + "] is served as the whole query only, not as a clause inside another");
        }
        return null;
    }

    private String bool(BoolQueryBuilder b, boolean positive) {
        refuseTooManyClauses(b);
        if (b == scoredAlone && positive && filtering == 0 && principal == null && !columnValuesOnly) {
            String one = textOfOneSearch(b);
            if (one != null) {
                return one;
            }
        }
        List<String> and = new ArrayList<>();
        // requires() reads must and filter clauses as this does, for a bool
        // under a should: a change here belongs there too.
        for (QueryBuilder c : b.must()) {
            and.add(within(b, c, () -> predicate(c, positive)));
        }
        for (QueryBuilder c : b.filter()) {
            filtering++;
            try {
                and.add(predicate(c, positive));
            } finally {
                filtering--;
            }
        }
        if (and.contains(null)) {
            return null;
        }
        // `should` filters when no must or filter clause does, or when
        // minimum_should_match asks for some; otherwise it only affects scoring.
        boolean nothingRequired = b.must().isEmpty() && b.filter().isEmpty();
        int required = minimumShouldMatch(b.minimumShouldMatch(), b.should().size(), nothingRequired);
        if (!b.should().isEmpty() && required == 1) {
            String any = anyOf(b.should());
            if (any == null) {
                return null;
            }
            and.add(any);
        } else if (!b.should().isEmpty() && required > 0) {
            List<String> or = new ArrayList<>();
            for (QueryBuilder c : b.should()) {
                String p = predicate(c, false);
                if (p == null) {
                    return null;
                }
                or.add(p);
            }
            and.add(atLeast(or, required));
        }
        for (QueryBuilder c : b.mustNot()) {
            String p = excluded(c);
            if (p == null) {
                return null;
            }
            and.add(not(p));
        }
        if (and.isEmpty()) {
            return ALL;
        }
        return "(" + String.join(" AND ", and) + ")";
    }

    /** The predicate of a bool's must_not clause {@code c}. Like a filter clause it scores nothing, so a boost within it changes nothing. */
    private String excluded(QueryBuilder c) {
        filtering++;
        try {
            return predicate(c, false);
        } finally {
            filtering--;
        }
    }

    /**
     * The bool whose text clauses {@link #textOfOneSearch} joined into the
     * principal, null when none did: the principal's BM25 is that bool's
     * score ({@link #required}).
     */
    private BoolQueryBuilder oneSearch;

    /**
     * The bool whose score is the whole of each hit's score
     * ({@link #scoredAlone(QueryBuilder)}), the only one
     * {@link #textOfOneSearch} may join; null when the query is no such bool,
     * or is read on its own by {@link #alone}.
     */
    private BoolQueryBuilder scoredAlone;

    /**
     * The bool of {@code root} that alone scores its hits: {@code root}, or
     * the one must clause of it, at any depth, where no other clause around
     * it scores or boosts (a filter or must_not clause may stand there). The
     * innermost bool reached so. Null when {@code root} is no bool. A bool
     * beside another scoring clause is not it: its search ranks the hits by
     * its own clauses alone, and what the other adds would be lost.
     */
    private static BoolQueryBuilder scoredAlone(QueryBuilder root) {
        if (!(root instanceof BoolQueryBuilder b)) {
            return null;
        }
        while (b.boost() == 1f && b.should().isEmpty() && b.must().size() == 1 && b.must().get(0) instanceof BoolQueryBuilder inner) {
            b = inner;
        }
        return b;
    }

    /**
     * Bool {@code b}'s text clauses as one engine search, its principal,
     * when they sit on one text column and the engine's query reads them as
     * stock's bool does: the predicate of what else the bool keeps, or null
     * when it cannot be read so (then each clause is read on its own).
     *
     * <p>Read one by one, every text clause but the first is a predicate
     * over the first's rows: {@code text_match}, which the engine checks on
     * each of those rows by reading its text, so the cost grows with the
     * first clause's hits and the length of their text. One search reads them
     * all from the postings instead: a required clause goes with {@code +},
     * an excluded one with {@code -}, an optional one bare (the engine's
     * any-of mode, where the sigils alone decide). Its BM25 is the sum over
     * the clauses a hit matches, a word in two clauses counting twice, as
     * stock sums a bool's must and should clauses; must_not and filter
     * clauses add nothing in either.
     *
     * <p>A required clause that holds any of several words (a match under
     * {@code or}, a bool of should clauses, or the bool's own should clauses
     * when one must match) is no one sigil: its words go bare, so they score
     * where they match, and a subquery over the token index keeps the rows
     * that hold one of them ({@link #textSubquery}). It is left out where the
     * search's own rows are already exactly those: the one such clause, with
     * no other required or optional word. A filter clause on text, and an
     * excluded one on another text column, is such a subquery too, which
     * scores nothing. Any other filter or excluded clause is read as
     * {@link #bool} reads it.
     *
     * <p>Only for the bool that alone scores the hits
     * ({@link #scoredAlone(QueryBuilder)}) and with two text clauses or more;
     * one alone is the principal already. Not where a clause scores otherwise than its
     * plain BM25 (a boost, minimum_should_match on a match, fuzziness, an
     * analyzer), where minimum_should_match asks for two or
     * more should clauses, or where the bool's must and should clauses hold
     * anything but such text clauses, which would score beside them.
     */
    private String textOfOneSearch(BoolQueryBuilder b) {
        if (b.boost() != 1f || (b.must().isEmpty() && b.should().isEmpty())) {
            return null;
        }
        String[] column = { null };
        List<String> required = new ArrayList<>();
        List<String> groups = new ArrayList<>();
        List<String> optional = new ArrayList<>();
        List<String> excluded = new ArrayList<>();
        List<TextClause> filters = new ArrayList<>();
        List<TextClause> elsewhere = new ArrayList<>();
        int texts = 0;
        String words;
        // The must and should clauses read as one text clause each, and whether every must clause needs all its words.
        List<TextClause> leaves = new ArrayList<>();
        boolean allWords = true;
        for (QueryBuilder c : b.must()) {
            TextClause t = searchable(c, column);
            if (t != null) {
                leaves.add(t);
                allWords &= "and".equals(t.mode());
                String atom = sigiled(t, "+");
                if (atom == null && (atom = sigiled(t, "")) == null) {
                    return null;
                }
                (atom.startsWith("+") ? required : groups).add(atom);
                texts++;
            } else if (c instanceof BoolQueryBuilder g && (words = anyWordOf(g, column)) != null) {
                groups.add(words);
                texts += g.should().size();
                allWords = false;
            } else {
                return null;
            }
        }
        boolean nothingRequired = b.must().isEmpty() && b.filter().isEmpty();
        int needed = minimumShouldMatch(b.minimumShouldMatch(), b.should().size(), nothingRequired);
        if (needed > 1) {
            return null;
        }
        List<String> shoulds = new ArrayList<>();
        for (QueryBuilder c : b.should()) {
            TextClause t = searchable(c, column);
            String bare = t == null ? null : sigiled(t, "");
            if (bare == null) {
                return null;
            }
            shoulds.add(bare);
            leaves.add(t);
            texts++;
        }
        if (needed == 1 && !shoulds.isEmpty()) {
            groups.add(String.join(" ", shoulds));
        } else {
            optional.addAll(shoulds);
        }
        if (required.isEmpty() && groups.isEmpty()) {
            // Filter clauses alone keep the rows: the search would drop those no should clause matches.
            return null;
        }
        List<QueryBuilder> rest = new ArrayList<>();
        for (QueryBuilder c : b.mustNot()) {
            TextClause t = searchable(c, null);
            String atom = t == null || !t.column().equals(column[0]) ? null : sigiled(t, "-");
            if (atom != null) {
                excluded.add(atom);
            } else if (t != null) {
                elsewhere.add(t);
            } else {
                rest.add(c);
                continue;
            }
            texts++;
        }
        List<QueryBuilder> restFilters = new ArrayList<>();
        for (QueryBuilder c : b.filter()) {
            TextClause t = searchable(c, null);
            if (t != null) {
                filters.add(t);
                texts++;
            } else {
                restFilters.add(c);
            }
        }
        if (texts < 2 || (allWords && b.should().isEmpty() && excluded.isEmpty() && filters.isEmpty() && elsewhere.isEmpty())) {
            // Must clauses of all their words alone join the principal as they are read one by one (textClauseOverValues).
            return null;
        }
        List<String> search = new ArrayList<>(required);
        search.addAll(groups);
        search.addAll(optional);
        search.addAll(excluded);
        // The search's rows are the one group's own when nothing else is required or optional.
        boolean groupIsTheRows = required.isEmpty() && groups.size() == 1 && optional.isEmpty();
        // One clause alone in the search, beside filters, is the principal as written.
        boolean alone = search.size() == 1 && leaves.size() == 1;
        principal = alone ? leaves.get(0) : new TextClause(column[0], String.join(" ", search), "or");
        principalRanks = true;
        oneSearch = b;
        List<String> and = new ArrayList<>();
        if (!groupIsTheRows) {
            for (String g : groups) {
                and.add(textSubquery(table, new TextClause(column[0], g, "or")));
            }
        }
        for (TextClause t : filters) {
            and.add(textSubquery(table, t));
        }
        for (QueryBuilder c : restFilters) {
            filtering++;
            try {
                and.add(predicate(c, true));
            } finally {
                filtering--;
            }
        }
        for (TextClause t : elsewhere) {
            and.add(not(textSubquery(table, t)));
        }
        for (QueryBuilder c : rest) {
            String p = excluded(c);
            and.add(p == null ? null : not(p));
        }
        if (and.contains(null)) {
            // Read clause by clause after all: the principal is no longer this bool's.
            principal = null;
            principalRanks = false;
            oneSearch = null;
            return null;
        }
        return and.isEmpty() ? ALL : "(" + String.join(" AND ", and) + ")";
    }

    /**
     * Clause {@code qb} as one engine search scores it, when it is a match or
     * a match_phrase on a text column ({@link #textOnly}) with nothing that
     * changes which words it reads or how they score: boost 1, no
     * minimum_should_match, fuzziness or own analyzer, and the default
     * zero_terms_query. A phrase may have a slop, which the engine reads
     * under any sigil. When {@code column} holds a column already, only one
     * on that column; when it holds none, the clause's column is put there.
     * Null for any other clause.
     */
    private TextClause searchable(QueryBuilder qb, String[] column) {
        if (qb instanceof MatchQueryBuilder m) {
            if (m.boost() != 1f
                || m.minimumShouldMatch() != null
                || m.fuzziness() != null
                || m.analyzer() != null
                || m.zeroTermsQuery() != ZeroTermsQuery.NONE) {
                return null;
            }
        } else if (qb instanceof MatchPhraseQueryBuilder mp) {
            if (mp.boost() != 1f || mp.analyzer() != null || mp.zeroTermsQuery() != ZeroTermsQuery.NONE) {
                return null;
            }
        } else {
            return null;
        }
        TextClause t;
        try {
            t = textOnly(qb);
        } catch (RuntimeException e) {
            // A clause the table refuses is refused where bool() reads it on its own.
            return null;
        }
        if (t == null || fuzzyQuery(t.query()) || t.query().codePoints().noneMatch(Character::isLetterOrDigit)) {
            // A clause with no token ("...") matches nothing in stock, where the engine drops it from a search of several.
            return null;
        }
        if (column != null) {
            if (column[0] == null) {
                column[0] = t.column();
            } else if (!column[0].equals(t.column())) {
                return null;
            }
        }
        return t;
    }

    /**
     * The words of {@code g}, a bool of should clauses alone that one of
     * must match, as bare words of one engine search on {@code column}
     * ({@link #textOfOneSearch}): null when it holds another clause, a
     * boost, or a minimum_should_match past one.
     */
    private String anyWordOf(BoolQueryBuilder g, String[] column) {
        if (g.boost() != 1f || g.should().isEmpty() || !g.must().isEmpty() || !g.filter().isEmpty() || !g.mustNot().isEmpty()) {
            return null;
        }
        if (minimumShouldMatch(g.minimumShouldMatch(), g.should().size(), true) != 1) {
            return null;
        }
        List<String> words = new ArrayList<>();
        for (QueryBuilder c : g.should()) {
            TextClause t = searchable(c, column);
            String bare = t == null ? null : sigiled(t, "");
            if (bare == null) {
                return null;
            }
            words.add(bare);
        }
        return String.join(" ", words);
    }

    /**
     * Text clause {@code t} in one engine search under {@code sigil}
     * ({@code +} required, {@code -} excluded, empty for bare), matching and
     * scoring as the clause does on its own, or null when no such run says
     * that. A phrase, with a slop or not, is one run under any sigil. A clause of all its words
     * requires each of them, so each takes {@code +}; a clause of any of its
     * words excludes each where any matches, so each takes {@code -}, and
     * bare its words score each where it matches, as the clause sums them.
     * Otherwise only one word the engine surely reads as one token
     * ({@link #oneToken}) is the clause itself: a word such as
     * {@code e-mail} is two tokens, each under the word's sigil.
     */
    static String sigiled(TextClause t, String sigil) {
        String q = t.query().trim();
        if (ONE_PHRASE.matcher(q).matches()) {
            return sigil + q;
        }
        if (!plainQuery(q)) {
            return null;
        }
        String[] runs = QUERY_WHITESPACE.split(q);
        boolean all = "and".equals(t.mode());
        boolean each = "+".equals(sigil) ? all : !all;
        if (!each && !(runs.length == 1 && oneToken(runs[0]))) {
            return null;
        }
        StringBuilder out = new StringBuilder();
        for (String run : runs) {
            if (out.length() > 0) {
                out.append(' ');
            }
            out.append(sigil).append(run);
        }
        return out.toString();
    }

    /**
     * Refuses a bool with more clauses than one Lucene boolean query holds
     * ({@code indices.query.bool.max_clause_count}), with the error stock
     * gives when it builds the query. The limit is each bool's own, not the
     * whole query's: stock serves a bool of many small bools. A bool of
     * must_not clauses alone takes one more, the match_all stock adds for
     * the documents to exclude from.
     */
    private static void refuseTooManyClauses(BoolQueryBuilder b) {
        int positive = b.must().size() + b.filter().size() + b.should().size();
        int clauses = positive + b.mustNot().size() + (positive == 0 && !b.mustNot().isEmpty() ? 1 : 0);
        if (clauses > IndexSearcher.getMaxClauseCount()) {
            IndexSearcher.TooManyClauses e = new IndexSearcher.TooManyClauses();
            throw new QueryShardException((Index) null, "failed to create query: {}", e, e.getMessage());
        }
    }

    /** One clause a should clause requires, with its predicate. */
    private record Required(QueryBuilder clause, String predicate) {}

    /**
     * The rows at least one of {@code should} matches, or null when a clause
     * has no predicate. The engine refuses a statement past a fixed count of
     * AND / OR connectives, where stock limits each bool's own clauses (and
     * the whole query's only once Lucene has rewritten it, dropping a term on
     * a number outside a shard's values), so a few hundred small bools under
     * one should (each a term on a node and a term on a file, say) would be
     * refused here and served there. The disjunction is written short
     * instead: each clause read as the clauses it requires
     * ({@link #requires}), a clause every one requires is required once,
     * clauses that are each one term on the same field are one IN list, and
     * clauses that are each a term on the same few columns are one IN list
     * of tuples ({@link #tupleIn}); a match on an exact field is read as a
     * term ({@link #exactValue}). Each step keeps the rows: AND and OR
     * distribute over each other in SQL's three-valued logic too. When none
     * applies, the clauses are joined by OR as written, and a statement past
     * the engine's limit is refused with a 400 naming it
     * ({@link InfinoNative#tooManyConnectives}).
     */
    private String anyOf(List<QueryBuilder> should) {
        List<String> whole = new ArrayList<>();
        List<List<Required>> branches = new ArrayList<>();
        for (QueryBuilder c : should) {
            List<Required> branch = new ArrayList<>();
            String p = requires(c, branch);
            if (p == null) {
                return null;
            }
            whole.add(p);
            branch.removeIf(r -> ALL.equals(r.predicate()));
            branches.add(branch);
        }
        String plain = "(" + String.join(" OR ", whole) + ")";
        if (whole.size() < 2) {
            return plain;
        }
        List<String> common = new ArrayList<>();
        for (Required r : branches.get(0)) {
            String p = r.predicate();
            if (!common.contains(p) && branches.stream().allMatch(br -> br.stream().anyMatch(o -> o.predicate().equals(p)))) {
                common.add(p);
            }
        }
        // Each clause's own rest, grouped where one predicate can read a group.
        Map<List<Object>, List<List<Required>>> groups = new LinkedHashMap<>();
        for (int i = 0; i < branches.size(); i++) {
            List<Required> rest = branches.get(i).stream().filter(r -> !common.contains(r.predicate())).toList();
            if (rest.isEmpty()) {
                // This clause holds wherever the common ones do.
                return and(common);
            }
            groups.computeIfAbsent(groupKey(rest, i), k -> new ArrayList<>()).add(rest);
        }
        boolean merged = false;
        List<String> or = new ArrayList<>();
        for (Map.Entry<List<Object>, List<List<Required>>> g : groups.entrySet()) {
            List<List<Required>> members = g.getValue();
            if (members.size() > 1 && IN_GROUP.equals(g.getKey().get(0))) {
                List<Object> values = new ArrayList<>();
                for (List<Required> m : members) {
                    QueryBuilder c = m.get(0).clause();
                    values.addAll(c instanceof TermsQueryBuilder ts ? ts.values() : List.of(exactValue(c)));
                }
                or.add(inList((String) g.getKey().get(1), values.stream().distinct().toList()));
                merged = true;
            } else if (members.size() > 1 && TUPLE_GROUP.equals(g.getKey().get(0))) {
                or.add(tupleIn(members));
                merged = true;
            } else {
                for (List<Required> m : members) {
                    or.add(m.size() == 1 ? m.get(0).predicate() : "(" + String.join(" AND ", m.stream().map(Required::predicate).toList()) + ")");
                }
            }
        }
        if (common.isEmpty() && !merged) {
            return plain;
        }
        List<String> parts = new ArrayList<>(common);
        parts.add(or.size() == 1 ? or.get(0) : "(" + String.join(" OR ", or) + ")");
        return and(parts);
    }

    /**
     * Which group the rest of the {@code i}th should clause joins: one term
     * (or terms, or a match on an exact field) on a field, the field's IN
     * group; a term or match on each of two or more columns, each compared
     * as a plain {@code column = literal} (no list column, no address block,
     * no case folding), the tuple group of those columns; anything else, a
     * group of its own.
     */
    private List<Object> groupKey(List<Required> rest, int i) {
        if (rest.size() == 1) {
            QueryBuilder c = rest.get(0).clause();
            String field = c instanceof TermQueryBuilder t && !t.caseInsensitive() ? t.fieldName()
                : c instanceof TermsQueryBuilder ts && ts.termsLookup() == null ? ts.fieldName()
                : c instanceof MatchQueryBuilder m && exactValue(m) != null ? m.fieldName()
                : null;
            if (field != null && listable(field)) {
                return List.of(IN_GROUP, field);
            }
            return List.of(i);
        }
        List<Object> key = new ArrayList<>(List.of(TUPLE_GROUP));
        for (Required r : rest) {
            Column c = plainEquality(r);
            if (c == null || key.contains(c.name())) {
                return List.of(i);
            }
            key.add(c.name());
        }
        // The same columns in any order are one group.
        key.subList(1, key.size()).sort(null);
        return key;
    }

    /** Whether a term on {@code field} reads as {@link #inList} reads it: not on a text column's terms, nor on an unmapped field. */
    private boolean listable(String field) {
        if ("_id".equals(field) || IGNORED_FIELD.equals(field)) {
            return true;
        }
        Column c = column(field);
        return c != null && !c.fts();
    }

    /**
     * The value {@code qb} compares its field's column with, as an equality
     * does: a term's own (not case-insensitive), or a match's on an exact
     * column, which {@link #text} reads as an equality of the value as
     * written. Null for any other clause, and for a match on a text column
     * or on a field with no column ({@code _id} among them), which the
     * match reads otherwise.
     */
    private Object exactValue(QueryBuilder qb) {
        if (qb instanceof TermQueryBuilder t && !t.caseInsensitive()) {
            return t.value();
        }
        if (qb instanceof MatchQueryBuilder m && m.value() != null) {
            Column c = column(m.fieldName());
            // A fuzziness asking for edits on the value, or any fuzziness on a field with no terms (a number, a
            // date), is no equality: the match refuses it (fuzzyOnFields).
            boolean fuzzy = m.fuzziness() != null
                && (m.fuzziness().asDistance(String.valueOf(m.value())) > 0 || c == null || !c.element().isString());
            return c != null && !c.fts() && !fuzzy ? String.valueOf(m.value()) : null;
        }
        return null;
    }

    /** The column {@code r} compares as exactly {@code column = literal}, or null when it is any other clause. */
    private Column plainEquality(Required r) {
        Object value = exactValue(r.clause());
        if (value == null || !listable(exactField(r.clause()))) {
            return null;
        }
        Column c = column(exactField(r.clause()));
        if (c == null) {
            return null;
        }
        String lit = scalar(c.element(), value, false);
        return lit != null && r.predicate().equals(quoteIdent(c.name()) + " = " + lit) ? c : null;
    }

    /** The field of a clause {@link #exactValue} reads. */
    private static String exactField(QueryBuilder qb) {
        return qb instanceof TermQueryBuilder t ? t.fieldName() : ((MatchQueryBuilder) qb).fieldName();
    }

    /**
     * Clauses that are each a term on the same columns ({@link #plainEquality}),
     * as one IN list of tuples: {@code (a, b) IN ((1, 'x'), (2, 'y'))}, no
     * connective however many. A row with a null in any of the columns
     * matches none, as none of the equalities holds there.
     */
    private String tupleIn(List<List<Required>> members) {
        List<String> names = new ArrayList<>();
        for (Required r : members.get(0)) {
            names.add(plainEquality(r).name());
        }
        names.sort(null);
        List<String> rows = new ArrayList<>();
        for (List<Required> m : members) {
            String[] row = new String[names.size()];
            for (Required r : m) {
                Column c = plainEquality(r);
                row[names.indexOf(c.name())] = scalar(c.element(), exactValue(r.clause()), false);
            }
            rows.add("(" + String.join(", ", row) + ")");
        }
        List<String> quoted = names.stream().map(InfinoQueryTranslator::quoteIdent).toList();
        return "(" + String.join(", ", quoted) + ") IN (" + String.join(", ", rows.stream().distinct().toList()) + ")";
    }

    /**
     * {@code qb}'s predicate as {@link #predicate} reads it under a should,
     * with the clauses it requires added to {@code out}: a bool of must and
     * filter clauses alone requires each of theirs, a bool of one should
     * clause alone (no other clause, no minimum_should_match past one) what
     * that clause requires, as it matches the rows its clause matches, any
     * other clause itself. Null when it has no predicate.
     *
     * <p>A multi-cluster viewer wraps each file of a file expression
     * in a bool of one should ({@code {"bool": {"should": [{"bool": {"filter":
     * [node, fileId]}}]}}}); read through, the files still form one IN list
     * of tuples, where read as written each wrap stayed an OR of ANDs and a
     * search over a hundred indices that counts distinct values across them
     * (one statement over all their tables) passed the engine's connective
     * limit.
     */
    private String requires(QueryBuilder qb, List<Required> out) {
        if (qb instanceof BoolQueryBuilder b
            && b.should().size() == 1
            && b.must().isEmpty()
            && b.filter().isEmpty()
            && b.mustNot().isEmpty()
            && (b.minimumShouldMatch() == null || "1".equals(b.minimumShouldMatch()))) {
            return requires(b.should().get(0), out);
        }
        if (qb instanceof BoolQueryBuilder b && b.hasClauses() && b.should().isEmpty() && b.mustNot().isEmpty()) {
            // The must and filter part of bool(), keeping each clause it
            // requires: a change there belongs here too.
            refuseTooManyClauses(b);
            List<String> and = new ArrayList<>();
            for (QueryBuilder c : b.must()) {
                and.add(requires(c, out));
            }
            for (QueryBuilder c : b.filter()) {
                filtering++;
                try {
                    and.add(requires(c, out));
                } finally {
                    filtering--;
                }
            }
            return and.contains(null) ? null : "(" + String.join(" AND ", and) + ")";
        }
        String p = predicate(qb, false);
        if (p != null) {
            out.add(new Required(qb, p));
        }
        return p;
    }

    /**
     * The negation of a predicate as a filter: a row the predicate does not
     * decide (a missing value, which SQL reads as NULL) is kept, as a
     * must_not keeps the documents without the field.
     */
    static String not(String predicate) {
        return "NOT COALESCE((" + predicate + "), FALSE)";
    }

    /**
     * At least {@code required} of the predicates true, and none when they are fewer, as stock reads it: an OR for
     * one, an AND for all. A count over text predicates groups the ids each one's own lookup finds, because the token
     * index answers a text predicate only as a scan's filter; inside a CASE the engine reads and splits every row's text.
     */
    private String atLeast(List<String> predicates, int required) {
        if (required <= 1) {
            return "(" + String.join(" OR ", predicates) + ")";
        }
        int needed = required;
        List<String> open = new ArrayList<>();
        for (String p : predicates) {
            if (ALL.equals(p)) {
                needed--;
            } else if (!NONE.equals(p)) {
                open.add(p);
            }
        }
        if (needed <= 0) {
            return ALL;
        }
        if (needed > open.size()) {
            return NONE;
        }
        if (needed == 1 || needed == open.size()) {
            return "(" + String.join(needed == 1 ? " OR " : " AND ", open) + ")";
        }
        List<String> counted = new ArrayList<>();
        if (open.stream().noneMatch(InfinoQueryTranslator::readsTextIndex)) {
            for (String p : open) {
                counted.add("CASE WHEN " + p + " THEN 1 ELSE 0 END");
            }
            return "((" + String.join(" + ", counted) + ") >= " + needed + ")";
        }
        for (String p : open) {
            counted.add(idsOf(p));
        }
        // The union is named so its ids stay apart from the outer statement's when the subquery sits under an OR.
        return OSID
            + ID_SUBQUERY
            + "counted."
            + OSID
            + " FROM ("
            + String.join(" UNION ALL ", counted)
            + ") AS counted GROUP BY counted."
            + OSID
            + " HAVING count(*) >= "
            + needed
            + ")";
    }

    /**
     * The rows holding minimum_should_match {@code spec} of {@code value}'s standard-analyzed words on some text
     * field, as stock counts per field when the query has two or more words, or matching a field read whole, one
     * term the count leaves alone. Null when the count changes nothing ({@link #countNarrows}), {@link #EVERY_WORD}
     * when it asks for every word; refused where the table may count otherwise than stock.
     */
    private String wordsAtLeast(List<String> fields, String value, Operator op, String spec, String analyzer) {
        if (spec == null) {
            return null;
        }
        if (!countNarrows(fields, value, op, spec, analyzer)) {
            return null;
        }
        String asked = "[infino] minimum_should_match [" + spec + "] on [" + value + "]";
        List<String> text = new ArrayList<>();
        List<String> whole = new ArrayList<>();
        for (String f : fields) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c != null && c.fts()) {
                if (pattern(c)) {
                    throw new IllegalArgumentException(asked + " is not served on [" + f + "]: the field's " + split(c).label + " analyzer splits words otherwise");
                }
                text.add(f);
            } else if (c != null || InfinoIndexField.NAME.equals(f)) {
                whole.add(f);
            }
        }
        List<String> words = standardWords(value);
        if (text.isEmpty() || words.size() <= 1) {
            return null;
        }
        if (analyzer != null && !InfinoPatternAnalyzer.standardIndexed(analyzer, indexSettings())) {
            throw new IllegalArgumentException(asked + " with analyzer [" + analyzer + "] is not served");
        }
        if (op != Operator.AND) {
            for (String w : words) {
                if (!oneToken(w)) {
                    throw new IllegalArgumentException(asked + " is not served: the table may split the word [" + w + "] otherwise than stock counts it");
                }
            }
        }
        int required = asked(words.size(), op, spec);
        if (required <= 1) {
            return null;
        }
        for (String f : text) {
            // The table indexes and searches the field with the standard analyzer; stock counts the words the
            // field's index analyzer kept and its search analyzer reads, unless the query names its own.
            String[] reads = InfinoNative.analyzers(table, fieldOf(column(f).name()), indexSettings());
            for (int i = 0; i < Math.min(2, reads.length) && (i == 0 || analyzer == null); i++) {
                if (!InfinoPatternAnalyzer.standardIndexed(reads[i], indexSettings())) {
                    throw new IllegalArgumentException(asked + " is not served on [" + f + "]: the field's analyzer [" + reads[i] + "] may keep other words than the table counts");
                }
            }
        }
        if (required == words.size()) {
            return EVERY_WORD;
        }
        List<String> perField = new ArrayList<>();
        if (!whole.isEmpty()) {
            perField.add(textOnFields(whole, value, op, false, false, true));
        }
        if (required <= words.size()) {
            for (String f : text) {
                List<String> each = new ArrayList<>();
                for (String w : words) {
                    each.add(text(f, w, Operator.OR, false));
                }
                perField.add(atLeast(each, required));
            }
        }
        perField.removeIf(NONE::equals);
        return perField.isEmpty() ? NONE : "(" + String.join(" OR ", perField) + ")";
    }

    /**
     * Whether minimum_should_match {@code spec} may leave out a row the query keeps without it: on some text field
     * of {@code fields} it asks for two or more of the words of {@code value}, as stock counts them there. Asked
     * before any refusal, so a count that changes nothing is served whatever the field's analyzer. The words are
     * those of the analyzer that reads the query on the field, when it is the built-in {@code standard} or one
     * served with another engine analyzer ({@link Split}); another's number of words is not known here, so its count may narrow unless it
     * asks for at most one of any number of them.
     */
    private boolean countNarrows(List<String> fields, String value, Operator op, String spec, String analyzer) {
        for (String f : fields) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c == null || !c.fts()) {
                continue; // one term, which the count leaves alone
            }
            String reads = analyzer != null ? analyzer : InfinoNative.analyzers(table, fieldOf(c.name()), indexSettings())[1];
            Split split = InfinoPatternAnalyzer.split(reads, indexSettings());
            int words;
            if (split != null) {
                words = split.tokens(value).size();
            } else if (InfinoPatternAnalyzer.standardIndexed(reads, indexSettings())) {
                words = standardWords(value).size();
            } else if (asksForAtMostOne(op, spec)) {
                continue;
            } else {
                return true;
            }
            if (words > 1 && asked(words, op, spec) > 1) {
                return true;
            }
        }
        return false;
    }

    /** How many of {@code words} words {@code spec} asks for under {@code op}: under {@code and} every word is required already, and stock counts the none that are optional. */
    private static int asked(int words, Operator op, String spec) {
        if (op == Operator.AND) {
            return countedShouldMatch(0, spec) > 0 ? Integer.MAX_VALUE : 0;
        }
        return countedShouldMatch(words, spec);
    }

    /** The most words {@link #asksForAtMostOne} tries a count on. A bool holds no more clauses by default ({@code indices.query.bool.max_clause_count}). */
    private static final int MAX_COUNTED_WORDS = 1024;

    /** Whether {@code spec} asks for at most one word however many the query has: {@code 1}, {@code 0%} or {@code -100%}, not {@code 75%}. */
    private static boolean asksForAtMostOne(Operator op, String spec) {
        for (int words = 2; words <= MAX_COUNTED_WORDS; words++) {
            if (asked(words, op, spec) > 1) {
                return false;
            }
        }
        return true;
    }

    /** {@code matched} narrowed to {@code atLeast} ({@link #wordsAtLeast}), when that is not null. */
    private static String withWordsAtLeast(String matched, String atLeast) {
        if (matched == null || atLeast == null) {
            return matched;
        }
        return NONE.equals(atLeast) ? NONE : "(" + matched + " AND " + atLeast + ")";
    }

    /**
     * Fuzzy match {@code fuzzy} under the count {@code atLeast} ({@link #wordsAtLeast}) of minimum_should_match
     * {@code spec}. A count that changes nothing or asks for every word (read as operator {@code and}) leaves it as it
     * is, and one no row can meet matches nothing. Any other count is refused: stock counts each word's near terms as
     * one clause, while the count here reads the words as written.
     */
    private static String fuzzyWordsAtLeast(String fuzzy, String atLeast, String spec) {
        if (atLeast == null) {
            return fuzzy;
        }
        if (NONE.equals(atLeast)) {
            return NONE;
        }
        throw new IllegalArgumentException(
            "[infino] minimum_should_match [" + spec + "] with fuzziness is not served: the table counts the words as written, not their near terms"
        );
    }

    /** How many of {@code optional} clauses minimum_should_match {@code spec} asks for, as stock reads it; a form stock cannot read is its error. */
    private static int countedShouldMatch(int optional, String spec) {
        try {
            return Queries.calculateMinShouldMatch(optional, spec);
        } catch (RuntimeException e) {
            // Stock fails on a malformed form such as "2<" or "two" when it builds the query.
            throw new QueryShardException((Index) null, "failed to create query: {}", e, e.getMessage());
        }
    }

    /**
     * How many of {@code n} should clauses must match, as stock resolves a
     * bool's minimum_should_match ({@code N}, {@code -N}, {@code P%},
     * {@code -P%}, or a combination such as {@code 3<90%}). With no must or
     * filter clause at least one must match whatever it resolves to, since a
     * Lucene boolean query with no required clause matches only where some
     * should clause does; otherwise none is needed unless it asks for some.
     * More than {@code n} matches nothing.
     */
    private static int minimumShouldMatch(String msm, int n, boolean nothingRequired) {
        if (msm == null || msm.isEmpty()) {
            return nothingRequired ? 1 : 0;
        }
        int count = countedShouldMatch(n, msm);
        return nothingRequired ? Math.max(1, count) : count;
    }

    // ---- nested ----

    /**
     * A nested query: the documents with an entry of the array of objects at
     * its path on which the inner query holds, every clause of it on that
     * one entry. Dashboards' {@code has_reference} is one: a saved object
     * whose references hold an entry with both the id and the type asked
     * for, not the id in one entry and the type in another.
     *
     * <p>The table flattens an array of objects into one column per member
     * field, holding the values of every entry ({@code references.id},
     * {@code references.type}), which loses which values share an entry. So
     * the columns only narrow the documents to those that may match: the
     * inner query read over the flattened values, its negations left out
     * ({@link #mayMatch}). Each of those is then checked by its source, entry
     * by entry ({@link #entryScore}), and the clause becomes the ids of the
     * documents that hold a matching entry. A clause the check cannot read
     * refuses the query with the clause named, as does a narrowing that
     * leaves more than {@link #NESTED_CANDIDATES_MAX} documents: never an
     * answer read over the flattened values.
     */
    private String nested(NestedQueryBuilder n) {
        Map<String, Double> scores = nestedScores(n);
        if (scores.isEmpty()) {
            return NONE;
        }
        List<String> ids = new ArrayList<>();
        for (String id : scores.keySet()) {
            ids.add(literal(id));
        }
        return OSID + " IN (" + String.join(", ", ids) + ")";
    }

    /**
     * The documents a nested query matches ({@link #nested}), each with its
     * score as Lucene gives it: the scores of its matching entries
     * ({@link #entryScore}) read by the query's score_mode (their average by
     * default, their sum, the greatest, the least, or 0 for none), times the
     * query's boost. Read once per clause.
     */
    private Map<String, Double> nestedScores(NestedQueryBuilder n) {
        Map<String, Double> known = nestedScores.get(n);
        if (known != null) {
            return known;
        }
        String path = n.path();
        if (n.innerHit() != null) {
            throw new IllegalArgumentException("[infino] inner_hits on the nested query on [" + path + "] is not served by the table");
        }
        EntryScore score = entryScore(n.query(), path, path);
        // An entry with no value at all matches only a query that needs none
        // (match_all, a must_not); then no column narrows the documents, and
        // each one's entries are read from its source alone.
        boolean emptyEntryMatches = !Double.isNaN(score.of(Map.of()));
        String present = exists(path);
        Map<String, Double> matched = new java.util.LinkedHashMap<>();
        if (NONE.equals(present) && !emptyEntryMatches) {
            nestedScores.put(n, matched);
            return matched;
        }
        // The narrowing reads every column's values, as a predicate the engine runs here, not in a vector search.
        InfinoQueryTranslator wide = columnValuesOnly ? new InfinoQueryTranslator(cols, table, nowMillis, trusted, false, rows) : this;
        String narrowed = emptyEntryMatches ? ALL : and(List.of(present, wide.mayMatch(n.query())));
        List<Map<String, Object>> candidates = rows.apply(
            "SELECT " + OSID + ", " + SOURCE + " FROM " + quoteIdent(table) + " WHERE " + narrowed + " LIMIT " + (NESTED_CANDIDATES_MAX + 1)
        );
        if (candidates.size() > NESTED_CANDIDATES_MAX) {
            throw new IllegalArgumentException(
                "[infino] the nested query on ["
                    + path
                    + "] leaves more than "
                    + NESTED_CANDIDATES_MAX
                    + " documents to check entry by entry, which the table does not serve: "
                    + n.query()
            );
        }
        for (Map<String, Object> row : candidates) {
            Object id = row.get(OSID);
            Object source = row.get(SOURCE);
            List<Map<String, Object>> entries = source == null
                ? List.of()
                : entries(XContentHelper.convertToMap(new BytesArray(source.toString()), false, MediaTypeRegistry.JSON).v2(), path);
            if (entries.isEmpty() && !emptyEntryMatches) {
                // Its columns hold values under the path its source does not: its entries cannot be read, so neither can the answer.
                throw new IllegalArgumentException(
                    "[infino] the nested query on [" + path + "] is not served: document [" + id + "] has values under [" + path + "] its source does not hold"
                );
            }
            double s = combined(n.scoreMode(), entries, score);
            if (!Double.isNaN(s)) {
                matched.put(String.valueOf(id), s * n.boost());
            }
        }
        nestedScores.put(n, matched);
        return matched;
    }

    /** The predicates all holding: the one there is, or their conjunction; every row for none. */
    private static String and(List<String> predicates) {
        List<String> kept = new ArrayList<>();
        for (String p : predicates) {
            if (!ALL.equals(p)) {
                kept.add(p);
            }
        }
        if (kept.isEmpty()) {
            return ALL;
        }
        return kept.size() == 1 ? kept.get(0) : "(" + String.join(" AND ", kept) + ")";
    }

    /**
     * A predicate over the flattened columns that holds wherever a nested
     * query's inner query may hold on an entry: each clause on the values of
     * every entry together. A negation, or a clause the columns cannot read,
     * narrows nothing, so every row it would decide stays a candidate.
     */
    private String mayMatch(QueryBuilder qb) {
        if (qb instanceof BoolQueryBuilder b) {
            List<String> and = new ArrayList<>();
            for (QueryBuilder c : b.must()) {
                and.add(mayMatch(c));
            }
            for (QueryBuilder c : b.filter()) {
                and.add(mayMatch(c));
            }
            boolean nothingRequired = b.must().isEmpty() && b.filter().isEmpty();
            if (!b.should().isEmpty() && minimumShouldMatch(b.minimumShouldMatch(), b.should().size(), nothingRequired) > 0) {
                List<String> or = new ArrayList<>();
                for (QueryBuilder c : b.should()) {
                    or.add(mayMatch(c));
                }
                if (!or.contains(ALL)) {
                    and.add("(" + String.join(" OR ", or) + ")");
                }
            }
            return and(and);
        }
        if (qb instanceof NestedQueryBuilder inner) {
            return mayMatch(inner.query());
        }
        if (qb instanceof TermQueryBuilder
            || qb instanceof TermsQueryBuilder
            || qb instanceof RangeQueryBuilder
            || qb instanceof ExistsQueryBuilder
            || qb instanceof MatchQueryBuilder
            || qb instanceof MatchNoneQueryBuilder) {
            String p = predicate(qb, false);
            return p == null ? ALL : p;
        }
        return ALL;
    }

    /**
     * The score of one entry under a nested query, as Lucene scores the
     * nested document: NaN when the query does not hold on it.
     */
    @FunctionalInterface
    private interface EntryScore {
        double of(Map<String, Object> entry);
    }

    /**
     * The scores of the {@code entries} that match read by {@code mode}, as a
     * nested query reads them for their document: NaN when none matches.
     */
    private static double combined(ScoreMode mode, List<Map<String, Object>> entries, EntryScore score) {
        int matched = 0;
        double sum = 0;
        double max = Double.NEGATIVE_INFINITY;
        double min = Double.POSITIVE_INFINITY;
        for (Map<String, Object> entry : entries) {
            double s = score.of(entry);
            if (Double.isNaN(s)) {
                continue;
            }
            matched++;
            sum += s;
            max = Math.max(max, s);
            min = Math.min(min, s);
        }
        if (matched == 0) {
            return Double.NaN;
        }
        return switch (mode) {
            case None -> 0;
            case Total -> sum;
            case Max -> max;
            case Min -> min;
            case Avg -> sum / matched;
        };
    }

    /** {@code test} as an entry score: {@code boost} where it holds, NaN where it does not. */
    private static EntryScore scoring(Predicate<Map<String, Object>> test, float boost) {
        return e -> test.test(e) ? boost : Double.NaN;
    }

    /**
     * How an entry of the nested query on {@code path} scores under
     * {@code qb}, its fields read from the entry, which sits at {@code scope}
     * (the path itself, or a deeper nested query's): NaN where {@code qb}
     * does not hold on it. A term, terms, match, range, exists or match_all
     * scores its boost, as their queries score on a keyword, numeric or
     * boolean field in Lucene; a bool the sum of its must clauses' scores and
     * its matching should clauses', times its boost (a filter or must_not
     * scores nothing); a deeper nested query its entries' scores by its
     * score_mode, times its boost. A clause on a field outside the scope
     * matches nothing, as in stock, whose nested documents hold only their
     * own fields; a field the table has no column for (unmapped, or not
     * visible to the request) matches nothing either. Throws naming the
     * clause the check cannot read.
     */
    private EntryScore entryScore(QueryBuilder qb, String path, String scope) {
        if (qb == null) {
            return e -> 1.0;
        }
        if (qb instanceof MatchAllQueryBuilder) {
            return scoring(e -> true, qb.boost());
        }
        if (qb instanceof MatchNoneQueryBuilder) {
            return e -> Double.NaN;
        }
        if (qb instanceof TermQueryBuilder t) {
            Object q = t.value();
            return scoring(entryValue(t.fieldName(), qb, path, scope, (c, v) -> sameValue(c, v, q)), qb.boost());
        }
        if (qb instanceof TermsQueryBuilder ts) {
            refuseBitmap(ts);
            if (ts.termsLookup() != null) {
                throw notInNested(qb, path, "a terms lookup");
            }
            List<Object> qs = ts.values() == null ? List.of() : ts.values();
            return scoring(entryValue(ts.fieldName(), qb, path, scope, (c, v) -> {
                for (Object q : qs) {
                    if (sameValue(c, v, q)) {
                        return true;
                    }
                }
                return false;
            }), qb.boost());
        }
        if (qb instanceof MatchQueryBuilder m) {
            // A match on an exact field is an equality, as the translator reads it elsewhere.
            unfuzzy("match", m.fieldName(), m.fuzziness());
            Object q = m.value();
            return scoring(entryValue(m.fieldName(), qb, path, scope, (c, v) -> sameValue(c, v, q)), qb.boost());
        }
        if (qb instanceof RangeQueryBuilder r) {
            return scoring(entryValue(r.fieldName(), qb, path, scope, (c, v) -> inRange(c, v, r)), qb.boost());
        }
        if (qb instanceof ExistsQueryBuilder e) {
            return scoring(entryExists(e, path, scope), qb.boost());
        }
        if (qb instanceof BoolQueryBuilder b && !b.hasClauses()) {
            // Stock reads a bool with no clause as a match_all: every entry scores its boost.
            return scoring(e -> true, qb.boost());
        }
        if (qb instanceof BoolQueryBuilder b) {
            List<EntryScore> scored = new ArrayList<>();
            for (QueryBuilder c : b.must()) {
                scored.add(entryScore(c, path, scope));
            }
            List<EntryScore> filters = new ArrayList<>();
            for (QueryBuilder c : b.filter()) {
                filters.add(entryScore(c, path, scope));
            }
            List<EntryScore> optional = new ArrayList<>();
            for (QueryBuilder c : b.should()) {
                optional.add(entryScore(c, path, scope));
            }
            List<EntryScore> prohibited = new ArrayList<>();
            for (QueryBuilder c : b.mustNot()) {
                prohibited.add(entryScore(c, path, scope));
            }
            boolean nothingRequired = scored.isEmpty() && filters.isEmpty();
            int atLeast = optional.isEmpty() ? 0 : minimumShouldMatch(b.minimumShouldMatch(), optional.size(), nothingRequired);
            float boost = b.boost();
            return e -> {
                double sum = 0;
                for (EntryScore s : scored) {
                    double v = s.of(e);
                    if (Double.isNaN(v)) {
                        return Double.NaN;
                    }
                    sum += v;
                }
                for (EntryScore s : filters) {
                    if (Double.isNaN(s.of(e))) {
                        return Double.NaN;
                    }
                }
                for (EntryScore s : prohibited) {
                    if (!Double.isNaN(s.of(e))) {
                        return Double.NaN;
                    }
                }
                int matched = 0;
                for (EntryScore s : optional) {
                    double v = s.of(e);
                    if (!Double.isNaN(v)) {
                        matched++;
                        sum += v;
                    }
                }
                return matched >= atLeast ? sum * boost : Double.NaN;
            };
        }
        if (qb instanceof NestedQueryBuilder inner) {
            if (inner.innerHit() != null) {
                throw new IllegalArgumentException("[infino] inner_hits on the nested query on [" + inner.path() + "] is not served by the table");
            }
            String sub = relative(inner.path(), scope);
            if (sub == null) {
                throw notInNested(qb, path, "a nested query on [" + inner.path() + "], which is not under [" + scope + "]");
            }
            EntryScore score = entryScore(inner.query(), path, inner.path());
            ScoreMode mode = inner.scoreMode();
            float boost = inner.boost();
            return e -> combined(mode, entries(e, sub), score) * boost;
        }
        throw notInNested(qb, path, null);
    }

    /** Refuse a terms query whose one value is a serialized bitmap of the terms, which the table does not decode. */
    private static void refuseBitmap(TermsQueryBuilder ts) {
        if (ts.valueType() == TermsQueryBuilder.ValueType.BITMAP) {
            throw new IllegalArgumentException("[infino] a terms query on [" + ts.fieldName() + "] with value_type [bitmap] is not served by the table");
        }
    }

    /** The refusal of a clause inside a nested query the entry check does not read. */
    private static IllegalArgumentException notInNested(QueryBuilder qb, String path, String what) {
        return new IllegalArgumentException(
            "[infino] ["
                + qb.getWriteableName()
                + "]"
                + (what == null ? "" : " on " + what)
                + " inside the nested query on ["
                + path
                + "] is not served by the table; inside one it serves term, terms, match, range and exists on keyword,"
                + " numeric and boolean fields, combined by bool or a deeper nested query"
        );
    }

    /**
     * An entry holding a value of {@code field} that passes {@code test}, the
     * field read through its column (so a field masked for the user is
     * refused, and one the user may not see matches nothing). A text field
     * would be matched by its analyzed terms and a date by its parsed
     * instant, which the check does not reproduce: refused.
     */
    private Predicate<Map<String, Object>> entryValue(
        String field,
        QueryBuilder clause,
        String path,
        String scope,
        BiPredicate<Column, Object> test
    ) {
        Column c = column(field);
        if (c == null) {
            return e -> false;
        }
        if (c.fts()) {
            throw notInNested(clause, path, "the text field [" + field + "]");
        }
        if (!(c.isString() || c.isNumeric() || c.isBoolean())) {
            throw notInNested(clause, path, "the " + (c.isTimestamp() ? "date" : c.type()) + " field [" + field + "]");
        }
        String rel = relative(c.name(), scope);
        if (rel == null) {
            return e -> false;
        }
        return e -> {
            for (Object v : valuesAt(e, rel)) {
                if (test.test(c, v)) {
                    return true;
                }
            }
            return false;
        };
    }

    /** An entry with a value of the field, or of any field under it when it is an object. */
    private Predicate<Map<String, Object>> entryExists(ExistsQueryBuilder e, String path, String scope) {
        String field = e.fieldName();
        if (org.opensearch.common.regex.Regex.isSimpleMatchPattern(field)) {
            throw notInNested(e, path, "the pattern [" + field + "]");
        }
        List<String> rels = new ArrayList<>();
        Column c = resolve(field);
        if (c != null) {
            String rel = relative(c.name(), scope);
            if (rel != null) {
                rels.add(rel);
            }
        } else {
            for (Column sub : cols.values()) {
                String rel = relative(sub.name(), scope);
                if (rel != null && !sub.isList() && sub.name().startsWith(field + ".") && !rels.contains(rel)) {
                    rels.add(rel);
                }
            }
        }
        return entry -> {
            for (String rel : rels) {
                if (!valuesAt(entry, rel).isEmpty()) {
                    return true;
                }
            }
            return false;
        };
    }

    /** {@code name} relative to {@code scope}, or null when it is not under it. */
    private static String relative(String name, String scope) {
        return name.startsWith(scope + ".") ? name.substring(scope.length() + 1) : null;
    }

    /** The entries of the array of objects at {@code path} in a document or entry: one object is one entry. */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> entries(Map<String, Object> doc, String path) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Object o : valuesAt(doc, path)) {
            if (o instanceof Map<?, ?> m) {
                out.add((Map<String, Object>) m);
            }
        }
        return out;
    }

    /** Every non-null value at {@code path} under {@code node}, arrays read through, a key holding dots read as its path. */
    static List<Object> valuesAt(Object node, String path) {
        List<Object> out = new ArrayList<>();
        collect(node, path.split("\\."), 0, out);
        return out;
    }

    private static void collect(Object node, String[] parts, int at, List<Object> out) {
        if (node instanceof List<?> list) {
            for (Object o : list) {
                collect(o, parts, at, out);
            }
            return;
        }
        if (at == parts.length) {
            if (node != null) {
                out.add(node);
            }
            return;
        }
        if (node instanceof Map<?, ?> map) {
            StringBuilder key = new StringBuilder();
            for (int j = at; j < parts.length; j++) {
                if (j > at) {
                    key.append('.');
                }
                key.append(parts[j]);
                if (map.containsKey(key.toString())) {
                    collect(map.get(key.toString()), parts, j + 1, out);
                }
            }
        }
    }

    /**
     * Whether a source value equals a query value as the field indexes both:
     * a keyword its text, a long its integer part (a long field indexes 5.7
     * as 5), a double its number, a boolean its truth.
     */
    private static boolean sameValue(Column c, Object v, Object q) {
        if (v == null || q == null) {
            return false;
        }
        if (isCidr(c, q)) {
            return InfinoIp.inBlock(v, q.toString());
        }
        if (isIp(c)) {
            return InfinoIp.sameAddress(v, q);
        }
        if (c.isString()) {
            return v.toString().equals(q.toString());
        }
        if (c.isNumeric() && c.fieldType() != null && c.fieldType().rounds()) {
            Double a = kept(c, v);
            Double b = kept(c, q);
            return a != null && b != null && a.doubleValue() == b.doubleValue();
        }
        if (c.isNumeric()) {
            BigDecimal a = indexed(c, v);
            BigDecimal b = decimal(q);
            return a != null && b != null && a.compareTo(b) == 0;
        }
        if (c.isBoolean()) {
            Boolean a = truth(v);
            return a != null && a.equals(truth(q));
        }
        return false;
    }

    /** Whether a source value lies within a range, compared as the field indexes it (a keyword by its UTF-8 bytes). */
    private static boolean inRange(Column c, Object v, RangeQueryBuilder r) {
        if (v == null) {
            return false;
        }
        if (isIp(c)) {
            // An address by its key, as the statement compares it; text that is not one is in no range.
            String x;
            try {
                x = InfinoIp.keyOf(v);
            } catch (IllegalArgumentException e) {
                return false;
            }
            return within(r, b -> x.compareTo(InfinoIp.keyOf(b)));
        }
        if (c.isString()) {
            byte[] x = v.toString().getBytes(StandardCharsets.UTF_8);
            return within(r, b -> Arrays.compareUnsigned(x, b.toString().getBytes(StandardCharsets.UTF_8)));
        }
        if (c.isNumeric() && c.fieldType() != null && c.fieldType().rounds()) {
            Double x = kept(c, v);
            return x != null
                && (r.from() == null || x >= c.fieldType().lower(r.from(), r.includeLower()))
                && (r.to() == null || x <= c.fieldType().upper(r.to(), r.includeUpper()));
        }
        if (c.isNumeric()) {
            BigDecimal x = indexed(c, v);
            if (x == null) {
                return false;
            }
            return within(r, b -> {
                BigDecimal bound = decimal(b);
                if (bound == null) {
                    throw new IllegalArgumentException("[infino] the range on [" + r.fieldName() + "] has the bound [" + b + "], which is not a number");
                }
                return x.compareTo(bound);
            });
        }
        return false;
    }

    /** Whether a value, compared to each bound by {@code compareTo} (the value's order against the bound), lies within the range. */
    private static boolean within(RangeQueryBuilder r, ToIntFunction<Object> compareTo) {
        if (r.from() != null) {
            int cmp = compareTo.applyAsInt(r.from());
            if (r.includeLower() ? cmp < 0 : cmp <= 0) {
                return false;
            }
        }
        if (r.to() != null) {
            int cmp = compareTo.applyAsInt(r.to());
            if (r.includeUpper() ? cmp > 0 : cmp >= 0) {
                return false;
            }
        }
        return true;
    }

    /** A source value of a numeric field as the field indexes it: a long's integer part, a double whole. */
    private static BigDecimal indexed(Column c, Object v) {
        BigDecimal d = decimal(v);
        return d != null && "i64".equals(c.type()) ? d.setScale(0, RoundingMode.DOWN) : d;
    }

    /** A source value as a float, half_float or scaled_float field keeps it; null for one that is not a number. */
    private static Double kept(Column c, Object v) {
        if (v instanceof Map<?, ?> || v instanceof List<?> || v instanceof Boolean) {
            return null;
        }
        try {
            return c.fieldType().kept(v);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** Whether {@code value}, in a term on {@code c}, is a CIDR block: on an ip field, text with a prefix length. */
    private static boolean isCidr(Column c, Object value) {
        return isIp(c) && value != null && value.toString().indexOf('/') >= 0;
    }

    /** Whether {@code c} is an ip field's column (its element, for a list). */
    static boolean isIp(Column c) {
        InfinoNative.FieldType type = c.element().fieldType();
        return type != null && type.isIp();
    }

    /**
     * An address in a term on an ip field as a literal of the spelling the
     * column keeps it in ({@link InfinoIp#canonical}), so any spelling of it
     * finds the rows; null for text that is not an address, which no row
     * holds.
     */
    private static String ipLiteral(Object value) {
        String canonical = InfinoIp.canonical(value);
        return canonical == null ? null : literal(canonical);
    }

    /**
     * The test a CIDR block in a term on an ip field makes of a value of its
     * column: whether it lies in the block, as stock reads such a term (the
     * addresses the block covers, its host bits ignored). The column keeps
     * an IPv4 address as four decimal octets, so an IPv4 block is a prefix
     * of that text: its whole octets as written, then a partial octet as the
     * values it allows. An IPv6 address has no such prefix in its text
     * (zeros are compressed), so an IPv6 block is a pattern of the spellings
     * of its addresses ({@link InfinoIp#blockPattern}). A block too narrow for
     * one compares each address's key ({@link InfinoIp#key}) to the keys the
     * block spans, an expression of several thousand characters that every
     * table's statement is planned with. An IPv4 address reads as its
     * IPv4-mapped form either way, so a block over that range finds it.
     */
    static Function<String, String> cidr(String block) {
        // A malformed block is refused with stock's message.
        Tuple<InetAddress, Integer> parsed = InetAddresses.parseCidr(block);
        if (!(parsed.v1() instanceof Inet4Address)) {
            String pattern = InfinoIp.blockPattern(block);
            if (pattern != null) {
                String lit = literal(pattern);
                return v -> "regexp_like(" + v + ", " + lit + ")";
            }
            String[] keys = InfinoIp.blockKeys(block);
            String between = " BETWEEN '" + keys[0] + "' AND '" + keys[1] + "'";
            return v -> "(" + InfinoIp.key(v) + between + ")";
        }
        byte[] address = parsed.v1().getAddress();
        int bits = parsed.v2();
        if (bits == 0) {
            return v -> v + " NOT LIKE '%:%'";
        }
        StringBuilder whole = new StringBuilder();
        for (int i = 0; i < bits / 8; i++) {
            whole.append(address[i] & 0xff).append('.');
        }
        if (bits == 32) {
            String lit = literal(whole.substring(0, whole.length() - 1));
            return v -> v + " = " + lit;
        }
        if (bits % 8 == 0) {
            String lit = literal(whole + "%");
            return v -> v + " LIKE " + lit;
        }
        int octet = bits / 8;
        int free = 8 - bits % 8;
        int first = (address[octet] & 0xff) >> free << free;
        List<String> allowed = new ArrayList<>(1 << free);
        for (int i = 0; i < 1 << free; i++) {
            allowed.add(Integer.toString(first + i));
        }
        String pattern = "^" + whole.toString().replace(".", "\\.") + "(?:" + String.join("|", allowed) + ")" + (octet < 3 ? "\\." : "$");
        String lit = literal(pattern);
        return v -> "regexp_like(" + v + ", " + lit + ")";
    }

    private static BigDecimal decimal(Object v) {
        if (v instanceof Map<?, ?> || v instanceof List<?> || v instanceof Boolean) {
            return null;
        }
        try {
            return new BigDecimal(v.toString().trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Boolean truth(Object v) {
        if (v instanceof Boolean b) {
            return b;
        }
        String s = v.toString();
        return "true".equals(s) ? Boolean.TRUE : "false".equals(s) ? Boolean.FALSE : null;
    }

    // ---- full text ----

    private String text(String field, String value, Operator op, boolean positive) {
        return text(field, value, op, positive, false, 0);
    }

    /**
     * A match or, with {@code asPhrase}, a match_phrase on one field: on a
     * text column the engine's token query (the phrase quoted, so its terms
     * match adjacent and in order, or within {@code slop}, {@link #phrase(String, int)}),
     * on an exact column an equality of the value as given, which is what a
     * phrase over a keyword means, whatever its slop.
     */
    private String text(String field, String value, Operator op, boolean positive, boolean asPhrase, int slop) {
        Column c = column(field);
        if (c == null) {
            return NONE;
        }
        if (!c.fts()) {
            // A match on an exact column is an equality, whatever the column's type.
            return equality(field, value);
        }
        String query = asPhrase ? phrase(value, slop) : plainTerms(value);
        return query.isEmpty() ? NONE : textClause(c.name(), query, op == Operator.AND ? "and" : "or", positive);
    }

    /**
     * Whether field {@code field}, or the field it is an alias of, is listed as indexed with the engine's
     * {@code pattern} or {@code split_by_non_alpha} analyzer, read without resolving its column (which refuses some
     * fields).
     */
    private boolean patternField(String field) {
        return InfinoNative.patternField(table, field) != null;
    }

    /**
     * Whether column {@code c} is indexed with the engine's {@code pattern} or {@code split_by_non_alpha} analyzer
     * ({@link InfinoPatternAnalyzer}): whether {@link #split} names one.
     */
    private boolean pattern(Column c) {
        return split(c) != null;
    }

    /**
     * The engine analyzer text column {@code c} is indexed with when it is {@code pattern} or
     * {@code split_by_non_alpha} ({@link InfinoPatternAnalyzer}), and null for any other column. The listed names are
     * the mapping's fields, so a field named like a reserved column is looked up by its field name, not its column's
     * ({@link #keyOf}).
     */
    private Split split(Column c) {
        return c != null && c.fts() ? InfinoNative.patternFields(table).get(keyOf(c.name())) : null;
    }

    /**
     * Refuses a query on a {@code pattern} or {@code char_group} field that
     * names an analyzer of its own: the table reads the field's words with
     * the analyzer its index was built with. An analyzer served with the same
     * engine analyzer (the built-in {@code pattern}, or one the index declares
     * like the field's) reads them as the field's does, so it is served.
     */
    private void refuseOwnAnalyzer(String field, String analyzer) {
        Split split = patternField(field) ? split(column(field)) : null;
        if (analyzer == null || split == null || InfinoPatternAnalyzer.served(analyzer, indexSettings(), split)) {
            return;
        }
        throw new IllegalArgumentException(
            "[infino] a query on ["
                + field
                + "] with analyzer ["
                + analyzer
                + "] is not served: the table reads the field's words with its mapping's "
                + split.label
                + " analyzer"
        );
    }

    /**
     * Refuses a query string that names an analyzer or a quote analyzer of
     * its own when one of its clauses reaches a {@code pattern} field: a
     * clause naming the field, or one naming none over the default fields
     * {@code targets}. Stock reads that field's words with the query's
     * analyzer, as match does with its own.
     */
    private void refuseQueryAnalyzers(Node parsed, List<String> targets) {
        if (queryAnalysis.analyzer() == null && queryAnalysis.quoteAnalyzer() == null) {
            return;
        }
        List<String> reached = new ArrayList<>();
        if (InfinoLuceneQuery.searchesDefaultFields(parsed, reached)) {
            reached.addAll(targets);
        }
        for (String f : reached) {
            refuseOwnAnalyzer(f, queryAnalysis.analyzer());
            refuseOwnAnalyzer(f, queryAnalysis.quoteAnalyzer());
        }
    }

    /**
     * The analysis options of the query string being translated: its
     * {@code analyzer} and {@code quote_analyzer} (null when it names none),
     * whether it analyzes a prefix term ({@code analyze_wildcard}), the
     * {@code fuzziness} a {@code ~} with no number asks for (a
     * query_string's; AUTO unless it sets another), the {@code phrase_slop}
     * of its phrases with no {@code ~N} of their own, and the options it sets
     * on its fuzzy terms ({@link FuzzyOptions}).
     */
    private record QueryAnalysis(String analyzer, String quoteAnalyzer, boolean analyzeWildcard, Fuzziness fuzziness, int phraseSlop, FuzzyOptions fuzzy) {
        static final QueryAnalysis DEFAULTS = new QueryAnalysis(null, null, false, Fuzziness.AUTO, 0, FuzzyOptions.SERVED);
    }

    /** {@link QueryAnalysis} of the query string being translated; {@link QueryAnalysis#DEFAULTS} outside one. */
    private QueryAnalysis queryAnalysis = QueryAnalysis.DEFAULTS;

    /** The query that names a refusal of the query string being translated: query_string or simple_query_string. */
    private String queryKind = QUERY_STRING;
    private static final String QUERY_STRING = "query_string";
    private static final String SIMPLE_QUERY_STRING = "simple_query_string";

    /** How a field clause of a query string reads several tokens of one term: the query's default operator. */
    private String atomMode = "and";

    private String textClause(String column, String query, String mode, boolean positive) {
        if (columnValuesOnly) {
            throw new IllegalArgumentException(
                "[infino] a filter matching text on ["
                    + column
                    + "] ("
                    + query
                    + ") is not served with a vector query: the engine narrows its vector search by column values, and a text match is a search of its own"
            );
        }
        String inOneValue = phraseInOneValue(column, query);
        String clause = textClauseOverValues(column, query, mode, positive);
        return inOneValue == null ? clause : "(" + clause + " AND " + inOneValue + ")";
    }

    /**
     * Where a phrase of {@code query} on text column {@code column} holds
     * within one of a document's values, or null when nothing needs saying:
     * no document gives the field several values (it has no list column),
     * or the query has no phrase of two words or more. The table's text
     * index reads a document's values as one run of words, while stock keeps
     * a gap of positions between two values (the field's
     * {@code position_increment_gap}, 100 by default), so a phrase never
     * spans two of them: the words of {@code "brown fox"} found in the values
     * {@code "quick brown"} and {@code "fox jumps"} are no match (with a gap
     * of 0 they are, and nothing needs saying). A field
     * filled by {@code copy_to} holds a value from each field copied to it,
     * so it meets this on most documents. The index still finds the phrase's
     * candidates, and each document that gave several values is kept only
     * when one of them holds the words adjacent and in order, as the field's
     * analyzer reads them ({@link #phraseInValuePattern}).
     *
     * <p>Refused where that cannot be said: a phrase among other clauses of
     * one engine query, whose rows are not the phrase's own. A phrase with a
     * word the exact pattern cannot find as the analyzer finds it (one that is
     * no {@link #phrasePrefixWord}, such as {@code café} or a Chinese letter)
     * is held within one value by {@link #phraseLooselyInValuePattern}.
     */
    private String phraseInOneValue(String column, String query) {
        Column c = cols.get(fieldOf(column));
        Column list = c == null || !c.name().equals(column) ? null : listOf(cols, c);
        if (list == null || query.indexOf('"') < 0 || InfinoNative.noValueGap(table, fieldOf(column))) {
            return null;
        }
        Matcher quoted = QUOTED_RUN.matcher(query);
        List<String> phrase = null;
        boolean several = false;
        while (quoted.find()) {
            List<String> words = pattern(c) ? split(c).tokens(quoted.group(1)) : standardWords(quoted.group(1));
            if (words.size() > 1) {
                several = phrase != null;
                phrase = words;
            }
        }
        if (phrase == null) {
            return null;
        }
        String field = fieldOf(column);
        if (SLOPPY_PHRASE.matcher(query).find()) {
            // Stock's gap keeps a sloppy phrase within one value too, and no
            // pattern over the values says where its words may move to.
            throw new IllegalArgumentException(
                "[infino] a phrase with "
                    + (queryAnalysis.phraseSlop() > 0 ? "phrase_slop" : "slop")
                    + " on ["
                    + field
                    + "] is not served: some documents give the field several values, and the table cannot keep a sloppy phrase's words within one of them"
            );
        }
        if (several || !query.trim().equals(phrase(query.trim().substring(1, query.trim().length() - 1)))) {
            throw new IllegalArgumentException(
                "[infino] a phrase among other clauses on ["
                    + field
                    + "] is not served: some documents give the field several values, and the table finds a phrase within one value only for a phrase on its own"
            );
        }
        boolean exact = pattern(c) || phrase.stream().allMatch(InfinoQueryTranslator::phrasePrefixWord);
        String regex = exact ? phraseInValuePattern(phrase, split(c)) : phraseLooselyInValuePattern(phrase);
        String each = anyValue(table, null, quoteIdent(list.name()), v -> regexpMatches(v, regex));
        return "(" + quoteIdent(list.name()) + " IS NULL OR " + each + ")";
    }

    /** A double-quoted run of a query the engine reads, with the text inside it. */
    private static final Pattern QUOTED_RUN = Pattern.compile("\"([^\"]*)\"");

    /** A query the engine reads that is one phrase, with its slop if it has one ({@link #phrase(String, int)}). */
    private static final Pattern ONE_PHRASE = Pattern.compile("\"[^\"]*\"(?:~\\d+)?");

    /** A phrase's slop of 1 or more in a query the engine reads ({@link #phrase(String, int)}): its closing quote, the mark and the number. */
    private static final Pattern SLOPPY_PHRASE = Pattern.compile("\"~0*[1-9]");

    /**
     * A pattern that finds {@code words} as adjacent tokens of one value: the
     * standard analyzer's ({@link #phrasePrefixPattern}, its last word a whole
     * token, {@link #tokenEnd}), or with {@code split} set the tokens of that
     * engine analyzer, each a run of its token characters between runs of
     * the characters that part them ({@link Split#gap}).
     */
    static String phraseInValuePattern(List<String> words, Split split) {
        if (split == null) {
            String last = words.get(words.size() - 1);
            return phrasePrefixPattern(words) + tokenEnd(wordClass(last.charAt(last.length() - 1)));
        }
        StringBuilder out = new StringBuilder("(?:^|" + split.gap + ")");
        for (int i = 0; i < words.size(); i++) {
            if (i > 0) {
                out.append(split.gap).append('+');
            }
            words.get(i).codePoints().forEach(ch -> {
                if (ch >= 'a' && ch <= 'z') {
                    // Every character the analyzer lowercases to this letter: its capital, and under split_by_non_alpha the Kelvin sign too.
                    out.append('[').appendCodePoint(ch).appendCodePoint(Character.toUpperCase(ch));
                    if (split == Split.NON_ALPHA && ch == 'k') {
                        out.append(classChar(InfinoPatternAnalyzer.KELVIN_SIGN));
                    }
                    out.append(']');
                } else {
                    out.append(ch < 0x80 ? Character.toString(ch) : classChar(ch));
                }
            });
        }
        return out.append("(?:$|").append(split.gap).append(')').toString();
    }

    /**
     * A pattern that finds {@code words} in order in one value, without
     * regard to case, with nothing but characters that are no letter or digit
     * between them: for a phrase with a word the standard analyzer and
     * {@link #phraseInValuePattern} may split otherwise, such as {@code café},
     * or a Chinese or Japanese letter, which is a word of its own with no
     * space around it. It finds every value that holds the phrase, as it
     * reads no word's edges; so a document the engine matches across two
     * values is also kept when one value holds the words inside longer ones
     * ({@code xcafé crème}), which is rare.
     */
    static String phraseLooselyInValuePattern(List<String> words) {
        StringBuilder out = new StringBuilder("(?i)");
        for (int i = 0; i < words.size(); i++) {
            if (i > 0) {
                out.append("[^\\p{L}\\p{N}]*");
            }
            words.get(i).codePoints().forEach(cp -> out.append(cp < 0x80 && Character.isLetterOrDigit(cp) ? Character.toString(cp) : classChar(cp)));
        }
        return out.toString();
    }

    /**
     * Where a token whose last character is of class {@code end} ends: at the
     * end of the text; before a character no word holds that is no format
     * control and no joiner of its kind; or before such a joiner that has
     * no character of the token's kind after it (a letter after a letter
     * joiner, a digit after a digit joiner), which UAX #29 would keep in the
     * token. Where the two may differ the token reads as going on, so the
     * table misses a match rather than adds one.
     */
    private static String tokenEnd(int end) {
        String joiners = classChars(joiners(end, end));
        if (joiners.isEmpty()) {
            return "(?:$|[^\\w" + FORMAT + "])";
        }
        String kind = end == LETTER ? "\\p{L}\\p{M}" : "\\p{Nd}";
        return "(?:$|[^\\w" + FORMAT + joiners + "]|[" + joiners + "](?:$|[^" + kind + FORMAT + "]))";
    }

    /** {@link #textClause}, as the text index alone reads it: over all of a document's values as one run of words. */
    private String textClauseOverValues(String column, String query, String mode, boolean positive) {
        // A clause in filter context scores nothing: it may still be the
        // principal the rows are read through, unranked, unless another text
        // clause scores the hits.
        boolean scores = filtering == 0;
        refuseUnsearchable(column, query, mode);
        if (positive && principal == null && (scores || !filterTextIsPredicate)) {
            principal = new TextClause(column, query, mode);
            principalRanks = scores;
            return ALL;
        }
        if (positive
            && principal != null
            && principalRanks == scores
            && principal.column().equals(column)
            && "and".equals(mode)
            && ("and".equals(principal.mode()) || principalSums)) {
            if (principalSums || fuzzyQuery(query) || fuzzyQuery(principal.query())) {
                return joinSummed(column, query, mode, scores);
            }
            // A second required clause on the same column joins the principal, so
            // a ranked one's score reflects both; under all-terms mode the join
            // reads the same. A clause scoring otherwise than the principal stays apart.
            principal = new TextClause(column, principal.query() + " " + query, mode);
            return ALL;
        }
        return textPredicate(table, new TextClause(column, query, mode));
    }

    /**
     * Whether {@link #principal} is a search for any of the words of required
     * clauses on its column whose predicates keep the rows that hold them
     * all, as {@link #fuzzyClause} and {@link #joinSummed} write it: within
     * those rows its BM25 is the sum of the clauses', and a later required
     * clause on the column joins it the same way.
     */
    private boolean principalSums;

    /**
     * Required clause {@code query} under {@code mode} on the principal's
     * column, joining the principal where one of the two holds a fuzzy term
     * (or the principal already sums its clauses, {@link #principalSums}).
     * One search requiring both would hold a required fuzzy term beside
     * another clause, which the engine refuses ({@link #unsearchable}): so the
     * principal becomes a search for any of the words of both, which ranks
     * the hits by the sum of their BM25 as stock sums its required clauses,
     * and each clause keeps its rows as a predicate of its own. Where that
     * search too is past the engine (a fuzzy term beside a phrase), the clause
     * is a predicate alone, and a query read by its score is refused
     * ({@link #splitScored}): the principal's BM25 no longer holds the clause's.
     */
    private String joinSummed(String column, String query, String mode, boolean scores) {
        TextClause clause = new TextClause(column, query, mode);
        TextClause sum = new TextClause(column, principal.query() + " " + query, "or");
        if (unsearchable(sum.query(), sum.mode()) != null) {
            if (scores && splitScored == null) {
                splitScored = "[infino] a query whose required text clauses on ["
                    + fieldOf(column)
                    + "] hold a fuzzy term and a phrase is not served read by its score: the table matches the clauses one by one and cannot score them as stock sums them;"
                    + " a request sorted by a field is served";
            }
            return textPredicate(table, clause);
        }
        String kept = principalSums ? textPredicate(table, clause) : "(" + textPredicate(table, principal) + " AND " + textPredicate(table, clause) + ")";
        principal = sum;
        principalSums = true;
        return kept;
    }

    /**
     * Whether {@code query} is plain words, which {@code text_match} takes: no
     * phrase (a double quote), no run the engine reads as a required or an
     * excluded clause (a leading {@code +} or {@code -}), and no fuzzy term
     * ({@link #fuzzyQuery}). Those keep the {@code token_match} subquery,
     * which reads them: {@code text_match} reads a fuzzy term only over the
     * table's own scan, not over the rows of a search the query ranks.
     */
    static boolean plainQuery(String query) {
        if (query.indexOf('"') >= 0 || fuzzyQuery(query)) {
            return false;
        }
        for (String run : QUERY_WHITESPACE.split(query)) {
            if (!run.isEmpty() && (run.charAt(0) == '+' || run.charAt(0) == '-')) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code predicate} reads the token index through a subquery,
     * which the engine plans in a WHERE clause but not inside an aggregate's
     * expression.
     */
    static boolean readsTextIndex(String predicate) {
        // text_match is a predicate the scan answers from the index; inside an
        // aggregate's expression it would be evaluated row by row instead.
        return predicate.contains(TOKEN_LOOKUP) || predicate.contains(TEXT_PREDICATE);
    }

    /** The ids of the rows {@code predicate} keeps: from the token index for one text lookup, else from a scan it filters. */
    private String idsOf(String predicate) {
        Matcher m = TEXT_MATCH_CALL.matcher(predicate);
        if (!m.matches()) {
            return "SELECT " + OSID + " FROM " + quoteIdent(table) + " WHERE " + predicate;
        }
        String column = m.group(1).replace("\"\"", "\"");
        String words = m.group(2).replace("''", "'");
        return "SELECT " + OSID + " FROM token_match(" + literal(table) + ", " + literal(column) + ", " + literal(words) + ", " + literal(m.group(3)) + ")";
    }

    /** One {@code text_match} call exactly as {@link #textPredicate} writes it: column, plain words, mode. */
    private static final Pattern TEXT_MATCH_CALL = Pattern.compile("text_match\\(\"((?:[^\"]|\"\")*)\", '((?:[^']|'')*)', '(and|or)'\\)");
    /** The SQL keywords whose own AND would be read as a conjunction by {@link #junction}. */
    private static final Pattern AMBIGUOUS_AND = Pattern.compile("(?i)\\b(BETWEEN|CASE)\\b");

    /**
     * The statement that counts the rows of {@code table} matching {@code where}
     * up to {@code cap} from the token index, or null when {@code where} is not
     * filters joined by AND to one OR of plain-words {@code text_match} calls.
     * Each column's clauses become one {@code token_match} part (the words of
     * its any-word clauses, and of its one-word all-words clauses, merged into
     * one any-word match; another all-words clause a part of its own), each
     * under the filters. A row counts in the first part that holds it only:
     * every later part leaves out the rows an earlier part's clause matches, so
     * the parts are disjoint and their rows add up with no set of ids to keep,
     * and the cap stops the count. The scan the predicate would run instead
     * reads the rows the filters keep and matches each against every clause.
     */
    static String textCountStatement(String table, String where, long cap) {
        List<String> conjuncts = new ArrayList<>();
        if (!flatten(where, "AND", conjuncts)) {
            return null;
        }
        List<String> filters = new ArrayList<>();
        String text = null;
        for (String c : conjuncts) {
            if (!readsTextIndex(c) && !c.contains("token_match(") && !c.toUpperCase(Locale.ROOT).contains("SELECT")) {
                filters.add("(" + c + ")");
            } else if (text == null) {
                text = c;
            } else {
                return null;
            }
        }
        List<String> calls = new ArrayList<>();
        if (text == null || !flatten(text, "OR", calls)) {
            return null;
        }
        // Per column: the words any of which a row may hold, then each clause needing all of its words.
        Map<String, List<String>> anyWords = new LinkedHashMap<>();
        Map<String, List<String>> allWords = new LinkedHashMap<>();
        for (String call : calls) {
            java.util.regex.Matcher m = TEXT_MATCH_CALL.matcher(call);
            if (!m.matches()) {
                return null;
            }
            String column = m.group(1).replace("\"\"", "\"");
            String words = m.group(2).replace("''", "'");
            if (!plainQuery(words)) {
                return null;
            }
            boolean any = "or".equals(m.group(3)) || oneToken(words);
            (any ? anyWords : allWords).computeIfAbsent(column, k -> new ArrayList<>()).add(words);
            (any ? allWords : anyWords).computeIfAbsent(column, k -> new ArrayList<>());
        }
        List<TextClause> parts = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : anyWords.entrySet()) {
            if (!e.getValue().isEmpty()) {
                parts.add(new TextClause(e.getKey(), String.join(" ", e.getValue()), "or"));
            }
            for (String words : allWords.get(e.getKey())) {
                parts.add(new TextClause(e.getKey(), words, "and"));
            }
        }
        List<String> selects = new ArrayList<>();
        for (int i = 0; i < parts.size(); i++) {
            TextClause part = parts.get(i);
            List<String> conditions = new ArrayList<>(filters);
            for (TextClause earlier : parts.subList(0, i)) {
                // A row an earlier part holds; a NULL there holds no word.
                conditions.add(not(textPredicate(table, earlier)));
            }
            selects.add(
                "SELECT 1 AS one FROM token_match("
                    + literal(table)
                    + ", "
                    + literal(part.column())
                    + ", "
                    + literal(part.query())
                    + ", "
                    + literal(part.mode())
                    + ")"
                    + (conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions))
            );
        }
        if (selects.size() == 1) {
            return "SELECT COUNT(*) AS c FROM (" + selects.get(0) + " LIMIT " + cap + ") capped";
        }
        return "SELECT COUNT(*) AS c FROM (SELECT one FROM (" + String.join(" UNION ALL ", selects) + ") matched LIMIT " + cap + ") capped";
    }

    /**
     * Adds to {@code out} the parts {@code expr} joins with {@code op} at any
     * depth of parentheses holding that operator only, each with its outer
     * parentheses removed; false when a level mixes AND with OR, or holds the
     * other operator where {@code op} is asked for (an OR inside the ANDs is one
     * part: it is the OR flattened next), or a keyword whose AND is its own.
     */
    private static boolean flatten(String expr, String op, List<String> out) {
        String s = unwrap(expr.trim());
        List<String> parts = new ArrayList<>();
        String found = junction(s, parts);
        if (found == null) {
            return false;
        }
        if (found.isEmpty() || (!found.equals(op) && "AND".equals(op))) {
            if (found.isEmpty() && AMBIGUOUS_AND.matcher(s).find()) {
                return false;
            }
            out.add(s);
            return true;
        }
        if (!found.equals(op)) {
            return false;
        }
        for (String p : parts) {
            if (!flatten(p, op, out)) {
                return false;
            }
        }
        return true;
    }

    /** {@code s} without parentheses enclosing the whole of it. */
    private static String unwrap(String s) {
        while (s.length() > 1 && s.charAt(0) == '(' && closing(s, 0) == s.length() - 1) {
            s = s.substring(1, s.length() - 1).trim();
        }
        return s;
    }

    /** The index of the parenthesis closing the one at {@code open}, outside quotes; -1 when none. */
    private static int closing(String s, int open) {
        int depth = 0;
        for (int i = open; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'' || c == '"') {
                i = quoteEnd(s, i);
                if (i < 0) {
                    return -1;
                }
            } else if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return i;
            }
        }
        return -1;
    }

    /** The index of the quote closing the one at {@code start} (a doubled quote is part of the text); -1 when none. */
    private static int quoteEnd(String s, int start) {
        char q = s.charAt(start);
        for (int i = start + 1; i < s.length(); i++) {
            if (s.charAt(i) == q) {
                if (i + 1 < s.length() && s.charAt(i + 1) == q) {
                    i++;
                } else {
                    return i;
                }
            }
        }
        return -1;
    }

    /**
     * The operator joining {@code s}'s parts outside quotes and parentheses
     * ("AND" or "OR", the parts added to {@code parts}), "" when there is none,
     * null when both join them or the quotes and parentheses do not balance.
     */
    private static String junction(String s, List<String> parts) {
        String op = "";
        int depth = 0;
        int start = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'' || c == '"') {
                i = quoteEnd(s, i);
                if (i < 0) {
                    return null;
                }
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (--depth < 0) {
                    return null;
                }
            } else if (depth == 0 && Character.isWhitespace(c)) {
                String here = s.regionMatches(true, i, " AND ", 0, 5) ? "AND" : s.regionMatches(true, i, " OR ", 0, 4) ? "OR" : null;
                if (here != null) {
                    if (!op.isEmpty() && !op.equals(here)) {
                        return null;
                    }
                    op = here;
                    parts.add(s.substring(start, i));
                    i += here.length() + 1;
                    start = i + 1;
                }
            }
        }
        if (depth != 0) {
            return null;
        }
        if (!op.isEmpty()) {
            parts.add(s.substring(start));
        }
        return op;
    }

    /**
     * A clause over several {@code fields}: any of the text columns matching
     * the query (as a phrase when {@code asPhrase}), or, with
     * {@code exactToo}, any of the other columns holding the value as given
     * ({@link #exactValue}: a multi_match or a bare query-string term
     * reaches keyword, number, date and boolean fields that way; a composed
     * engine query does not). A field the table has no column for matches
     * nothing.
     */
    private String textOnFields(List<String> fields, String value, Operator op, boolean positive, boolean asPhrase, boolean exactToo) {
        return textOnFields(fields, value, op, positive, asPhrase, exactToo, false);
    }

    /**
     * As {@link #textOnFields(List, String, Operator, boolean, boolean, boolean)};
     * with {@code composed}, {@code value} is an engine query the translator
     * built itself (a query string's clauses with their sigils), sent as it is.
     */
    private String textOnFields(List<String> fields, String value, Operator op, boolean positive, boolean asPhrase, boolean exactToo, boolean composed) {
        return textOnFields(fields, value, op, positive, asPhrase, 0, exactToo, composed);
    }

    /**
     * As {@link #textOnFields(List, String, Operator, boolean, boolean, boolean, boolean)},
     * a phrase ({@code asPhrase}) matching within {@code slop} ({@link #phrase(String, int)}).
     */
    private String textOnFields(
        List<String> fields,
        String value,
        Operator op,
        boolean positive,
        boolean asPhrase,
        int slop,
        boolean exactToo,
        boolean composed
    ) {
        onFields = null;
        List<String> indexed = new ArrayList<>();
        List<String> exact = new ArrayList<>();
        List<Column> exactColumns = new ArrayList<>();
        for (String f : fields) {
            if (InfinoIndexField.NAME.equals(f)) {
                // As stock reads _index among a query's fields: one keyword value,
                // the index's name. Where it is another index's name the field
                // matches nothing and adds nothing, so the text fields still rank
                // the hits. A composed query reaches here only when none of its
                // words is this index's name (see composable).
                if (exactToo && !composed && onIndex(value, false)) {
                    exact.add(ALL);
                }
                continue;
            }
            Column c = column(f);
            if (c == null) {
                // A pattern searches the text fields it matches.
                for (String each : textColumnsMatching(f)) {
                    if (!indexed.contains(each)) {
                        indexed.add(each);
                    }
                }
                continue;
            }
            if (c.fts()) {
                indexed.add(c.name());
            } else if (exactToo) {
                // A phrase is read through the field's term query, in UTC, as stock reads it.
                String p = exactValue(f, c, value, asPhrase ? null : wordZone);
                if (p != null) {
                    exact.add(p);
                    exactColumns.add(c);
                }
            }
        }
        if (indexed.isEmpty() && exact.isEmpty()) {
            return NONE;
        }
        String mode = op == Operator.AND ? "and" : "or";
        String query = composed ? value : asPhrase ? phrase(value, slop) : plainTerms(value);
        if (query.isEmpty()) {
            // No term to match on a text column: only an exact column's equality can.
            indexed.clear();
            if (exact.isEmpty()) {
                return NONE;
            }
        }
        if (indexed.size() == 1 && exact.isEmpty()) {
            return textClause(indexed.get(0), query, mode, positive);
        }
        List<String> or = new ArrayList<>(exact);
        for (String column : indexed) {
            or.add(textClause(column, query, mode, false));
        }
        String p = or.size() == 1 ? or.get(0) : "(" + String.join(" OR ", or) + ")";
        if (indexed.size() == 1 && !exact.isEmpty() && positive && filtering == 0 && !composed) {
            // One text column beside value columns: it may rank, the values a bonus (see valueRanking).
            onFields = new ValueRanking(new TextClause(indexed.get(0), query, mode), List.copyOf(exact), List.copyOf(exactColumns), p, true);
        }
        return p;
    }

    /** The query that matches {@code value} as a phrase: the engine reads a quoted run as adjacent terms in order. */
    static String phrase(String value) {
        return "\"" + value.replace("\"", " ") + "\"";
    }

    /**
     * The query that matches {@code value} as a phrase within {@code slop}:
     * the quoted run followed by {@link #FUZZY_MARK} and the slop
     * ({@code "failed order"~2}), which the engine reads as Lucene's sloppy
     * phrase. The slop is how far the words may move from where the phrase
     * puts them, summed, so a match may have words between them or, at a
     * slop of 2 or more, in another order; it is scored by its sloppy
     * frequency, as stock scores it. Slop 0 is the plain phrase.
     */
    static String phrase(String value, int slop) {
        return slop > 0 ? phrase(value) + FUZZY_MARK + slop : phrase(value);
    }

    /** The analyzer whose words a phrase prefix reads its query in: the one a text column's index is built with. */
    private static final String STANDARD_ANALYZER = "standard";

    /**
     * The characters UAX #29 keeps inside a word when one stands alone
     * between two letters (MidLetter, MidNumLet and the single quote):
     * {@code my:dash}, {@code a·b}, {@code my.dashboard} and {@code o'reilly}
     * are each one token to Lucene's standard tokenizer and to the engine's.
     */
    private static final String LETTER_JOINERS = ":\u00B7\u0387\u055F\u05F4\u2027\uFE13\uFE55\uFF1A.'\u2018\u2019\u2024\uFE52\uFF07\uFF0E";

    /**
     * The characters UAX #29 keeps inside a word when one stands alone
     * between two digits (MidNum, MidNumLet and the single quote):
     * {@code 1,000} and {@code 7.10.2} are each one token.
     */
    private static final String DIGIT_JOINERS = ",;\u037E\u0589\u060C\u060D\u066C\u07F8\u2044\uFE10\uFE14\uFE50\uFE54\uFF0C\uFF1B.'\u2018\u2019\u2024\uFE52\uFF07\uFF0E";

    /**
     * A format control, inside a character class: a soft hyphen or a
     * zero-width joiner, which UAX #29 reads through ({@code my}, a soft
     * hyphen and {@code dash} are one token), so it never parts two words.
     */
    private static final String FORMAT = "\\p{Cf}";

    /**
     * What the standard tokenizer makes a token of though a pattern's
     * {@code \w} does not hold it, inside a character class: an emoji, a
     * flag's regional indicators and a skin tone.
     */
    private static final String EMOJI = "\\p{Extended_Pictographic}\\x{1F1E6}-\\x{1F1FF}\\x{1F3FB}-\\x{1F3FF}";

    /**
     * A character of the run between two words, where a boundary before it
     * makes it one no word holds: no format control and no emoji.
     */
    private static final String GAP_CHAR = "[^" + FORMAT + EMOJI + "]";

    /**
     * A match_phrase_prefix, as stock builds it on a text field: the words
     * the standard analyzer makes of the query, adjacent and in order, the
     * last one the start of a word. One word is the prefix of a word, as a
     * prefix query on the field is ({@link #textWordPattern}). Over several, the
     * words before the last are a phrase the token index finds, as a
     * match_phrase does, and the whole run is a pattern on each of the
     * field's values, so the last word follows the others in the same value.
     *
     * <p>Stock refuses the query on a field that is not a text one, and so
     * does the table. It is refused, too, where the table would read it
     * otherwise: an analyzer other than the standard one, a slop over
     * several words (the token index finds the words adjacent only), or a
     * word the engine's analyzer and Lucene's may split apart (any but ASCII
     * letters and digits joined as UAX #29 joins them, {@link #phrasePrefixWord}).
     * The pattern finds the words where the standard tokenizer would
     * ({@link #phrasePrefixPattern}). Stock reads the last word as
     * at most {@code max_expansions} of the words the shard's index holds
     * that start with it, the first in each segment's order; the table has
     * no such order, so it reads every word that does.
     *
     * <p>The clause scores nothing the table ranks: stock scores it by the
     * BM25 of each word the last one expands to, which only the shard's own
     * term index knows.
     */
    private String phrasePrefix(MatchPhrasePrefixQueryBuilder q) {
        String field = q.fieldName();
        Column c = column(field);
        if (c == null) {
            // Stock matches nothing on a field the index does not map.
            return NONE;
        }
        if (!c.fts()) {
            throw new IllegalArgumentException("Can only use phrase prefix queries on text fields - not on [" + field + "]");
        }
        if (pattern(c)) {
            throw new IllegalArgumentException(
                "[infino] match_phrase_prefix on ["
                    + field
                    + "] is not served: the field's "
                    + split(c).label
                    + " analyzer splits its words where the table's phrase prefix does not"
            );
        }
        if (q.analyzer() != null && !STANDARD_ANALYZER.equals(q.analyzer())) {
            throw new IllegalArgumentException(
                "[infino] match_phrase_prefix with analyzer [" + q.analyzer() + "] is not served: the table reads the query's words with the standard analyzer"
            );
        }
        List<String> words = standardWords(String.valueOf(q.value()));
        if (words.isEmpty()) {
            return q.zeroTermsQuery() == ZeroTermsQuery.ALL ? ALL : NONE;
        }
        for (String w : words) {
            if (!phrasePrefixWord(w)) {
                throw new IllegalArgumentException(
                    "[infino] match_phrase_prefix on ["
                        + field
                        + "] is not served for the word ["
                        + w
                        + "]: only words of ASCII letters and digits, with _ . ' : , ; inside, are read as stock reads them"
                );
            }
        }
        if (words.size() == 1) {
            return phrasePrefixMatches(quoteIdent(c.name()), words);
        }
        if (q.slop() > 0) {
            throw new IllegalArgumentException("[infino] match_phrase_prefix with slop over several words is not served: the token index finds the words adjacent only");
        }
        List<String> leading = words.subList(0, words.size() - 1);
        String inOneValue = anyValue(c, v -> phrasePrefixMatches(v, words));
        if (inOneValue == null) {
            return null;
        }
        return "(" + textClause(c.name(), phrase(String.join(" ", leading)), "and", false) + " AND " + inOneValue + ")";
    }

    /**
     * Whether a column expression holds {@code words} as {@link #phrasePrefixPattern}
     * finds them. The first word alone, a plain run of characters, goes
     * first: the regular-expression engine looks such a run up quickly, and
     * the engine reads the full pattern only on the rows it leaves, which
     * are all a match can be in.
     */
    private static String phrasePrefixMatches(String value, List<String> words) {
        return "(" + regexpMatches(value, quoteWord(words.get(0))) + " AND " + regexpMatches(value, phrasePrefixPattern(words)) + ")";
    }

    /**
     * Whether a word of a match_phrase_prefix is one token to both analyzers,
     * so the table finds it where stock does: ASCII letters and digits, with
     * {@code _} or a character of {@link #LETTER_JOINERS} or
     * {@link #DIGIT_JOINERS} inside, starting and ending with a letter, a
     * digit or {@code _}, and no longer than {@link #MAX_TOKEN_CHARS}. The
     * word is one Lucene made, so a joiner in it stands where UAX #29 keeps
     * it ({@code 7.10}, {@code o'reilly}); the engine's tokenizer follows the
     * same rules, so it keeps the word whole too. A letter outside ASCII may
     * be split otherwise by the two ({@code café} is refused).
     */
    static boolean phrasePrefixWord(String word) {
        if (word.isEmpty() || word.length() > MAX_TOKEN_CHARS) {
            return false;
        }
        if (wordClass(word.charAt(0)) == 0 || wordClass(word.charAt(word.length() - 1)) == 0) {
            return false;
        }
        for (int i = 0; i < word.length(); i++) {
            char ch = word.charAt(i);
            if (wordClass(ch) == 0 && LETTER_JOINERS.indexOf(ch) < 0 && DIGIT_JOINERS.indexOf(ch) < 0) {
                return false;
            }
        }
        return true;
    }

    /** {@link #wordClass} of an ASCII letter. */
    private static final int LETTER = 1;
    /** {@link #wordClass} of an ASCII digit. */
    private static final int DIGIT = 2;
    /** {@link #wordClass} of {@code _}, which UAX #29 joins to letters, digits and itself. */
    private static final int CONNECTOR = 3;

    /** The UAX #29 class of a character a {@link #phrasePrefixWord} may start or end with, or 0 for any other. */
    private static int wordClass(char ch) {
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')) {
            return LETTER;
        }
        if (ch >= '0' && ch <= '9') {
            return DIGIT;
        }
        return ch == '_' ? CONNECTOR : 0;
    }

    /**
     * The characters that keep a word whole when one stands alone between
     * a character of class {@code before} and one of class {@code after}:
     * the letter joiners between two letters, the digit joiners between two
     * digits, none otherwise ({@code x.10} is two tokens, {@code 10:30} too).
     */
    private static String joiners(int before, int after) {
        if (before == LETTER && after == LETTER) {
            return LETTER_JOINERS;
        }
        if (before == DIGIT && after == DIGIT) {
            return DIGIT_JOINERS;
        }
        return "";
    }

    /**
     * A pattern that finds {@code words} where the standard tokenizer makes
     * them adjacent tokens, the last one only the start of a token. Lucene
     * reads a word by UAX #29, where a {@code \b} would not do:
     * <ul>
     *   <li>the first word starts a token: at the start, after a character
     *   no word holds, or after a joiner that has no letter (or digit, as the
     *   word starts) before it. {@code dash} does not start a token in
     *   {@code my.dashboard}, nor {@code 10} in {@code 7.10.2}, nor
     *   {@code 000} in {@code 1,000}; {@code 30} does in {@code 10:30};</li>
     *   <li>between two words stands a run of characters no token holds: a
     *   joiner alone between the two ends ({@code my.dash}) keeps them one
     *   word; an emoji, a flag or a skin tone is a token, so it parts them;
     *   and an {@code _} is dropped inside the run ({@code my _ dash}), but
     *   joins the word it touches ({@code my_ dash}).</li>
     * </ul>
     * A character UAX #29 may join a word to, though a pattern reads it as
     * none (a letter of another script, a combining mark, a format control),
     * is read as joined, so where the two differ the table misses a hit
     * rather than adds one. Each word is one {@link #phrasePrefixWord} takes.
     *
     * <p>The engine compiles the pattern again for each batch of rows it
     * reads, and a character class over all of Unicode's word characters
     * costs several times what the rest of the pattern does to compile. So
     * the pattern names what no word holds by a word boundary ({@code \b}
     * where a word character meets another, {@code \B} where it does not)
     * beside a small class, never by a class such as {@code [^\w]}; and only
     * the words are read without regard to case, not the classes.
     */
    static String phrasePrefixPattern(List<String> words) {
        String first = words.get(0);
        StringBuilder out = new StringBuilder(tokenStart(wordClass(first.charAt(0)))).append(quoteWord(first));
        for (int i = 1; i < words.size(); i++) {
            String before = words.get(i - 1);
            String word = words.get(i);
            int end = wordClass(before.charAt(before.length() - 1));
            int start = wordClass(word.charAt(0));
            out.append(wordGap(joiners(end, start))).append(quoteWord(word));
        }
        return out.toString();
    }

    /**
     * Where a token starts, before a word whose first character, a word
     * character, is of class {@code start}: the start of the text; a
     * character that is no word character (the boundary says so), no format
     * control and no joiner to the word; or such a joiner, with the start of
     * the text before it, a character that is no word character (no boundary
     * between it and the joiner), or a word character of another kind than
     * the word's first. That kind is a digit or {@code _} before a letter, a
     * letter or {@code _} before a digit; the letters are ASCII only, so
     * {@code é.10} misses a hit stock finds ({@code 10} starts a token there).
     */
    private static String tokenStart(int start) {
        String joiners = classChars(joiners(start, start));
        String breaks = "[^" + joiners + FORMAT + "]\\b";
        if (joiners.isEmpty()) {
            return "(?:^|" + breaks + ")";
        }
        String otherKind = start == LETTER ? "[\\p{Nd}\\p{Pc}]" : "[A-Za-z\\p{Pc}]";
        return "(?:^|" + breaks + "|(?:^|[^" + FORMAT + "]\\B|" + otherKind + ")[" + joiners + "])";
    }

    /**
     * The run between two adjacent words, after a word that ends in a word
     * character: two or more characters no token holds, any of them but the
     * ends an {@code _} (each other one no word character: a boundary before
     * the first, none between two such, one on each side of an {@code _});
     * or one, which is none of {@code joiners}.
     */
    private static String wordGap(String joiners) {
        String single = "[^" + FORMAT + EMOJI + classChars(joiners) + "]";
        return "(?:\\b" + GAP_CHAR + "(?:\\B" + GAP_CHAR + "|\\b_+\\b" + GAP_CHAR + ")+|\\b" + single + ")";
    }

    /** {@code chars} for a pattern's character class: the ASCII ones as they are, any other as an escape. */
    private static String classChars(String chars) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < chars.length(); i++) {
            char ch = chars.charAt(i);
            out.append(ch < 0x80 ? String.valueOf(ch) : String.format(Locale.ROOT, "\\x{%04X}", (int) ch));
        }
        return out.toString();
    }

    /**
     * A {@link #phrasePrefixWord} as a pattern of itself, read without regard
     * to case: a {@code .} escaped, a character past ASCII as an escape.
     */
    private static String quoteWord(String word) {
        StringBuilder out = new StringBuilder("(?i:");
        for (int i = 0; i < word.length(); i++) {
            char ch = word.charAt(i);
            out.append(ch == '.' ? "\\." : classChars(String.valueOf(ch)));
        }
        return out.append(')').toString();
    }

    /**
     * Whether {@code value} is a term a text column's index may hold: the
     * standard analyzer keeps it whole, as one word, and lowercase, so it is
     * the term itself. Under {@code caseInsensitive} its case does not count.
     */
    static boolean standardTerm(String value, boolean caseInsensitive) {
        List<String> words = InfinoLuceneQuery.standardTokens(value);
        return words.size() == 1 && words.get(0).equals(caseInsensitive ? value.toLowerCase(Locale.ROOT) : value);
    }

    /** The words Lucene's standard tokenizer makes of {@code text}, in order. */
    static List<String> standardWords(String text) {
        List<String> words = new ArrayList<>();
        try (StandardTokenizer tokenizer = new StandardTokenizer()) {
            CharTermAttribute term = tokenizer.addAttribute(CharTermAttribute.class);
            tokenizer.setReader(new StringReader(text));
            tokenizer.reset();
            while (tokenizer.incrementToken()) {
                words.add(term.toString());
            }
            tokenizer.end();
        } catch (IOException e) {
            // A string reader does not fail.
            throw new UncheckedIOException(e);
        }
        return words;
    }

    /** A closed phrase of a simple_query_string with no escape in it, whose words are no operators in either syntax. */
    private static final Pattern SIMPLE_PHRASE = Pattern.compile("\"[^\"\\\\]*\"");

    /**
     * A query string word's syntax around its text: sigils, parentheses and
     * quotes, and a trailing boost or fuzziness ({@code 500^2}, {@code 500~}),
     * which no value holds: the parser reads {@code 500^2} as the word 500.
     */
    private static final Pattern QUERY_WORD_EDGES = Pattern.compile("^[-+!(\"]+|(?:[)\"]*[\\^~][0-9.]*)?[)\"]*$");

    /**
     * The farthest from the epoch, either way, a date written as text in a
     * statement may be, in milliseconds: the engine reads a date literal as
     * nanoseconds in a long, which reach from 1677 to 2262. A date past it is
     * written as its milliseconds ({@link #instantLiteral}).
     */
    private static final long COMPARABLE_MILLIS = Long.MAX_VALUE / 1_000_000L;

    private static final BigDecimal LONG_MIN = BigDecimal.valueOf(Long.MIN_VALUE);
    private static final BigDecimal LONG_MAX = BigDecimal.valueOf(Long.MAX_VALUE);

    /** What separates the runs of an engine text query: Unicode white space, as the engine splits it. */
    private static final Pattern QUERY_WHITESPACE = Pattern.compile("(?U)\\s+");

    /**
     * {@code text} as an engine text query of plain terms. The engine reads a
     * run's leading {@code +} or {@code -} as a required or an excluded clause
     * and a double quote as the bound of a phrase; a match's text means none
     * of that ({@code -error timeout} is the two words, not "timeout and not
     * error"), and an id holding one ({@code +15551234}) is just the id.
     * The engine reads a run ending in {@code ~} and a number as a fuzzy
     * term ({@link #FUZZY_MARK}); a match's text means none of that either
     * ({@code disk~1} is the words disk and 1). None of these characters is
     * part of a term, so the terms are those of the text. Empty when the
     * text holds no term at all.
     */
    static String plainTerms(String text) {
        StringBuilder out = new StringBuilder();
        for (String run : QUERY_WHITESPACE.split(text.replace('"', ' ').replace(FUZZY_MARK, ' '))) {
            int start = 0;
            while (start < run.length() && (run.charAt(start) == '+' || run.charAt(start) == '-')) {
                start++;
            }
            if (start < run.length()) {
                if (out.length() > 0) {
                    out.append(' ');
                }
                out.append(run, start, run.length());
            }
        }
        return out.toString();
    }

    /** One atom of a query string: its polarity, the field it names (null for the default fields), its text and, quoted, its slop. */
    private record Atom(char sigil, String field, String text, boolean quoted, int slop) {}

    /**
     * A query string, read as Lucene reads it ({@link InfinoLuceneQuery}) and
     * served clause by clause: a clause on the default fields goes to the
     * engine's token index, and a group whose clauses are all plain terms or
     * phrases on the default fields goes as one engine query with the
     * {@code +} / {@code -} sigils Lucene's clause list maps to; a
     * {@code field:} clause is a predicate on that column (text columns
     * through the token index, exact columns as an equality, a pattern or a
     * range); a wildcard or regular expression on a text column matches a
     * term of its text; {@code _exists_:field} is a null check; a range or
     * comparison on a date column takes date math. Boosts change nothing
     * here and are dropped. A phrase is read within its slop ({@link #slop(Term)}).
     * A range without a field is refused with the clause named. {@code minimumShouldMatch} applies to the optional
     * clauses of the top level only, as stock applies it to the query the
     * string parses to when that query is a clause list; where the plugin
     * cannot tell that list's clauses as stock counts them, it is refused
     * (see {@link #refuseUncountedClauses}). {@code simple} is a
     * simple_query_string, which has no default field of its own.
     * {@code asked} is the query's {@code lenient}, null when it sets none;
     * {@code zone} its {@code time_zone}, null when it sets none.
     */
    private String queryString(
        String query,
        String defaultField,
        List<String> fields,
        Operator op,
        String minimumShouldMatch,
        boolean simple,
        Boolean asked,
        boolean positive,
        ZoneId zone,
        QueryAnalysis analysis
    ) {
        String q = query == null ? "" : query.trim();
        if (q.isEmpty()) {
            return NONE;
        }
        // A simple_query_string's *:* is the prefix *: on each field, as the
        // simple parser reads it, not every document.
        if ("*".equals(q) || (!simple && "*:*".equals(q))) {
            return ALL;
        }
        List<String> named = namedFields(fields, defaultField);
        boolean was = lenient;
        ZoneId wasZone = wordZone;
        ZoneId wasFieldZone = fieldZone;
        fieldZone = zone;
        QueryAnalysis wasAnalysis = queryAnalysis;
        String wasKind = queryKind;
        queryAnalysis = analysis;
        queryKind = simple ? SIMPLE_QUERY_STRING : QUERY_STRING;
        lenient = lenient(asked, named, !simple && IndexSettings.QUERY_STRING_LENIENT_SETTING.get(indexSettings()));
        // OpenSearch's own field-pattern matcher, named in full: this class's Regex is a query node.
        wordZone = defaultField != null && !org.opensearch.common.regex.Regex.isSimpleMatchPattern(defaultField) ? zone : null;
        try {
            return queryString(q, named, defaultField == null && fields.isEmpty(), op, minimumShouldMatch, simple, positive);
        } finally {
            lenient = was;
            wordZone = wasZone;
            fieldZone = wasFieldZone;
            queryAnalysis = wasAnalysis;
            queryKind = wasKind;
        }
    }

    /**
     * {@link #queryString(String, String, List, Operator, String, boolean, Boolean, boolean)} over the fields {@code named}, its leniency set;
     * {@code byDefault} when they are the index's default fields, the query naming none.
     */
    private String queryString(String q, List<String> named, boolean byDefault, Operator op, String minimumShouldMatch, boolean simple, boolean positive) {
        List<String> fields = searchedFields(named, byDefault);
        // Stock's parser splits on operators, not on white space: a run of
        // words with no operator between them is one clause, its words read
        // together, which on a keyword, number or date field is one value
        // ("disk full" is the keyword "disk full", not "disk" or "full"). On
        // text fields alone that reads as a clause per word, the tree's
        // usual shape; beside a field that reads a value whole, the tree
        // keeps each run as one term (simple_query_string has no runs).
        boolean runs = !simple && joinsRuns(q, op, fields);
        if (runs && minimumShouldMatch != null) {
            // The tree has a clause per word where stock counts the run as one:
            // the cases it names are refused with its reasons.
            refuseUncountedClauses(InfinoLuceneQuery.parseTop(q, op), q, minimumShouldMatch, simple, oneField(named), fields);
            throw new InfinoLuceneQuery.Malformed(
                "["
                    + q
                    + "] searches keyword, number or date fields ("
                    + String.join(", ", named)
                    + ") with words that have no operator between them and minimum_should_match ["
                    + minimumShouldMatch
                    + "]: stock reads such a run of words as one value on those fields, which the plugin does not tell apart from a clause per word; "
                    + "put AND or OR between the words, or name only text fields"
            );
        }
        // Only where the hits rank, and not under minimum_should_match: stock
        // counts a run over several fields as one clause, matching fields or not.
        // Which clauses a simple string drops is set by every field it reaches,
        // before the fields that match no row are left out below.
        Wordless wordless = textOnly(fields) ? Wordless.DROPPED : Wordless.KEPT;
        boolean prune = minimumShouldMatch == null;
        List<String> targets = positive && filtering == 0 && prune && valueTargets(fields, q)
            ? liveTargets(parsed(q, op, runs, simple, wordless, fields, prune).node(), fields, q, op)
            : fields;
        if (targets.size() < fields.size()) {
            runs = !simple && joinsRuns(q, op, targets);
        }
        searched = targets;
        // A clause with no word stays only where one of the fields left reads
        // it whole: once a keyword field is left out because no row matches
        // there, or beside a number field that cannot read it, it matches nothing.
        InfinoLuceneQuery.Parsed top = parsed(q, op, runs, simple, wordless, targets, prune);
        if (top.emptyGroup() && !simple) {
            throw new InfinoLuceneQuery.Malformed("[" + q + "] has an empty group (), which stock fails to parse");
        }
        Node parsed = top.node();
        refuseQueryAnalyzers(parsed, targets);
        if (minimumShouldMatch == null) {
            return node(parsed, targets, positive, q, op);
        }
        refuseUncountedClauses(top, q, minimumShouldMatch, simple, oneField(named), targets);
        // Stock applies the value only to a clause list; a lone clause with +
        // is a list of that one required clause, with no optional one.
        Bool b = top.requiredAlone() ? new Bool(List.of(parsed), List.of(), List.of()) : parsed instanceof Bool list ? list : null;
        if (b == null) {
            return node(parsed, targets, positive, q, op);
        }
        // Stock's analysis makes no clause of a blank phrase on text, so it is not counted.
        List<Node> counted = b.should().stream().filter(s -> !tokenless(s, targets)).toList();
        if (counted.size() < b.should().size()) {
            b = new Bool(b.must(), counted, b.mustNot());
        }
        int required = countedShouldMatch(b.should().size(), minimumShouldMatch);
        if (required > b.should().size()) {
            // More than there are, or any where none is optional (default_operator
            // AND, or only prohibited clauses): stock matches nothing. Stock builds
            // every clause first, so one the table cannot take is still refused.
            return node(parsed, targets, false, q, op) == null ? null : NONE;
        }
        if (required > 1 || (required == 1 && !b.must().isEmpty())) {
            // One optional clause, with none required, is what the list already asks.
            return atLeastOptional(b, required, targets, positive, q, op);
        }
        return node(parsed, targets, positive, q, op);
    }

    /**
     * The tree of query string {@code q}: a simple_query_string's in its own
     * syntax, with the operators {@link #simpleFlags} turns on, a clause
     * with no word read as {@code wordless} says over {@code targets}, a
     * clause that matches nothing folded away with {@code prune}; a
     * query_string's in Lucene's classic syntax, each run one term with
     * {@code runs}.
     */
    private InfinoLuceneQuery.Parsed parsed(String q, Operator op, boolean runs, boolean simple, Wordless wordless, List<String> targets, boolean prune) {
        return simple
            ? InfinoLuceneQuery.parseSimple(q, op, simpleFlags, wordless, text -> readsWhole(targets, text), prune)
            : InfinoLuceneQuery.parseTop(q, op, runs);
    }

    /**
     * Whether one of {@code targets} reads {@code text} as one whole value,
     * as stock's term query on that field would: a keyword column, a number,
     * date, boolean or ip column that can read it as its type, or
     * {@code _index} when it is this index's name. A text column makes no
     * value of it, and a field the table has no column of adds nothing.
     */
    private boolean readsWhole(List<String> targets, String text) {
        for (String f : targets) {
            if (InfinoIndexField.NAME.equals(f)) {
                if (onIndex(text, false)) {
                    return true;
                }
                continue;
            }
            Column c = column(f);
            if (c != null && !c.fts() && readable(c.element(), text)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether every one of {@code fields} reads a query's text with the
     * standard analyzer: a text column, or a name the table has no column
     * of (it adds nothing). A keyword, number, date or boolean column reads
     * the text whole, and so does {@code _index}.
     */
    private boolean textOnly(List<String> fields) {
        for (String f : fields) {
            if (InfinoIndexField.NAME.equals(f)) {
                return false;
            }
            Column c = column(f);
            if (c != null && !c.fts()) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code targets} without the columns that read a value whole (keyword,
     * number, date, boolean) where none of the query's clauses on the
     * default fields matches a row: as stock reads it, such a field adds
     * no hit and no score (its term query matches nothing, so the clause's
     * dis_max is its other fields'), and without it the query is read over
     * the text columns, which rank it. A value such a field cannot read is
     * refused here as it is where the query is read, unless the query is
     * lenient. One read of the table asks for any row the clauses match
     * there (a value, a pattern); the table as a search reads it.
     *
     * <p>TODO(engine): one multi-column search with per-column scoring
     * (infino-ai/infino#1540; BM25 on text columns, a constant on keyword, number and date
     * columns, combined by dis_max and tie_breaker) would replace this read
     * and {@link ValueRanking}. The read and the search are two reads of the
     * table, so a row written between them that matches only on a keyword
     * field can be left out of the hits.
     */
    private List<String> liveTargets(Node parsed, List<String> targets, String q, Operator op) {
        List<String> values = new ArrayList<>();
        List<String> text = new ArrayList<>();
        for (String f : targets) {
            // _index has no column; its words are matched against the index's name, never probed.
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c != null && !c.fts()) {
                values.add(f);
            } else {
                text.add(f);
            }
        }
        List<Node> leaves = defaultFieldLeaves(parsed, new ArrayList<>());
        if (leaves.stream().noneMatch(l -> l instanceof Term)) {
            // Patterns alone: stock scores each match the same, and over the text
            // columns alone they rank no better, so the read could change nothing.
            return targets;
        }
        List<String> or = new ArrayList<>();
        for (Node leaf : leaves) {
            String p = node(leaf, values, false, q, op);
            if (p == null) {
                // A clause the table cannot take on those columns is refused as the query is read.
                return targets;
            }
            if (!NONE.equals(p)) {
                or.add(p);
            }
        }
        if (or.isEmpty()) {
            return text;
        }
        // Only the rows the query may return matter: those its enclosing must and filter clauses keep.
        List<String> and = new ArrayList<>();
        and.add(or.size() == 1 ? or.get(0) : "(" + String.join(" OR ", or) + ")");
        and.addAll(enclosingConstraints());
        if (!rows.apply("SELECT 1 AS infino_hit FROM " + quoteIdent(table) + " WHERE " + String.join(" AND ", and) + " LIMIT 1").isEmpty()) {
            return targets;
        }
        return text;
    }

    /**
     * Whether a query string's tree keeps each run as one term: where a run
     * reaches a field that reads a value whole, a default field among
     * {@code targets} or a field a group names ({@code level:(disk full)}).
     */
    private boolean joinsRuns(String q, Operator op, List<String> targets) {
        if (!InfinoLuceneQuery.hasRun(q)) {
            return false;
        }
        // _index reads a value whole too: a run there is one value, never one of its words.
        return valueTargets(targets, q)
            || targets.contains(InfinoIndexField.NAME)
            || runOnValueField(InfinoLuceneQuery.parseTop(q, op, true).node());
    }

    /** Whether {@code n} holds a run on a named field that reads a value whole. */
    private boolean runOnValueField(Node n) {
        if (n instanceof Bool b) {
            for (List<Node> clauses : List.of(b.must(), b.should(), b.mustNot())) {
                for (Node c : clauses) {
                    if (runOnValueField(c)) {
                        return true;
                    }
                }
            }
            return false;
        }
        if (n instanceof Term t && t.field() != null && !t.quoted() && QUERY_WHITESPACE.matcher(t.text()).find()) {
            if (InfinoIndexField.NAME.equals(t.field())) {
                return true; // _index reads a value whole: _index:(a b) is the one value "a b"
            }
            Column c = column(t.field());
            return c != null && !c.fts();
        }
        return false;
    }

    /** The clauses of {@code n} on the default fields (no field of their own), at any depth, into {@code out}. */
    private static List<Node> defaultFieldLeaves(Node n, List<Node> out) {
        if (n instanceof Bool b) {
            for (List<Node> clauses : List.of(b.must(), b.should(), b.mustNot())) {
                for (Node c : clauses) {
                    defaultFieldLeaves(c, out);
                }
            }
        } else if ((n instanceof Term t && t.field() == null) || (n instanceof Wildcard w && w.field() == null) || (n instanceof Regex r && r.field() == null)) {
            out.add(n);
        }
        return out;
    }

    /**
     * The fields or patterns a query string's clauses without a field
     * search, as stock picks them: its {@code default_field}, else its
     * {@code fields}, else the index's default ones
     * ({@code index.query.default_field}, every field unless set).
     */
    private List<String> namedFields(List<String> fields, String defaultField) {
        if (defaultField != null) {
            return List.of(defaultField);
        }
        return fields.isEmpty() ? defaultFields() : fields;
    }

    /** The fields a query naming none searches: the index's {@code index.query.default_field}, without their boosts. */
    private List<String> defaultFields() {
        return new ArrayList<>(defaultFieldWeights().keySet());
    }

    /**
     * The index's {@code index.query.default_field}, each name (or pattern)
     * with its boost, as stock reads the setting: an entry {@code title^2}
     * is the field {@code title} weighing 2, any other weighing 1. In the
     * setting's order.
     */
    private Map<String, Float> defaultFieldWeights() {
        List<String> entries = IndexSettings.DEFAULT_FIELD_SETTING.get(indexSettings());
        Map<String, Float> weights = QueryParserHelper.parseFieldsAndWeights(entries);
        Map<String, Float> ordered = new LinkedHashMap<>();
        for (String entry : entries) {
            int caret = entry.indexOf('^');
            String name = caret < 0 ? entry : entry.substring(0, caret);
            ordered.putIfAbsent(name, weights.get(name));
        }
        return ordered;
    }

    /** The fields a full-text query searches with their boosts: those it names, else the index's default ones. */
    private Map<String, Float> weighted(Map<String, Float> named) {
        return named.isEmpty() ? defaultFieldWeights() : named;
    }

    /** The settings of the index the table backs, as the node last saw them; empty (every setting its default) when it knows none. */
    private Settings indexSettings() {
        return InfinoPlugin.tables().indexSettings(table);
    }

    /**
     * Whether a full-text query over the fields {@code named} is lenient, as
     * stock decides it: as the query asks ({@code asked}), else always over
     * every field ({@code *}), else {@code byDefault}.
     */
    private static boolean lenient(Boolean asked, List<String> named, boolean byDefault) {
        if (asked != null) {
            return asked;
        }
        return named.contains(ALL_FIELDS) || byDefault;
    }

    /**
     * The fields a full-text query over {@code named} searches, each once, as
     * stock expands them: a name is that field (one the table has no column
     * of matches nothing there); a pattern is every field it matches, other
     * than the table's own columns, a list column, a vector field (stock
     * cannot search one by its value) and a field masked for the user, which
     * is left out rather than matched by its clear values; {@code *} leaves
     * out the metadata fields too. A field and an alias of it are one field.
     * A keyword multi-field ({@code message.keyword}) is a field of its own,
     * its whole value. A multi-field the table keeps no column of (a text
     * one with its own analyzer, or a normalized keyword) is left out under
     * {@code *} and under the index's default fields ({@code byDefault}),
     * which reach every field, so the search reads the fields it can rather
     * than failing for one the request never named; stock would search it
     * too, so such a field's own matches (a stemmed word) are missed. A
     * pattern the request names that matches one is refused, as a query
     * naming the field is.
     */
    private List<String> searchedFields(List<String> named, boolean byDefault) {
        // Kept in order, and looked up by hash: under the index's default fields
        // a session table's thousand-odd columns are each checked against the
        // others, once per index a search reads.
        Set<String> out = new LinkedHashSet<>();
        Set<SearchedColumn> seen = new HashSet<>();
        for (String f : named) {
            if (!isPattern(f)) {
                out.add(f);
                continue;
            }
            for (String key : matching(f, byDefault)) {
                Column c = cols.get(key);
                // An alias reads its field's column as the field does: the same field.
                if (!out.contains(key) && seen.add(new SearchedColumn(c.name(), c.fts()))) {
                    out.add(key);
                }
            }
        }
        return new ArrayList<>(out);
    }

    /** A column a full-text query searches, as {@link #searchedFields} tells a field from an alias of it. */
    private record SearchedColumn(String name, boolean fts) {}

    /** Whether {@code f} is a field pattern ({@code ti*}, {@code *}) rather than a name. */
    private static boolean isPattern(String f) {
        // OpenSearch's own field-pattern matcher, named in full: this class's Regex is a query node.
        return org.opensearch.common.regex.Regex.isSimpleMatchPattern(f);
    }

    /**
     * Every field the pattern {@code f} matches, by each name the table
     * reads it under, as stock's {@code simpleMatchToIndexNames} lists them:
     * a field and an alias of it both, and a keyword multi-field. Left out,
     * as {@link #searchedFields} says: the table's own columns, a list
     * column, a vector field, a field masked for the user, and under
     * {@code *} the metadata fields. A multi-field the table keeps no column
     * of is refused, unless {@code f} is {@code *} or one of the index's
     * default fields ({@code byDefault}).
     */
    private List<String> matching(String f, boolean byDefault) {
        boolean every = ALL_FIELDS.equals(f);
        for (String sub : InfinoNative.multiFields(table)) {
            if (!every && !byDefault && !cols.containsKey(sub) && org.opensearch.common.regex.Regex.simpleMatch(f, sub)) {
                refuseColumnless(sub);
            }
        }
        List<String> out = new ArrayList<>();
        for (Map.Entry<String, Column> entry : cols.entrySet()) {
            String key = entry.getKey();
            Column c = entry.getValue();
            if (RESERVED_COLUMNS.contains(c.name())
                || c.isList()
                || c.vector()
                || (c.masked() && !trusted)
                || (every && key.startsWith(METADATA_PREFIX))
                || !org.opensearch.common.regex.Regex.simpleMatch(f, key)) {
                continue;
            }
            out.add(key);
        }
        return out;
    }

    /**
     * The {@code targets} a bare {@code word} may match: every text and
     * keyword column, and a number, date or boolean column only where the
     * word reads as its type ({@link #readable}); the others add nothing.
     */
    private List<String> reaching(List<String> targets, String word) {
        List<String> out = new ArrayList<>();
        for (String f : targets) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c == null || c.fts() || keyword(c.element()) || readable(c.element(), word)) {
                out.add(f);
            }
        }
        return out;
    }

    /**
     * Whether a word of the query string {@code q} may match one of
     * {@code targets} that has no text index, which reads a value whole: a
     * keyword column always may, a number, date or boolean column when a word
     * reads as its type ({@link #readable}). A run of words (white space
     * inside) is never a number, date or boolean, so only a column that may
     * match a word tells a run apart from a clause per word.
     */
    private boolean valueTargets(List<String> targets, String q) {
        String[] words = QUERY_WHITESPACE.split(q.trim());
        for (String f : targets) {
            // _index is matched against the index's name (see composable), not read from a column.
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c == null || c.fts()) {
                continue;
            }
            if (keyword(c.element())) {
                return true;
            }
            for (String w : words) {
                if (readable(c.element(), QUERY_WORD_EDGES.matcher(w).replaceAll(""))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether a column with no text index reads any text as a value, as a
     * keyword field does: a string column other than an ip address, which
     * reads only an address or a CIDR block ({@link #readable}).
     */
    private static boolean keyword(Column t) {
        return t.isString() && !ip(t);
    }

    /** Whether a column holds an ip field's addresses. */
    private static boolean ip(Column t) {
        return t.fieldType() != null && t.fieldType().isIp();
    }

    /** Whether a column with no text index reads {@code value} as one of its values, as stock's term query on its field would. */
    private boolean readable(Column t, String value) {
        if (t.isString()) {
            // A CIDR block is a value of an ip field too, the addresses in it.
            return !ip(t) || value.indexOf('/') >= 0 || InetAddresses.isInetAddress(value);
        }
        if (t.isNumeric()) {
            if (wholeNumbers(t) && !InfinoNative.intFields(table).contains(fieldOf(t.name()))) {
                // A long field reads a term as a whole number in its range ("7d" is none); a
                // decimal it reads too, and matches nothing. An integer, short or byte field
                // reads it as a double first, as the number fields below do ("7d" is 7).
                BigDecimal d = decimal(value);
                return d != null && (d.stripTrailingZeros().scale() > 0 || fitsLong(d));
            }
            // A double, float or scaled_float field reads a term as Java reads a double, "7d" included.
            String n = number(value);
            return n != null && Double.isFinite(Double.parseDouble(n));
        }
        if (t.isBoolean()) {
            return Boolean.TRUE.toString().equals(value) || Boolean.FALSE.toString().equals(value);
        }
        if (t.isTimestamp()) {
            return dateLiteral(value, t.dateFormat(), false, null) != null && dateLiteral(value, t.dateFormat(), true, null) != null;
        }
        return false;
    }

    /**
     * A full-text query's value on {@code field}, a column with no text
     * index, as stock reads it there (the field's own term query): a keyword
     * field holding the whole value, an ip field the address, a number field
     * the number, a boolean field {@code true} or {@code false}, and a date
     * field the date, which covers every instant it names
     * ({@code 2026-10-24} is the whole day), read in the field's format and
     * in {@code zone} (UTC when null). A value the field's type cannot read
     * ({@code timeout} on a number field) is null when the query is
     * {@link #lenient}, so the field adds nothing, and otherwise refused, as
     * stock fails the request.
     */
    private String exactValue(String field, Column c, String value, ZoneId zone) {
        Column t = c.element();
        if (readable(t, value)) {
            if (t.isTimestamp()) {
                return anyValue(c, dateTerm(t, value, zone));
            }
            return equality(field, value);
        }
        if (lenient) {
            return null;
        }
        throw new IllegalArgumentException(
            "[infino] [" + value + "] is no value of the field [" + field + "]; a query that should skip such fields sets lenient: true"
        );
    }

    /**
     * A date column's literal for the instant {@code millis}: the instant as
     * text, which the statement reads as nanoseconds, or, for a date outside
     * {@link #COMPARABLE_MILLIS} (before 1677 or after 2262, a long id read as
     * epoch milliseconds among them), the milliseconds themselves, which the
     * column holds and compares at any date.
     */
    private static String instantLiteral(long millis) {
        if (millis >= -COMPARABLE_MILLIS && millis <= COMPARABLE_MILLIS) {
            return literal(Instant.ofEpochMilli(millis).toString());
        }
        // In UTC, as a date column of the plugin's is: a literal with no zone does not compare with it.
        return "arrow_cast(" + millis + ", 'Timestamp(Millisecond, Some(\"UTC\"))')";
    }

    /** Whether stock reads a query string over exactly one field: one named, with no pattern. */
    private static boolean oneField(List<String> named) {
        return named.size() == 1 && named.get(0).indexOf('*') < 0;
    }

    /**
     * Refuses a {@code minimum_should_match} whose count the plugin cannot
     * make over the clauses stock counts. Stock (Lucene's parser, splitting
     * on operators only) analyzes a run of words with no operator between
     * them as one text: over one field each word the analyzer makes of the
     * run is a clause, over several fields the run is one clause joining the
     * fields with dis_max, and a lone word that analyzes to several words
     * ({@code foo-bar}) is itself the clause list. The plugin's tree has a
     * clause per word as written and does not run the analyzer, so where
     * those differ it cannot count as stock does. A simple_query_string
     * with an operator is refused too: its clauses ({@code -gamma} is an
     * optional clause matching the documents without gamma) are not
     * counted here as stock counts them.
     */
    private void refuseUncountedClauses(InfinoLuceneQuery.Parsed top, String q, String spec, boolean simple, boolean oneField, List<String> targets) {
        Node parsed = top.node();
        String asked = "[" + q + "] has minimum_should_match [" + spec + "]";
        if (simple) {
            String operator = simpleSyntax(q);
            if (operator != null) {
                throw new InfinoLuceneQuery.Malformed(
                    "(simple_query_string) "
                        + asked
                        + " and the operator in ["
                        + operator
                        + "], whose clauses the plugin does not count as stock counts them"
                );
            }
            if (parsed instanceof Term t && (!oneField || (!t.quoted() && maybeSeveralWords(t.text())))) {
                throw new InfinoLuceneQuery.Malformed(
                    "(simple_query_string) "
                        + asked
                        + " on a lone clause, which stock counts over its fields or the words the analyzer makes of it; the plugin does not run the analyzer"
                );
            }
            return;
        }
        if (top.requiredAlone()) {
            // One required clause and no optional one, whatever it holds.
            return;
        }
        if (parsed instanceof Term t) {
            if (!t.quoted() && textTerm(t, targets) && maybeSeveralWords(t.text())) {
                throw new InfinoLuceneQuery.Malformed(
                    asked
                        + " on the lone term ["
                        + t.text()
                        + "], which stock counts over the words the analyzer makes of it; the plugin does not run the analyzer"
                );
            }
            return;
        }
        if (!(parsed instanceof Bool b)) {
            return;
        }
        int bare = 0;
        for (List<Node> clauses : List.of(b.must(), b.should())) {
            boolean optional = clauses == b.should();
            for (Node n : clauses) {
                if (n instanceof Term t && !t.quoted()) {
                    if (t.field() == null) {
                        bare++;
                    }
                    if (optional && textTerm(t, targets) && maybeSeveralWords(t.text())) {
                        throw new InfinoLuceneQuery.Malformed(
                            asked
                                + " and the optional term ["
                                + t.text()
                                + "], which stock counts as one clause or as each word the analyzer makes of it, by where it sits; the plugin does not run the analyzer"
                        );
                    }
                }
            }
        }
        if (bare >= 2 && !textTargets(targets)) {
            throw new InfinoLuceneQuery.Malformed(
                asked
                    + " on keyword fields only: stock reads a run of words there as one value, which the plugin does not tell apart from a clause per word; give each word its field"
            );
        }
        if (!oneField && bare >= 2) {
            throw new InfinoLuceneQuery.Malformed(
                asked
                    + " over more than one field: stock reads a run of words there as one clause over the fields (dis_max), which the plugin does not tell apart from a clause per word; name one field, or give each word its field"
            );
        }
    }

    /**
     * A blank phrase ({@code ""}, {@code " "}) on text columns only: the
     * analyzer makes no token of it, so stock drops the clause. On a keyword
     * column it is the empty value, a clause like any other.
     */
    private boolean tokenless(Node n, List<String> targets) {
        if (!(n instanceof Term t) || !t.quoted() || t.fuzzy() != 0 || !t.text().isBlank()) {
            return false;
        }
        List<String> fields = t.field() == null ? targets : List.of(t.field());
        if (fields.isEmpty()) {
            return false;
        }
        for (String f : fields) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c == null || !c.fts()) {
                return false;
            }
        }
        return true;
    }

    /** A term matched as text: on a text column, or on default fields of which one is text. */
    private boolean textTerm(Term t, List<String> targets) {
        if (t.field() == null) {
            return textTargets(targets);
        }
        if (InfinoIndexField.NAME.equals(t.field())) {
            return false;
        }
        Column c = column(t.field());
        return c != null && c.fts();
    }

    /**
     * Whether the default fields may read a term as text: false only when
     * every one is a keyword column, which matches the term as one exact
     * value, as stock's keyword analyzer keeps it whole.
     */
    private boolean textTargets(List<String> targets) {
        if (targets.isEmpty()) {
            return true;
        }
        for (String f : targets) {
            if (InfinoIndexField.NAME.equals(f)) {
                continue; // one keyword value, never text
            }
            Column c = column(f);
            if (c == null || c.fts()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether an analyzer may make more than one word of {@code text}: it
     * holds a character that is not a letter or digit, or an ideograph or
     * kana, which the standard analyzer makes a word each, or the standard
     * tokenizer does not keep it as one token (a change of script such as
     * {@code ไทยabc}, or a word longer than its longest token).
     */
    private static boolean maybeSeveralWords(String text) {
        return text.codePoints()
            .anyMatch(
                c -> !Character.isLetterOrDigit(c)
                    || Character.isIdeographic(c)
                    || Character.UnicodeScript.of(c) == Character.UnicodeScript.HIRAGANA
                    || Character.UnicodeScript.of(c) == Character.UnicodeScript.KATAKANA
            ) || !oneStandardToken(text);
    }

    /** Whether the standard tokenizer makes exactly one token of the whole of {@code text}. */
    private static boolean oneStandardToken(String text) {
        List<String> words = standardWords(text);
        return words.size() == 1 && words.get(0).length() == text.length();
    }

    /**
     * The first word of a simple_query_string that holds an operator of
     * either syntax ({@code -} leading a word, {@code +}, {@code |},
     * parentheses, {@code *}, {@code ~}, a field prefix, a range, a regular
     * expression, an escape, a boost, or AND / OR / NOT) outside a phrase,
     * or null when the string is plain words and phrases, which both syntaxes
     * read alike. A phrase is checked as its bounds only, a word of its own,
     * so what follows it ({@code ~2}, or {@code OR} in {@code "alpha"OR})
     * is still an operator.
     */
    private static String simpleSyntax(String q) {
        for (String word : QUERY_WHITESPACE.split(SIMPLE_PHRASE.matcher(q.trim()).replaceAll(" \"\" ").trim())) {
            if (word.startsWith("-") || word.equals("AND") || word.equals("OR") || word.equals("NOT")) {
                return word;
            }
            for (int i = 0; i < word.length(); i++) {
                if ("+|()*~!&:[]{}/\\^<>".indexOf(word.charAt(i)) >= 0) {
                    return word;
                }
            }
        }
        return null;
    }

    /**
     * A query string's top clause list with at least {@code required} of its
     * optional clauses matching: its required clauses, the count over its
     * optional ones, and none of its prohibited ones. When the list is one
     * engine query, that query still ranks the rows (BM25 over every clause,
     * as stock scores the clauses that match), and the count narrows them.
     */
    private String atLeastOptional(Bool b, int required, List<String> targets, boolean positive, String query, Operator op) {
        List<String> optional = new ArrayList<>();
        for (Node s : b.should()) {
            String p = node(s, targets, false, query, op);
            if (p == null) {
                return null;
            }
            optional.add(p);
        }
        String count = atLeast(optional, required);
        // A composed engine query reads the text columns alone: beside another column it would drop that column's matches.
        String engine = !valueTargets(targets, query) && !phraseAmongValues(b, targets) && composable(b, targets, op) ? engineQuery(b, targets, query) : null;
        if (engine != null) {
            String ranked = textOnFields(targets, engine, Operator.OR, positive, false, false, true);
            return ranked == null ? null : "(" + ranked + " AND " + count + ")";
        }
        notePhraseScoring(b, targets, positive, query, op);
        noteSplitScoring(b, targets, positive, query, op);
        noteFuzzyScoring(b, targets, positive, query, op);
        List<String> and = new ArrayList<>();
        for (Node m : b.must()) {
            String p = node(m, targets, positive, query, op);
            if (p == null) {
                return null;
            }
            and.add(p);
        }
        and.add(count);
        for (Node x : b.mustNot()) {
            String p = node(x, targets, false, query, op);
            if (p == null) {
                return null;
            }
            and.add(not(p));
        }
        return "(" + String.join(" AND ", and) + ")";
    }

    /**
     * {@code clauses}, optional clauses of one group, as one text clause
     * matching any of their words, when each is a single plain word that is
     * one analyzed token (no phrase, wildcard, fuzziness, proximity or
     * {@code disk-full}, see {@link #oneToken}) and all reach the same one
     * text column: a field clause naming it, or a bare word whose default
     * fields hold that text column and no other field the word could match.
     * Null otherwise, and the clauses are read one by one.
     */
    private String oneColumnAnyWord(List<Node> clauses, List<String> targets, boolean positive) {
        String column = null;
        List<String> words = new ArrayList<>();
        for (Node n : clauses) {
            if (!(n instanceof Term t) || t.quoted() || t.fuzzy() != 0) {
                return null;
            }
            String word = plainTerms(t.text());
            if (!oneToken(word)) {
                return null;
            }
            if (t.field() == null ? targets.contains(InfinoIndexField.NAME) : InfinoIndexField.NAME.equals(t.field())) {
                return null; // the word may match the index's name, which no text column holds
            }
            String reached = t.field() == null ? onlyTextColumn(reaching(targets, word)) : onlyTextColumn(List.of(t.field()));
            if (reached == null || (column != null && !column.equals(reached))) {
                return null;
            }
            column = reached;
            words.add(word);
        }
        return column == null ? null : textClause(column, String.join(" ", words), "or", positive);
    }

    /**
     * The longest token both {@code standard} analyzers keep whole: Lucene's
     * counts UTF-16 units and the engine's code points, and a longer word is
     * split into pieces. For the ASCII words {@link #oneToken} takes, the two
     * counts are the same.
     */
    static final int MAX_TOKEN_CHARS = 255;

    /**
     * Whether the engine's {@code standard} analyzer surely reads {@code word}
     * as one token: ASCII letters and digits only, and no longer than
     * {@link #MAX_TOKEN_CHARS}. Any other word may be several tokens, which its
     * own clause requires together and an any-word clause would not:
     * {@code disk-full} and {@code a*} split at the punctuation, a longer word
     * into pieces, and the engine's UAX #29 segmenter gives a token per
     * character to Han, Hiragana and the scripts Lucene reads as one
     * South-East Asian run ({@code ไทย} is three). An allow-list rather than a
     * list of the scripts it splits, so a script left off keeps its own clause,
     * which is always right, only not merged.
     */
    static boolean oneToken(String word) {
        if (word.isEmpty() || word.length() > MAX_TOKEN_CHARS) {
            return false;
        }
        for (int i = 0; i < word.length(); i++) {
            char c = word.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'))) {
                return false;
            }
        }
        return true;
    }

    /** The one text column {@code fields} name, when they name exactly one field the table has and it is a text column. */
    private String onlyTextColumn(List<String> fields) {
        String only = null;
        for (String f : fields) {
            Column c = column(f);
            if (c == null) {
                continue;
            }
            if (!c.fts() || (only != null && !only.equals(c.name()))) {
                return null;
            }
            only = c.name();
        }
        return only;
    }

    /**
     * The slop the phrase {@code t} of the query string being translated is read
     * within: its own {@code ~N}, or else the query's {@code phrase_slop}, as
     * in stock. A negative one is refused with stock's message. A term that
     * is no phrase has none (0).
     */
    private int slop(Term t) {
        if (!t.quoted()) {
            return 0;
        }
        int slop = t.slop() == Term.QUERY_SLOP ? queryAnalysis.phraseSlop() : t.slop();
        if (slop < 0) {
            throw new IllegalArgumentException("Slop must be >= 0, got " + slop);
        }
        return slop;
    }

    /** The predicate of one node of a query string's tree, or null when the table cannot take it; {@code op} reads a bare term's words. */
    private String node(Node n, List<String> targets, boolean positive, String query, Operator op) {
        if (n instanceof All) {
            return ALL;
        }
        if (n instanceof None) {
            return NONE;
        }
        if (n instanceof Bool b) {
            // A composed engine query reads the text columns alone; beside another
            // column each clause is its own predicate, which reaches that column too.
            String engine = !valueTargets(targets, query) && !phraseAmongValues(b, targets) && composable(b, targets, op) ? engineQuery(b, targets, query) : null;
            if (engine != null) {
                return textOnFields(targets, engine, Operator.OR, positive, false, false, true);
            }
            String grouped = groupedEngineQuery(b, targets, positive, query, op);
            if (grouped != null) {
                return grouped;
            }
            notePhraseScoring(b, targets, positive, query, op);
            noteSplitScoring(b, targets, positive, query, op);
            noteFuzzyScoring(b, targets, positive, query, op);
            // Optional clauses alone that are each one plain word on the same
            // text column (`message:a b c` over a single text column) are that
            // column matching any of the words: one text clause, which can be
            // the query's ranked source, rather than one clause per word.
            if (b.must().isEmpty() && b.mustNot().isEmpty()) {
                String one = oneColumnAnyWord(b.should(), targets, positive);
                if (one != null) {
                    return one;
                }
            }
            // Lucene's clause list: the required clauses match on their own, the
            // optional ones only when nothing is required, the prohibited never.
            List<String> and = new ArrayList<>();
            for (Node m : b.must()) {
                String p = node(m, targets, positive, query, op);
                if (p == null) {
                    return null;
                }
                and.add(p);
            }
            if (b.must().isEmpty() && !b.should().isEmpty()) {
                List<String> or = new ArrayList<>();
                for (Node s : b.should()) {
                    String p = node(s, targets, false, query, op);
                    if (p == null) {
                        return null;
                    }
                    or.add(p);
                }
                and.add("(" + String.join(" OR ", or) + ")");
            }
            for (Node x : b.mustNot()) {
                String p = node(x, targets, false, query, op);
                if (p == null) {
                    return null;
                }
                and.add(not(p));
            }
            return and.isEmpty() ? ALL : "(" + String.join(" AND ", and) + ")";
        }
        if (n instanceof Term t) {
            int edits = t.fuzzy() == 0 || t.quoted() ? 0 : queryStringEdits(t);
            if (edits > 0 && !"_exists_".equals(t.field())) {
                // A term within edits of the text: on a text column, the engine's fuzzy term.
                return fuzzyWord(t, edits, targets, op, positive, query);
            }
            if (t.field() == null) {
                // A run is one value on _index, with a space in it, which names no index.
                List<String> fields = t.run() ? targets.stream().filter(f -> !InfinoIndexField.NAME.equals(f)).toList() : targets;
                return textOnFields(fields, t.text(), op, positive, t.quoted(), slop(t), true, false);
            }
            if (t.run() && InfinoIndexField.NAME.equals(t.field())) {
                // _index:(a b) is the one value "a b", and no index's name has a space in it.
                return NONE;
            }
            if (!t.quoted() && QUERY_WHITESPACE.matcher(t.text()).find() && !"_exists_".equals(t.field()) && !"_id".equals(t.field())) {
                // A run on a named field (field:(disk full)), read as stock reads
                // it there: a text field's words under the default operator, any
                // other field the whole run as its one value. On a text field the
                // run ranks by its BM25 where a clause there may, as its words would.
                return textOnFields(List.of(t.field()), t.text(), op, positive, false, true);
            }
            atomMode = op == Operator.AND ? "and" : "or";
            return fieldAtom(new Atom((char) 0, t.field(), t.text(), t.quoted(), slop(t)));
        }
        if (n instanceof Wildcard w) {
            if (w.field() == null) {
                return anyOf(
                    targets,
                    c -> pattern(c) ? patternWildcard(c, split(c), w.pattern(), op, positive, query) : wildcardOnText(c, w, op, positive, query),
                    c -> like(c, wildcardLike(w)),
                    "the wildcard [" + shown(w) + "]",
                    () -> wildcardOnIndex(w)
                );
            }
            if (InfinoIndexField.NAME.equals(w.field())) {
                return wildcardOnIndex(w);
            }
            Column c = column(w.field());
            if (c == null) {
                return NONE;
            }
            if (pattern(c)) {
                return patternWildcard(c, split(c), w.pattern(), op, positive, query);
            }
            if (c.fts()) {
                return wildcardOnText(c, w, op, positive, query);
            }
            // Any of the field's values, its list column's too, as a wildcard query reads them.
            return like(c, wildcardLike(w));
        }
        if (n instanceof Regex r) {
            if (r.field() == null) {
                return anyOf(
                    targets,
                    c -> queryStringRegexp(c, r.pattern(), split(c)),
                    c -> wholeValueMatches(c, r.pattern()),
                    "the regular expression [/" + r.pattern() + "/]",
                    null
                );
            }
            Column c = column(r.field());
            if (c == null) {
                return NONE;
            }
            if (c.fts()) {
                return queryStringRegexp(c, r.pattern(), split(c));
            }
            return c.element().isString() ? wholeValueMatches(c, r.pattern()) : null;
        }
        if (n instanceof Range r) {
            if (r.field() == null) {
                throw new InfinoLuceneQuery.Malformed("[" + query + "] has a range with no field; a range needs field:[a TO b]");
            }
            Column c = column(r.field());
            if (c == null) {
                return NONE;
            }
            if (r.from() == null && r.to() == null) {
                // Any value at all, in the field's own column or its list column, as exists reads it.
                return exists(r.field());
            }
            RangeQueryBuilder rb = new RangeQueryBuilder(r.field());
            if (r.from() != null) {
                rb.from(r.from(), r.includeFrom());
            }
            if (r.to() != null) {
                rb.to(r.to(), r.includeTo());
            }
            if (fieldZone != null && c.element().isTimestamp()) {
                // As stock: a range on a date field is read in the query string's time_zone, as its day word is.
                rb.timeZone(fieldZone.getId());
            }
            return range(rb);
        }
        return null;
    }

    /**
     * Whether {@code b}'s clauses may be sent as one engine query over the
     * text fields of {@code targets} ({@link #engineQuery}): unless
     * {@code _index} is among the fields and one of the words is this
     * table's index's name. The engine query reads text columns only, so the
     * word would match the index's rows only where it is also in their
     * text; the clauses are then read one by one, each word matching the
     * index's name as a lone term does. Where no word is the name,
     * {@code _index} matches none of them and the engine query is the
     * whole answer, ranked. A word of a run of bare words is no lone term:
     * stock reads the run as one value on {@code _index}, which names no
     * index ({@link InfinoLuceneQuery.Term#run}).
     */
    private boolean composable(Bool b, List<String> targets, Operator op) {
        if (splitWord(b, targets, op) != null) {
            // The engine reads that word's tokens under its sigil, not under the default operator.
            return false;
        }
        if (!targets.contains(InfinoIndexField.NAME)) {
            return true;
        }
        for (List<Node> group : List.of(b.must(), b.should(), b.mustNot())) {
            for (Node n : group) {
                if (n instanceof Term t && t.field() == null && !t.run() && onIndex(t.text(), false)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether a plain word of {@code b} is several tokens on a {@code pattern}
     * column among {@code targets} that one engine clause would read otherwise
     * than stock. Stock reads the word's tokens under the default operator
     * {@code op}, all of them under AND and any under OR, and then the clause's
     * sigil; the engine reads them under the sigil alone: a required word needs
     * all its tokens, a prohibited one excludes any, and an optional one scores
     * any. So over one text column a required word composes under AND, and
     * an optional or a prohibited one under OR, ranked by every token's BM25
     * as stock sums them. Over several, stock reads each clause across the
     * fields, which one engine query per column does not, so there any such
     * word keeps the clauses apart. The first such word, or null when there
     * is none.
     */
    private String splitWord(Bool b, List<String> targets, Operator op) {
        List<Split> splits = new ArrayList<>();
        for (String f : targets) {
            Split split = patternField(f) ? split(column(f)) : null;
            if (split != null && !splits.contains(split)) {
                splits.add(split);
            }
        }
        if (splits.isEmpty()) {
            return null;
        }
        boolean oneColumn = onlyTextColumn(targets) != null;
        for (List<Node> group : List.of(b.must(), b.should(), b.mustNot())) {
            if (oneColumn && (group == b.must()) == (op == Operator.AND)) {
                continue; // the engine's sigil reads the word's tokens as stock's default operator does
            }
            for (Node n : group) {
                if (n instanceof Term t && !t.quoted()) {
                    for (Split split : splits) {
                        if (split.tokens(plainTerms(t.text())).size() > 1) {
                            return t.text();
                        }
                    }
                }
            }
        }
        return null;
    }

    /**
     * Notes, in {@link #splitScored}, a scoring clause list {@code b} that a
     * split word ({@link #splitWord}) kept from being one engine query, when
     * its clauses no longer score as stock sums them: read one by one, only a
     * required clause ranks the hits, alone, so an optional clause's BM25
     * (and under OR a second required one's) is lost. Under AND the required
     * clauses join one ranked clause, which scores them all.
     */
    private void noteSplitScoring(Bool b, List<String> targets, boolean positive, String query, Operator op) {
        if (!positive || filtering > 0 || splitScored != null || (b.should().isEmpty() && (op == Operator.AND || b.must().size() < 2))) {
            return;
        }
        String word = !valueTargets(targets, query) && engineQuery(b, targets, query) != null ? splitWord(b, targets, op) : null;
        if (word != null) {
            splitScored = "[infino] " + queryKind + " ["
                + query
                + "] read by its score is not served: its word ["
                + word
                + "] is several tokens on a pattern or char_group field, so the table matches its clauses one by one and cannot score them as stock sums them;"
                + " a request sorted by a field is served";
        }
    }

    /**
     * Whether clause list {@code b} holds a phrase of two words or more and a
     * text column among {@code targets} keeps a list column, where some
     * documents give the field several values ({@link #phraseInOneValue}).
     * One engine query of the clauses would read the phrase across those
     * values, where stock's never matches across two, and its rows are not
     * the phrase's own to hold within one value; so each clause is read as its
     * own predicate, the phrase held within one value as it is alone.
     */
    private boolean phraseAmongValues(Bool b, List<String> targets) {
        for (String f : targets) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (c == null || !c.fts() || listOf(cols, c) == null || InfinoNative.noValueGap(table, fieldOf(c.name()))) {
                continue;
            }
            for (List<Node> group : List.of(b.must(), b.should(), b.mustNot())) {
                for (Node n : group) {
                    if (n instanceof Term t && t.quoted() && t.field() == null
                        && (pattern(c) ? split(c).tokens(t.text()) : standardWords(t.text())).size() > 1) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Notes, in {@link #splitScored}, a scoring clause list {@code b} that a
     * phrase on a field of several values ({@link #phraseAmongValues}) kept
     * from being one engine query, when its clauses no longer score as stock
     * sums them (see {@link #noteSplitScoring}).
     */
    private void notePhraseScoring(Bool b, List<String> targets, boolean positive, String query, Operator op) {
        if (!positive || filtering > 0 || splitScored != null || (b.should().isEmpty() && (op == Operator.AND || b.must().size() < 2))) {
            return;
        }
        if (!valueTargets(targets, query) && engineQuery(b, targets, query) != null && phraseAmongValues(b, targets)) {
            splitScored = "[infino] " + queryKind + " ["
                + query
                + "] read by its score is not served: it holds a phrase among other clauses on a field some documents give several values,"
                + " so the table matches its clauses one by one and cannot score them as stock sums them; a request sorted by a field is served";
        }
    }

    /**
     * A clause list {@code b} with required groups of optional clauses
     * ({@code (climate OR weather) AND policy}) as one ranked engine search
     * over the one text column of {@code targets}, as {@link #textOfOneSearch}
     * reads a bool of match clauses: each group's words go bare, so they score
     * where they match, and a subquery keeps the rows holding one of them;
     * the list's other clauses take their sigils ({@link #engineQuery}). The
     * engine query alone has no groups, and read clause by clause every word
     * past the first was checked on each of the first's rows. Null where it
     * does not apply: not a required, scoring place with no principal yet,
     * not one text column, no such group, or a clause the engine query does
     * not take.
     */
    private String groupedEngineQuery(Bool b, List<String> targets, boolean positive, String query, Operator op) {
        if (!positive || filtering != 0 || principal != null || columnValuesOnly || targets.contains(InfinoIndexField.NAME)) {
            return null;
        }
        List<Node> rest = new ArrayList<>();
        List<Bool> groups = new ArrayList<>();
        for (Node m : b.must()) {
            if (m instanceof Bool g && g.must().isEmpty() && g.mustNot().isEmpty() && !g.should().isEmpty()) {
                groups.add(g);
            } else {
                rest.add(m);
            }
        }
        String column = groups.isEmpty() ? null : onlyTextColumn(targets);
        if (column == null || valueTargets(targets, query)) {
            return null;
        }
        List<Node> bare = new ArrayList<>(b.should());
        List<String> kept = new ArrayList<>();
        for (Bool g : groups) {
            String words = composable(g, targets, op) && !phraseAmongValues(g, targets) ? engineQuery(g, targets, query) : null;
            if (words == null || fuzzyQuery(words)) {
                return null;
            }
            bare.addAll(g.should());
            kept.add(words);
        }
        Bool one = new Bool(rest, bare, b.mustNot());
        String engine = composable(one, targets, op) && !phraseAmongValues(one, targets) ? engineQuery(one, targets, query) : null;
        if (engine == null || fuzzyQuery(engine)) {
            return null;
        }
        String ranked = textOnFields(targets, engine, Operator.OR, positive, false, false, true);
        if (ranked == null || principal == null) {
            return null;
        }
        List<String> and = new ArrayList<>();
        if (!ALL.equals(ranked)) {
            and.add(ranked);
        }
        // The search's rows are the one group's own when nothing else is required or optional.
        if (!(rest.isEmpty() && b.should().isEmpty() && groups.size() == 1)) {
            for (String words : kept) {
                and.add(textSubquery(table, new TextClause(column, words, "or")));
            }
        }
        return and.isEmpty() ? ALL : and.size() == 1 ? and.get(0) : "(" + String.join(" AND ", and) + ")";
    }

    /**
     * A clause list whose clauses are all plain terms, phrases or fuzzy terms
     * on the default fields {@code targets}, as one engine query: required
     * clauses with {@code +}, prohibited with {@code -}, optional bare, read
     * in the engine's any-of mode so the sigils alone decide. A fuzzy term
     * ({@code dsk~1}) goes as the engine's ({@link #composedFuzzyTerm}). Null
     * when a clause needs the plugin's own translation, when nothing is
     * required or optional (a purely negative query excludes rows from
     * everything, which is a predicate, not a search), or when the engine's
     * search would refuse the fuzzy terms where they stand
     * ({@link #unsearchable}): beside a phrase, or required beside another
     * required or optional clause. Those clauses are read one by one
     * ({@link #noteFuzzyScoring}).
     */
    private String engineQuery(Bool b, List<String> targets, String query) {
        return engineQuery(b, targets, query, true);
    }

    /**
     * {@link #engineQuery(Bool, List, String)}; without {@code limits}, the
     * query its clauses would make even where the engine's search refuses
     * its fuzzy terms where they stand.
     */
    private String engineQuery(Bool b, List<String> targets, String query, boolean limits) {
        if (b.must().isEmpty() && b.should().isEmpty()) {
            return null;
        }
        StringBuilder out = new StringBuilder();
        boolean fuzzy = false;
        boolean quoted = false;
        boolean requiredFuzzy = false;
        for (List<Node> group : List.of(b.must(), b.should(), b.mustNot())) {
            String sigil = group == b.must() ? "+" : group == b.mustNot() ? "-" : "";
            for (Node n : group) {
                if (!(n instanceof Term t) || t.field() != null) {
                    return null;
                }
                int edits = t.fuzzy() == 0 || t.quoted() ? 0 : queryStringEdits(t);
                String words;
                if (edits > 0) {
                    words = composedFuzzyTerm(t, edits, targets, query);
                    if (words == null) {
                        return null;
                    }
                    fuzzy = true;
                    requiredFuzzy |= group == b.must();
                } else {
                    // The parser has read the clause's own sigil; its text is the words alone.
                    words = t.quoted() ? phrase(t.text(), slop(t)) : plainTerms(t.text());
                    quoted |= t.quoted();
                }
                if (words.isBlank() || (!t.quoted() && words.indexOf(' ') >= 0)) {
                    // Several words under one sigil are no single engine clause.
                    return null;
                }
                if (out.length() > 0) {
                    out.append(' ');
                }
                out.append(sigil).append(words);
            }
        }
        if (limits && fuzzy && (quoted || (requiredFuzzy && b.must().size() + b.should().size() > 1))) {
            return null;
        }
        return out.toString();
    }

    /**
     * Query string term {@code t} as the engine's fuzzy term within
     * {@code edits}, sent as one query to every text column of
     * {@code targets}: where each column's analyzer makes one token of the
     * whole text, as stock's parser takes it. Null where a target is no text
     * column, or a column's analyzer splits the text: the term is then read
     * on its own ({@link #fuzzyWord}), which reads or refuses it field by
     * field. Options the engine's fuzzy terms do not read are refused
     * ({@link FuzzyOptions}).
     */
    private String composedFuzzyTerm(Term t, int edits, List<String> targets, String query) {
        queryAnalysis.fuzzy().refuseUnserved(queryKind + " [" + query + "]", "fuzzy_");
        String text = t.text();
        if (!engineFuzzyToken(text) || reachesUnweightedTerms(text, edits)) {
            return null;
        }
        for (String f : targets) {
            if (InfinoIndexField.NAME.equals(f)) {
                return null;
            }
            Column c = column(f);
            if (c == null) {
                continue; // a field the mapping does not have adds nothing
            }
            if (!c.fts()) {
                return null;
            }
            if (!oneTokenOf(c, text)) {
                return null;
            }
        }
        return text + FUZZY_MARK + edits;
    }

    /**
     * Notes, in {@link #splitScored}, a scoring clause list {@code b} whose
     * fuzzy terms kept it from being one engine query ({@link #engineQuery}),
     * when its clauses no longer score as stock sums them (see
     * {@link #noteSplitScoring}).
     */
    private void noteFuzzyScoring(Bool b, List<String> targets, boolean positive, String query, Operator op) {
        if (!positive || filtering > 0 || splitScored != null || (b.should().isEmpty() && (op == Operator.AND || b.must().size() < 2))) {
            return;
        }
        if (!valueTargets(targets, query)
            && !phraseAmongValues(b, targets)
            && composable(b, targets, op)
            && engineQuery(b, targets, query) == null
            && engineQuery(b, targets, query, false) != null) {
            splitScored = "[infino] " + queryKind + " ["
                + query
                + "] read by its score is not served: it holds a fuzzy term beside a phrase, or a required fuzzy term beside other clauses,"
                + " which the table's search does not take as one, so the table matches its clauses one by one and cannot score them as stock sums them;"
                + " a request sorted by a field is served";
        }
    }

    /**
     * The predicate of a pattern ({@code what}) over the fields named, any of
     * them matching: {@code onText} on a text column, matching a term of its
     * text, and {@code onValue} on a keyword column, matching its whole value,
     * as stock reads a pattern on each. Stock reads a pattern on no other
     * field (a number, a date, an ip address): such a field adds nothing when
     * the query is {@link #lenient} and is refused otherwise, as stock fails
     * the request. None matches nothing. {@code _index} among them, which
     * has no column, matches as {@code onIndex} says (the index's name
     * matched as stock's field matches a shard's); with none, it is refused.
     */
    private String anyOf(
        List<String> targets,
        Function<Column, String> onText,
        Function<Column, String> onValue,
        String what,
        Supplier<String> onIndex
    ) {
        List<String> or = new ArrayList<>();
        for (String f : targets) {
            if (InfinoIndexField.NAME.equals(f) && onIndex != null) {
                or.add(onIndex.get());
                continue;
            }
            Column c = column(f);
            if (c == null) {
                continue;
            }
            Column t = c.element();
            String p;
            if (c.fts()) {
                p = onText.apply(c);
            } else if (keyword(t)) {
                p = onValue.apply(c);
            } else if (lenient) {
                continue;
            } else {
                throw new IllegalArgumentException(
                    "[infino] query_string " + what + " on [" + f + "], which is not a text or keyword field, is not served; a query that should skip such fields sets lenient: true"
                );
            }
            if (p == null) {
                return null;
            }
            or.add(p);
        }
        if (or.isEmpty()) {
            return NONE;
        }
        return or.size() == 1 ? or.get(0) : "(" + String.join(" OR ", or) + ")";
    }

    /**
     * The characters the standard analyzer keeps inside a word when they
     * stand between two letters ({@code example.com}, {@code it's},
     * {@code baz:qux}), and those it keeps between two digits
     * ({@code 1,000.5}). Anywhere else they split the text, as every other
     * character that is not a word character does.
     */
    private static final String MID_LETTER = ".'’:";
    private static final String MID_NUMBER = ".'’,;";

    /*
     * The word bounds below read a text column's value lowercased, case and
     * all: the index's terms are lowercase, and an expression that ignores
     * case, or names a Unicode class such as \w, takes the engine longer to
     * build than to run on a batch of rows. So they name ASCII characters
     * only, reading any other character as one a word may hold, and a \b
     * beside each bound tells a letter past ASCII from punctuation.
     */
    /** All the joining characters, as the inside of a character class. */
    private static final String MIDS = ".'\\x{2019}:,;";
    /** A word's own characters: ASCII letters (lowercased) and digits, {@code _}, and any character past ASCII. */
    private static final String WORD_CHARS = "0-9a-z_\\x{80}-\\x{10FFFF}";
    /** A character a word of a text column may hold: one of {@link #WORD_CHARS}, or one of {@link #MIDS}. */
    private static final String TEXT_WORD = "[" + WORD_CHARS + MIDS + "]";
    /** A letter: lowercased ASCII, or any character past ASCII. */
    private static final String TEXT_LETTER = "a-z\\x{80}-\\x{10FFFF}";

    /**
     * Where a word of a text column starts, read off the lowercased text
     * before it, by the word's first character: a letter, a digit, or
     * another character ({@code _}, or one not known: a wildcard, or a
     * regexp's class, group or alternation). A character that joins letters
     * ({@code .}) or digits ({@code ,}) starts the word after it unless the
     * character before it is of the same kind. When the first character is
     * not known, every joining character is read as a split
     * ({@link #START_OTHER}): whether one joins depends on the characters on
     * both sides, and the bound cannot see the pattern's own. That may find a
     * word stock does not ({@code [a-z]+} finds {@code it} in {@code it's}),
     * but never misses one stock finds ({@code (bob|alice)} in
     * {@code user=bob,role=admin}). Each is followed by {@code \b}, so the
     * word's first character is a word character and the one before it is
     * not.
     */
    private static final String START_LETTER = "(?:^|[^0-9a-z_.'\\x{2019}:]|(?:^|[^" + TEXT_LETTER + "])[.'\\x{2019}:])";
    private static final String START_DIGIT = "(?:^|[^0-9a-z_.'\\x{2019},;]|(?:^|[^0-9])[.'\\x{2019},;])";
    private static final String START_OTHER = "(?:^|[^0-9a-z_])";
    /** Where a word of a text column ends, read off the text after it, by the word's last character, as {@link #START_LETTER} reads its start; each follows a {@code \b}. */
    private static final String END_LETTER = "(?:$|[^0-9a-z_.'\\x{2019}:]|[.'\\x{2019}:](?:$|[^" + TEXT_LETTER + "]))";
    private static final String END_DIGIT = "(?:$|[^0-9a-z_.'\\x{2019},;]|[.'\\x{2019},;](?:$|[^0-9]))";
    private static final String END_OTHER = "(?:$|[^0-9a-z_])";

    /** A wildcard's {@code *} and {@code ?}, among its literal characters (code points, never negative). */
    private static final int ANY_RUN = -1;
    private static final int ANY_ONE = -2;

    /**
     * A prefix or wildcard query on a text column, whose {@code value} stock
     * does not analyze: it is matched as written against the indexed terms,
     * which the analyzer has lowercased. A letter that lowercasing changes is
     * in no term, so such a value matches nothing, unless the query sets
     * {@code case_insensitive}. A query_string pattern is not read here:
     * stock lowercases it first.
     */
    private String unanalyzedWordPattern(Column c, String value, String wildcard, boolean caseInsensitive) {
        if (!caseInsensitive && value.codePoints().anyMatch(cp -> Character.toLowerCase(cp) != cp)) {
            return NONE;
        }
        return wordPattern(c, wildcard, true);
    }

    /**
     * Whether text column {@code c} is indexed with the built-in
     * {@code standard} analyzer, whose word rules the term-level queries
     * read on it ({@link #textWordPattern}, {@link #standardTerm}). Another
     * analyzer ({@code whitespace}, {@code keyword}, a custom one) makes
     * other words, which those rules would miss: {@code web-03} is one word
     * to {@code whitespace}. On such a field they read the raw text instead
     * ({@link #termPattern}), as they did before they read words.
     */
    private boolean standardText(Column c) {
        return InfinoPatternAnalyzer.standardIndexed(InfinoNative.analyzer(table, keyOf(c.name())), indexSettings());
    }

    /** A wildcard on text column {@code c}: one word of it on a {@code standard} field ({@link #standardText}), else the raw text. */
    private String wordPattern(Column c, String wildcard, boolean escapes) {
        if (standardText(c)) {
            return textWordPattern(c, wildcard, escapes);
        }
        return termPattern(c, wildcardToRegex(wildcard, escapes), openEnd(new Wildcard(c.name(), wildcard, escapes)));
    }

    /** A regexp query on text column {@code c}: one word of it on a {@code standard} field ({@link #standardText}), else the raw text. */
    private String wordRegexp(Column c, String regex, boolean caseInsensitive, int flags) {
        return standardText(c) ? textWordRegexp(c, regex, caseInsensitive, flags) : termPattern(c, "(?:" + regex + ")", false);
    }

    /**
     * A match of {@code regex} in a text column's raw text, read without
     * regard to case, bounded at a word boundary on the left and, unless it
     * ends open, on the right: how the term-level queries read a text field
     * whose analyzer is not {@code standard} ({@link #standardText}).
     */
    private static String termPattern(Column c, String regex, boolean openEnd) {
        String bounded = "\\b" + regex + (openEnd ? "" : "\\b");
        return "regexp_like(" + quoteIdent(c.name()) + ", " + literal(bounded) + ", 'i')";
    }

    /**
     * A Lucene wildcard as a regular expression over raw text ({@link #termPattern}):
     * {@code *} any run of characters but white space, {@code ?} one of
     * them, the rest literal, a backslash escaping the character after it
     * when {@code escapes}.
     */
    private static String wildcardToRegex(String s, boolean escapes) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            if (escapes && ch == '\\' && i + 1 < s.length()) {
                ch = s.charAt(++i);
                if ("\\.[]{}()+-?^$|*".indexOf(ch) >= 0) {
                    out.append('\\');
                }
                out.append(ch);
                continue;
            }
            switch (ch) {
                case '*' -> out.append("[^\\s]*");
                case '?' -> out.append("[^\\s]");
                default -> {
                    if ("\\.[]{}()<>+-=!?^$|".indexOf(ch) >= 0) {
                        out.append('\\');
                    }
                    out.append(ch);
                }
            }
        }
        return out.toString();
    }

    /**
     * A wildcard on a text column ({@code *} any run within a word,
     * {@code ?} one character of it, a backslash escaping the character after
     * it when {@code escapes}), without regard to case: the rows where one
     * word of the value matches it whole, as stock matches it against each
     * indexed term. The pattern is read on the lowercased text, bounded where
     * the standard analyzer starts and ends a word ({@link #START_LETTER},
     * {@link #END_LETTER}), so it never runs over a character that splits two
     * words: {@code web*3} is no match for {@code web-03}, and {@code com*}
     * none for {@code example.com}, one word. A pattern ending in {@code *}
     * is a prefix and needs no end. A literal character no word holds, or a
     * {@code .} between a letter and a digit, matches nothing. It reads more
     * widely than stock where a wildcard meets a character that joins words
     * only between letters or only between digits: {@code *} and {@code ?}
     * may match any of {@code . ' : , ;}, so {@code a*.b} matches
     * {@code a1.b} and {@code error*timeout} matches {@code error,timeout},
     * and a pattern whose first or last character is a wildcard reads each
     * of them as a split ({@link #START_OTHER}). It reads every character
     * past ASCII as a letter, so {@code *} also runs over a non-breaking
     * space or a dash past ASCII, and Chinese text, whose every character is
     * a word, is read more narrowly ({@link #textWords}).
     */
    private static String textWordPattern(Column c, String wildcard, boolean escapes) {
        List<Integer> parts = new ArrayList<>();
        for (int i = 0; i < wildcard.length();) {
            int cp = wildcard.codePointAt(i);
            i += Character.charCount(cp);
            if (escapes && cp == '\\' && i < wildcard.length()) {
                cp = wildcard.codePointAt(i);
                i += Character.charCount(cp);
                parts.add(Character.toLowerCase(cp));
            } else {
                parts.add(cp == '*' ? ANY_RUN : cp == '?' ? ANY_ONE : Character.toLowerCase(cp));
            }
        }
        boolean open = !parts.isEmpty() && parts.get(parts.size() - 1) == ANY_RUN;
        while (!parts.isEmpty() && parts.get(parts.size() - 1) == ANY_RUN) {
            parts.remove(parts.size() - 1);
        }
        if (parts.isEmpty()) {
            // Any word at all; an empty wildcard matches none, as no term is empty.
            return open ? textWords(c, START_OTHER + "\\b") : NONE;
        }
        StringBuilder body = new StringBuilder();
        for (int k = 0; k < parts.size(); k++) {
            int p = parts.get(k);
            if (p == ANY_RUN) {
                body.append(TEXT_WORD).append('*');
            } else if (p == ANY_ONE) {
                body.append(TEXT_WORD);
            } else if (mid(p)) {
                int left = k > 0 ? parts.get(k - 1) : 0;
                int right = k + 1 < parts.size() ? parts.get(k + 1) : open ? ANY_RUN : 0;
                if (!joins(left, p, right)) {
                    return NONE;
                }
                body.append(classChar(p));
                if (k + 1 == parts.size()) {
                    // A prefix ending in a joining character: the word goes on past it.
                    body.append(Character.isDigit(left) ? "[0-9]" : Character.isAlphabetic(left) ? "[" + TEXT_LETTER + "]" : "[" + WORD_CHARS + "]");
                }
            } else if (textWordChar(p)) {
                String ch = p < 0x80 && (Character.isLetterOrDigit(p) || p == '_') ? String.valueOf((char) p) : classChar(p);
                body.append(ch);
            } else {
                return NONE;
            }
        }
        String exact = wordStart(parts.get(0)) + "\\b" + body + (open ? "" : "\\b" + wordEnd(parts.get(parts.size() - 1)));
        return textWords(c, exact);
    }

    /**
     * A regexp on a text column: the rows where one word of the value
     * matches the whole expression, as stock matches it against each term.
     * The expression reads word characters only ({@link #tokenRegex}), bounded
     * where the standard analyzer starts and ends a word, on the lowercased
     * text. Stock reads the expression as written against the lowercase
     * terms, so an upper-case letter in it matches nothing, unless
     * {@code caseInsensitive}, which lowercases its letters (not the one
     * after a backslash, so {@code \W} keeps its meaning).
     */
    private static String textWordRegexp(Column c, String regex, boolean caseInsensitive, int flags) {
        String read = caseInsensitive ? lowerLetters(regex) : regex;
        String words = "\\b(?:" + tokenRegex(read, TEXT_CHARS, flags) + ")\\b";
        int first = regexEdge(read, true);
        return textWords(c, wordStart(first) + words + wordEnd(regexEdge(read, false)));
    }

    /** {@code regex} with each letter lowercased, but for the character after a backslash, which names an escape. */
    private static String lowerLetters(String regex) {
        StringBuilder out = new StringBuilder(regex.length());
        for (int i = 0; i < regex.length();) {
            int cp = regex.codePointAt(i);
            i += Character.charCount(cp);
            if (cp == '\\' && i < regex.length()) {
                int escaped = regex.codePointAt(i);
                i += Character.charCount(escaped);
                out.appendCodePoint(cp).appendCodePoint(escaped);
            } else {
                out.appendCodePoint(Character.toLowerCase(cp));
            }
        }
        return out.toString();
    }

    /**
     * The first ({@code first}) or last character every match of a Lucene
     * regexp starts or ends with, when the expression says so plainly: a
     * letter, digit or {@code _} written as itself at that end, not made
     * optional, in an expression with no {@code |}. Otherwise -1, for a
     * character not known, so {@link #wordStart} and {@link #wordEnd} read
     * the word's bounds without it. Knowing it tells {@code example} in
     * {@code web-01.example.com} from {@code com} inside it.
     */
    private static int regexEdge(String regex, boolean first) {
        if (regex.isEmpty() || regex.indexOf('|') >= 0) {
            return -1;
        }
        int at = first ? 0 : regex.length() - 1;
        char ch = regex.charAt(at);
        boolean plain = ch < 0x80 && (Character.isLetterOrDigit(ch) || ch == '_');
        if (!plain) {
            return -1;
        }
        if (first) {
            char next = regex.length() > 1 ? regex.charAt(1) : 0;
            return next == '*' || next == '?' || next == '{' ? -1 : ch;
        }
        return at > 0 && regex.charAt(at - 1) == '\\' ? -1 : ch;
    }

    /**
     * The rows where a text column's lowercased value holds a match of
     * {@code exact}, read case and all. It is the only test: a looser
     * pre-check under AND (a plain word boundary, without regard to case)
     * costs more than it saves, as the engine reads both sides of the AND on
     * every row, and the case-insensitive flag makes a pattern slower to read
     * than lowercasing the value first.
     */
    private static String textWords(Column c, String exact) {
        return "regexp_like(lower(" + quoteIdent(c.name()) + "), " + literal(exact) + ")";
    }

    /** Whether the standard analyzer keeps {@code ch} inside a word between two letters or two digits. */
    private static boolean mid(int ch) {
        return ch >= 0 && (MID_LETTER.indexOf(ch) >= 0 || MID_NUMBER.indexOf(ch) >= 0);
    }

    /**
     * Whether joining character {@code m} stays inside a word between
     * {@code left} and {@code right}: a wildcard ({@link #ANY_RUN},
     * {@link #ANY_ONE}), a literal, or 0 for the pattern's edge, where no
     * word starts or ends with it.
     */
    private static boolean joins(int left, int m, int right) {
        if (left == 0 || right == 0) {
            return false;
        }
        boolean letters = (left < 0 || Character.isAlphabetic(left)) && (right < 0 || Character.isAlphabetic(right));
        boolean digits = (left < 0 || Character.isDigit(left)) && (right < 0 || Character.isDigit(right));
        return (letters && MID_LETTER.indexOf(m) >= 0) || (digits && MID_NUMBER.indexOf(m) >= 0);
    }

    /** Whether a word of a text column may hold {@code ch}: a word character, or one of {@link #MIDS}. */
    private static boolean textWordChar(int ch) {
        if (ch < 0) {
            return false;
        }
        if (Character.isLetterOrDigit(ch) || ch == '_' || mid(ch)) {
            return true;
        }
        int type = Character.getType(ch);
        return type == Character.NON_SPACING_MARK
            || type == Character.COMBINING_SPACING_MARK
            || type == Character.ENCLOSING_MARK
            || type == Character.CONNECTOR_PUNCTUATION;
    }

    /** {@link #START_LETTER} and its siblings, by a pattern's first part. */
    private static String wordStart(int first) {
        if (first < 0) {
            return START_OTHER;
        }
        return Character.isAlphabetic(first) ? START_LETTER : Character.isDigit(first) ? START_DIGIT : START_OTHER;
    }

    /** {@link #END_LETTER} and its siblings, by a pattern's last part. */
    private static String wordEnd(int last) {
        if (last < 0) {
            return END_OTHER;
        }
        return Character.isAlphabetic(last) ? END_LETTER : Character.isDigit(last) ? END_DIGIT : END_OTHER;
    }

    /**
     * The characters a field's analyzer may keep inside one of its words: as
     * a regex character class, as a test on one character, and how a refusal
     * names the field.
     */
    private record WordChars(String any, IntPredicate holds, String field) {}

    /** The pattern analyzer's word characters ({@link Split#PATTERN}). */
    private static final WordChars PATTERN_CHARS = new WordChars(Split.PATTERN.word, Split.PATTERN::word, Split.PATTERN.field);
    /** The {@code split_by_non_alpha} analyzer's token characters ({@link Split#NON_ALPHA}). */
    private static final WordChars NON_ALPHA_CHARS = new WordChars(Split.NON_ALPHA.word, Split.NON_ALPHA::word, Split.NON_ALPHA.field);
    /** The standard analyzer's word characters ({@link #TEXT_WORD}). */
    private static final WordChars TEXT_CHARS = new WordChars(TEXT_WORD, InfinoQueryTranslator::textWordChar, "a text field");

    /** The token characters of engine analyzer {@code split}. */
    private static WordChars wordChars(Split split) {
        return split == Split.PATTERN ? PATTERN_CHARS : NON_ALPHA_CHARS;
    }

    /**
     * Where a word of a {@code split_by_non_alpha} column starts and ends in
     * its lowercased text: at a character that parts two tokens, or the
     * text's start or end.
     */
    private static final String NON_ALPHA_START = "(^|" + Split.NON_ALPHA.gap + ")";
    private static final String NON_ALPHA_END = "(" + Split.NON_ALPHA.gap + "|$)";
    /**
     * The same bounds in the one spelling the engine reads off a
     * {@code regexp_like(lower(column), pattern)} and answers from the
     * column's terms, with no read of the text. They take a character
     * outside ASCII for a bound too, which a token holds ({@code caféorder}
     * is one token, and no word starts with {@code ord} there), so they find
     * every row the bounds above find, and some more.
     */
    private static final String INDEXED_START = "(^|[^a-z0-9])";
    private static final String INDEXED_END = "([^a-z0-9]|$)";

    /**
     * A prefix ({@code wildcard} false) or a wildcard on a column indexed with
     * engine analyzer {@code split} ({@code pattern} or
     * {@code split_by_non_alpha}): a match within one of its tokens, each a
     * lowercase run of its token characters. A character outside them, or
     * an upper-case letter unless {@code caseInsensitive}, is in no token, so
     * nothing matches, as stock matches nothing against the lowercase terms.
     * A token is never empty: a pattern of only {@code *}, or an empty
     * prefix, matches a value holding at least one token, and an empty
     * wildcard matches none, as no value indexes the empty term.
     *
     * <p>On a {@code split_by_non_alpha} column a pattern that is a run of
     * ASCII letters, digits and {@code ?}, with {@code *} only at its ends,
     * is read off the lowercased text ({@link #nonAlphaWordPattern}). Any other reads the value's tokens
     * ({@link #patternTokens}), with no case folding of its own: under
     * Unicode case folding {@code [A-Za-z0-9_]} would also take U+017F (long
     * s) and U+212A (Kelvin sign), which the pattern analyzer, reading
     * {@code \W} as Java does, splits on.
     */
    private static String patternTerm(Column c, Split split, String value, boolean wildcard, boolean caseInsensitive) {
        if (split == Split.NON_ALPHA) {
            String words = nonAlphaWordPattern(c, value, wildcard, caseInsensitive);
            if (words != null) {
                return words;
            }
        }
        StringBuilder body = new StringBuilder();
        boolean consumes = false;
        for (int i = 0; i < value.length();) {
            int ch = value.codePointAt(i);
            i += Character.charCount(ch);
            if (wildcard && ch == '\\' && i < value.length()) {
                ch = value.codePointAt(i);
                i += Character.charCount(ch);
            } else if (wildcard && ch == '*') {
                body.append(split.word).append('*');
                continue;
            } else if (wildcard && ch == '?') {
                body.append(split.word);
                consumes = true;
                continue;
            }
            if (!split.word(ch) || (!caseInsensitive && split.fold(ch) != ch)) {
                return NONE;
            }
            int folded = split.fold(ch);
            body.append(folded < 0x80 ? Character.toString(folded) : classChar(folded));
            consumes = true;
        }
        if (!consumes) {
            if (wildcard && value.isEmpty()) {
                return NONE;
            }
            body.setLength(0);
            body.append(split.word).append('+');
        } else if (!wildcard) {
            body.append(split.word).append('*');
        }
        return "regexp_like(" + patternTokens(c, split) + ", " + literal("(^| )" + body + "($| )") + ")";
    }

    /**
     * A prefix ({@code wildcard} false) or a wildcard on a
     * {@code split_by_non_alpha} column as a word pattern over its lowercased
     * text ({@link #nonAlphaWords}): the pattern's letters, digits and {@code ?} its core, bounded at a word's start unless
     * the pattern starts with {@code *} and at its end unless it ends with
     * one (a prefix never is). So {@code ord*} finds a word starting
     * {@code ord} and {@code *tion} one ending {@code tion}, as stock finds
     * the terms. Null for any other pattern: a {@code *} inside it, a
     * character other than an ASCII letter or digit, an upper-case letter
     * unless {@code caseInsensitive}, or no core at all.
     */
    private static String nonAlphaWordPattern(Column c, String value, boolean wildcard, boolean caseInsensitive) {
        StringBuilder core = new StringBuilder();
        boolean literal = true;
        boolean leadingAny = false;
        boolean trailingAny = false;
        for (int i = 0; i < value.length();) {
            int ch = value.codePointAt(i);
            i += Character.charCount(ch);
            boolean escaped = false;
            if (wildcard && ch == '\\' && i < value.length()) {
                ch = value.codePointAt(i);
                i += Character.charCount(ch);
                escaped = true;
            }
            if (wildcard && !escaped && ch == '*') {
                if (core.isEmpty()) {
                    leadingAny = true;
                } else {
                    trailingAny = true;
                }
                continue;
            }
            if (trailingAny) {
                return null;
            }
            if (wildcard && !escaped && ch == '?') {
                core.append(Split.NON_ALPHA.word);
                literal = false;
                continue;
            }
            int folded = caseInsensitive ? Split.NON_ALPHA.fold(ch) : ch;
            if (!((folded >= 'a' && folded <= 'z') || (folded >= '0' && folded <= '9'))) {
                return null;
            }
            core.appendCodePoint(folded);
        }
        return core.isEmpty() ? null : nonAlphaWords(c, !leadingAny, core.toString(), wildcard && !trailingAny, literal);
    }

    /**
     * The rows where {@code core} matches inside one token of
     * {@code split_by_non_alpha} column {@code c}, at its start and end as
     * {@code start} and {@code end} say ({@link #NON_ALPHA_START}). A
     * {@code literal} core, letters and digits alone, is asked of the
     * column's terms first ({@link #INDEXED_START}), so only the rows they
     * give have their text read to tell the bounds apart; with no bound
     * there is nothing to tell, and no text is read. Another core may match
     * a character outside ASCII, which the terms are not asked about.
     */
    private static String nonAlphaWords(Column c, boolean start, String core, boolean end, boolean literal) {
        String lowered = "lower(" + quoteIdent(c.name()) + ")";
        String exact = regexpMatches(lowered, (start ? NON_ALPHA_START : "") + core + (end ? NON_ALPHA_END : ""));
        if (!literal || !(start || end)) {
            return exact;
        }
        String indexed = regexpMatches(lowered, (start ? INDEXED_START : "") + core + (end ? INDEXED_END : ""));
        return "(" + indexed + " AND " + exact + ")";
    }

    /**
     * A regexp on a {@code split_by_non_alpha} column as a word pattern
     * ({@link #nonAlphaWordPattern}), for an expression of ASCII letters,
     * digits and {@code .}, starting or ending with {@code .*} or neither:
     * {@code ord.*} finds a word starting {@code ord}. Null for any other
     * expression, an upper-case letter unless {@code caseInsensitive}
     * included.
     */
    private static String nonAlphaWordRegexp(Column c, String regex, boolean caseInsensitive) {
        String core = regex;
        boolean start = true;
        boolean end = true;
        if (core.startsWith(".*")) {
            start = false;
            core = core.substring(2);
        }
        if (core.endsWith(".*")) {
            end = false;
            core = core.substring(0, core.length() - 2);
        }
        StringBuilder out = new StringBuilder();
        boolean literal = true;
        for (int i = 0; i < core.length();) {
            int ch = core.codePointAt(i);
            i += Character.charCount(ch);
            if (ch == '.') {
                out.append(Split.NON_ALPHA.word);
                literal = false;
                continue;
            }
            int folded = caseInsensitive ? Split.NON_ALPHA.fold(ch) : ch;
            if (!((folded >= 'a' && folded <= 'z') || (folded >= '0' && folded <= '9'))) {
                return null;
            }
            out.appendCodePoint(folded);
        }
        return out.isEmpty() ? null : nonAlphaWords(c, start, out.toString(), end, literal);
    }

    /**
     * The tokens of a column indexed with engine analyzer {@code split},
     * lowercased and joined by single spaces: each run of characters that
     * parts two tokens ({@link Split#gap}) is a space, then the whole is
     * lowercased. Under {@code pattern} only ASCII word characters are left
     * by then, so lowercasing changes no character into another word
     * character.
     */
    private static String patternTokens(Column c, Split split) {
        return "lower(btrim(regexp_replace(" + quoteIdent(c.name()) + ", " + literal(split.gap + "+") + ", ' ', 'g')))";
    }

    /**
     * A query string's wildcard on a column indexed with engine analyzer
     * {@code split}: a match within one of its tokens ({@link #patternTerm}),
     * without regard to case, as stock lowercases the pattern with the
     * field's analyzer. The query string's own escapes are already read, so
     * a backslash left in the pattern is a literal one, which no token holds.
     */
    private static String patternWildcard(Column c, Split split, String pattern) {
        return pattern.indexOf('\\') >= 0 ? NONE : patternTerm(c, split, pattern, true, true);
    }

    /**
     * {@link #patternWildcard(Column, Split, String)}, or, under
     * {@code analyze_wildcard}, a prefix term read as stock reads it: a word
     * with one {@code *} at its end and no other wildcard has its text split
     * by the field's analyzer, every token but the last is a term and the
     * last a prefix, joined under the default operator {@code op}. So
     * {@code www.goo*} is {@code www} and a token starting {@code goo}, where
     * without the flag no term holds the dot. Text with no token matches
     * nothing. With several tokens stock scores a term's BM25 beside the
     * prefix's constant, which the table does not, so such a clause read by
     * its score is refused ({@link #splitScored}).
     */
    private String patternWildcard(Column c, Split split, String pattern, Operator op, boolean positive, String query) {
        if (!queryAnalysis.analyzeWildcard() || !prefixTerm(pattern)) {
            return patternWildcard(c, split, pattern);
        }
        List<String> tokens = split.tokens(pattern.substring(0, pattern.length() - 1));
        return splitPrefix(c, tokens, t -> patternTerm(c, split, t, false, false), op, positive, query, pattern, split.field);
    }

    /**
     * A prefix term under {@code analyze_wildcard}, its text split by the
     * field's analyzer into {@code tokens}: every token but the last a term
     * on {@code c}, the last {@code prefix} of it, joined under the default
     * operator {@code op}, as stock builds it. Text with no token matches
     * nothing. With several tokens stock scores a term's BM25 beside the
     * prefix's constant, which the table does not, so such a clause read by
     * its score is refused ({@link #splitScored}); {@code kind} names the
     * field for that message.
     */
    private String splitPrefix(
        Column c,
        List<String> tokens,
        Function<String, String> prefix,
        Operator op,
        boolean positive,
        String query,
        String pattern,
        String kind
    ) {
        if (tokens.isEmpty()) {
            return NONE;
        }
        String last = prefix.apply(tokens.get(tokens.size() - 1));
        if (tokens.size() == 1) {
            return last;
        }
        if (positive && filtering == 0 && splitScored == null) {
            splitScored = "[infino] " + queryKind + " ["
                + query
                + "] read by its score is not served: with analyze_wildcard its prefix ["
                + pattern
                + "] is several tokens on "
                + kind
                + ", which stock scores as terms and a prefix;"
                + " a request sorted by a field is served";
        }
        List<String> parts = new ArrayList<>();
        for (String token : tokens.subList(0, tokens.size() - 1)) {
            parts.add(textClause(c.name(), token, "and", false));
        }
        parts.add(last);
        return "(" + String.join(op == Operator.AND ? " AND " : " OR ", parts) + ")";
    }

    /** Whether a query string's word is a prefix term to Lucene's parser: one {@code *} at its end and no other wildcard. */
    private static boolean prefixTerm(String word) {
        int star = word.indexOf('*');
        return word.length() > 1 && star == word.length() - 1 && word.indexOf('?') < 0;
    }

    /**
     * A regexp on a column indexed with engine analyzer {@code split}: the
     * rows where one of its tokens matches the whole expression, as stock
     * matches it against each term. On a {@code split_by_non_alpha} column
     * an expression that is a word pattern is read off the lowercased text
     * ({@link #nonAlphaWordRegexp}). Otherwise the value's tokens,
     * lowercased, are joined by single spaces, and the expression reads
     * token characters only ({@link #tokenRegex}), so a match bounded by
     * spaces is one whole token and never runs over the characters between
     * two. A value with no token joins to the empty string, which an
     * expression matching the empty string would match, as no term does. The
     * terms are lowercase: the expression reads them as written unless
     * {@code caseInsensitive}.
     */
    private static String patternRegexp(Column c, Split split, String regex, boolean caseInsensitive, int flags) {
        if (split == Split.NON_ALPHA) {
            String words = nonAlphaWordRegexp(c, regex, caseInsensitive);
            if (words != null) {
                return words;
            }
        }
        String tokens = patternTokens(c, split);
        String bounded = "(^| )(?:" + tokenRegex(regex, wordChars(split), flags) + ")($| )";
        return "(" + tokens + " <> '' AND regexp_like(" + tokens + ", " + literal(bounded) + (caseInsensitive ? ", 'i'" : "") + "))";
    }

    /**
     * A query string's regexp on a column indexed with engine analyzer
     * {@code split}, or on another text column when it is null. Stock first
     * normalizes the whole expression with the field's analyzer, which
     * lowercases it character by character, escapes included, so
     * {@code \W} reads as {@code \w} and {@code FOO} as {@code foo}; it then
     * matches what is left as written against the lowercase terms. An
     * expression with an escape Lucene rejects ({@link #checkEscape}) matches
     * nothing there, as stock's query string reads the clause it cannot
     * build, the query's other clauses still matching.
     */
    private String queryStringRegexp(Column c, String regex, Split split) {
        if (split == null && !standardText(c)) {
            return termPattern(c, "(?:" + regex + ")", false);
        }
        StringBuilder lower = new StringBuilder(regex.length());
        regex.codePoints().map(Character::toLowerCase).forEach(lower::appendCodePoint);
        try {
            return split != null ? patternRegexp(c, split, lower.toString(), false, RegExp.ALL) : textWordRegexp(c, lower.toString(), false, RegExp.ALL);
        } catch (IllegalArgumentException e) {
            if (e.getMessage().startsWith(INVALID_ESCAPE)) {
                return NONE;
            }
            throw e;
        }
    }

    /** A character class that holds no character. */
    private static final String NO_CHAR = "[^\\x{0}-\\x{10FFFF}]";

    /**
     * A Lucene regular expression as one that reads the pattern analyzer's
     * token characters only: {@code .}, each character class and each class
     * escape ({@code \d}, {@code \w}, ...) narrowed to them, and a literal
     * character outside them a class that holds none, since no term has
     * it. Lucene's optional operators ({@code ~ & < > @ # "}), which the
     * engine's expressions have no form of, are refused, as is an
     * expression that is not well formed.
     */
    static String tokenRegex(String regex) {
        return tokenRegex(regex, PATTERN_CHARS, RegExp.ALL);
    }

    /**
     * {@link #tokenRegex(String)} over the word characters of {@code words},
     * with the optional operators {@code flags} turns on (a regexp query's
     * {@code flags}, as Lucene's {@link RegExp} reads them). An operator
     * turned off is a literal character, as Lucene reads it, and no word
     * holds one, so it matches nothing.
     */
    private static String tokenRegex(String regex, WordChars words, int flags) {
        boolean text = words == TEXT_CHARS;
        StringBuilder out = new StringBuilder();
        int n = regex.length();
        int i = 0;
        int prev = 0;
        while (i < n) {
            int ch = regex.codePointAt(i);
            i += Character.charCount(ch);
            switch (ch) {
                case '\\' -> {
                    if (i >= n) {
                        throw refusedRegexp(regex, words, "ends in a backslash");
                    }
                    int esc = regex.codePointAt(i);
                    i += Character.charCount(esc);
                    checkEscape(esc);
                    if (CLASS_ESCAPES.indexOf(esc) >= 0) {
                        String allowed = words.any();
                        if (text) {
                            int after = oneCharRepeat(regex, i);
                            if (after >= 0) {
                                allowed = textAnyChar(prev, nextLiteral(regex, after));
                            }
                        }
                        out.append('[').append(classEscape(esc, words)).append("&&").append(allowed).append(']');
                        prev = -1;
                    } else {
                        out.append(text ? textTokenChar(esc, prev, nextLiteral(regex, i)) : tokenChar(esc, words));
                        prev = esc;
                    }
                }
                case '.' -> {
                    if (!text) {
                        out.append(words.any());
                    } else {
                        int after = oneCharRepeat(regex, i);
                        out.append(after < 0 ? words.any() : textAnyChar(prev, nextLiteral(regex, after)));
                    }
                    prev = -1;
                }
                case '[' -> {
                    i = tokenClass(regex, i, out, words, prev);
                    prev = -1;
                }
                case '(' -> {
                    if (i < n && regex.charAt(i) == '?') {
                        throw refusedRegexp(regex, words, "has a group starting with ?");
                    }
                    out.append('(');
                    prev = -1;
                }
                case ')', '|' -> {
                    out.appendCodePoint(ch);
                    prev = -1;
                }
                case '*', '?' -> {
                    out.appendCodePoint(ch);
                    prev = -1;
                }
                case '+' -> out.appendCodePoint(ch);
                case '{' -> {
                    int end = regex.indexOf('}', i);
                    if (end < 0 || !REPEAT.matcher(regex.substring(i, end)).matches()) {
                        throw refusedRegexp(regex, words, "has a repeat that is not {n}, {n,} or {n,m}");
                    }
                    out.append(regex, i - 1, end + 1);
                    if (optionalRepeat(regex, i - 1)) {
                        prev = -1;
                    }
                    i = end + 1;
                }
                case '~', '&', '<', '>', '@', '#', '"' -> {
                    if (operatorOn(ch, flags)) {
                        throw refusedRegexp(regex, words, "uses the operator [" + (char) ch + "], which " + words.field() + " does not serve");
                    }
                    out.append(tokenChar(ch, words));
                    prev = ch;
                }
                default -> {
                    out.append(text ? textTokenChar(ch, prev, nextLiteral(regex, i)) : tokenChar(ch, words));
                    prev = ch;
                }
            }
        }
        return out.toString();
    }

    /**
     * Whether Lucene reads {@code ch} as an optional operator under
     * {@code flags}: a quote always, the others when their flag is on.
     */
    private static boolean operatorOn(int ch, int flags) {
        int flag = switch (ch) {
            case '~' -> RegExp.DEPRECATED_COMPLEMENT;
            case '&' -> RegExp.INTERSECTION;
            case '<', '>' -> RegExp.INTERVAL | RegExp.AUTOMATON;
            case '@' -> RegExp.ANYSTRING;
            case '#' -> RegExp.EMPTY;
            default -> 0;
        };
        return flag == 0 || (flags & flag) != 0;
    }

    /** The class escapes a Lucene regular expression reads ({@link #classEscape}). */
    private static final String CLASS_ESCAPES = "dDsSwW";

    /**
     * Class escape {@code esc} as the engine's expression names its
     * characters. Lucene's hold ASCII characters only ({@code \w} is
     * {@code [A-Za-z0-9_]}), where the engine's read all of Unicode. Over
     * the pattern analyzer's words, which are ASCII, the two agree, and the
     * escape stays as it is; a {@code split_by_non_alpha} token may hold
     * {@code é}, so there each escape is spelled out.
     */
    private static String classEscape(int esc, WordChars words) {
        if (words != NON_ALPHA_CHARS) {
            return "\\" + (char) esc;
        }
        return switch (esc) {
            case 'd' -> "[0-9]";
            case 'D' -> "[^0-9]";
            case 's' -> "[ \\t\\n\\r]";
            case 'S' -> "[^ \\t\\n\\r]";
            case 'w' -> "[0-9A-Za-z_]";
            default -> "[^0-9A-Za-z_]";
        };
    }

    /** How Lucene starts its message for an escape it rejects, before the escaped character's code. */
    private static final String INVALID_ESCAPE = "invalid character class \\";

    /**
     * Fails an escape of an ASCII letter that is not a class escape
     * ({@link #CLASS_ESCAPES}), with stock's message: Lucene rejects such an
     * expression, inside a character class or out of one. A backslash before
     * any other character is that character.
     */
    private static void checkEscape(int esc) {
        boolean letter = (esc >= 'a' && esc <= 'z') || (esc >= 'A' && esc <= 'Z');
        if (letter && CLASS_ESCAPES.indexOf(esc) < 0) {
            throw new IllegalArgumentException(INVALID_ESCAPE + esc);
        }
    }

    /** The bounds of a Lucene repeat, between its braces. */
    private static final Pattern REPEAT = Pattern.compile("[0-9]+(,[0-9]*)?");

    /** A literal character of a regexp over token characters: itself, or a class that holds none when no token has it. */
    private static String tokenChar(int ch, WordChars words) {
        if (!words.holds().test(ch)) {
            return NO_CHAR;
        }
        return ch < 0x80 && (Character.isLetterOrDigit(ch) || ch == '_') ? String.valueOf((char) ch) : classChar(ch);
    }

    /**
     * A literal character of a text regexp: itself when a word may hold it,
     * a joining character only when it joins {@code left} and {@code right}
     * as {@link #joins} reads them, and a class holding none when no word
     * may.
     */
    private static String textTokenChar(int ch, int left, int right) {
        if (!textWordChar(ch) || (mid(ch) && !joins(left, ch, right))) {
            return NO_CHAR;
        }
        return tokenChar(ch, TEXT_CHARS);
    }

    /**
     * The class of a text regexp's {@code .} between {@code left} and
     * {@code right}: the word's own characters and each joining character
     * {@link #joins} keeps between those two.
     */
    private static String textAnyChar(int left, int right) {
        StringBuilder chars = new StringBuilder(WORD_CHARS);
        MIDS.codePoints().filter(m -> joins(left, m, right)).forEach(ch -> chars.append(classChar(ch)));
        return "[" + chars + "]";
    }

    /**
     * The literal character of the regexp atom at {@code i}, 0 at the end of
     * the expression, and -1 when that atom is not one literal character: a
     * class, a group, {@code .}, a repeat, or a class escape.
     */
    private static int nextLiteral(String regex, int i) {
        if (i >= regex.length()) {
            return 0;
        }
        int ch = regex.codePointAt(i);
        if (ch == '\\') {
            int at = i + Character.charCount(ch);
            if (at >= regex.length()) {
                return 0;
            }
            int esc = regex.codePointAt(at);
            if (CLASS_ESCAPES.indexOf(esc) >= 0) {
                return -1;
            }
            return optionalRepeat(regex, at + Character.charCount(esc)) ? -1 : esc;
        }
        if (".[](){}|*+?".indexOf(ch) >= 0) {
            return -1;
        }
        return optionalRepeat(regex, i + Character.charCount(ch)) ? -1 : ch;
    }

    /**
     * The index after the repeat at {@code i} when it holds the atom before
     * it to at most one character, and -1 when that atom may match several,
     * whose neighbors are then not the atoms around the repeat.
     */
    private static int oneCharRepeat(String regex, int i) {
        if (i >= regex.length()) {
            return i;
        }
        if (regex.charAt(i) == '?') {
            return i + 1;
        }
        if (regex.charAt(i) != '{') {
            return i;
        }
        int end = regex.indexOf('}', i);
        if (end < 0) {
            return -1;
        }
        String repeat = regex.substring(i + 1, end);
        return repeat.equals("1") || repeat.equals("0,1") || repeat.equals("1,1") ? end + 1 : -1;
    }

    /**
     * Whether the repeat at {@code i} may match no character, so the atom
     * before it may be absent.
     */
    private static boolean optionalRepeat(String regex, int i) {
        if (i >= regex.length()) {
            return false;
        }
        char ch = regex.charAt(i);
        if (ch == '*' || ch == '?') {
            return true;
        }
        if (ch != '{') {
            return false;
        }
        int end = regex.indexOf('}', i);
        if (end < 0) {
            return false;
        }
        String repeat = regex.substring(i + 1, end);
        if (!REPEAT.matcher(repeat).matches()) {
            return false;
        }
        String min = repeat.split(",")[0];
        return min.chars().allMatch(c -> c == '0');
    }

    /**
     * The character class of a Lucene regexp that starts after {@code [} at
     * {@code start}, appended to {@code out} narrowed to the token characters
     * that may stand between {@code left} and the character after the class;
     * the index after its {@code ]}.
     */
    private static int tokenClass(String regex, int start, StringBuilder out, WordChars words, int left) {
        int n = regex.length();
        int i = start;
        boolean negated = i < n && regex.charAt(i) == '^';
        if (negated) {
            i++;
        }
        StringBuilder items = new StringBuilder();
        while (true) {
            if (i >= n) {
                throw refusedRegexp(regex, words, "has an unclosed character class");
            }
            if (regex.charAt(i) == ']') {
                break;
            }
            int lo = regex.codePointAt(i);
            i += Character.charCount(lo);
            if (lo == '\\') {
                if (i >= n) {
                    throw refusedRegexp(regex, words, "ends in a backslash");
                }
                lo = regex.codePointAt(i);
                i += Character.charCount(lo);
                checkEscape(lo);
                if (CLASS_ESCAPES.indexOf(lo) >= 0) {
                    items.append(classEscape(lo, words));
                    continue;
                }
            }
            items.append(classChar(lo));
            if (i + 1 < n && regex.charAt(i) == '-' && regex.charAt(i + 1) != ']') {
                int hi = regex.codePointAt(i + 1);
                i += 1 + Character.charCount(hi);
                if (hi == '\\') {
                    if (i >= n) {
                        throw refusedRegexp(regex, words, "ends in a backslash");
                    }
                    hi = regex.codePointAt(i);
                    i += Character.charCount(hi);
                }
                if (hi < lo) {
                    throw refusedRegexp(regex, words, "has a character range whose end is before its start");
                }
                items.append('-').append(classChar(hi));
            }
        }
        if (items.isEmpty()) {
            throw refusedRegexp(regex, words, "has an empty character class");
        }
        String allowed = words.any();
        if (words == TEXT_CHARS) {
            int after = oneCharRepeat(regex, i + 1);
            if (after >= 0) {
                allowed = textAnyChar(left, nextLiteral(regex, after));
            }
        }
        out.append(negated ? "[[^" : "[[").append(items).append("]&&").append(allowed).append(']');
        return i + 1;
    }

    /** One character of a character class, escaped so the engine reads it as itself. */
    private static String classChar(int ch) {
        return String.format(Locale.ROOT, "\\x{%X}", ch);
    }

    private static IllegalArgumentException refusedRegexp(String regex, WordChars words, String why) {
        return new IllegalArgumentException("[infino] the regular expression [" + regex + "] on " + words.field() + " is not served: it " + why);
    }

    /** Whether a column expression holds a match of {@code regex} anywhere, case as the pattern's own flags say. */
    private static String regexpMatches(String value, String regex) {
        return "regexp_like(" + value + ", " + literal(regex) + ")";
    }

    /**
     * The rows where any value of a string column matches a Lucene regexp,
     * which is anchored to the whole value; the field's list column's values
     * too, as a regexp query reads them.
     */
    private String wholeValueMatches(Column c, String pattern) {
        String anchored = literal("^(?:" + pattern + ")$");
        return anyValue(c, v -> "regexp_like(" + v + ", " + anchored + ")");
    }

    /**
     * A query string's wildcard on a text column: a pattern on its terms, a
     * backslash escaping where the node says so. Stock matches it against
     * the field's words, so one whose own characters hold one no word has
     * ({@code dis\?*}, {@code #ab*}) matches nothing. Under
     * {@code analyze_wildcard} a prefix term is read as stock reads it: its
     * text split by the standard analyzer, every word but the last a term
     * and the last a prefix ({@link #splitPrefix}), so {@code user-ag*} is
     * {@code user} and a word starting {@code ag}, and {@code #ab*} a word
     * starting {@code ab}.
     */
    private String wildcardOnText(Column c, Wildcard w, Operator op, boolean positive, String query) {
        String prefix = analyzedPrefix(w);
        if (prefix != null) {
            List<String> tokens = InfinoLuceneQuery.standardTokens(prefix);
            return splitPrefix(c, tokens, t -> wordPattern(c, t + "*", false), op, positive, query, written(w), "a text field");
        }
        return inNoWord(w) ? NONE : wordPattern(c, w.pattern(), w.escapes());
    }

    /**
     * The text before a wildcard's star when {@code analyze_wildcard} reads
     * it as a prefix term: one {@code *} at its end and no other wildcard (a
     * simple_query_string's prefix always is one, its other stars and
     * question marks literal); null otherwise, or without the flag.
     */
    private String analyzedPrefix(Wildcard w) {
        if (!queryAnalysis.analyzeWildcard()) {
            return null;
        }
        if (w.escapes()) {
            String text = written(w);
            return openEnd(w) ? text.substring(0, text.length() - 1) : null;
        }
        return prefixTerm(w.pattern()) ? w.pattern().substring(0, w.pattern().length() - 1) : null;
    }

    /** A wildcard as the query wrote it: a simple_query_string's prefix without the escapes that make its text literal. */
    private static String written(Wildcard w) {
        return w.escapes() ? w.pattern().replaceAll("\\\\(.)", "$1") : w.pattern();
    }

    /**
     * A wildcard for a message, as the query wrote it: in a
     * simple_query_string's prefix a question mark is plain text, written
     * bare, while a literal star or backslash was written escaped, so those
     * escapes stay ({@code a\*b*} is shown as the user typed it).
     */
    private static String shown(Wildcard w) {
        if (!w.escapes()) {
            return w.pattern();
        }
        String p = w.pattern();
        StringBuilder out = new StringBuilder(p.length());
        for (int i = 0; i < p.length(); i++) {
            char ch = p.charAt(i);
            if (ch == '\\' && i + 1 < p.length()) {
                char next = p.charAt(++i);
                if (next != '?') {
                    out.append('\\');
                }
                out.append(next);
            } else {
                out.append(ch);
            }
        }
        return out.toString();
    }

    /**
     * Whether a wildcard's own characters (all but its {@code *} and
     * {@code ?} operators) hold white space or one of
     * {@link #NEVER_IN_A_WORD}, so no word of a text column matches it.
     */
    private static boolean inNoWord(Wildcard w) {
        String p = w.pattern();
        for (int i = 0; i < p.length(); i++) {
            char ch = p.charAt(i);
            if (w.escapes() && ch == '\\' && i + 1 < p.length()) {
                ch = p.charAt(++i);
            } else if (ch == '*' || ch == '?') {
                continue;
            }
            if (Character.isWhitespace(ch) || NEVER_IN_A_WORD.indexOf(ch) >= 0) {
                return true;
            }
        }
        return false;
    }

    /** A query string's wildcard as a LIKE pattern on a column that keeps its values whole. */
    private static String wildcardLike(Wildcard w) {
        return w.escapes() ? escapedWildcardToLike(w.pattern()) : wildcardToLike(w.pattern());
    }

    /**
     * A query string's wildcard on {@code _index}. An escaped character is a
     * backslash, star or question mark, which no index name may hold.
     */
    private String wildcardOnIndex(Wildcard w) {
        return w.escapes() && w.pattern().indexOf('\\') >= 0 ? NONE : indexMatches(w.pattern(), false);
    }

    /** Whether a wildcard ends with a star that is not escaped, so its last term may run on. */
    private static boolean openEnd(Wildcard w) {
        String p = w.pattern();
        if (!p.endsWith("*")) {
            return false;
        }
        if (!w.escapes()) {
            return true;
        }
        int slashes = 0;
        for (int i = p.length() - 2; i >= 0 && p.charAt(i) == '\\'; i--) {
            slashes++;
        }
        return slashes % 2 == 0;
    }

    /** The predicate of a field-scoped atom, or null when the column cannot take it. */
    private String fieldAtom(Atom a) {
        if ("_exists_".equals(a.field())) {
            return exists(a.text());
        }
        if ("_id".equals(a.field())) {
            return OSID + " = " + literal(a.text());
        }
        if (InfinoIndexField.NAME.equals(a.field())) {
            // As stock: a term or phrase is one value, a wildcard one a pattern, either matched against the index.
            return indexMatches(a.text(), false);
        }
        Column c = column(a.field());
        if (c == null) {
            return NONE;
        }
        if (c.fts()) {
            String query = a.quoted() ? phrase(a.text(), a.slop()) : plainTerms(a.text());
            // A term a pattern field splits into several tokens is read under the
            // query's default operator, as stock reads it.
            String mode = !a.quoted() && pattern(c) ? atomMode : "and";
            return query.isEmpty() ? NONE : textClause(c.name(), query, mode, false);
        }
        if (!a.quoted() && (a.text().indexOf('*') >= 0 || a.text().indexOf('?') >= 0)) {
            return like(c, wildcardToLike(a.text()));
        }
        if (!a.quoted() && fieldZone != null && c.element().isTimestamp()) {
            // A word on the date field the string names is read in the query's time zone.
            Function<String, String> span = dateTerm(c.element(), a.text(), fieldZone);
            return span == null ? null : anyValue(c, span);
        }
        return equality(a.field(), a.text());
    }

    /**
     * Refuses a match that asks for fuzziness where the table reads no words
     * to find near matches among: on {@code _index}, whose one value is the
     * index's name (stock refuses a fuzzy query there too), and on a nested
     * entry, whose values are compared one by one as written. A fuzziness of
     * 0 asks for none. A match on a text column is served ({@link #fuzzyOnFields}).
     */
    private static void unfuzzy(String query, String fields, Fuzziness fuzziness) {
        if (fuzziness != null && !Fuzziness.ZERO.asString().equals(fuzziness.asString())) {
            throw new IllegalArgumentException(
                "[infino] " + query + " on [" + fields + "] asks for fuzziness [" + fuzziness.asString() + "], which is not served"
            );
        }
    }

    // ---- fuzzy terms ----

    /**
     * What marks a fuzzy term in an engine text query, between the term and
     * its edits ({@code disk~1}), as in Lucene's query syntax. The engine
     * reads a whitespace run of one token, this mark and a number as the
     * terms within that many edits of the token. {@link #plainTerms} keeps it
     * out of a query's words, so outside a phrase it marks only the fuzzy
     * terms the translator writes.
     */
    static final char FUZZY_MARK = '~';

    /**
     * The common prefix the engine's fuzzy terms require: none, as stock's
     * default {@code prefix_length} of 0 asks. A query asking for another is refused.
     */
    static final int ENGINE_FUZZY_PREFIX_LENGTH = 0;

    /**
     * How many indexed terms the engine expands a fuzzy term to: the 50 with
     * the highest boosts, as stock's default {@code max_expansions} of 50
     * keeps. A query asking for another number is refused.
     */
    static final int ENGINE_FUZZY_MAX_EXPANSIONS = 50;

    /**
     * Scripts whose letters Lucene's standard tokenizer keeps as one token
     * where the engine's UAX #29 segmenter makes one of each: a fuzzy term of
     * them would reach the engine as several words, matched exactly.
     */
    private static final Set<Character.UnicodeScript> ENGINE_SPLIT_SCRIPTS = EnumSet.of(
        Character.UnicodeScript.THAI,
        Character.UnicodeScript.LAO,
        Character.UnicodeScript.MYANMAR,
        Character.UnicodeScript.KHMER
    );

    /**
     * The options a query sets on its fuzzy terms beside their edits:
     * {@code prefix_length}, {@code max_expansions},
     * {@code fuzzy_transpositions} and {@code fuzzy_rewrite} (null when it
     * names none). The engine's fuzzy terms read stock's defaults only
     * ({@link #SERVED}): no common prefix, at most 50 terms, a transposition
     * of two adjacent characters as one edit, and the default rewrite's
     * scoring.
     */
    record FuzzyOptions(int prefixLength, int maxExpansions, boolean transpositions, String rewrite) {
        /** The options the engine's fuzzy terms read, stock's defaults. */
        static final FuzzyOptions SERVED = new FuzzyOptions(ENGINE_FUZZY_PREFIX_LENGTH, ENGINE_FUZZY_MAX_EXPANSIONS, true, null);

        /**
         * Refuses these options where they are not {@link #SERVED}, naming the
         * one that is not: {@code what} is the query, {@code names} the prefix
         * its option names take ({@code fuzzy_} in a query string's
         * {@code fuzzy_prefix_length}, none in a match's {@code prefix_length}).
         */
        void refuseUnserved(String what, String names) {
            if (prefixLength != ENGINE_FUZZY_PREFIX_LENGTH) {
                throw unserved(what, names + "prefix_length", prefixLength, "the table's fuzzy terms require no common prefix");
            }
            if (maxExpansions != ENGINE_FUZZY_MAX_EXPANSIONS) {
                throw unserved(what, names + "max_expansions", maxExpansions, "the table's fuzzy terms expand to the " + ENGINE_FUZZY_MAX_EXPANSIONS + " nearest terms");
            }
            if (!transpositions) {
                throw unserved(what, "fuzzy_transpositions", false, "the table's fuzzy terms count a transposition of two adjacent characters as one edit");
            }
            if (rewrite != null) {
                throw unserved(what, "fuzzy_rewrite", rewrite, "the table's fuzzy terms score as the default rewrite does");
            }
        }

        private static IllegalArgumentException unserved(String what, String option, Object asked, String why) {
            return new IllegalArgumentException("[infino] " + what + " sets " + option + " [" + asked + "], which is not served: " + why);
        }
    }

    /**
     * Whether engine text query {@code query} holds a fuzzy term: a
     * {@link #FUZZY_MARK} outside double quotes, other than one right after
     * a closing quote, which is a phrase's slop ({@link #phrase(String, int)}).
     * Such a query is read through the token index ({@link #plainQuery}),
     * whose search expands each fuzzy term over the whole table.
     */
    static boolean fuzzyQuery(String query) {
        boolean quoted = false;
        for (int i = 0; i < query.length(); i++) {
            char ch = query.charAt(i);
            if (ch == '"') {
                quoted = !quoted;
            } else if (ch == FUZZY_MARK && !quoted && (i == 0 || query.charAt(i - 1) != '"')) {
                return true;
            }
        }
        return false;
    }

    /**
     * Why the engine's search of the token index refuses engine text query
     * {@code query} under {@code mode}, or null when it takes it. A fuzzy
     * term beside a phrase is refused when one of its expansions is a word
     * of the phrase, which only the table's terms tell, so it is never sent.
     * A required fuzzy term ({@code +disk~1}, or {@code disk~1} under
     * {@code and}) stands only beside excluded words: beside another
     * required or optional clause the engine refuses the search.
     */
    static String unsearchable(String query, String mode) {
        if (!fuzzyQuery(query)) {
            return null;
        }
        if (query.indexOf('"') >= 0) {
            return "a fuzzy term beside a phrase";
        }
        int positive = 0;
        boolean requiredFuzzy = false;
        for (String run : QUERY_WHITESPACE.split(query.trim())) {
            if (run.isEmpty() || run.charAt(0) == '-') {
                continue;
            }
            positive++;
            requiredFuzzy |= run.indexOf(FUZZY_MARK) > 0 && (run.charAt(0) == '+' || "and".equals(mode));
        }
        return requiredFuzzy && positive > 1 ? "a required fuzzy term beside another clause" : null;
    }

    /** Refuses a search of the token index that the engine would refuse ({@link #unsearchable}), naming why. */
    private static void refuseUnsearchable(String column, String query, String mode) {
        String why = unsearchable(query, mode);
        if (why != null) {
            throw new IllegalArgumentException(
                "[infino] a search of [" + fieldOf(column) + "] for [" + query + "] holds " + why + ", which the table's search does not serve"
            );
        }
    }

    /**
     * Whether the engine's analyzer surely reads {@code word}, one token of
     * Lucene's, as one token too, so {@code word~N} reaches it as one fuzzy
     * term: no longer than {@link #MAX_TOKEN_CHARS} code points, and no
     * letter of a script the two split apart ({@link #ENGINE_SPLIT_SCRIPTS}).
     */
    static boolean engineFuzzyToken(String word) {
        return !word.isEmpty()
            && word.codePointCount(0, word.length()) <= MAX_TOKEN_CHARS
            && word.codePoints().noneMatch(cp -> ENGINE_SPLIT_SCRIPTS.contains(Character.UnicodeScript.of(cp)));
    }

    /**
     * {@code word}, one token of a text column, as the engine's fuzzy term
     * within {@code edits} of it ({@code disk~1}). Refused, with {@code what}
     * the query, when the engine may read the word as several tokens
     * ({@link #engineFuzzyToken}).
     */
    private static String fuzzyTerm(String word, int edits, String what) {
        if (!engineFuzzyToken(word)) {
            throw new IllegalArgumentException(
                "[infino] " + what + " asks for fuzziness on [" + word + "], which is not served: the table's analyzer may read it as several words"
            );
        }
        if (reachesUnweightedTerms(word, edits)) {
            throw new IllegalArgumentException(
                "[infino] "
                    + what
                    + " asks for fuzziness on ["
                    + word
                    + "] within "
                    + edits
                    + " edits, which is not served: stock also matches, with a score of 0, a term that is as many edits away as"
                    + " the shorter of the two words is long, and the table's fuzzy terms leave such a term out;"
                    + " a word longer than twice its edits is served"
            );
        }
        return word + FUZZY_MARK + edits;
    }

    /**
     * Whether fuzzy term {@code word} within {@code edits} may reach a term
     * that stock matches and the engine's fuzzy term leaves out. Stock weighs
     * a term {@code ed} edits away by {@code 1 - ed / min(len(term), len(word))}
     * and matches it even where that is 0 or less, scoring it 0; the engine
     * drops such a term. A term within {@code edits} is at most {@code edits}
     * characters shorter than the word, so where the word is longer than
     * twice its edits, every term within reach is longer than the edits and
     * weighs more than 0: the two match the same terms. AUTO's edits (one up
     * to five characters, two past that) always are; a number of edits on a
     * short word (2 on {@code disk}, 1 on {@code ab}) is not.
     */
    static boolean reachesUnweightedTerms(String word, int edits) {
        return word.codePointCount(0, word.length()) <= 2 * edits;
    }

    /**
     * The words a match reads {@code value} as on text column {@code c}, as
     * stock's fuzzy match reads them: each token the column's analyzer makes
     * of it (the standard one, or the field's pattern analyzer), within the
     * edits {@code fuzziness} gives that token ({@link Fuzziness#asDistance}:
     * AUTO is 0 edits for a token of one or two characters, 1 for three to
     * five, and 2 for a longer one; {@code AUTO:low,high} moves those bounds;
     * a number is that many edits, at most 2). A token within 0 edits is the
     * term itself; any other is a fuzzy term ({@link #fuzzyTerm}).
     */
    private List<String> fuzzyRuns(Column c, String value, Fuzziness fuzziness, String what) {
        List<String> words = pattern(c) ? split(c).tokens(value) : standardWords(value);
        List<String> runs = new ArrayList<>(words.size());
        for (String word : words) {
            int edits = fuzziness.asDistance(word);
            runs.add(edits > 0 ? fuzzyTerm(word, edits, what) : word);
        }
        return runs;
    }

    /**
     * A fuzzy query: the terms of {@code fz}'s field within the edits its
     * fuzziness gives its value ({@link #fuzzyOnFields}, as a match with that
     * fuzziness reads one word), scored as stock scores them. Stock reads the
     * value as written, not through the field's analyzer, while the engine's
     * fuzzy term reads it as the analyzer does: on a text field the value is
     * served where the analyzer reads it as that one token unchanged (one
     * lowercase word), and refused otherwise. So is a boost where the query
     * scores: the table's BM25 does not weigh it. Null on a field that is no
     * text field, whose near terms the table does not find and which stock
     * scores even for the value itself by BM25, not by a constant.
     */
    private String fuzzy(FuzzyQueryBuilder fz, boolean positive) {
        String field = fz.fieldName();
        String value = String.valueOf(fz.value());
        String what = "fuzzy on [" + field + "]";
        Column c = InfinoIndexField.NAME.equals(field) ? null : column(field);
        if (c == null) {
            return InfinoIndexField.NAME.equals(field) ? null : NONE;
        }
        if (!c.fts()) {
            return null;
        }
        boolean oneTerm = pattern(c) ? split(c).token(value) : standardTerm(value, false);
        if (!oneTerm) {
            throw new IllegalArgumentException(
                "[infino] "
                    + what
                    + " for ["
                    + value
                    + "] is not served: stock reads the value as written, and the table reads it as the field's analyzer does; a value that is one lowercase word is served"
            );
        }
        if (filtering == 0 && fz.boost() != 1f && fz.boost() != 0f) {
            throw new IllegalArgumentException("[infino] " + what + " sets boost [" + fz.boost() + "], which is not served: the table's score does not weigh it");
        }
        String p = fuzzyOnFields(
            List.of(field),
            value,
            fz.fuzziness(),
            Operator.OR,
            false,
            new FuzzyOptions(fz.prefixLength(), fz.maxExpansions(), fz.transpositions(), fz.rewrite()),
            what,
            "",
            positive
        );
        return p != null ? p : text(field, value, Operator.OR, positive);
    }

    /** The text column named {@code name} ({@link Column#name}), or null when the table has none. */
    private Column textColumnNamed(String name) {
        for (Column c : cols.values()) {
            if (c.fts() && c.name().equals(name)) {
                return c;
            }
        }
        return null;
    }

    /**
     * A match's or a multi_match's words with {@code fuzziness} on
     * {@code fields}, as stock reads them: on each text field the words
     * {@link #fuzzyRuns} makes of {@code value}, any of them under operator
     * {@code or} and all of them under {@code and} ({@link #fuzzyClause}),
     * and any field matching. Null when the fuzziness asks no edits of any
     * word there (none, 0, or AUTO over words of one or two characters):
     * the words then match as written, as {@link #textOnFields} reads them.
     *
     * <p>Stock finds near terms on a keyword field too, which the table does
     * not: a keyword field among the fields is refused. A number, date,
     * boolean or ip field (and {@code _index}) has no terms to find near
     * ones among; stock fails the query there, even one within 0 edits,
     * unless it is {@code lenient}, where the field adds nothing, and so
     * does the table. Options the engine's fuzzy terms do not read are refused
     * ({@link FuzzyOptions}); {@code what} names the query in a refusal and
     * {@code names} its options' prefix.
     */
    private String fuzzyOnFields(
        List<String> fields,
        String value,
        Fuzziness fuzziness,
        Operator op,
        boolean lenientFields,
        FuzzyOptions options,
        String what,
        String names,
        boolean positive
    ) {
        if (fuzziness == null) {
            return null;
        }
        Map<String, List<String>> runs = new LinkedHashMap<>();
        List<String> whole = new ArrayList<>();
        boolean asks = false;
        for (String f : fields) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (InfinoIndexField.NAME.equals(f) || (c != null && !c.fts())) {
                whole.add(f);
                // Stock fails a fuzzy query on a field with no terms (a number, a date, _index) whatever its
                // edits; on a keyword field, a value within 0 edits is the value itself.
                asks |= !(c != null && c.element().isString()) || fuzziness.asDistance(value) > 0;
                continue;
            }
            List<Column> text = new ArrayList<>();
            if (c != null) {
                text.add(c);
            } else {
                // A pattern searches the text fields it matches.
                for (String name : textColumnsMatching(f)) {
                    text.add(textColumnNamed(name));
                }
            }
            for (Column t : text) {
                if (t != null && !runs.containsKey(t.name())) {
                    List<String> words = fuzzyRuns(t, value, fuzziness, what);
                    runs.put(t.name(), words);
                    asks |= fuzzyQuery(String.join(" ", words));
                }
            }
        }
        if (!asks) {
            return null;
        }
        options.refuseUnserved(what, names);
        for (String f : whole) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if ((c != null && c.element().isString()) || !lenientFields) {
                throw new IllegalArgumentException(
                    "[infino] "
                        + what
                        + " asks for fuzziness ["
                        + fuzziness.asString()
                        + "] on ["
                        + f
                        + "], a field that is not a text field, which is not served: the table finds near terms among a text field's words only"
                );
            }
        }
        onFields = null;
        String mode = op == Operator.AND ? "and" : "or";
        List<String> or = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : runs.entrySet()) {
            if (!e.getValue().isEmpty()) {
                or.add(fuzzyClause(e.getKey(), e.getValue(), mode, positive && runs.size() == 1));
            }
        }
        if (or.isEmpty()) {
            return NONE;
        }
        return or.size() == 1 ? or.get(0) : "(" + String.join(" OR ", or) + ")";
    }

    /**
     * The words {@code runs} on text column {@code column} under
     * {@code mode}, some of them fuzzy terms, as one search of the token
     * index where the engine takes one: any of them, or all under
     * {@code and} when there is one. All of several under {@code and} is a
     * required fuzzy term beside another clause, which the engine's search
     * refuses ({@link #unsearchable}); so each word is its own clause, every
     * one required, and where the clause may rank the hits, a search for any
     * of the words ranks them: within the rows that hold all the words, its
     * BM25 is the sum of theirs, as stock sums its required clauses. Such a
     * search, read as the principal, takes the required clauses that join it
     * later the same way ({@link #principalSums}).
     */
    private String fuzzyClause(String column, List<String> runs, String mode, boolean positive) {
        String query = String.join(" ", runs);
        if (!"and".equals(mode) || runs.size() < 2 || !fuzzyQuery(query)) {
            return textClause(column, query, mode, positive);
        }
        List<String> and = new ArrayList<>();
        if (positive && principal == null) {
            String ranked = textClause(column, query, "or", true);
            if (principal != null && principal.column().equals(column) && principal.query().equals(query)) {
                principalSums = true;
            }
            if (!ALL.equals(ranked)) {
                and.add(ranked);
            }
        }
        for (String run : runs) {
            and.add(textClause(column, run, "and", false));
        }
        return and.size() == 1 ? and.get(0) : "(" + String.join(" AND ", and) + ")";
    }

    /**
     * The edits query string term {@code t} asks for, as stock's parsers read
     * them: a simple_query_string's number as an edit distance (stock refuses
     * one past 2); a query_string's {@code ~} with no number the query's own
     * {@code fuzziness} read against the term, and with one its whole part,
     * at most 2.
     */
    private int queryStringEdits(Term t) {
        if (SIMPLE_QUERY_STRING.equals(queryKind)) {
            return Fuzziness.fromEdits(t.fuzzy()).asDistance(t.text());
        }
        if (t.fuzzy() == Term.QUERY_FUZZINESS) {
            return queryAnalysis.fuzziness().asDistance(t.text());
        }
        return Fuzziness.build(t.fuzzy()).asDistance(t.text());
    }

    /**
     * A query string's fuzzy term {@code t}, within {@code edits} of its
     * text, on its field or else on the default fields {@code targets}, as
     * stock's parser reads it: the term's text as one term, lowercased and
     * not split into words, so it is served on a text column only where the
     * column's analyzer makes one token of the whole text. Any column
     * matching; on one, the clause may rank the hits. A keyword field is
     * refused, and a field of another type adds nothing where the query is
     * {@code lenient} and is refused elsewhere, as for a match
     * ({@link #fuzzyOnFields}).
     */
    private String fuzzyWord(Term t, int edits, List<String> targets, Operator op, boolean positive, String query) {
        String what = queryKind + " [" + query + "]";
        queryAnalysis.fuzzy().refuseUnserved(what, "fuzzy_");
        List<String> fields = t.field() == null ? targets : List.of(t.field());
        List<Column> text = new ArrayList<>();
        for (String f : fields) {
            Column c = InfinoIndexField.NAME.equals(f) ? null : column(f);
            if (InfinoIndexField.NAME.equals(f) || (c != null && !c.fts())) {
                if ((c != null && c.element().isString()) || !lenient) {
                    throw new IllegalArgumentException(
                        "[infino] "
                            + what
                            + " asks for fuzziness on ["
                            + t.text()
                            + "] in ["
                            + f
                            + "], a field that is not a text field, which is not served: the table finds near terms among a text field's words only"
                    );
                }
                continue;
            }
            List<Column> reached = new ArrayList<>();
            if (c != null) {
                reached.add(c);
            } else {
                for (String name : textColumnsMatching(f)) {
                    reached.add(textColumnNamed(name));
                }
            }
            for (Column r : reached) {
                if (r != null && !text.contains(r)) {
                    text.add(r);
                }
            }
        }
        String mode = op == Operator.AND ? "and" : "or";
        List<String> or = new ArrayList<>();
        for (Column c : text) {
            or.add(textClause(c.name(), fuzzyQueryTerm(t, edits, c, what), mode, positive && text.size() == 1));
        }
        if (or.isEmpty()) {
            return NONE;
        }
        return or.size() == 1 ? or.get(0) : "(" + String.join(" OR ", or) + ")";
    }

    /**
     * Query string term {@code t} as the engine's fuzzy term within
     * {@code edits} on text column {@code c}, when the column's analyzer
     * makes one token of its whole text, as stock's parser takes the text;
     * refused otherwise ({@code disk-full~1} is one term to stock, two words
     * to the column).
     */
    private String fuzzyQueryTerm(Term t, int edits, Column c, String what) {
        String text = t.text();
        if (!oneTokenOf(c, text)) {
            throw new IllegalArgumentException(
                "[infino] "
                    + what
                    + " asks for fuzziness on ["
                    + text
                    + "], which is not served: stock finds near terms of the whole text, and the analyzer of ["
                    + fieldOf(c.name())
                    + "] makes it more than one word"
            );
        }
        return fuzzyTerm(text, edits, what);
    }

    /**
     * Whether text column {@code c}'s analyzer (the standard one, or the
     * field's pattern analyzer) makes one token of the whole of {@code text},
     * so a fuzzy term of it reaches the column as stock's parser takes it.
     */
    private boolean oneTokenOf(Column c, String text) {
        if (!pattern(c)) {
            return oneStandardToken(text);
        }
        List<String> tokens = split(c).tokens(text);
        return tokens.size() == 1 && tokens.get(0).length() == text.length();
    }

    // ---- scalars ----

    private String equality(String field, Object value) {
        if ("_id".equals(field)) {
            return value == null ? NONE : OSID + " = " + literal(String.valueOf(value));
        }
        if (IGNORED_FIELD.equals(field)) {
            return value == null ? NONE : ignoredHas(" = " + literal(String.valueOf(value)));
        }
        Column c = column(field);
        if (c == null || value == null) {
            return c == null ? NONE : null;
        }
        if (isCidr(c, value)) {
            return anyValue(c, cidr(value.toString()));
        }
        if (isIp(c)) {
            String lit = ipLiteral(value);
            return lit == null ? NONE : anyValue(c, v -> v + " = " + lit);
        }
        if (c.element().isTimestamp()) {
            Function<String, String> span = dateTerm(c.element(), value, null);
            return span == null ? null : anyValue(c, span);
        }
        String lit = scalar(c.element(), value, false);
        return lit == null ? null : anyEqual(c, List.of(lit));
    }

    /**
     * The rows where any value of field {@code c} equals one of {@code lits}.
     * A document that gave a field several values holds them in its list
     * column: membership is read as {@code array_has} on that list, row by
     * row, rather than by joining the list's values back by id
     * ({@link #anyValue(Column, Function)}). The own column is compared only
     * where the list is null: a keyword field leaves it null beside a list,
     * but a {@code wildcard}, {@code version} or {@code constant_keyword}
     * field keeps the values there joined by a space, which no single value
     * equals. Any other field goes to {@link #anyValue(Column, Function)}.
     */
    private String anyEqual(Column c, List<String> lits) {
        String in = lits.size() == 1 ? " = " + lits.get(0) : " IN (" + String.join(", ", lits) + ")";
        Column values = c.isList() ? c : listOf(cols, c);
        if (values == null || columnValuesOnly || c.fts() || !keyword(c.element())) {
            return anyValue(c, v -> v + in);
        }
        String list = quoteIdent(values.name());
        String has = lits.size() == 1
            ? "array_has(" + list + ", " + lits.get(0) + ")"
            : "array_has_any(" + list + ", make_array(" + String.join(", ", lits) + "))";
        return c.isList()
            ? has
            : "((" + list + " IS NULL AND " + quoteIdent(c.name()) + in + ") OR " + has + ")";
    }

    /**
     * The test a term on a date column puts to a value, as stock's date
     * field reads a term: every instant from the value rounded down to the
     * value rounded up, so a day ({@code 2026-10-24}) covers the whole day
     * and an hour the whole hour, and a value given to the millisecond only
     * that instant ({@code =}). Read in the column's format and in
     * {@code zone} (UTC when null). Null when the value is no date there.
     */
    private Function<String, String> dateTerm(Column t, Object value, ZoneId zone) {
        String from = dateLiteral(value, t.dateFormat(), false, zone);
        String to = dateLiteral(value, t.dateFormat(), true, zone);
        if (from == null || to == null) {
            return null;
        }
        if (from.equals(to)) {
            return v -> v + " = " + from;
        }
        return v -> "(" + v + " >= " + from + " AND " + v + " <= " + to + ")";
    }

    /** Whether {@code value} names one instant of a date column, so a term on it is an equality; a value no date is one too, and fails as one. */
    private boolean instantTerm(Column t, Object value) {
        String from = dateLiteral(value, t.dateFormat(), false, null);
        return from == null || from.equals(dateLiteral(value, t.dateFormat(), true, null));
    }

    private String inList(String field, List<Object> values) {
        if ("_id".equals(field) && values != null && !values.isEmpty()) {
            List<String> ids = new ArrayList<>();
            for (Object v : values) {
                ids.add(literal(String.valueOf(v)));
            }
            return OSID + " IN (" + String.join(", ", ids) + ")";
        }
        if (IGNORED_FIELD.equals(field)) {
            if (values == null || values.isEmpty()) {
                return NONE;
            }
            List<String> paths = new ArrayList<>();
            for (Object v : values) {
                paths.add(literal(String.valueOf(v)));
            }
            return ignoredHas(" IN (" + String.join(", ", paths) + ")");
        }
        Column c = column(field);
        if (c == null) {
            return NONE;
        }
        if (values == null || values.isEmpty()) {
            return NONE;
        }
        if (isIp(c)) {
            // Each value its own test, a block's addresses or one address,
            // any of them a match; text that is no address matches nothing.
            List<String> lits = new ArrayList<>();
            List<Function<String, String>> tests = new ArrayList<>();
            for (Object v : values) {
                if (isCidr(c, v)) {
                    tests.add(cidr(v.toString()));
                } else {
                    String lit = ipLiteral(v);
                    if (lit != null && !lits.contains(lit)) {
                        lits.add(lit);
                    }
                }
            }
            if (!lits.isEmpty()) {
                String in = lits.size() == 1 ? " = " + lits.get(0) : " IN (" + String.join(", ", lits) + ")";
                tests.add(0, x -> x + in);
            }
            if (tests.isEmpty()) {
                return NONE;
            }
            if (tests.size() == 1) {
                return anyValue(c, tests.get(0));
            }
            return anyValue(c, x -> {
                List<String> any = new ArrayList<>(tests.size());
                for (Function<String, String> test : tests) {
                    any.add(test.apply(x));
                }
                return "(" + String.join(" OR ", any) + ")";
            });
        }
        if (c.element().isTimestamp() && values.stream().anyMatch(v -> !instantTerm(c.element(), v))) {
            // A value that names more than one instant (a day) is a range of
            // its own, as each of a terms query's values is a term query.
            List<Function<String, String>> spans = new ArrayList<>();
            for (Object v : values) {
                Function<String, String> span = dateTerm(c.element(), v, null);
                if (span == null) {
                    return null;
                }
                spans.add(span);
            }
            return anyValue(c, x -> "(" + String.join(" OR ", spans.stream().map(s -> s.apply(x)).distinct().toList()) + ")");
        }
        List<String> lits = new ArrayList<>();
        for (Object v : values) {
            String lit = scalar(c.element(), v, false);
            if (lit == null) {
                return null;
            }
            lits.add(lit);
        }
        return anyEqual(c, lits);
    }

    /**
     * The rows whose ignored fields include a path {@code test} (an SQL
     * comparison of it) holds for; null, as for any list column, where the
     * clause may only compare column values ({@link #columnValuesOnly}).
     */
    private String ignoredHas(String test) {
        if (ignoredColumn(cols) == null) {
            return NONE;
        }
        return columnValuesOnly ? null : anyValue(table, null, quoteIdent(IGNORED), v -> v + test);
    }

    /**
     * The table's {@link #IGNORED} column, or null when no document has had a
     * field ignored: the column is added with the first. A document field of
     * that name is not it ({@link #OWN_COLUMN_PREFIX}), nor is a column that
     * holds no list.
     */
    static Column ignoredColumn(Map<String, Column> cols) {
        Column c = cols.get(IGNORED);
        return c != null && c.name().equals(IGNORED) && c.isList() ? c : null;
    }

    /** The select item reading the {@link #IGNORED} column as one string, a path per line ({@link InfinoIgnored#SEPARATOR}). */
    static String ignoredPaths() {
        String column = quoteIdent(IGNORED);
        return "array_to_string(" + column + ", chr(10)) AS " + column;
    }

    /**
     * The range field {@code field} names ({@link InfinoRangeField}), or
     * null for a field of any other type.
     */
    private InfinoRangeField rangeField(String field) {
        return InfinoRangeField.of(table, cols, field);
    }

    /** The rows a terms query on a range field matches: a range holding any of {@code values}. */
    private String rangesHolding(InfinoRangeField ranges, List<Object> values) {
        return values == null || values.isEmpty() ? NONE : ranges.holdingAny(values, nowMillis, columnValuesOnly);
    }

    private String range(RangeQueryBuilder r) {
        InfinoRangeField ranges = rangeField(r.fieldName());
        if (ranges != null) {
            ZoneId zone = r.timeZone() == null ? null : ZoneId.of(r.timeZone());
            return ranges.range(r.from(), r.to(), r.includeLower(), r.includeUpper(), r.relation(), r.format(), zone, nowMillis, columnValuesOnly);
        }
        Column c = column(r.fieldName());
        if (c == null) {
            return NONE;
        }
        Column typed = c.element();
        if (!(typed.isNumeric() || typed.isTimestamp() || typed.isString())) {
            return null;
        }
        if (isIp(typed)) {
            return ipRange(c, r);
        }
        // Each bound as a comparison and its literal, applied to whichever values the field has.
        List<String> bounds = new ArrayList<>();
        ZoneId zone = r.timeZone() == null ? null : ZoneId.of(r.timeZone());
        // A date bound is read as OpenSearch reads it: in the request's format, else the field's own.
        String format = r.format() != null ? r.format() : typed.dateFormat();
        InfinoNative.FieldType rounded = typed.isNumeric() && typed.fieldType() != null && typed.fieldType().rounds() ? typed.fieldType() : null;
        if (rounded != null) {
            // Each bound as the kept value it admits, inclusive, as stock reads a float, half_float
            // or scaled_float range; an infinite one admits every value or none.
            double lower;
            double upper;
            try {
                lower = r.from() == null ? Double.NEGATIVE_INFINITY : rounded.lower(r.from(), r.includeLower());
                upper = r.to() == null ? Double.POSITIVE_INFINITY : rounded.upper(r.to(), r.includeUpper());
            } catch (IllegalArgumentException e) {
                // A bound that is not a number, as for any other numeric field.
                return null;
            }
            if (r.from() != null) {
                if (lower == Double.POSITIVE_INFINITY) {
                    return NONE;
                }
                if (lower != Double.NEGATIVE_INFINITY) {
                    bounds.add(" >= " + number(lower));
                }
            }
            if (r.to() != null) {
                if (upper == Double.NEGATIVE_INFINITY) {
                    return NONE;
                }
                if (upper != Double.POSITIVE_INFINITY) {
                    bounds.add(" <= " + number(upper));
                }
            }
            if (bounds.isEmpty() && (r.from() != null || r.to() != null)) {
                // Bounds past every finite value still ask for a value.
                bounds.add(" IS NOT NULL");
            }
        }
        // An exclusive lower date bound rounds up (gt 2026-10-24 means after that day).
        Long from = typed.isTimestamp() && r.from() != null ? dateBoundMillis(r.from(), format, !r.includeLower(), zone, nowMillis) : null;
        Long to = typed.isTimestamp() && r.to() != null ? dateBoundMillis(r.to(), format, r.includeUpper(), zone, nowMillis) : null;
        if (rounded == null && r.from() != null) {
            String lit = from != null ? instantLiteral(from) : scalar(typed, r.from(), false);
            if (lit == null) {
                return null;
            }
            bounds.add((r.includeLower() ? " >= " : " > ") + lit);
        }
        if (rounded == null && r.to() != null) {
            String lit = to != null ? instantLiteral(to) : scalar(typed, r.to(), false);
            if (lit == null) {
                return null;
            }
            bounds.add((r.includeUpper() ? " <= " : " < ") + lit);
        }
        if (bounds.isEmpty()) {
            return ALL;
        }
        if (!c.isList() && from != null && to != null && Math.max(from, to) < Long.MAX_VALUE) {
            // A bound rounded up ends in .999: past it (gt) starts a millisecond later, through it (lte) ends a millisecond later.
            span = new Span(c.name(), from + (r.includeLower() ? 0 : 1), to + (r.includeUpper() ? 1 : 0));
        }
        return anyValue(c, v -> {
            List<String> parts = new ArrayList<>(bounds.size());
            for (String bound : bounds) {
                parts.add(v + bound);
            }
            return "(" + String.join(" AND ", parts) + ")";
        });
    }

    /**
     * A range on an ip field: each address compared by its key
     * ({@link InfinoIp#key}), in the order stock compares addresses, not as
     * text. Each bound is the address it admits inclusive, as stock reads
     * it (past {@code 10.0.0.0} is from {@code 10.0.0.1}), so the key is
     * computed once per value. A bound that is not an address is refused
     * with stock's message.
     */
    private String ipRange(Column c, RangeQueryBuilder r) {
        String lower = r.from() == null ? null : InfinoIp.lowerKey(r.from(), r.includeLower());
        String upper = r.to() == null ? null : InfinoIp.upperKey(r.to(), r.includeUpper());
        if ((r.from() != null && lower == null) || (r.to() != null && upper == null)) {
            return NONE; // past the greatest address, or before the least
        }
        if (lower == null && upper == null) {
            return ALL;
        }
        String test = lower == null ? " <= '" + upper + "'"
            : upper == null ? " >= '" + lower + "'"
            : " BETWEEN '" + lower + "' AND '" + upper + "'";
        return anyValue(c, v -> "(" + InfinoIp.key(v) + test + ")");
    }

    private String like(String field, String pattern) {
        Column c = column(field);
        if (c == null) {
            return NONE;
        }
        return like(c, pattern);
    }

    /** The rows where a value of a string field matches a LIKE pattern; null for a field of another type. */
    private String like(Column c, String pattern) {
        if (!c.element().isString()) {
            return null;
        }
        return anyValue(c, v -> v + " LIKE " + literal(pattern));
    }

    /**
     * A string column a case-insensitive {@code query} compares by its
     * lowercased values; any other refuses, as stock refuses such a query
     * on a field that is not a string.
     */
    private Column caseless(Column c, String query) {
        if (!c.element().isString()) {
            throw new IllegalArgumentException("[infino] a case_insensitive " + query + " on [" + fieldOf(c.name()) + "], which is not a string field, is not served");
        }
        return c;
    }

    /** The rows where a value of a string field matches a LIKE pattern, both lowercased. */
    private String caselessLike(Column c, String pattern) {
        String lit = literal(pattern);
        return anyValue(c, v -> "lower(" + v + ") LIKE lower(" + lit + ")");
    }

    /**
     * A Lucene wildcard as a LIKE pattern: {@code *} any run, {@code ?} one
     * character, a backslash escaping the character after it (a trailing
     * one is itself), the rest literal.
     */
    static String escapedWildcardToLike(String s) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            if (ch == '\\' && i + 1 < s.length()) {
                ch = s.charAt(++i);
                if (ch == '%' || ch == '_' || ch == '\\') {
                    out.append('\\');
                }
                out.append(ch);
                continue;
            }
            switch (ch) {
                case '*' -> out.append('%');
                case '?' -> out.append('_');
                case '%', '_', '\\' -> out.append('\\').append(ch);
                default -> out.append(ch);
            }
        }
        return out.toString();
    }

    private static String escapeLike(String s) {
        return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    private static String wildcardToLike(String s) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '*' -> out.append('%');
                case '?' -> out.append('_');
                case '%', '_', '\\' -> out.append('\\').append(ch);
                default -> out.append(ch);
            }
        }
        return out.toString();
    }

    /** A literal of {@code value} for the column's type, or null when it cannot be one: for a value a client hands back. */
    static String literalFor(Column c, Object value, long nowMillis) {
        return new InfinoQueryTranslator(Map.of(), "", nowMillis, false).scalar(c, value, false);
    }

    /** A literal of {@code value} for an expression's type, or null when it cannot be one. */
    static String literalForType(SqlType type, Object value, long nowMillis) {
        return literalForType(type, value, nowMillis, null);
    }

    /**
     * {@link #literalForType(SqlType, Object, long)} for a value of a field whose date format
     * is {@code dateFormat} (null for the default), read as stock reads a search_after value:
     * a number is epoch milliseconds, as a hit's sort values give it, and text is read by the
     * field's format (an {@code epoch_second} field's {@code "897436800"} is seconds).
     */
    static String literalForType(SqlType type, Object value, long nowMillis, String dateFormat) {
        return switch (type) {
            case STRING -> literal(value.toString());
            case BOOL -> Boolean.parseBoolean(value.toString()) ? "true" : "false";
            case INT -> wholeNumber(value);
            case FLOAT -> number(value);
            case DATE -> new InfinoQueryTranslator(Map.of(), "", nowMillis, false).dateLiteral(
                value,
                value instanceof Number ? null : dateFormat,
                false,
                null
            );
            default -> null;
        };
    }

    /** A literal for the column's type, or null when the value cannot be one. */
    private String scalar(Column c, Object value, boolean roundUp) {
        if (c.isString()) {
            return literal(value.toString());
        }
        if (c.isBoolean()) {
            return Boolean.parseBoolean(value.toString()) ? "true" : "false";
        }
        if (c.isNumeric()) {
            if (c.fieldType() != null && c.fieldType().rounds()) {
                // A float, half_float or scaled_float field compares the value as it keeps it, rounded.
                Double kept = kept(c, value);
                return kept == null ? null : number(kept);
            }
            if (wholeNumbers(c)) {
                return wholeNumber(value);
            }
            return number(value);
        }
        if (c.isTimestamp()) {
            return dateLiteral(value, c.dateFormat(), roundUp, null);
        }
        return null;
    }

    /** {@code value} for a column of longs with every digit, which a double keeps only up to 2^53 (a 17 to 19 digit id). */
    private static String wholeNumber(Object value) {
        BigDecimal d = value instanceof Number n && !(n instanceof Double) && !(n instanceof Float) ? new BigDecimal(n.toString()) : decimal(value.toString());
        return d != null && d.stripTrailingZeros().scale() <= 0 && fitsLong(d) ? d.toBigInteger().toString() : number(value);
    }

    /** Whether a number column holds whole numbers: a long, integer, short or byte field's, not a double's or a scaled one's. */
    private static boolean wholeNumbers(Column c) {
        return "i64".equals(c.type()) && c.fieldType() == null;
    }

    /**
     * {@code value} as the number stock's long field reads a term as: a plain
     * decimal ({@code 30}, {@code 7.0}, {@code 3e1}), not a Java double
     * literal ({@code 7d}, {@code 1F}, {@code 0x1p3}); null when it is none.
     */
    private static BigDecimal decimal(String value) {
        try {
            return new BigDecimal(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Whether a whole number fits in a long, as a long field's term must. */
    private static boolean fitsLong(BigDecimal d) {
        return d.compareTo(LONG_MIN) >= 0 && d.compareTo(LONG_MAX) <= 0;
    }

    private static String number(Object v) {
        if (v instanceof Number n) {
            double d = n.doubleValue();
            return d == Math.rint(d) && Math.abs(d) < 9.0e15 ? Long.toString((long) d) : Double.toString(d);
        }
        try {
            return number(Double.parseDouble(v.toString()));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * A range's date bound as epoch milliseconds, read as {@link #range}
     * reads it into the statement: {@code format} is the range's own, else
     * the field's mapped one, {@code roundUp} is set for an exclusive lower
     * bound and an inclusive upper one, and a bound the format cannot read
     * is refused as OpenSearch refuses it. Anything that judges a range
     * before it is sent reads its bounds here, so it judges what is read.
     */
    static long dateBoundMillis(Object value, String format, boolean roundUp, ZoneId zone, long nowMillis) {
        Long at = dateMillis(value, format, roundUp, zone, nowMillis);
        if (at == null) {
            throw new OpenSearchParseException(
                "failed to parse date field [{}] with format [{}]",
                value,
                format == null ? DEFAULT_DATE_FORMAT : format
            );
        }
        return at;
    }

    /**
     * A date, epoch number or date math as epoch milliseconds, or null when
     * {@code format} cannot read it. A number is epoch milliseconds in the
     * default format and read by {@code format} when one is given, as
     * OpenSearch reads a number by the field's format (an
     * {@code epoch_second} field's {@code 893966296} is seconds).
     */
    private static Long dateMillis(Object value, String format, boolean roundUp, ZoneId zone, long nowMillis) {
        if (value instanceof Number n && format == null) {
            return n.longValue();
        }
        return dateMathMillis(value.toString(), format, roundUp, zone, nowMillis);
    }

    /**
     * A timestamp literal from a date, epoch milliseconds, or date math, in the engine's ISO form.
     * A number is epoch milliseconds in the default format and read by {@code format} when one is
     * given, as OpenSearch reads a number by the field's format (an {@code epoch_second} field's
     * {@code 893966296} is seconds).
     */
    private String dateLiteral(Object value, String format, boolean roundUp, ZoneId zone) {
        Long at = dateMillis(value, format, roundUp, zone, nowMillis);
        // The column holds milliseconds; a rounded-up bound ends in .999.
        return at == null ? null : instantLiteral(at);
    }
}
