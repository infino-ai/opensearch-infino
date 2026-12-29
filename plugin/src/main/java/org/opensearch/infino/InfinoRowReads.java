/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.util.WeakIdentityMap;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoSearch.Plan;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.SignificantTermsAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Which of a search's aggregations may be computed from the rows its query
 * keeps, and the columns that takes. Found once for all the tables that hold
 * the aggregations' fields alike: a search may read hundreds of tables.
 */
final class InfinoRowReads {
    /** Whether one aggregation, with every level under it, may be computed from rows, and the columns of the levels that may. */
    private record Read(AggregationBuilder of, boolean all, Set<String> columns) {}

    /** All a table's answer depends on: the query's condition, and for each field its columns and how the mapping serves it. */
    private record Seen(String where, List<Object> fields) {}

    private final Collection<AggregationBuilder> builders;
    private final Set<String> fields = new LinkedHashSet<>();
    /** Whether planning the aggregations reads nothing of a table but what {@link Seen} holds. */
    private final boolean plannedByFields;
    private final Map<Seen, List<Read>> reads = new ConcurrentHashMap<>();
    private final Set<Seen> checked = ConcurrentHashMap.newKeySet();
    /** {@link #reads} by the plan itself, which asks several times: gathering a {@link Seen} looks up every field. */
    private final WeakIdentityMap<Plan, List<Read>> byPlan = WeakIdentityMap.newConcurrentHashMap(false);

    InfinoRowReads(Collection<AggregationBuilder> builders) {
        this.builders = builders;
        this.plannedByFields = readFields(builders);
    }

    /** Adds the fields {@code of} and the levels under them name; whether each is an aggregation of one field and nothing else. */
    private boolean readFields(Collection<AggregationBuilder> of) {
        boolean only = true;
        for (AggregationBuilder b : of) {
            if (b instanceof ValuesSourceAggregationBuilder<?> v && v.field() != null) {
                fields.add(v.field());
                only &= v.script() == null
                    && v.missing() == null
                    && !InfinoIndexField.NAME.equals(v.field())
                    && (b instanceof TermsAggregationBuilder
                        || b instanceof HistogramAggregationBuilder
                        || InfinoAggregationProcessor.ROW_COMPUTED_METRICS.containsKey(b.getType()));
            } else {
                only = false;
            }
            only &= readFields(b.getSubAggregations());
        }
        return only;
    }

    private Seen seen(Plan plan) {
        List<Object> of = new ArrayList<>(5 * fields.size());
        for (String field : fields) {
            Column c = InfinoSearch.columnFor(plan.cols(), field);
            of.add(c);
            of.add(c == null ? null : InfinoQueryTranslator.listOf(plan.cols(), c));
            of.add(c != null || InfinoNative.maps(plan.table(), field));
            of.add(c != null ? null : InfinoNative.rangeField(plan.table(), field));
            of.add(InfinoNative.unservedField(plan.table(), field));
        }
        return new Seen(plan.query().where(), of);
    }

    private List<Read> of(Plan plan) {
        List<Read> known = byPlan.get(plan);
        if (known == null) {
            known = ofLike(plan);
            byPlan.put(plan, known);
        }
        return known;
    }

    private List<Read> ofLike(Plan plan) {
        Seen seen = seen(plan);
        List<Read> known = reads.get(seen);
        // computeIfAbsent may lock even where the key is there, and a search's tables ask at once.
        return known != null ? known : reads.computeIfAbsent(seen, s -> {
            List<Read> all = new ArrayList<>();
            for (AggregationBuilder b : builders) {
                Set<String> columns = new LinkedHashSet<>();
                boolean whole = InfinoAggregationProcessor.rowComputed(b, plan, columns, true);
                all.add(new Read(b, whole, columns));
            }
            return all;
        });
    }

    /** Throws as planning the aggregations over {@code plan}'s table does ({@link InfinoAggregationProcessor#check}). */
    void check(Plan plan) {
        if (builders.isEmpty()) {
            return;
        }
        Seen seen = plannedByFields ? seen(plan) : null;
        if (seen == null || !checked.contains(seen)) {
            InfinoAggregationProcessor.check(builders, plan);
            if (seen != null) {
                checked.add(seen);
            }
        }
    }

    /** The columns read for the aggregations that may be computed from {@code plan}'s rows, leaving out one that reads a column too wide. */
    Set<String> columns(Plan plan) {
        Set<String> columns = new LinkedHashSet<>();
        for (Read read : of(plan)) {
            if (narrow(read, plan)) {
                columns.addAll(read.columns());
            }
        }
        return columns;
    }

    /**
     * Whether any of the aggregations can be computed from {@code plan}'s
     * rows. One statement answers all the top-level metrics, so they count
     * only when every one can be. A bucket aggregation counts when its own
     * groups can be or, with {@code whole}, only when every level under it can
     * be too and none has a minimum count of 0. One right above a
     * significant_terms does not count: its groups come with that level's
     * statement, which runs anyway.
     */
    boolean any(Plan plan, boolean whole) {
        boolean metrics = false;
        boolean everyMetric = true;
        for (Read read : of(plan)) {
            boolean narrow = narrow(read, plan);
            if (InfinoAggregationProcessor.isMetric(read.of())) {
                metrics = true;
                everyMetric &= read.all() && narrow;
            } else if (narrow && (whole ? read.all() && !listsEmptyTerms(read.of()) : !read.columns().isEmpty() && !holdsSignificantTerms(read.of()))) {
                return true;
            }
        }
        return metrics && everyMetric;
    }

    private static boolean narrow(Read read, Plan plan) {
        return !InfinoAggregationProcessor.anyWide(plan.table(), read.columns());
    }

    private static boolean holdsSignificantTerms(AggregationBuilder b) {
        return b.getSubAggregations().stream().anyMatch(SignificantTermsAggregationBuilder.class::isInstance);
    }

    private static boolean listsEmptyTerms(AggregationBuilder b) {
        return b instanceof TermsAggregationBuilder t && t.minDocCount() == 0
            || b.getSubAggregations().stream().anyMatch(InfinoRowReads::listsEmptyTerms);
    }
}
