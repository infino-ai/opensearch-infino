/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.metrics.InternalTDigestPercentileRanks;
import org.opensearch.search.aggregations.metrics.Percentile;
import org.opensearch.search.aggregations.metrics.TDigestState;

import java.io.IOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** A percentile_ranks that holds the exact ranks of the values asked about, beside a digest that stock's own parts merge with. */
final class InfinoPercentileRanks extends InternalTDigestPercentileRanks {

    static final String NAME = "infino_percentile_ranks";

    /** For each value asked about, twice the rows below it plus the rows equal to it, as its rank counts half of those. */
    private final long[] halfRows;
    private final long count;

    InfinoPercentileRanks(String name, double[] values, TDigestState state, long[] halfRows, long count, boolean keyed, DocValueFormat format, Map<String, Object> metadata) {
        super(name, values, state, keyed, format, metadata);
        this.halfRows = halfRows;
        this.count = count;
    }

    InfinoPercentileRanks(StreamInput in) throws IOException {
        super(in);
        this.halfRows = in.readVLongArray();
        this.count = in.readVLong();
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        super.doWriteTo(out);
        out.writeVLongArray(halfRows);
        out.writeVLong(count);
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    /** Stock's type, which {@code typed_keys} names the answer by. */
    @Override
    public String getType() {
        return InternalTDigestPercentileRanks.NAME;
    }

    @Override
    public double percent(double value) {
        for (int i = 0; i < keys.length && count > 0; i++) {
            if (keys[i] == value) {
                return halfRows[i] / 2.0 / count * 100;
            }
        }
        return super.percent(value);
    }

    @Override
    public Iterator<Percentile> iterator() {
        return Arrays.stream(keys).mapToObj(value -> new Percentile(percent(value), value)).iterator();
    }

    /** Adds up the counts; a part of stock's own that holds rows has none, and leaves the merged digest to answer. */
    @Override
    public InternalTDigestPercentileRanks reduce(List<InternalAggregation> aggregations, ReduceContext context) {
        InternalTDigestPercentileRanks merged = (InternalTDigestPercentileRanks) super.reduce(aggregations, context);
        long[] halves = new long[keys.length];
        long rows = 0;
        for (InternalAggregation part : aggregations) {
            if (part instanceof InfinoPercentileRanks ranks) {
                Arrays.setAll(halves, i -> halves[i] + ranks.halfRows[i]);
                rows += ranks.count;
            } else if (((InternalTDigestPercentileRanks) part).getState().size() > 0) {
                return merged;
            }
        }
        return new InfinoPercentileRanks(getName(), keys, merged.getState(), halves, rows, keyed(), format, getMetadata());
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && obj instanceof InfinoPercentileRanks other && count == other.count && Arrays.equals(halfRows, other.halfRows);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), count, Arrays.hashCode(halfRows));
    }
}
