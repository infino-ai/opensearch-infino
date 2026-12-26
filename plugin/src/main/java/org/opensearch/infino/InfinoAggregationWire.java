/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.Rounding;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.util.BigArrays;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.ByteBufferStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableAwareStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.InternalOrder;
import org.opensearch.search.aggregations.bucket.composite.InternalComposite;
import org.opensearch.search.aggregations.bucket.filter.InternalFilter;
import org.opensearch.search.aggregations.bucket.global.InternalGlobal;
import org.opensearch.search.aggregations.bucket.histogram.InternalDateHistogram;
import org.opensearch.search.aggregations.bucket.histogram.LongBounds;
import org.opensearch.search.aggregations.bucket.missing.InternalMissing;
import org.opensearch.search.aggregations.bucket.missing.MissingOrder;
import org.opensearch.search.aggregations.bucket.terms.DoubleTerms;
import org.opensearch.search.aggregations.bucket.terms.SignificantLongTerms;
import org.opensearch.search.aggregations.bucket.terms.heuristic.SignificanceHeuristic;
import org.opensearch.search.aggregations.metrics.AbstractHyperLogLogPlusPlus;
import org.opensearch.search.aggregations.metrics.InternalCardinality;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

/**
 * Builds the OpenSearch aggregation objects whose constructors are not
 * public, through their public stream constructors: the bytes are written
 * exactly as the object's own {@code writeTo} would write them, then read
 * back. The plugin is built against the exact OpenSearch version it runs
 * in, so the wire layout is the one that version reads.
 */
final class InfinoAggregationWire {
    private InfinoAggregationWire() {}

    /** HyperLogLog++ precision OpenSearch uses by default: 2^14 registers. */
    private static final int HLL_PRECISION = 14;
    private static final int HLL_REGISTERS = 1 << HLL_PRECISION;
    /**
     * Distinct values the linear-counting form holds before OpenSearch
     * switches the sketch to registers: a quarter of the registers' bytes as
     * ints, at the hash set's load factor.
     */
    private static final int LINEAR_COUNTING_MAX = (int) ((HLL_REGISTERS / 4) * 0.75);
    /** The linear-counting hash space is 2^25 wide; a hash's top 25 bits index it. */
    private static final int LINEAR_COUNTING_BITS = 25;
    /** The highest estimate OpenSearch reads from the empty registers at its default precision. */
    private static final int EMPTY_REGISTERS_MAX = 11_500;
    /**
     * Splits of the registers tried by the estimator's own formula. Two or three mostly find the closest; where the
     * bias correction jumps they may not, and the search then halves what is left unless one is {@link #CLOSE_ENOUGH}.
     */
    private static final int REGISTER_GUESSES = 6;
    /** The error, as a share of the count, that ends the search after the guesses: a tenth of the sketch's own. */
    private static final double CLOSE_ENOUGH = 0.001;

    /** An {@code InternalFilter}: the one bucket of a {@code filter} aggregation, its count and its sub-aggregations. */
    static InternalFilter filter(String name, Map<String, Object> metadata, long docCount, InternalAggregations subAggregations) {
        return singleBucket(name, metadata, docCount, subAggregations, InternalFilter::new);
    }

    /** An {@code InternalMissing}: the one bucket of a {@code missing} aggregation. */
    static InternalMissing missing(String name, Map<String, Object> metadata, long docCount, InternalAggregations subAggregations) {
        return singleBucket(name, metadata, docCount, subAggregations, InternalMissing::new);
    }

    /** An {@code InternalGlobal}: the one bucket of a {@code global} aggregation. */
    static InternalGlobal global(String name, Map<String, Object> metadata, long docCount, InternalAggregations subAggregations) {
        return singleBucket(name, metadata, docCount, subAggregations, InternalGlobal::new);
    }

    /** A single-bucket aggregation, whose constructors are not public, from its stream constructor. */
    private static <T> T singleBucket(
        String name,
        Map<String, Object> metadata,
        long docCount,
        InternalAggregations subAggregations,
        SingleBucketReader<T> reader
    ) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            // InternalAggregation.writeTo
            out.writeString(name);
            out.writeGenericValue(metadata);
            // InternalSingleBucketAggregation.doWriteTo
            out.writeVLong(docCount);
            subAggregations.writeTo(out);
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry())) {
                return reader.read(in);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @FunctionalInterface
    private interface SingleBucketReader<T> {
        T read(StreamInput in) throws IOException;
    }

    /**
     * An {@code InternalDateHistogram}, as the reduce phase expects one from a
     * shard: its buckets by key, ascending, and the {@code order} the reduce
     * sorts them by once it has filled in the empty ones.
     */
    static InternalDateHistogram dateHistogram(
        String name,
        Map<String, Object> metadata,
        BucketOrder order,
        List<InternalDateHistogram.Bucket> buckets,
        long minDocCount,
        long offset,
        Rounding rounding,
        InternalAggregations emptySubAggregations,
        LongBounds bounds,
        DocValueFormat format,
        boolean keyed
    ) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            // InternalAggregation.writeTo
            out.writeString(name);
            out.writeGenericValue(metadata);
            // InternalDateHistogram.doWriteTo
            InternalOrder.Streams.writeHistogramOrder(order, out, false);
            out.writeVLong(minDocCount);
            if (minDocCount == 0) {
                // EmptyBucketInfo.writeTo
                rounding.writeTo(out);
                (emptySubAggregations == null ? InternalAggregations.EMPTY : emptySubAggregations).writeTo(out);
                out.writeOptionalWriteable(bounds);
            }
            out.writeLong(offset);
            out.writeNamedWriteable(format);
            out.writeBoolean(keyed);
            out.writeList(buckets);
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry())) {
                return new InternalDateHistogram(in);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One bucket of a double-keyed terms aggregation, before it is written. */
    record DoubleBucket(double key, long docCount, InternalAggregations subAggregations) {}

    /**
     * A {@code DoubleTerms}, as the reduce phase expects one from a shard. Its
     * bucket class is not public in every OpenSearch release the plugin
     * builds against, so the object comes through its stream constructor.
     */
    static DoubleTerms doubleTerms(
        String name,
        Map<String, Object> metadata,
        DocValueFormat format,
        BucketOrder order,
        int requiredSize,
        int shardSize,
        long minDocCount,
        long otherDocCount,
        List<DoubleBucket> buckets,
        long docCountError
    ) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            // InternalAggregation.writeTo
            out.writeString(name);
            out.writeGenericValue(metadata);
            // InternalTerms.doWriteTo: reduce order, order, required size, min doc count
            order.writeTo(out);
            order.writeTo(out);
            out.writeVInt(requiredSize);
            out.writeVLong(minDocCount);
            // InternalMappedTerms.writeTermTypeInfoTo
            out.writeZLong(docCountError);
            out.writeNamedWriteable(format);
            out.writeVInt(shardSize);
            out.writeBoolean(false); // show term doc count error
            out.writeVLong(otherDocCount);
            out.writeVInt(buckets.size());
            for (DoubleBucket b : buckets) {
                // InternalTerms.Bucket.writeTo, then DoubleTerms.Bucket.writeTermTo
                out.writeVLong(b.docCount());
                (b.subAggregations() == null ? InternalAggregations.EMPTY : b.subAggregations()).writeTo(out);
                out.writeDouble(b.key());
            }
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry())) {
                return new DoubleTerms(in);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One bucket of a long-keyed significant terms aggregation, before it is written; the score is the reduction's. */
    record SignificantLongBucket(long key, long subsetDf, long supersetDf, InternalAggregations subAggregations) {}

    /**
     * A {@code SignificantLongTerms}, as the reduce phase expects one from a
     * shard: its bucket class is not public, so the object comes through its
     * stream constructor.
     */
    static SignificantLongTerms significantLongTerms(
        String name,
        Map<String, Object> metadata,
        int requiredSize,
        long minDocCount,
        DocValueFormat format,
        long subsetSize,
        long supersetSize,
        SignificanceHeuristic heuristic,
        List<SignificantLongBucket> buckets
    ) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            // InternalAggregation.writeTo
            out.writeString(name);
            out.writeGenericValue(metadata);
            // InternalSignificantTerms.doWriteTo: required size, min doc count
            out.writeVInt(requiredSize);
            out.writeVLong(minDocCount);
            // InternalMappedSignificantTerms.writeTermTypeInfoTo
            out.writeNamedWriteable(format);
            out.writeVLong(subsetSize);
            out.writeVLong(supersetSize);
            out.writeNamedWriteable(heuristic);
            out.writeVInt(buckets.size());
            for (SignificantLongBucket b : buckets) {
                // SignificantLongTerms.Bucket.writeTo
                out.writeVLong(b.subsetDf());
                out.writeVLong(b.supersetDf());
                out.writeLong(b.key());
                out.writeDouble(0.0);
                (b.subAggregations() == null ? InternalAggregations.EMPTY : b.subAggregations()).writeTo(out);
            }
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry())) {
                return new SignificantLongTerms(in);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One bucket of a composite aggregation, before it is written: its key, one value per source, as the stock object carries them. */
    record CompositeBucket(Comparable<?>[] key, long docCount, InternalAggregations subAggregations) {}

    /**
     * An {@code InternalComposite}, as the reduce phase expects one from a
     * shard: neither it nor its bucket or key classes have public
     * constructors, so the object comes through its stream constructor.
     * {@code afterKey} is the key the next page starts after (the last
     * bucket's), null when there is none.
     */
    static InternalComposite composite(
        String name,
        Map<String, Object> metadata,
        int size,
        List<String> sourceNames,
        List<DocValueFormat> formats,
        int[] reverseMuls,
        MissingOrder[] missingOrders,
        List<CompositeBucket> buckets,
        Comparable<?>[] afterKey
    ) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            // InternalAggregation.writeTo
            out.writeString(name);
            out.writeGenericValue(metadata);
            // InternalComposite.doWriteTo
            out.writeVInt(size);
            out.writeStringCollection(sourceNames);
            for (DocValueFormat format : formats) {
                out.writeNamedWriteable(format);
            }
            out.writeIntArray(reverseMuls);
            out.writeVInt(missingOrders.length);
            for (MissingOrder order : missingOrders) {
                order.writeTo(out);
            }
            out.writeVInt(buckets.size());
            for (CompositeBucket b : buckets) {
                // InternalBucket.writeTo: the key (CompositeKey.writeTo), the count, the sub-aggregations
                writeCompositeKey(out, b.key());
                out.writeVLong(b.docCount());
                (b.subAggregations() == null ? InternalAggregations.EMPTY : b.subAggregations()).writeTo(out);
            }
            out.writeBoolean(afterKey != null);
            if (afterKey != null) {
                writeCompositeKey(out, afterKey);
            }
            out.writeBoolean(false); // not terminated early
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry())) {
                return new InternalComposite(in);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** CompositeKey.writeTo: the values as generic values. */
    private static void writeCompositeKey(BytesStreamOutput out, Comparable<?>[] key) throws IOException {
        out.writeVInt(key.length);
        for (Comparable<?> value : key) {
            out.writeGenericValue(value);
        }
    }

    /**
     * An {@code InternalCardinality} whose sketch estimates {@code count}.
     *
     * <p>OpenSearch's unique count is a HyperLogLog++ sketch, and the reduce
     * phase merges sketches, so the shard must hand back one; the engine
     * counts distinct values exactly. A count the linear-counting form can
     * hold is written as that many distinct entries, which the sketch reads
     * back exactly. A larger count is written as registers chosen so that
     * OpenSearch's own estimator returns the count, or close to it: the split of
     * registers between two adjacent run lengths is searched against the estimator
     * read back from the bytes, which accounts for its bias correction.
     */
    static InternalCardinality cardinality(String name, Map<String, Object> metadata, long count) {
        if (count <= LINEAR_COUNTING_MAX) {
            return readCardinality(name, metadata, linearCountingBytes(count));
        }
        double alpha = 0.7213 / (1 + 1.079 / HLL_REGISTERS);
        double target = alpha * HLL_REGISTERS * (double) HLL_REGISTERS / count; // the inverse sum the estimator must see
        // Registers all at run length a + 1 give the sum m * 2^-(a+1); all at a give m * 2^-a.
        // Run length 0 is an empty register: below ~1.5m the estimator needs some of
        // those (it counts them linearly, then corrects the raw estimate), so the split
        // may start at 0.
        int a = (int) Math.floor(Math.log(HLL_REGISTERS / target) / Math.log(2));
        a = Math.max(0, Math.min(a, 60));
        byte[] best = null;
        long bestError = Long.MAX_VALUE;
        int lo = HLL_REGISTERS;
        // Only a count past every split between two run lengths needs the next two.
        for (int runLen = a; runLen <= a + 1 && lo == HLL_REGISTERS; runLen++) {
            lo = 0;
            int hi = HLL_REGISTERS;
            // What the estimator would read with no bias to correct: off by about the same at every split nearby.
            double aim = count;
            for (int step = 0; lo < hi && bestError > (step < REGISTER_GUESSES ? 0 : count * CLOSE_ENOUGH); step++) {
                int guess = step < REGISTER_GUESSES ? atLonger(runLen, aim, alpha, count <= EMPTY_REGISTERS_MAX) : (lo + hi) >>> 1;
                int mid = Math.max(lo, Math.min(guess, hi - 1));
                byte[] bytes = registerBytes(runLen, mid);
                long estimate = estimate(bytes);
                long error = estimate > count ? estimate - count : count - estimate;
                if (error < bestError) {
                    bestError = error;
                    best = bytes;
                }
                if (estimate < count) {
                    lo = mid + 1; // more registers at the longer run raise the estimate
                } else {
                    hi = mid;
                }
                aim = Math.max(1, aim + count - estimate);
            }
        }
        return readCardinality(name, metadata, best);
    }

    /**
     * How many registers at run length {@code runLen + 1}, the rest at {@code runLen}, the estimator reads as {@code count}
     * before its bias correction: from the empty registers alone when {@code byEmpty}, else from the inverse sum.
     */
    private static int atLonger(int runLen, double count, double alpha, boolean byEmpty) {
        double share = byEmpty ? 1 - Math.exp(-count / HLL_REGISTERS) : 2 - Math.scalb(2 * alpha * HLL_REGISTERS / count, runLen);
        return (int) Math.round(HLL_REGISTERS * share);
    }

    /** Linear-counting form: {@code count} distinct encoded hashes with the plain (non-run-length) encoding. */
    private static byte[] linearCountingBytes(long count) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVInt(HLL_PRECISION);
            out.writeBoolean(AbstractHyperLogLogPlusPlus.LINEAR_COUNTING);
            out.writeVLong(count);
            // The encoding of a hash whose index bits below the precision are not all zero is
            // its top 25 bits shifted left by one; keep bit 0 of the index set so that holds.
            for (long i = 0; i < count; i++) {
                long index = (i << (LINEAR_COUNTING_BITS - HLL_PRECISION - 10)) | 1L;
                out.writeInt((int) (index << 1));
            }
            return BytesReference.toBytes(out.bytes());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Register form: {@code atLonger} registers at run length {@code runLen + 1}, the rest at {@code runLen}. */
    private static byte[] registerBytes(int runLen, int atLonger) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVInt(HLL_PRECISION);
            out.writeBoolean(AbstractHyperLogLogPlusPlus.HYPERLOGLOG);
            for (int i = 0; i < HLL_REGISTERS; i++) {
                out.writeByte((byte) (i < atLonger ? runLen + 1 : runLen));
            }
            return BytesReference.toBytes(out.bytes());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static long estimate(byte[] sketch) {
        try (StreamInput in = StreamInput.wrap(sketch)) {
            return AbstractHyperLogLogPlusPlus.readFrom(in, BigArrays.NON_RECYCLING_INSTANCE).cardinality(0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static InternalCardinality readCardinality(String name, Map<String, Object> metadata, byte[] sketch) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeString(name);
            out.writeGenericValue(metadata);
            // InternalCardinality.doWriteTo
            out.writeNamedWriteable(DocValueFormat.RAW);
            out.writeBoolean(true);
            out.writeBytes(sketch, 0, sketch.length);
            // A buffer gives the sketch's thousands of ints whole, not a byte at a time.
            ByteBuffer written = ByteBuffer.wrap(BytesReference.toBytes(out.bytes()));
            try (StreamInput in = new NamedWriteableAwareStreamInput(new ByteBufferStreamInput(written), registry())) {
                return new InternalCardinality(in);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static NamedWriteableRegistry registry() {
        NamedWriteableRegistry registry = InfinoServices.namedWriteableRegistry();
        if (registry == null) {
            throw new IllegalStateException("the plugin's named writeable registry is not set");
        }
        return registry;
    }
}
