/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.DocWriteRequest;
import org.opensearch.common.lucene.uid.Versions;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.seqno.SequenceNumbers;

/**
 * What the table reports as a document's version, sequence number and
 * primary term, and how a write conditioned on them is checked.
 *
 * <p>The plugin hands out sequence numbers itself: each write is given the
 * next number of its table when its batch is written, and the table stores
 * it beside the row. A write conditioned on {@code if_seq_no} /
 * {@code if_primary_term} (Dashboards saves every object it has read that
 * way, and alerting, index management and the job scheduler take their
 * locks that way) is checked against the stored number then, and refused
 * with the conflict stock reports when another write came between. The
 * primary term is always 1, since the table has no primary to fail over.
 *
 * <p>Each document's version is counted as stock counts it and stored beside
 * its row: a write of an id takes the version the id stands at to the next
 * ({@link VersionType#updateVersion}: one past it, 1 for a new id, or the
 * requested one under external versioning), and a delete does too. Stock
 * remembers a deleted id's version for {@code index.gc_deletes}, so a write
 * soon after continues the count; the writer keeps the same memory
 * ({@link InfinoWriter}). A row written without a version (before the
 * plugin kept them) reports 1. An external version is checked as stock
 * checks it ({@link VersionType#isVersionConflictForWrites}) when the write
 * is made.
 */
final class InfinoDocumentVersion {
    private InfinoDocumentVersion() {}

    /** The version of a row written without one, and of a new document's first write. */
    static final long VERSION = 1L;
    /** The primary term every document reports. */
    static final long PRIMARY_TERM = 1L;
    /** The sequence number of a row written without one: loaded straight into the table, or written before the plugin kept them. */
    static final long UNTRACKED_SEQ_NO = 0L;
    /** The primary term stock reports for a document a conditional write finds missing. */
    private static final long NO_DOCUMENT_TERM = 0L;

    /**
     * Why a write's version condition cannot be served, or null when it is
     * served: an external version, and a sequence-number condition, are
     * checked when the write is made ({@link #versionConflict}, {@link #conflict}).
     */
    static String conditioned(DocWriteRequest<?> item) {
        if (item.versionType() == VersionType.EXTERNAL || item.versionType() == VersionType.EXTERNAL_GTE) {
            return null;
        }
        // An op_type create carries the "match deleted" marker as its version; that is the create, not a condition.
        boolean unversioned = item.version() == Versions.MATCH_ANY || item.version() == Versions.MATCH_DELETED;
        if (!unversioned || item.versionType() != VersionType.INTERNAL) {
            return "version " + item.version() + " (" + item.versionType() + ") cannot be checked: use if_seq_no and if_primary_term";
        }
        return null;
    }

    /**
     * The conflict an externally versioned write meets, or null when there is
     * none, as stock checks it: {@code current} is the version the id stands
     * at ({@link Versions#NOT_FOUND} for an id never written or forgotten
     * since its delete) and {@code deleted} whether it stands deleted.
     */
    static VersionConflictEngineException versionConflict(ShardId shardId, DocWriteRequest<?> item, long current, boolean deleted) {
        VersionType type = item.versionType();
        if (type == VersionType.INTERNAL || !type.isVersionConflictForWrites(current, item.version(), deleted)) {
            return null;
        }
        return new VersionConflictEngineException(shardId, item.id(), type.explainConflictForWrites(current, item.version(), deleted));
    }

    /**
     * The version a write takes its document to, as stock counts it: one
     * past {@code current} (1 when {@link Versions#NOT_FOUND}), or the
     * requested version under external versioning.
     */
    static long next(DocWriteRequest<?> item, long current) {
        return item.versionType().updateVersion(current, item.version());
    }

    /** Whether a write is conditioned on a sequence number and primary term. */
    static boolean seqConditioned(DocWriteRequest<?> item) {
        return item.ifSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO || item.ifPrimaryTerm() != SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
    }

    /**
     * The conflict a write's sequence-number condition meets, or null when
     * it holds or there is none: {@code current} is the sequence number of
     * the document as it stands when the write is made, null when there is
     * no document.
     */
    static VersionConflictEngineException conflict(ShardId shardId, DocWriteRequest<?> item, Long current) {
        if (!seqConditioned(item)) {
            return null;
        }
        if (current == null) {
            return new VersionConflictEngineException(shardId, item.id(), item.ifSeqNo(), item.ifPrimaryTerm(), SequenceNumbers.UNASSIGNED_SEQ_NO, NO_DOCUMENT_TERM);
        }
        if (current != item.ifSeqNo() || item.ifPrimaryTerm() != PRIMARY_TERM) {
            return new VersionConflictEngineException(shardId, item.id(), item.ifSeqNo(), item.ifPrimaryTerm(), current, PRIMARY_TERM);
        }
        return null;
    }
}
