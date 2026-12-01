/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.common.lucene.uid.Versions;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.VersionType;
import org.opensearch.test.OpenSearchTestCase;

/** How proxy mode counts a document's version, and checks an external one, as stock does. */
public class InfinoDocumentVersionTests extends OpenSearchTestCase {

    private static final ShardId SHARD = new ShardId("idx", "uuid", 0);

    private static IndexRequest index(String id) {
        return new IndexRequest("idx").id(id).source("{}", XContentType.JSON);
    }

    /** A write of a new id is at version 1; every write after it, an update or a delete, one past the one before. */
    public void testAnInternalWriteTakesTheVersionOnePastTheOneBefore() {
        assertEquals(1L, InfinoDocumentVersion.next(index("a"), Versions.NOT_FOUND));
        assertEquals(5L, InfinoDocumentVersion.next(index("a"), 4L));
        assertEquals(1L, InfinoDocumentVersion.next(index("a").create(true), Versions.NOT_FOUND));
        assertEquals(8L, InfinoDocumentVersion.next(index("a").create(true), 7L));
        assertEquals(3L, InfinoDocumentVersion.next(new UpdateRequest("idx", "a"), 2L));
        assertEquals(3L, InfinoDocumentVersion.next(new DeleteRequest("idx", "a"), 2L));
        assertEquals(1L, InfinoDocumentVersion.next(new DeleteRequest("idx", "a"), Versions.NOT_FOUND));
    }

    /** An internal write is never refused for its version: only its sequence-number condition is checked. */
    public void testAnInternalWriteMeetsNoVersionConflict() {
        assertNull(InfinoDocumentVersion.versionConflict(SHARD, index("a"), 9L, false));
        assertNull(InfinoDocumentVersion.conditioned(index("a")));
        assertNull(InfinoDocumentVersion.conditioned(index("a").create(true)));
    }

    /** An external version is taken as given when it is above the stored one, and refused otherwise; external_gte takes an equal one. */
    public void testAnExternalVersionIsTakenAndCheckedAsStockDoes() {
        DocWriteRequest<?> five = index("a").version(5).versionType(VersionType.EXTERNAL);
        assertNull(InfinoDocumentVersion.conditioned(five));
        assertNull(InfinoDocumentVersion.versionConflict(SHARD, five, Versions.NOT_FOUND, true));
        assertEquals(5L, InfinoDocumentVersion.next(five, Versions.NOT_FOUND));
        assertNull(InfinoDocumentVersion.versionConflict(SHARD, five, 4L, false));
        assertNotNull(InfinoDocumentVersion.versionConflict(SHARD, five, 5L, false));
        DocWriteRequest<?> gte = index("a").version(5).versionType(VersionType.EXTERNAL_GTE);
        assertNull(InfinoDocumentVersion.versionConflict(SHARD, gte, 5L, false));
        assertNotNull(InfinoDocumentVersion.versionConflict(SHARD, gte, 6L, false));
        assertEquals(5L, InfinoDocumentVersion.next(gte, 5L));
        // A deleted document's version still counts: a lower external version is refused.
        DocWriteRequest<?> delete = new DeleteRequest("idx", "a").version(3).versionType(VersionType.EXTERNAL);
        assertNotNull(InfinoDocumentVersion.versionConflict(SHARD, delete, 4L, true));
    }
}
