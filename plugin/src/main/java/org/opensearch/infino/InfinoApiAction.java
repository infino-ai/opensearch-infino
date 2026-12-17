/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionType;

/**
 * A call of the Infino API over Infino-backed indices (see {@link InfinoApi}).
 * Named under {@code indices:data/read}, with a request that names the
 * indices the call reads, so the security plugin authorizes it as it does a
 * search: the caller needs read on each index, which a role's {@code read}
 * action group grants, and the audit log records it as a read of those
 * indices.
 */
public final class InfinoApiAction extends ActionType<InfinoApiResponse> {

    public static final String NAME = "indices:data/read/infino/api";
    public static final InfinoApiAction INSTANCE = new InfinoApiAction();

    private InfinoApiAction() {
        super(NAME, InfinoApiResponse::new);
    }
}
