/*
 * Copyright 2026-Present Couchbase, Inc.
 *
 * Use of this software is governed by the Business Source License included
 * in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 * in that file, in accordance with the Business Source License, use of this
 * software will be governed by the Apache License, Version 2.0, included in
 * the file licenses/APL2.txt.
 */
package com.couchbase.client.dcp.state;

/**
 * Receives every successful {@code GET_ALL_VB_SEQNOS} response, whoever requested it, together with the time the
 * request was sent. A response describes the vbuckets one KV node is active for, so a request to every node yields one
 * call per node.
 * <p>
 * A response is what makes a seqno usable as a clock: every mutation at or below a reported seqno had reached KV by the
 * time the response arrived. The send time bounds only how long before that KV may have handled the request.
 */
@FunctionalInterface
public interface SeqnoSampleListener {

    /**
     * Called on the channel's event loop, so it must not block. The arrays are owned by the listener once passed.
     *
     * @param cid the collection id the seqnos are for, or
     *        {@link com.couchbase.client.dcp.message.MessageUtil#GET_SEQNOS_GLOBAL_COLLECTION_ID} for bucket-wide ones
     * @param sentNanos {@link System#nanoTime()} when the request was written to the channel
     * @param vbids the vbuckets in the response
     * @param seqnos the high seqno of each of {@code vbids}, in the same order; unsigned
     */
    void onSeqnos(int cid, long sentNanos, short[] vbids, long[] seqnos);
}
