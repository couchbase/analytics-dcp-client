/*
 * Copyright 2016-Present Couchbase, Inc.
 *
 * Use of this software is governed by the Business Source License included
 * in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 * in that file, in accordance with the Business Source License, use of this
 * software will be governed by the Apache License, Version 2.0, included in
 * the file licenses/APL2.txt.
 */
package com.couchbase.client.dcp.state;

import static com.couchbase.client.dcp.util.CollectionsUtil.displayCids;
import static com.couchbase.client.dcp.util.CollectionsUtil.displayManifestUid;
import static com.couchbase.client.dcp.util.DcpUtil.maxSeqNo;
import static com.couchbase.client.dcp.util.DcpUtil.minSeqNo;
import static com.couchbase.client.dcp.util.VbucketUtil.displaySeqnoRange;
import static org.apache.hyracks.util.Span.ELAPSED;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;

import org.apache.hyracks.util.Span;
import org.apache.hyracks.util.annotations.GuardedBy;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.ObjectMapper;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBuf;
import com.couchbase.client.dcp.message.DcpDataMessage;
import com.couchbase.client.dcp.message.MessageUtil;
import com.couchbase.client.dcp.util.MemcachedStatus;

/**
 * Represents the individual current session state for a given partition.
 */
public class StreamPartitionState {
    private static final Logger LOGGER = LogManager.getLogger();
    public static final long INVALID_SEQNO = -1L;
    public static final byte DISCONNECTED = 0x00;
    public static final byte CONNECTING = 0x02;
    public static final byte CONNECTED = 0x03;
    public static final byte DISCONNECTING = 0x04;
    public static final byte CONNECTED_OSO = 0x05;
    public static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final StreamState streamState;
    private final short vbid;

    /**
     * Current Sequence Number
     */
    private volatile long seqno = INVALID_SEQNO;

    private volatile long streamEndSeq = 0;

    private volatile long snapshotStartSeqno = 0;

    private volatile long snapshotEndSeqno = 0;

    private volatile long purgeSeqno;

    private volatile byte state;

    private volatile long osoMaxSeqno = 0;

    /**
     * The CAS of the last mutation or deletion received on this vbucket, or 0 if none has been. KV's CAS is a hybrid
     * logical clock (wall-clock nanoseconds, low 16 bits masked), so this says no earlier than when the next mutation
     * still to come was written. Not monotonic within an out-of-order snapshot.
     */
    private volatile long lastCas;

    /**
     * Whether a stream request from seqno 0 on this vbucket must be sent every deletion, rather than letting the
     * producer skip them in its initial backfill: the consumer already holds documents from this vbucket which the
     * seqno does not account for, ingested from an out-of-order snapshot which never completed, so a skipped deletion
     * would leave one of them behind for good (MB-74653). Only ever true whilst the seqno is 0.
     */
    private volatile boolean deletesRequired;

    private volatile long seqnoAdvances = 0;

    private volatile long mutationsProcessed = 0;

    private volatile long deletionsProcessed = 0;

    /**
     * The mutations and deletions processed for each collection, on a stream which carries more than one: its totals
     * above are every collection's together, so they overstate any one dataset's by the others' (MB-74233). Indexed
     * as {@link StreamState#cidIndex}; null on a stream which carries a single collection, whose totals are its own.
     */
    private final AtomicLongArray mutationsByCid;

    private final AtomicLongArray deletionsByCid;

    private volatile long extraneousSeqs = 0;

    private volatile long readyQItems = 0;

    /**
     * The seqno this stream is sealed at on this vbucket, or {@link #INVALID_SEQNO} if it is not sealed. A seal is the
     * first step of migrating the vbucket onto a merge target: it fixes where this stream stopped, so that the target
     * can be opened at exactly that seqno rather than at one this stream may since have run past.
     * <p>
     * Written by whichever thread processes this stream's messages, from {@link #seal}, and read by it again on every
     * message; the merge driver only ever reads it.
     */
    private volatile long sealSeqno = INVALID_SEQNO;

    /** how many messages the seal has caused to be dropped, for diagnostics only */
    private volatile long sealDropped;

    private StreamRequest streamRequest;

    private long manifestUid;

    private Span delay = ELAPSED;

    /**
     * Initialize a new partition state.
     */
    public StreamPartitionState(StreamState streamState, short vbid) {
        this.streamState = streamState;
        this.vbid = vbid;
        state = DISCONNECTED;
        if (streamState.countsPerCollection()) {
            mutationsByCid = new AtomicLongArray(streamState.cids().length);
            deletionsByCid = new AtomicLongArray(streamState.cids().length);
        } else {
            mutationsByCid = null;
            deletionsByCid = null;
        }
    }

    public long getSnapshotStartSeqno() {
        return snapshotStartSeqno;
    }

    public void setSnapshotStartSeqno(long snapshotStartSeqno) {
        this.snapshotStartSeqno = snapshotStartSeqno;
    }

    public long getSnapshotEndSeqno() {
        return snapshotEndSeqno;
    }

    @GuardedBy("operations on a vbucket do not interleave")
    @SuppressWarnings("NonAtomicOperationOnVolatileField")
    public void setSnapshotEndSeqno(long snapshotEndSeqno) {
        this.snapshotEndSeqno = snapshotEndSeqno;
        streamState.getSessionState().ensureMaxCurrentVBucketSeqnoInMaster(vbid, snapshotEndSeqno);
    }

    public void setPurgeSeqno(long purgeSeqno) {
        this.purgeSeqno = purgeSeqno;
    }

    /**
     * Returns the current sequence number.
     */
    public long getSeqno() {
        return seqno;
    }

    public long getPurgeSeqno() {
        return purgeSeqno;
    }

    /**
     * Allows to set the current sequence number.
     */
    @GuardedBy("operations on a vbucket do not interleave")
    @SuppressWarnings({ "NonAtomicOperationOnVolatileField", "java:S3078" })
    public void setSeqno(long seqno) {
        // disregard seqnos > streamEndSeq
        seqno = minSeqNo(streamEndSeq, seqno);
        if (state == CONNECTED_OSO) {
            osoMaxSeqno = maxSeqNo(seqno, osoMaxSeqno);
            if (this.seqno == 0) {
                // anything delivered from here on reaches the consumer without moving the seqno off 0, so a reopen
                // before the snapshot ends would be a second initial backfill over what it has already ingested
                deletesRequired = true;
            }
        } else {
            if (Long.compareUnsigned(seqno, this.seqno) < 0 && this.seqno != INVALID_SEQNO) {
                LOGGER.log(seqno == this.seqno ? Level.DEBUG : Level.WARN,
                        "new seqno received ({}) < the previous seqno({}) for vbid: {}", Long.toUnsignedString(seqno),
                        Long.toUnsignedString(this.seqno), vbid);
            }
            if (LOGGER.isTraceEnabled()) {
                LOGGER.trace("setting seqno to {} for vbid {} on setSeqno", seqno, vbid);
            }
            seqnoAdvances += this.seqno != INVALID_SEQNO ? (seqno - this.seqno) : seqno;
            this.seqno = seqno;
            if (seqno != 0) {
                deletesRequired = false;
            }
        }
    }

    /**
     * Seals this stream on this vbucket at {@code atSeqno}, so that it delivers nothing further there and the merge
     * target of its group can be opened at exactly {@code atSeqno}.
     * <p>
     * The seal is <em>conditional</em>, and that is the whole point of it. The merge driver decides that a group has
     * converged by sampling every source's seqno, but it samples from its own thread whilst the message thread goes on
     * advancing them, so by the time it acts the position it converged on may be in the past. Sealing at a seqno the
     * stream has already run past would open the target behind what this stream has delivered, and the mutations in
     * between would be applied a second time- correct in the end, but transiently reverting keys to a superseded value
     * whilst the shadow state, which is monotonic, already says the newer one is visible. Rather than seal wherever the
     * stream happens to be, we insist on the seqno the convergence was decided at: either every source of the group
     * accepts it, or the migration is abandoned and retried against a fresh sample.
     * <p>
     * Must be called by the thread which processes this stream's messages, and only by it: what makes the seal exact is
     * that no message can be recorded or routed in between the check and the seal, which is true of that thread alone.
     *
     * @param atSeqno the seqno the group converged at, which this stream must be standing at exactly
     * @return whether the seal was taken; {@code false} if this stream is not live here, has advanced past
     *         {@code atSeqno}, or is already sealed
     */
    @GuardedBy("the thread which processes this stream's messages")
    public boolean seal(long atSeqno) {
        if (!isSealableAt(atSeqno)) {
            return false;
        }
        sealSeqno = atSeqno;
        return true;
    }

    /**
     * Whether {@link #seal} at this seqno would succeed, asked ahead of it so that a group of streams can be sealed
     * all or none: every one of them is tested before any of them is sealed. Meaningful only on the thread which may
     * seal, as it alone can be sure the answer still holds.
     *
     * @param atSeqno the seqno the group converged at
     * @return whether this stream is live here, standing at exactly {@code atSeqno} and not already sealed
     */
    @GuardedBy("the thread which processes this stream's messages")
    public boolean isSealableAt(long atSeqno) {
        return atSeqno != INVALID_SEQNO && state == CONNECTED && seqno == atSeqno && !isSealed();
    }

    /**
     * @return whether this stream is sealed on this vbucket, i.e. a merge migration is handing the vbucket off it (see
     *         {@link #seal}). A sealed vbucket is not one to reopen on this stream: the migration has closed it here-
     *         or is about to- in favour of its merge target, and should the migration fail its recovery is a
     *         reconnect, which rebuilds every stream from the persisted state
     */
    public boolean isSealed() {
        return sealSeqno != INVALID_SEQNO;
    }

    /**
     * @return whether this stream is sealed on this vbucket, counting the message which asked as dropped if it is.
     *         Dropping is what makes the seal worth taking: the merge target opens at the sealed seqno and re-reads
     *         from there, so a message this stream would have delivered past it is not lost but superseded
     */
    @GuardedBy("the thread which processes this stream's messages")
    @SuppressWarnings("NonAtomicOperationOnVolatileField")
    public boolean dropIfSealed() {
        if (!isSealed()) {
            return false;
        }
        sealDropped++;
        return true;
    }

    /**
     * Releases any seal on this vbucket, called wherever the stream is (re)opened here: a seal describes the point a
     * migration off this stream stopped at, so a stream which is being opened afresh cannot still be holding one.
     * {@link #setStreamRequest} covers the usual route in; this covers a reopen which reuses a stream request already
     * prepared, where nothing else would.
     */
    public void releaseSeal() {
        sealSeqno = INVALID_SEQNO;
        sealDropped = 0;
    }

    /**
     * @return the seqno this stream is sealed at on this vbucket, or {@link #INVALID_SEQNO} if it is not sealed
     */
    public long getSealSeqno() {
        return sealSeqno;
    }

    /**
     * @return how many messages the seal has dropped
     */
    public long getSealDropped() {
        return sealDropped;
    }

    /**
     * @return whether a stream request from seqno 0 on this vbucket must be sent every deletion, i.e. must not be made
     *         over a connection which skips them in the initial backfill
     * @see com.couchbase.client.dcp.Client.Builder#skipDeletesInInitialBackfill(boolean)
     */
    public boolean isDeletesRequired() {
        return deletesRequired;
    }

    /**
     * Records that the consumer already holds documents from this vbucket although it stands at seqno 0, e.g. because
     * they were persisted from an out-of-order snapshot which never completed, so that its stream request from 0 is
     * sent every deletion. Has no effect once the seqno has moved off 0.
     */
    public void requireDeletes() {
        if (seqno == 0) {
            deletesRequired = true;
        }
    }

    public byte getState() {
        return state;
    }

    public synchronized void setState(byte state) {
        this.state = state;
        notifyAll();
    }

    public synchronized void wait(byte state) throws InterruptedException {
        LOGGER.trace("Waiting until state is {} for {}", state, vbid);
        while (this.state != state) {
            wait();
        }
    }

    public void setStreamEndSeq(long seq) {
        this.streamEndSeq = seq;
    }

    public long getStreamEndSeq() {
        return streamEndSeq;
    }

    public StreamRequest getStreamRequest() {
        return streamRequest;
    }

    @GuardedBy("operations on a vbucket do not interleave")
    @SuppressWarnings("NonAtomicOperationOnVolatileField")
    public void setStreamRequest(StreamRequest streamRequest, boolean shouldLog) {
        this.streamRequest = streamRequest;
        seqno = streamRequest.getStartSeqno();
        if (seqno != 0) {
            deletesRequired = false;
        }
        streamEndSeq = streamRequest.getEndSeqno();
        snapshotStartSeqno = streamRequest.getSnapshotStartSeqno();
        snapshotEndSeqno = streamRequest.getSnapshotEndSeqno();
        purgeSeqno = streamRequest.getPurgeSeqno();
        manifestUid = streamRequest.getManifestUid();
        // this vbucket is being (re)opened on this stream from a known position, so any seal taken against the
        // previous one no longer describes anything: it was the point a migration off this stream stopped at
        releaseSeal();
        if (shouldLog && LOGGER.isDebugEnabled()) {
            LOGGER.debug("setStreamRequest sid {} manifestUid {} cids {} vbid {} seqrange {} snaprange {}",
                    streamRequest.getStreamId(), displayManifestUid(manifestUid), displayCids(streamRequest.getCids()),
                    vbid, displaySeqnoRange(seqno, streamEndSeq),
                    displaySeqnoRange(snapshotStartSeqno, snapshotEndSeqno));
        }
        extraneousSeqs = 0;
    }

    public void prepareNextStreamRequest(SessionState sessionState, StreamState streamState) {
        if (streamRequest == null) {
            if (Long.compareUnsigned(snapshotStartSeqno, seqno) > 0) {
                snapshotStartSeqno = seqno;
            }
            if (SessionState.NO_END_SEQNO != streamEndSeq && Long.compareUnsigned(streamEndSeq, seqno) < 0) {
                streamEndSeq = snapshotEndSeqno;
            }
            setStreamRequest(
                    new StreamRequest(vbid, seqno, streamEndSeq, sessionState.get(vbid).uuid(), snapshotStartSeqno,
                            snapshotEndSeqno, purgeSeqno, manifestUid, streamState.streamId(), streamState.cids()),
                    true);
        }
    }

    public short vbid() {
        return vbid;
    }

    public void useStreamRequest() {
        streamRequest = null;
    }

    @Override
    public String toString() {
        try {
            return OBJECT_MAPPER.writeValueAsString(toMap());
        } catch (IOException e) {
            LOGGER.log(Level.WARN, e);
            return "{\"" + this.getClass().getSimpleName() + "\":\"" + e + "\"}";
        }
    }

    public Map<String, Object> toMap() {
        Map<String, Object> tree = new HashMap<>();
        tree.put("vbid", vbid);
        tree.put("seqno", seqno);
        tree.put("state", state);
        tree.put("osoMaxSeq", osoMaxSeqno);
        if (deletesRequired) {
            tree.put("deletesRequired", true);
        }
        if (isSealed()) {
            tree.put("sealSeqno", sealSeqno);
            tree.put("sealDropped", sealDropped);
        }
        return tree;
    }

    public void beginOutOfOrder() {
        state = CONNECTED_OSO;
        osoMaxSeqno = seqno;
    }

    /**
     * @return the new seqno due to the completed OSO snapshot, or {@link StreamPartitionState#INVALID_SEQNO} (i.e. -1)
     *         if the OSO snapshot was empty
     */
    public long endOutOfOrder() {
        // On disconnect after successfully receiving the OSO end, reconnect
        // with a stream-request where start=X, snap.start=X, snap.end=X
        useStreamRequest();
        state = CONNECTED;
        boolean noop = osoMaxSeqno == seqno;
        if (!noop) {
            setSeqno(osoMaxSeqno);
        }
        setSnapshotStartSeqno(osoMaxSeqno);
        setSnapshotEndSeqno(osoMaxSeqno);
        return noop ? INVALID_SEQNO : osoMaxSeqno;
    }

    /**
     * Records the CAS of a mutation or deletion received on this vbucket.
     */
    public void setLastCas(long cas) {
        this.lastCas = cas;
    }

    /**
     * @return the CAS of the last mutation or deletion received on this vbucket, or 0 if none has been
     */
    public long getLastCas() {
        return lastCas;
    }

    public boolean isOsoSnapshot() {
        return state == CONNECTED_OSO;
    }

    public long getSeqnoAdvances() {
        return seqnoAdvances;
    }

    public void setManifestUid(long manifestUid) {
        this.manifestUid = manifestUid;
    }

    public void calculateNextDelay(short status) {
        if (status == MemcachedStatus.SUCCESS) {
            delay = ELAPSED;
        } else {
            if (delay.getSpanNanos() == 0) {
                // start with 1s
                delay = Span.start(1, TimeUnit.SECONDS);
            } else {
                // double the delay, capping at 64s
                delay = Span.start(Long.min(delay.getSpanNanos() * 2, TimeUnit.SECONDS.toNanos(64)),
                        TimeUnit.NANOSECONDS);
            }
        }
    }

    public Span getDelay() {
        return delay;
    }

    public long getNetMutations() {
        return mutationsProcessed - deletionsProcessed;
    }

    public long getMutationsProcessed() {
        return mutationsProcessed;
    }

    public long getDeletionsProcessed() {
        return deletionsProcessed;
    }

    /**
     * @return the mutations processed for the collection {@code cid}, which on a stream carrying only that collection
     *         are all of them
     */
    public long getMutationsProcessed(int cid) {
        return mutationsByCid == null ? mutationsProcessed : countFor(mutationsByCid, cid);
    }

    /**
     * @return the deletions processed for the collection {@code cid}, which on a stream carrying only that collection
     *         are all of them
     */
    public long getDeletionsProcessed(int cid) {
        return deletionsByCid == null ? deletionsProcessed : countFor(deletionsByCid, cid);
    }

    private long countFor(AtomicLongArray byCid, int cid) {
        int index = streamState.cidIndex(cid);
        return index < 0 ? 0L : byCid.get(index);
    }

    public StreamState getStreamState() {
        return streamState;
    }

    @GuardedBy("operations on a vbucket do not interleave")
    @SuppressWarnings("NonAtomicOperationOnVolatileField")
    public void processDataEvent(ByteBuf event) {
        long eventSeqno = DcpDataMessage.bySeqno(event);
        if (Long.compareUnsigned(eventSeqno, streamEndSeq) > 0) {
            // don't count mutations that occur after requested end seqno, as these will mess up our ingestion status
            LOGGER.trace("not counting mutation at seqno {} as it is extraneous since our stream end is {}", eventSeqno,
                    streamEndSeq);
            return;
        }
        switch (event.getByte(1)) {
            case MessageUtil.DCP_DELETION_OPCODE:
            case MessageUtil.DCP_EXPIRATION_OPCODE:
                deletionsProcessed++;
                countForCid(deletionsByCid, event);
                break;
            case MessageUtil.DCP_MUTATION_OPCODE:
                mutationsProcessed++;
                countForCid(mutationsByCid, event);
                break;
            default:
                LOGGER.error("unrecognized data event {}", MessageUtil.humanize(event));
                throw new IllegalArgumentException("unrecognized data event: " + MessageUtil.humanize(event));
        }
    }

    @GuardedBy("operations on a vbucket do not interleave")
    private void countForCid(AtomicLongArray byCid, ByteBuf event) {
        if (byCid != null) {
            int index = streamState.cidIndex(MessageUtil.getCid(event));
            if (index >= 0) {
                // the only writer, as for the totals: publishing the increment is all the stats reader needs
                byCid.lazySet(index, byCid.get(index) + 1);
            }
        }
    }

    public void incPastEndSequence() {
        extraneousSeqs++;
    }

    public void setReadyQItems(long readyQItems) {
        this.readyQItems = readyQItems;
    }

    public long getReadyQItems() {
        return readyQItems;
    }
}
