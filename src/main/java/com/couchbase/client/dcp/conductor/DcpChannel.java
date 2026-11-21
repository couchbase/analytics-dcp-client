/*
 * Copyright 2016-Present Couchbase, Inc.
 *
 * Use of this software is governed by the Business Source License included
 * in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 * in that file, in accordance with the Business Source License, use of this
 * software will be governed by the Apache License, Version 2.0, included in
 * the file licenses/APL2.txt.
 */
package com.couchbase.client.dcp.conductor;

import static com.couchbase.client.dcp.message.MessageUtil.GET_SEQNOS_GLOBAL_COLLECTION_ID;
import static com.couchbase.client.dcp.util.retry.RetryUtil.shouldRetryWithoutConfigRefresh;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.hyracks.api.util.InvokeUtil;
import org.apache.hyracks.util.NetworkUtil;
import org.apache.hyracks.util.Span;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.ObjectMapper;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ArrayNode;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode;
import com.couchbase.client.core.deps.io.netty.bootstrap.Bootstrap;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBuf;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBufAllocator;
import com.couchbase.client.core.deps.io.netty.buffer.Unpooled;
import com.couchbase.client.core.deps.io.netty.channel.Channel;
import com.couchbase.client.core.deps.io.netty.channel.ChannelFuture;
import com.couchbase.client.core.deps.io.netty.channel.ChannelFutureListener;
import com.couchbase.client.core.deps.io.netty.channel.ChannelOption;
import com.couchbase.client.core.time.Delay;
import com.couchbase.client.dcp.config.ClientEnvironment;
import com.couchbase.client.dcp.config.DcpControl;
import com.couchbase.client.dcp.events.StreamEndEvent;
import com.couchbase.client.dcp.message.DcpCloseStreamRequest;
import com.couchbase.client.dcp.message.DcpFailoverLogRequest;
import com.couchbase.client.dcp.message.DcpGetCollectionsManifestRequest;
import com.couchbase.client.dcp.message.DcpGetPartitionSeqnosRequest;
import com.couchbase.client.dcp.message.DcpOpenStreamRequest;
import com.couchbase.client.dcp.message.MessageUtil;
import com.couchbase.client.dcp.message.StreamEndReason;
import com.couchbase.client.dcp.message.VbucketState;
import com.couchbase.client.dcp.state.SessionState;
import com.couchbase.client.dcp.state.StreamPartitionState;
import com.couchbase.client.dcp.state.StreamRequest;
import com.couchbase.client.dcp.state.StreamState;
import com.couchbase.client.dcp.transport.netty.ChannelUtils;
import com.couchbase.client.dcp.transport.netty.DcpPipeline;
import com.couchbase.client.dcp.transport.netty.Stat;
import com.couchbase.client.dcp.util.CollectionsUtil;
import com.couchbase.client.dcp.util.ShortSortedBitSet;

import it.unimi.dsi.fastutil.ints.Int2BooleanMap;
import it.unimi.dsi.fastutil.ints.Int2BooleanOpenHashMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.ints.IntSet;
import it.unimi.dsi.fastutil.ints.IntSets;
import it.unimi.dsi.fastutil.longs.LongArrayFIFOQueue;

/**
 * Logical representation of a DCP cluster connection.
 *
 * The equals and hashcode are based on the {@link InetAddress}.
 */
public class DcpChannel {
    private static final Logger LOGGER = LogManager.getLogger();

    private static final long CLOSE_STREAMS_POLL_INTERVAL_MILLIS = 10;
    private volatile State state;
    private final ClientEnvironment env;
    private final String hostname;
    private final InetSocketAddress inetAddress;
    private final boolean[] failoverLogRequests;
    private final IntSet[] openStreams;
    private final SessionState sessionState;
    private final DcpChannelControlMessageHandler controlHandler;
    private volatile Channel channel;
    private final DcpChannelCloseListener closeListener;
    private final long deadConnectionDetectionIntervalNanos;
    private Int2BooleanMap seqnosFetched = new Int2BooleanOpenHashMap();
    /**
     * Send times of the seqno requests on the current connection still awaiting a response, per cid. A connection
     * answers in request order, so the head of a cid's queue is the request its next response answers.
     */
    private final Int2ObjectMap<LongArrayFIFOQueue> seqnoRequestNanos = new Int2ObjectOpenHashMap<>();
    private volatile long lastActivityNanoTime = System.currentTimeMillis();
    private boolean channelDroppedReported = false;
    private final boolean collectionCapable;
    private String connectionName;
    private boolean includePurgeSeqnos;
    private boolean streamIdEnabled;
    /**
     * Whether the current connection was opened skipping deletes in the initial backfill of streams from seqno 0.
     */
    private volatile boolean skippingDeletes;
    /**
     * Set once a vbucket which requires its deletes (see {@link StreamPartitionState#isDeletesRequired()}) is to be
     * streamed from seqno 0 over this channel. The skip is a property of the whole connection, so from then on every
     * connection of this channel streams deletes, for as long as the channel lives.
     */
    private volatile boolean skipDeletesWithdrawn;

    public DcpChannel(InetSocketAddress inetAddress, String hostname, final ClientEnvironment env,
            final SessionState sessionState, int numOfPartitions, boolean collectionCapable) {
        setState(State.DISCONNECTED);
        this.inetAddress = NetworkUtil.ensureResolved(inetAddress);
        this.hostname = hostname;
        this.env = env;
        this.sessionState = sessionState;
        this.failoverLogRequests = new boolean[numOfPartitions];
        this.controlHandler = new DcpChannelControlMessageHandler(this);
        this.openStreams = new IntSet[numOfPartitions];
        this.closeListener = new DcpChannelCloseListener(this);
        this.deadConnectionDetectionIntervalNanos =
                TimeUnit.SECONDS.toNanos(env.getDeadConnectionDetectionIntervalSeconds());
        this.collectionCapable = collectionCapable;
    }

    public void connect() throws Throwable {
        connect(env.dcpChannelAttemptTimeout(), env.dcpChannelTotalTimeout(), env.dcpChannelsReconnectDelay());
    }

    public synchronized void connect(long attemptTimeout, long totalTimeout, Delay delay) throws Throwable {
        if (getState() != State.DISCONNECTED) {
            throw new IllegalArgumentException("Channel is already connected or is trying to connect: " + this);
        }
        setState(State.CONNECTING);
        withdrawSkipDeletesIfRequired();
        int attempt = 0;
        Throwable failure = null;
        final long startTime = System.currentTimeMillis();
        boolean infoEnabled = LOGGER.isInfoEnabled();
        while (getState() == State.CONNECTING) {
            attempt++;
            ChannelFuture connectFuture = null;
            try {
                if (infoEnabled) {
                    LOGGER.info("Connect attempt #{} with socket connect timeout {} to {}", attempt, attemptTimeout,
                            inetAddress);
                }
                ByteBufAllocator allocator = env.bufferAllocator();
                DcpPipeline dcpPipeline = new DcpPipeline(this, hostname, inetAddress.getPort(), env, controlHandler);
                final Bootstrap bootstrap = new Bootstrap().option(ChannelOption.ALLOCATOR, allocator)
                        .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) attemptTimeout)
                        .remoteAddress(inetAddress.getHostString(), inetAddress.getPort())
                        .channel(ChannelUtils.channelForEventLoopGroup(env.eventLoopGroup())).handler(dcpPipeline)
                        .group(env.eventLoopGroup());
                connectFuture = bootstrap.connect();
                connectFuture.await(attemptTimeout + 100);
                connectFuture.cancel(true);
                if (!connectFuture.isSuccess()) {
                    throw connectFuture.cause();
                }
                includePurgeSeqnos = shouldIncludePurgeSeqnos(env.isDcpSteamRequestIncludePurgeSeqnos(),
                        dcpPipeline.getDcpNegotiationHandler().getNegotiatedSettings());
                // what the producer accepted, not what we asked for: a stream id supplied to a producer which did
                // not enable them (or omitted from one which did) is rejected with dcp_streamid_invalid
                streamIdEnabled = Boolean.parseBoolean(dcpPipeline.getDcpNegotiationHandler().getNegotiatedSettings()
                        .get(DcpControl.Names.ENABLE_STREAM_ID.value()));
                skippingDeletes = dcpPipeline.getDcpConnectHandler().isSkippingDeletesInInitialBackfill();
                if (skippingDeletes) {
                    LOGGER.info("Connection to {} skips deletes in the initial backfill", inetAddress);
                }

                LOGGER.debug("Connection to {} established", inetAddress);
                channel = connectFuture.channel();
                synchronized (seqnoRequestNanos) {
                    // requests on the old connection will never be answered
                    seqnoRequestNanos.clear();
                }
                setState(State.CONNECTED);
                break;
            } catch (InterruptedException e) {
                LOGGER.warn("Connection attempt #{} to {} was interrupted", attempt, inetAddress);
                if (connectFuture != null) {
                    final ChannelFuture cf = connectFuture;
                    connectFuture.addListener(f -> {
                        if (f.isSuccess()) {
                            cf.channel().disconnect();
                        }
                    });
                    connectFuture.cancel(true);
                }
                channel = null;
                setState(State.DISCONNECTED);
                throw e;
            } catch (Throwable e) {
                if (failure == null) {
                    failure = e;
                }
                if (!shouldRetryWithoutConfigRefresh(e) || System.currentTimeMillis() - startTime > totalTimeout) {
                    LOGGER.warn("Connection to {} FAILED after {} attempts; giving up", inetAddress, attempt);
                    channel = null;
                    setState(State.DISCONNECTED);
                    throw failure; // NOSONAR failure is not nullable
                } else {
                    LOGGER.warn("Connection attempt #{} to {} failed", attempt, inetAddress, e);
                }
                delay.unit().sleep(delay.calculate(attempt));
            }
        }
        // attempt to restart the dropped streams
        for (short vbid = 0; vbid < openStreams.length; vbid++) {
            if (openStreams[vbid] == null) {
                continue;
            }
            for (int streamId : openStreams[vbid]) {
                final StreamState streamState = sessionState.streamState(streamId);
                StreamPartitionState ps = streamState.get(vbid);
                if (ps.isSealed()) {
                    // a merge migration is handing this vbucket off this stream (see StreamPartitionState#seal), so
                    // it is not ours to bring back: reopened, it would double-stream the vbucket against the merge
                    // target- and, with the prepared request it still holds, sealed, dropping everything on it
                    LOGGER.info(
                            "Not reopening dropped stream {} for vbucket {}: sealed at seqno {} for a merge handoff",
                            streamId, vbid, Long.toUnsignedString(ps.getSealSeqno()));
                    continue;
                }
                // TODO(mblow): consolidate logging
                LOGGER.debug("Opening a stream {} that was dropped for vbucket {}", streamId, vbid);
                ps.prepareNextStreamRequest(sessionState, streamState);
                StreamRequest req = ps.getStreamRequest();
                openStream(vbid, req.getVbucketUuid(), req.getStartSeqno(), req.getEndSeqno(),
                        req.getSnapshotStartSeqno(), req.getSnapshotEndSeqno(), req.getPurgeSeqno(),
                        req.getManifestUid(), req.getStreamId(), req.getCids());
            }
        }
        ShortSortedBitSet requested = new ShortSortedBitSet();
        for (short i = 0; i < failoverLogRequests.length; i++) {
            if (failoverLogRequests[i]) {
                requested.add(i);
                getFailoverLog(i);
            }
        }
        if (!requested.isEmpty()) {
            LOGGER.debug("Re-requested failover logs for vbuckets {}", requested);
        }

        int[] missingSeqnosCids = sessionState.streamStream().map(StreamState::cids).flatMapToInt(IntStream::of)
                .filter(this::isMissingSeqnos).toArray();
        if (missingSeqnosCids.length > 0) {
            requestSeqnos(missingSeqnosCids);
            LOGGER.debug("Re-requested seqnos for cids {}", CollectionsUtil.displayCids(missingSeqnosCids));
        }

        channel.closeFuture().addListener(closeListener);
    }

    /**
     * @return whether the current connection was opened skipping deletes in the initial backfill
     */
    public boolean isSkippingDeletesInInitialBackfill() {
        return skippingDeletes;
    }

    /**
     * @return whether the next connection of this channel should ask the producer to skip deletes in the initial
     *         backfill
     */
    public boolean offersSkipDeletesInInitialBackfill() {
        return env.skipDeletesInInitialBackfill() && !skipDeletesWithdrawn;
    }

    /**
     * Withdraws the skip ahead of a (re)connect if any stream it may (re)open requires deletes, sparing the connection
     * {@link #openStream} would otherwise have to drop. The session's stream state is scanned rather than this
     * channel's open streams: a dropped channel is replaced by a new one, which has none yet, and would otherwise
     * negotiate the skip, be dropped by {@link #openStream}, and be replaced again, without end. Every stream is
     * scanned, not only those on vbuckets this node serves, since the session's config may predate a rebalance; a
     * vbucket stays tainted only until its seqno moves off 0, so the cost is a backfill that keeps its deletes.
     */
    void withdrawSkipDeletesIfRequired() {
        if (skipDeletesWithdrawn || !env.skipDeletesInInitialBackfill()) {
            return;
        }
        sessionState.streamStream().forEach(stream -> stream.partitionStream().forEach(ps -> {
            if (!skipDeletesWithdrawn && !ps.isSealed() && ps.isDeletesRequired()) {
                LOGGER.info("Not skipping deletes in the initial backfill on {}: stream {} vbucket {} requires them",
                        inetAddress, stream.streamId(), ps.vbid());
                skipDeletesWithdrawn = true;
            }
        }));
    }

    public boolean isCollectionCapable() {
        return collectionCapable;
    }

    public State getState() {
        return state;
    }

    /**
     * Whether the connection to the producer is still usable, i.e. whether a request we write can still be answered.
     * {@link #getState()} is not that signal: it remains {@link State#CONNECTED} when the producer drops the
     * connection under us, as the drop is reported as an event and the state is only advanced by an explicit
     * {@link #disconnect()}.
     */
    public boolean isChannelActive() {
        Channel currentChannel = channel;
        return currentChannel != null && currentChannel.isActive();
    }

    public synchronized void setState(State state) {
        this.state = state;
        notifyAll();
    }

    public synchronized void wait(State state) throws InterruptedException {
        while (this.state != state) {
            wait();
        }
    }

    public synchronized void disconnect() {
        LOGGER.info(toString() + " is disconnecting");
        switch (getState()) {
            case CONNECTED:
            case CONNECTING:
                if (channel != null && channel.isOpen()) {
                    setState(State.DISCONNECTING);
                    channel.close();
                } else {
                    setState(State.DISCONNECTED);
                    channel = null;
                    return;
                }
                break;
            default:
                break;
        }
        channel = null;
    }

    public synchronized void openStream(final short vbid, final long vbuuid, final long startSeqno, final long endSeqno,
            final long snapshotStartSeqno, final long snapshotEndSeqno, long purgeSeqno, long manifestUid, int streamId,
            int[] cids) {
        final StreamState streamState = sessionState.streamState(streamId);
        StreamPartitionState partitionState = streamState.get(vbid);
        if (getState() != State.CONNECTED) {
            StreamEndEvent endEvent = new StreamEndEvent(partitionState, streamState, StreamEndReason.CHANNEL_DROPPED);
            LOGGER.warn("Attempt to open stream on disconnected channel");
            env.eventBus().publish(endEvent);
            return;
        } else if (startSeqno == endSeqno) {
            StreamEndEvent endEvent = new StreamEndEvent(partitionState, streamState, StreamEndReason.OK);
            LOGGER.warn(
                    "Attempt to open stream {} against {} with vbid {} with no requested sequences (start == end) {}",
                    streamId, channel.remoteAddress(), vbid, startSeqno);
            env.eventBus().publish(endEvent);
            return;
        }
        if (startSeqno == 0 && skippingDeletes && partitionState.isDeletesRequired()) {
            // the producer would skip the deletions this vbucket needs, and only a new connection can stop it: drop
            // this one, and let the reconnect reopen every stream here- this one included- without the skip
            LOGGER.info("Reconnecting {} to stop skipping deletes in the initial backfill: stream {} vbucket {} "
                    + "requires them", inetAddress, streamId, vbid);
            skipDeletesWithdrawn = true;
            partitionState.setState(StreamPartitionState.CONNECTING);
            if (openStreams[vbid] == null) {
                openStreams[vbid] = new IntOpenHashSet();
            }
            openStreams[vbid].add(streamId);
            channel.close();
            return;
        }
        LOGGER.trace(
                "Opening stream {} against {} with vbid {} vbuuid {} startSeqno {} "
                        + "endSeqno {} snapshotStartSeqno {} snapshotEndSeqno {} manifestUid {} cids {}",
                streamId, channel.remoteAddress(), vbid, vbuuid, startSeqno, endSeqno, snapshotStartSeqno,
                snapshotEndSeqno, manifestUid, CollectionsUtil.displayCids(cids));
        partitionState.setState(StreamPartitionState.CONNECTING);
        if (openStreams[vbid] == null) {
            openStreams[vbid] = new IntOpenHashSet();
        }
        openStreams[vbid].add(streamId);
        ByteBuf buffer = Unpooled.buffer();
        DcpOpenStreamRequest.init(buffer, vbid);
        DcpOpenStreamRequest.vbucketStreamId(buffer, vbid, streamId);
        DcpOpenStreamRequest.vbuuid(buffer, vbuuid);
        DcpOpenStreamRequest.startSeqno(buffer, startSeqno);
        DcpOpenStreamRequest.endSeqno(buffer, endSeqno);
        DcpOpenStreamRequest.snapshotStartSeqno(buffer, snapshotStartSeqno);
        DcpOpenStreamRequest.snapshotEndSeqno(buffer, snapshotEndSeqno);
        DcpOpenStreamRequest.activeVbucketOnly(buffer);

        if (collectionCapable) {
            ObjectMapper om = new ObjectMapper();
            ObjectNode json = streamRequestValue(om, cids, manifestUid, streamId, purgeSeqno, includePurgeSeqnos);
            try {
                byte[] value = om.writeValueAsBytes(json);
                DcpOpenStreamRequest.setValue(Unpooled.wrappedBuffer(value), buffer);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
        ChannelFuture future = channel.writeAndFlush(buffer);
        if (LOGGER.isDebugEnabled()) {
            future.addListener(f -> {
                if (!f.isSuccess()) {
                    LOGGER.debug(
                            "Opening Stream against " + channel.remoteAddress() + " with vbid: " + vbid + " failed",
                            f.cause());
                }
            });
        }
    }

    /**
     * Requests that the producer close {@code streamId} on {@code vbid}. Either the close is handed to the channel
     * and the stream recorded as {@link StreamPartitionState#DISCONNECTING}, or neither: a caller which sees this
     * throw may take it that nothing was sent, and that holds only if nothing was recorded either (MB-73569). Handed
     * to the channel is not written: the write completes asynchronously, and one which fails after we return does so
     * only on a connection which is going down- the drop is reported through the channel's close listener, and the
     * reconnect it leads to ends every stream on this connection on the producer's side, this one included, whether
     * or not the close reached it; the stream is settled as {@link StreamPartitionState#DISCONNECTED} then, for
     * whoever is awaiting the close. The producer's response cannot be processed against a state not yet marked- the
     * control handler takes this channel's monitor before it touches either the partition state or the open streams,
     * and we hold it until we return.
     */
    public synchronized void closeStream(final int streamId, final short vbid) {
        if (getState() != State.CONNECTED) {
            throw new NotConnectedException();
        }
        writeCloseStream(streamId, vbid);
    }

    /**
     * Requests that the producer close every stream we hold open on this channel, so that it can end them as an
     * expected close rather than as an abnormal disconnect. Best-effort: on a channel which is not connected, or whose
     * connection the producer has already dropped, there is nobody to tell.
     * <p>
     * A stream whose open stream response is still in flight is neither closed here nor skipped. The producer handles
     * a connection's requests in order, so by the time we could ask it to close such a stream it has already created
     * it (or rejected the open); only its response has yet to reach us, and which of the two it was decides whether
     * there is anything to close. Such a stream is returned along with the rest, and
     * {@link #awaitStreamsClosed(Map, Span)} closes it once the response has arrived and reported it open- an open
     * which failed left no stream to close, and nothing to end abnormally (MB-73588).
     *
     * @return the state of each stream we asked, or will ask once its open completes, the producer to close, to be
     *         awaited via {@link #awaitStreamsClosed(Map, Span)} before the channel is disconnected
     */
    public synchronized Collection<StreamPartitionState> closeStreams() {
        if (getState() != State.CONNECTED || !isChannelActive()) {
            return Collections.emptyList();
        }
        List<StreamPartitionState> closing = new ArrayList<>();
        int opening = 0;
        for (short vbid = 0; vbid < openStreams.length; vbid++) {
            if (openStreams[vbid] == null) {
                continue;
            }
            for (int streamId : openStreams[vbid].toIntArray()) {
                StreamPartitionState partitionState = sessionState.streamState(streamId).get(vbid);
                if (isEstablished(partitionState)) {
                    writeCloseStream(streamId, vbid);
                    closing.add(partitionState);
                } else if (partitionState.getState() == StreamPartitionState.CONNECTING) {
                    // requested, but the open stream response has yet to arrive (e.g. ingestion was cleaned up
                    // mid-startup); awaitStreamsClosed closes it once the response reports it open
                    opening++;
                    closing.add(partitionState);
                }
            }
        }
        if (!closing.isEmpty()) {
            LOGGER.info("{} requested close of {} stream(s) ({} awaiting open stream response)", this,
                    closing.size() - opening, opening);
        }
        return closing;
    }

    /**
     * Waits for the producers to report the supplied streams closed, i.e. for the close stream responses (and, on a
     * producer which supports it, the stream ends) to arrive. Dropping the connection before they do defeats the
     * purpose of closing the streams: the producer abandons the close stream requests it has not yet executed, and
     * ends those streams as an abnormal disconnect instead.
     * <p>
     * A stream which {@link #closeStreams()} found still awaiting its open stream response is closed from here as
     * soon as that response reports it open, and is settled with nothing to close if the open failed; either way the
     * response is imminent, as the producer had handled the open before it could have handled a close.
     * <p>
     * A channel whose connection the producer has already dropped is not waited on: nothing more will arrive on it,
     * and its streams have ended as an abnormal disconnect no matter what we do. Waiting for it would only add the
     * whole of the supplied span to a disconnect which is on the recovery path of an already-failing ingestion.
     *
     * @return whether every stream was reported closed within the supplied span
     */
    public static boolean awaitStreamsClosed(Map<DcpChannel, Collection<StreamPartitionState>> closing, Span span) {
        int total = closing.values().stream().mapToInt(Collection::size).sum();
        while (true) {
            long stillClosing = 0;
            long abandoned = 0;
            for (Map.Entry<DcpChannel, Collection<StreamPartitionState>> entry : closing.entrySet()) {
                DcpChannel channel = entry.getKey();
                long channelClosing = 0;
                for (StreamPartitionState partitionState : entry.getValue()) {
                    if (isEstablished(partitionState)) {
                        // the open stream response awaited by closeStreams() has arrived, and there is a stream to close
                        channel.closeOpenedStream(partitionState);
                    }
                    byte state = partitionState.getState();
                    if (state == StreamPartitionState.CONNECTING || state == StreamPartitionState.DISCONNECTING) {
                        channelClosing++;
                    }
                }
                if (channelClosing > 0 && !channel.isChannelActive()) {
                    abandoned += channelClosing;
                } else {
                    stillClosing += channelClosing;
                }
            }
            if (stillClosing == 0) {
                if (abandoned > 0) {
                    LOGGER.info("giving up on {} of {} stream(s) whose connection was dropped by the producer",
                            abandoned, total);
                }
                return abandoned == 0;
            }
            if (span.elapsed()) {
                LOGGER.info("timed out after {} waiting for {} of {} stream(s) to be closed by the producer", span,
                        stillClosing, total);
                return false;
            }
            InvokeUtil.doUninterruptibly(() -> TimeUnit.MILLISECONDS.sleep(CLOSE_STREAMS_POLL_INTERVAL_MILLIS));
        }
    }

    /**
     * Closes a stream which {@link #closeStreams()} found still awaiting its open stream response, now that the
     * response has arrived and reported it open. A stream which has meanwhile ended is left alone: there is nothing
     * to close, and its state is the connector's to settle. One we can no longer reach is settled as closed, as
     * {@link #writeCloseStream(int, short)} does for a request it could not send: nobody will ever answer it.
     */
    private synchronized void closeOpenedStream(StreamPartitionState partitionState) {
        if (!isEstablished(partitionState)) {
            // settled between the caller's check and ours
            return;
        }
        int streamId = partitionState.getStreamState().streamId();
        short vbid = partitionState.vbid();
        if (getState() != State.CONNECTED || !isChannelActive()) {
            LOGGER.debug("not closing stream {} against {} with vbid: {}; the connection is gone", streamId,
                    inetAddress, vbid);
            partitionState.setState(StreamPartitionState.DISCONNECTED);
        } else if (openStreams[vbid] != null && openStreams[vbid].contains(streamId)) {
            writeCloseStream(streamId, vbid);
        }
    }

    /**
     * Whether the producer has told us the stream is open. {@link #openStreams} is populated when a stream is
     * <i>requested</i>, so it also holds streams whose open stream response has yet to arrive.
     */
    private static boolean isEstablished(StreamPartitionState partitionState) {
        byte state = partitionState.getState();
        return state == StreamPartitionState.CONNECTED || state == StreamPartitionState.CONNECTED_OSO;
    }

    private void writeCloseStream(final int streamId, final short vbid) {
        LOGGER.debug("Closing stream {} against {} with vbid: {}", streamId, channel.remoteAddress(), vbid);
        // resolved and checked before the write, so a vbucket this stream has no state on fails before the close has
        // gone out rather than after (MB-73569)
        final StreamState streamState = sessionState.streamState(streamId);
        final StreamPartitionState partitionState = streamState == null ? null : streamState.get(vbid);
        final IntSet open = openStreams[vbid];
        if (partitionState == null || open == null) {
            throw new IllegalStateException("stream " + streamId + " has no state on vbucket " + vbid);
        }
        ByteBuf buffer = Unpooled.buffer();
        if (streamIdEnabled) {
            DcpCloseStreamRequest.init(buffer, streamId);
        } else {
            DcpCloseStreamRequest.init(buffer);
        }
        DcpCloseStreamRequest.vbucket(buffer, vbid);
        DcpCloseStreamRequest.vbucketStreamId(buffer, vbid, streamId);
        ChannelFuture future = channel.writeAndFlush(buffer);
        // recorded only once the write has been handed over, and before the listener goes on: a write which has
        // already failed notifies the listener as it is added, and that must not overtake the recording it undoes
        partitionState.setState(StreamPartitionState.DISCONNECTING);
        open.remove(streamId);
        future.addListener(f -> {
            if (!f.isSuccess()) {
                // a request we could not send will never be answered; the stream is not usable either way, so it is
                // settled as closed here- as the response handler does for a close which the producer rejects
                LOGGER.debug("Closing stream {} against {} with vbid: {} failed", streamId, inetAddress, vbid,
                        f.cause());
                partitionState.setState(StreamPartitionState.DISCONNECTED);
            }
        });
    }

    /**
     * Requests seqnos for all vbuckets on this channel for the supplied cids.  The special
     * {@link MessageUtil#GET_SEQNOS_GLOBAL_COLLECTION_ID} is used to retrieve bucket-global seqnos
     */
    public synchronized void requestSeqnos(int... cids) {
        if (cids.length == 0) {
            throw new IllegalArgumentException(
                    "at least one cid (or GET_SEQNOS_GLOBAL_COLLECTION_ID) must be supplied");
        }
        for (int cid : cids) {
            if (!collectionCapable && (cid != 0 && cid != GET_SEQNOS_GLOBAL_COLLECTION_ID)) {
                throw new IllegalArgumentException("illegal cid (" + CollectionsUtil.displayCid(cid)
                        + ") supplied for collections-unaware cluster");
            }
            if (getState() != State.CONNECTED) {
                sessionState.seqnoRequestFailed(cid, new NotConnectedException());
            } else {
                ByteBuf buffer = Unpooled.buffer();
                DcpGetPartitionSeqnosRequest.init(buffer);
                DcpGetPartitionSeqnosRequest.vbucketStateAndCid(buffer, VbucketState.ACTIVE, cid, collectionCapable);
                synchronized (seqnoRequestNanos) {
                    seqnoRequestNanos.computeIfAbsent(cid, c -> new LongArrayFIFOQueue()).enqueue(System.nanoTime());
                }
                channel.writeAndFlush(buffer);
            }
        }
    }

    public void requestCollectionItemCounts(int... cids) {
        if (cids.length == 0) {
            throw new IllegalArgumentException("at least one cid must be supplied");
        }
        for (int cid : cids) {
            ByteBuf buffer = Unpooled.buffer();
            Stat.initCollectionsById(buffer, cid);
            channel.writeAndFlush(buffer);
        }
    }

    public void requestDcpStats() {
        ByteBuf buffer = Unpooled.buffer();
        Stat.initDcp(buffer);
        channel.writeAndFlush(buffer);
    }

    public void requestItemCount() {
        ByteBuf buffer = Unpooled.buffer();
        Stat.initCurrItems(buffer);
        channel.writeAndFlush(buffer);
    }

    public synchronized void getFailoverLog(final short vbid) {
        LOGGER.trace("requesting failover logs for vbucket " + vbid);
        failoverLogRequests[vbid] = true;
        if (getState() != State.CONNECTED) {
            sessionState.get(vbid).failoverLogsRequestFailed(new NotConnectedException());
            return;
        }
        ByteBuf buffer = Unpooled.buffer();
        DcpFailoverLogRequest.init(buffer);
        DcpFailoverLogRequest.opaque(buffer, vbid);
        DcpFailoverLogRequest.vbucket(buffer, vbid);
        channel.writeAndFlush(buffer);
        LOGGER.trace("Asked for failover log on {} for vbid: {}", channel.remoteAddress(), vbid);
    }

    public synchronized void requestCollectionsManifest() {
        LOGGER.debug("requesting collections manifest");
        if (getState() != State.CONNECTED) {
            throw new IllegalStateException("channel is not connected");
        }
        ByteBuf buffer = Unpooled.buffer();
        DcpGetCollectionsManifestRequest.init(buffer);
        channel.writeAndFlush(buffer);
    }

    public IntSet openStreams(short vbid) {
        return openStreams[vbid] != null ? openStreams[vbid] : IntSets.EMPTY_SET;
    }

    // Seriously!?
    @Override
    public boolean equals(Object o) {
        if (o instanceof DcpChannel) {
            return inetAddress.equals(((DcpChannel) o).inetAddress);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return inetAddress.hashCode();
    }

    @Override
    public String toString() {
        return "{\"class\" : \"" + this.getClass().getSimpleName() + "\", \"inetAddress\" : \"" + inetAddress
                + "\", \"bucket\" : \"" + env.bucket() + "\", \"state\" : \"" + state + "\"}";
    }

    public ClientEnvironment getEnv() {
        return env;
    }

    /**
     * The caller of this method is responsible of guarding this set by synchronizing on the channel
     * @return the set of currently open streams
     */
    public IntSet[] openStreams() {
        return openStreams;
    }

    public void setChannel(Channel channel) {
        this.channel = channel;
    }

    /**
     * @return the <code>resolved</code> address of this channel
     */
    public InetSocketAddress getAddress() {
        return inetAddress;
    }

    public ChannelFutureListener getCloseListener() {
        return closeListener;
    }

    public SessionState getSessionState() {
        return sessionState;
    }

    public boolean[] getFailoverLogRequests() {
        return failoverLogRequests;
    }

    /**
     * Takes the send time of the oldest unanswered seqno request for {@code cid} on this connection, which the response
     * now being handled answers.
     *
     * @return its {@link System#nanoTime()}, or -1 if there is none (a response to a request from an earlier
     *         connection)
     */
    public long pollSeqnoRequestNanos(int cid) {
        synchronized (seqnoRequestNanos) {
            LongArrayFIFOQueue queue = seqnoRequestNanos.get(cid);
            return queue == null || queue.isEmpty() ? -1 : queue.dequeueLong();
        }
    }

    public synchronized void seqnosFetched(int cid) {
        seqnosFetched.put(cid, true);
        notifyAll();
    }

    public boolean isSeqnosFetched(int cid) {
        return seqnosFetched.getOrDefault(cid, false);
    }

    public boolean isMissingSeqnos(int cid) {
        return !isSeqnosFetched(cid);
    }

    public synchronized boolean anyStreamIsOpen() {
        return !Stream.of(openStreams).filter(Objects::nonNull).allMatch(IntSet::isEmpty);
    }

    public String getHostname() {
        return hostname;
    }

    public synchronized boolean producerDroppedConnection() {
        if (state != State.CONNECTED || channelDroppedReported || deadConnectionDetectionIntervalNanos == 0) {
            return false;
        }
        long now = System.nanoTime();
        if (now - lastActivityNanoTime > deadConnectionDetectionIntervalNanos) {
            LOGGER.info("Detected dead connection on {}", this);
            return true;
        } else {
            LOGGER.info("Connection {} is not dead", this);
            return false;
        }
    }

    public void newMessageReceived() {
        lastActivityNanoTime = System.nanoTime();
    }

    public void setChannelDroppedReported(boolean b) {
        this.channelDroppedReported = b;
    }

    public void setConnectionName(String connectionName) {
        if (this.connectionName != null) {
            throw new IllegalStateException("connectionName already set");
        }
        this.connectionName = connectionName;
    }

    public String getConnectionName() {
        return connectionName;
    }

    /**
     * Whether a stream request may carry {@code purge_seqno}. Both halves are required: the environment must have the
     * feature enabled, and the producer must have negotiated snapshot marker v2.2, since only from that version does it
     * report a purge seqno on the markers we would be echoing back. Asking an older producer to honour one silently
     * achieves nothing, which is why this is a negotiated capability rather than a local setting.
     *
     * @param enabledInEnvironment whether the environment enables purge seqnos in stream requests
     * @param negotiatedSettings   the DCP control settings the producer accepted
     */
    static boolean shouldIncludePurgeSeqnos(boolean enabledInEnvironment, Map<String, String> negotiatedSettings) {
        return enabledInEnvironment && negotiatedSettings.getOrDefault(DcpControl.Names.MAX_MARKER_VERSION.value(), "")
                .equals(DcpControl.MAX_MARKER_VERSION_2_2);
    }

    /**
     * Builds the value of a collection-aware stream request. A {@code purge_seqno} of 0 is omitted rather than sent:
     * 0 means either nothing has been purged or we have no purge seqno recorded, and declaring 0 tells the producer we
     * have processed no purge at all- which is precisely the input that asks it for a rollback.
     */
    static ObjectNode streamRequestValue(ObjectMapper om, int[] cids, long manifestUid, int streamId, long purgeSeqno,
            boolean includePurgeSeqnos) {
        ObjectNode json = om.createObjectNode();
        ArrayNode an = json.putArray("collections");
        IntStream.of(cids).mapToObj(CollectionsUtil::encodeCid).forEach(an::add);
        if (manifestUid != 0) {
            json.put("uid", Long.toUnsignedString(manifestUid, 16));
        }
        if (streamId > 0) {
            json.put("sid", streamId);
        }
        if (purgeSeqno != 0L && includePurgeSeqnos) {
            json.put("purge_seqno", Long.toUnsignedString(purgeSeqno));
        }
        return json;
    }

}
