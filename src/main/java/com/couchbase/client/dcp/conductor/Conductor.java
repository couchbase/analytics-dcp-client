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

import static com.couchbase.client.core.env.NetworkResolution.EXTERNAL;
import static com.couchbase.client.dcp.message.MessageUtil.GET_SEQNOS_GLOBAL_COLLECTION_ID;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;

import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.hyracks.api.util.InvokeUtil;
import org.apache.hyracks.util.NetworkUtil;
import org.apache.hyracks.util.Span;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.couchbase.client.core.config.AlternateAddress;
import com.couchbase.client.core.config.BucketCapabilities;
import com.couchbase.client.core.config.CouchbaseBucketConfig;
import com.couchbase.client.core.config.NodeInfo;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.service.ServiceType;
import com.couchbase.client.core.time.Delay;
import com.couchbase.client.dcp.config.ClientEnvironment;
import com.couchbase.client.dcp.events.ChannelDroppedEvent;
import com.couchbase.client.dcp.message.CollectionsManifest;
import com.couchbase.client.dcp.message.StreamEndReason;
import com.couchbase.client.dcp.state.SessionState;
import com.couchbase.client.dcp.state.StreamPartitionState;
import com.couchbase.client.dcp.state.StreamRequest;
import com.couchbase.client.dcp.state.StreamState;
import com.couchbase.client.dcp.util.CollectionsUtil;

public class Conductor {

    private static final Logger LOGGER = LogManager.getLogger();

    /**
     * how long, in total, to wait for the producers to report the streams we close on shutdown as closed
     */
    private static final int CLOSE_STREAMS_TIMEOUT_SECONDS = 10;
    public static final String KEY_BUCKET_UUID = "bucket_uuid=";
    private static final long WAIT_FOR_SEQNOS_TIMEOUT_SECS = 120;
    private static final long WAIT_FOR_SEQNOS_ATTEMPT_TIMEOUT_SECS = 5;
    private final ConfigProvider configProvider; // changes
    private final Map<InetSocketAddress, DcpChannel> channels; // changes
    private final ClientEnvironment env; // constant
    private SessionState sessionState;
    private final Fixer fixer; // final
    private Thread fixerThread; // once per connect
    private volatile boolean connected = false;
    private volatile boolean established;

    public Conductor(final ClientEnvironment env, ConfigProvider cp) {
        this.env = env;
        configProvider = cp == null ? new NonStreamingConfigProvider(env) : cp;
        channels = new ConcurrentHashMap<>();
        fixer = new Fixer(this);
        env.setSystemEventHandler(fixer);
    }

    public ClientEnvironment getEnv() {
        return env;
    }

    public SessionState getSessionState() {
        return sessionState;
    }

    public void connect() throws Throwable {
        if (connected) {
            return;
        }
        connected = true;
        try {
            channels.clear();
            configProvider.refresh();
            createSession(configProvider.config());
        } catch (Exception e) {
            connected = false;
            throw e;
        }
    }

    /**
     * Returns true if all channels and the config provider are in a disconnected state.
     */
    public boolean disconnected() {
        return !connected;
    }

    public void disconnect(boolean wait) throws InterruptedException {
        LOGGER.info("Conductor.disconnect called.");
        fixer.poison();
        if (sessionState != null && Thread.currentThread() != fixerThread) {
            sessionState.setDisconnected();
        }
        if (!connected) {
            return;
        }
        Thread lastFixerThread = fixerThread;
        if (Thread.currentThread() != lastFixerThread && lastFixerThread != null) {
            LOGGER.info("Waiting for fixer thread to finish.");
            lastFixerThread.join();
            LOGGER.info("Fixer thread finished.");
        }
        fixerThread = null;
        synchronized (this) {
            if (!connected) {
                return;
            }
            connected = false;
            // ask the producers to close our streams before we drop the connections under them; deliberately not
            // under the channels lock, as we await the netty writes
            closeStreams();
            LOGGER.info("Instructed to shutdown dcp channels.");
            synchronized (channels) {
                channels.values().forEach(DcpChannel::disconnect);
                if (wait) {
                    for (DcpChannel channel : channels.values()) {
                        channel.wait(State.DISCONNECTED);
                        LOGGER.info(channel + " disconnected");
                    }
                }
            }
            established = false;
        }
    }

    /**
     * Asks the producers to close the streams we still hold open, so that they end them as an expected close rather
     * than as an abnormal disconnect once we drop the connections, and waits (bounded) for them to report having
     * done so. The wait is the point of the exercise: a producer abandons the close stream requests it has not yet
     * executed as soon as we close the socket, ending those streams as an abnormal disconnect after all.
     * <p>
     * The streams are tracked per channel, as a channel whose connection the producer has already dropped must not
     * be waited on- see {@link DcpChannel#awaitStreamsClosed(Map, Span)}.
     */
    private void closeStreams() {
        Map<DcpChannel, Collection<StreamPartitionState>> closing = new HashMap<>();
        for (DcpChannel channel : channels.values()) {
            try {
                Collection<StreamPartitionState> channelStreams = channel.closeStreams();
                if (!channelStreams.isEmpty()) {
                    closing.put(channel, channelStreams);
                }
            } catch (Exception e) {
                LOGGER.info("ignoring failure to close streams on {}", channel, e);
            }
        }
        if (!closing.isEmpty()) {
            DcpChannel.awaitStreamsClosed(closing, Span.start(CLOSE_STREAMS_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
    }

    /**
     * Returns the total number of partitions.
     */
    public int numberOfPartitions() {
        return configProvider.config().numberOfPartitions();
    }

    public void waitForSeqnos(int... rawCids) throws Throwable {
        if (rawCids.length == 0) {
            return;
        }
        int[] cids = IntStream.of(rawCids).sorted().distinct().toArray();
        MutableInt attempt = new MutableInt(1);
        InvokeUtil.retryUntilSuccessOrExhausted(Span.start(WAIT_FOR_SEQNOS_TIMEOUT_SECS, TimeUnit.SECONDS), () -> {
            int[] attemptCids;
            if (attempt.getAndIncrement() > 1) {
                attemptCids = IntStream.of(cids).filter(sessionState::hasSeqnosPending).toArray();
                if (attemptCids.length > 0) {
                    requestSeqnos(false, attemptCids);
                }
            } else {
                attemptCids = cids;
            }
            long attemptMillis =
                    TimeUnit.SECONDS.toMillis(WAIT_FOR_SEQNOS_ATTEMPT_TIMEOUT_SECS) * attempt.getValue() / 2;
            sessionState.waitForSeqnos(attemptMillis, attemptCids);
            return null;
        }, TimeoutException.class::isInstance, i -> 0, (action, attempt1, isFinal, span, failure) -> {
            if (isFinal) {
                LOGGER.warn("failure executing waitForSeqnos (attempt: {}): {}", attempt1, failure);
            } else {
                LOGGER.warn("failure executing waitForSeqnos (attempt: {}, will retry): {}", attempt1,
                        String.valueOf(failure));
            }
        });
    }

    public synchronized void failPendingSeqnos(Throwable failure, int... cids) {
        if (sessionState != null) {
            IntStream.of(cids).sorted().distinct().forEach(cid -> sessionState.seqnoRequestFailIfPending(cid, failure));
        }
    }

    public void requestSeqnos(int... cids) {
        requestSeqnos(true, cids);
    }

    private void requestSeqnos(boolean reset, int... rawCids) {
        int[] cids = IntStream.of(rawCids).sorted().distinct().toArray();
        if (LOGGER.isDebugEnabled()) {
            boolean bucketWide = ArrayUtils.contains(cids, GET_SEQNOS_GLOBAL_COLLECTION_ID);
            if (bucketWide) {
                LOGGER.debug("{} bucket-wide{} sequence numbers for all vbuckets",
                        reset ? "Requesting" : "Re-requesting",
                        cids.length > 1
                                ? " & cids " + CollectionsUtil
                                        .displayCids(ArrayUtils.removeElement(cids, GET_SEQNOS_GLOBAL_COLLECTION_ID))
                                : "");
            } else {
                LOGGER.debug("{} cids {} sequence numbers for all vbuckets", reset ? "Requesting" : "Re-requesting",
                        CollectionsUtil.displayCids(cids));
            }
        }
        synchronized (channels) {
            if (reset) {
                sessionState.prepareForSeqnoRequest(cids);
            }
            for (DcpChannel channel : channels.values()) {
                channel.requestSeqnos(cids);
            }
        }
    }

    /**
     * Requests seqnos for {@code cids} from only the KV nodes active for some of {@code vbids}, without preparing them
     * to be waited for: the responses are of interest to a {@link com.couchbase.client.dcp.state.SeqnoSampleListener}
     * only. A vbucket with no active node, or whose node is not connected, is skipped rather than failed, so that a
     * sample never fails a {@link #waitForSeqnos} that some other caller is in.
     *
     * @return the vbuckets of {@code vbids} no request went out for, so that a caller holding other connections to the
     *         same bucket can ask through one of them instead
     */
    public short[] sampleSeqnos(short[] vbids, int... cids) {
        Set<DcpChannel> targets = Collections.newSetFromMap(new IdentityHashMap<>());
        short[] skipped = new short[vbids.length];
        int numSkipped = 0;
        synchronized (channels) {
            for (short vbid : vbids) {
                DcpChannel channel;
                try {
                    channel = masterChannelByPartition(vbid);
                } catch (CouchbaseException e) {
                    LOGGER.debug("not sampling vbucket {}: {}", vbid, e.getMessage());
                    skipped[numSkipped++] = vbid;
                    continue;
                }
                if (channel != null && channel.getState() == State.CONNECTED) {
                    targets.add(channel);
                } else {
                    skipped[numSkipped++] = vbid;
                }
            }
            for (DcpChannel channel : targets) {
                channel.requestSeqnos(cids);
            }
        }
        return Arrays.copyOf(skipped, numSkipped);
    }

    public void requestBucketSeqnos() {
        requestSeqnos(true, GET_SEQNOS_GLOBAL_COLLECTION_ID);
    }

    public void waitForBucketSeqnos() throws Throwable {
        waitForSeqnos(GET_SEQNOS_GLOBAL_COLLECTION_ID);
    }

    public void requestFailoverLog(short vbid) {
        sessionState.get(vbid).failoverRequest();
        synchronized (channels) {
            masterChannelByPartition(vbid).getFailoverLog(vbid);
        }
    }

    public void waitForFailoverLog(short vbid) throws Throwable {
        waitForFailoverLog(vbid, env.partitionRequestsTimeout(), TimeUnit.MILLISECONDS);
    }

    public void waitForFailoverLog(short vbid, long partitionRequestsTimeout, TimeUnit timeUnit) throws Throwable {
        sessionState.waitTillFailoverUpdated(vbid, partitionRequestsTimeout, timeUnit);
    }

    public void requestCollectionItemCounts(int... rawCids) {
        int[] cids = IntStream.of(rawCids).sorted().distinct().toArray();
        LOGGER.debug("Getting item count(s) for cids {}", () -> Arrays.toString(cids));
        synchronized (channels) {
            sessionState.initItemCountRequest(cids);
            for (DcpChannel channel : channels.values()) {
                if (channel.getState() == State.CONNECTED) {
                    sessionState.registerPendingCollectionItemCount(cids);
                    channel.requestCollectionItemCounts(cids);
                }
            }
        }
    }

    public void requestDcpStats() {
        LOGGER.debug("Getting dcp stats");
        synchronized (channels) {
            sessionState.initDcpStatsRefresh();
            boolean registered = false;
            for (DcpChannel channel : channels.values()) {
                if (channel.getState() == State.CONNECTED) {
                    if (!registered) {
                        sessionState.registerPendingDcpStats();
                        registered = true;
                    }
                    channel.requestDcpStats();
                }
            }
        }
    }

    public void requestItemCount() {
        LOGGER.debug("Getting bucket item count");
        synchronized (channels) {
            sessionState.initBucketItemCountRequest();
            for (DcpChannel channel : channels.values()) {
                if (channel.getState() == State.CONNECTED) {
                    sessionState.registerPendingBucketItemCount();
                    channel.requestItemCount();
                }
            }
        }
    }

    public void waitForItemCount(Span span) throws InterruptedException, TimeoutException {
        sessionState.waitForBucketItemCount(span);
    }

    /**
     * Has the fixer reopen a stream on a vbucket which has moved, from the stream request already prepared on it- see
     * {@link com.couchbase.client.dcp.Client#reopenStream}.
     */
    public void reopenStream(StreamPartitionState partitionState, StreamState streamState) {
        fixer.reopen(partitionState, streamState);
    }

    /**
     * @return how many streams have been reopened on a single vbucket, by the reason the producer ended them- see
     *         {@link Fixer#getReopenCounts}
     */
    public Map<StreamEndReason, Long> getStreamReopenCounts() {
        return fixer.getReopenCounts();
    }

    public void startStreamForPartition(StreamRequest request) {
        synchronized (channels) {
            DcpChannel channel = masterChannelByPartition(request.getPartition());
            channel.openStream(request.getPartition(), request.getVbucketUuid(), request.getStartSeqno(),
                    request.getEndSeqno(), request.getSnapshotStartSeqno(), request.getSnapshotEndSeqno(),
                    request.getPurgeSeqno(), request.getManifestUid(), request.getStreamId(), request.getCids());
        }
    }

    /**
     * Returns the dcp channel responsible for a given vbucket id according to the current
     * configuration.
     *
     * Note that this doesn't mean that the partition is enabled there, it just checks the current
     * mapping.
     */
    private DcpChannel masterChannelByPartition(short partition) {
        synchronized (channels) {
            CouchbaseBucketConfig config = configProvider.config();
            int index = config.nodeIndexForActive(partition, false);
            if (index < 0) {
                throw new CouchbaseException(
                        "partition " + partition + " does not have an active node; nodes=" + config.nodes());
            }
            return dcpChannelForNode(partition, config.nodeAtIndex(index));
        }
    }

    private DcpChannel dcpChannelForNode(short partition, NodeInfo node) {
        if (env.networkResolution().equals(EXTERNAL)) {
            AlternateAddress aa = node.alternateAddresses().get(EXTERNAL.name());
            if (aa == null) {
                throw new CouchbaseException("partition " + partition + " master node " + node
                        + " does not provide an external alternate address!");
            }
            Map<ServiceType, Integer> services = env.sslEnabled() ? aa.sslServices() : aa.services();
            int altPort = services.getOrDefault(ServiceType.KV, -1);
            if (altPort == -1) {
                throw new CouchbaseException("partition " + partition + " master node " + node
                        + " does not provide the KV service on its external alternate address " + aa.hostname() + "!");
            }
            InetSocketAddress altAddress = InetSocketAddress.createUnresolved(aa.hostname(), altPort);
            return ensureDcpChannelForPartition(altAddress, partition);
        } else {
            InetSocketAddress address = InetSocketAddress.createUnresolved(node.hostname(),
                    (env.sslEnabled() ? node.sslServices() : node.services()).get(ServiceType.KV));
            return ensureDcpChannelForPartition(address, partition);
        }
    }

    private DcpChannel ensureDcpChannelForPartition(InetSocketAddress address, short partition) {
        DcpChannel channel = channels.get(address);
        if (channel == null) {
            throw new MasterDcpChannelNotFoundException(
                    "master DcpChannel not found for partition " + partition + "; address: " + address);
        }
        return channel;
    }

    private synchronized void createSession(CouchbaseBucketConfig config) {
        if (sessionState == null) {
            sessionState = new SessionState(config);
        } else {
            sessionState.setConnected(config);
        }
    }

    public void add(NodeInfo node, CouchbaseBucketConfig config, long attemptTimeout, long totalTimeout, Delay delay)
            throws Throwable {
        synchronized (channels) {
            if (!config.hasPrimaryPartitionsOnNode(node.hostname())) {
                return;
            }
            InetSocketAddress address;
            if (env.networkResolution().equals(EXTERNAL)) {
                AlternateAddress aa = node.alternateAddresses().get(EXTERNAL.name());
                if (aa == null) {
                    LOGGER.warn("node {} does not provide an external alternate address",
                            NetworkUtil.toHostPort(node.hostname(), node.services().get(ServiceType.MANAGER)));
                    return;
                }
                Map<ServiceType, Integer> services = env.sslEnabled() ? aa.sslServices() : aa.services();
                if (!services.containsKey(ServiceType.KV)) {
                    LOGGER.warn("node {} does not provide the KV service on its external alternate address {}",
                            NetworkUtil.toHostPort(node.hostname(), node.services().get(ServiceType.MANAGER)),
                            aa.hostname());
                    return;
                }
                int altPort = services.get(ServiceType.KV);
                address = InetSocketAddress.createUnresolved(aa.hostname(), altPort);
            } else {
                final Map<ServiceType, Integer> services = env.sslEnabled() ? node.sslServices() : node.services();
                if (!services.containsKey(ServiceType.KV)) {
                    return;
                }
                address = InetSocketAddress.createUnresolved(node.hostname(), services.get(ServiceType.KV));
            }
            if (channels.containsKey(address)) {
                return;
            }
            DcpChannel channel = new DcpChannel(address, node.hostname(), env, sessionState,
                    config.numberOfPartitions(), config.bucketCapabilities().contains(BucketCapabilities.COLLECTIONS));
            LOGGER.debug("Adding DCP Channel against {}", node);
            channel.connect(attemptTimeout, totalTimeout, delay);
            channels.put(address, channel);
        }
    }

    public synchronized void setSessionState(SessionState sessionState) {
        this.sessionState = sessionState;
    }

    public CouchbaseBucketConfig config() {
        return configProvider.config();
    }

    public ConfigProvider configProvider() {
        return configProvider;
    }

    public void establishDcpConnections() throws Throwable {
        if (established) {
            return;
        }
        established = true;
        // create fixer thread
        CouchbaseBucketConfig config = configProvider.config();
        fixerThread = new Thread(fixer);
        fixerThread.start();
        InvokeUtil.doUninterruptibly(fixer::waitTillStarted);
        for (NodeInfo node : config.nodes()) {
            add(node, config, env.dcpChannelAttemptTimeout(), env.dcpChannelTotalTimeout(),
                    env.dcpChannelsReconnectDelay());
        }
    }

    public CollectionsManifest getCollectionsManifest() throws InterruptedException, TimeoutException {
        if (config().bucketCapabilities().contains(BucketCapabilities.COLLECTIONS)) {
            synchronized (channels) {
                sessionState.requestCollectionsManifest(channels.values().iterator().next());
            }
            return sessionState.waitForCollectionsManifest(env.partitionRequestsTimeout());
        }
        return sessionState.getCollectionsManifest();
    }

    public DcpChannel getChannel(short vbid) {
        return masterChannelByPartition(vbid);
    }

    public void removeChannel(DcpChannel channel) {
        synchronized (channels) {
            channels.remove(NetworkUtil.ensureUnresolved(channel.getAddress()));
        }
    }

    public Map<InetSocketAddress, DcpChannel> getChannels() {
        return channels;
    }

    public void reviveDeadConnections(long attemptTimeout, long totalTimeout, Delay delay) {
        synchronized (channels) {
            for (DcpChannel channel : channels.values()) {
                synchronized (channel) {
                    if (channel.producerDroppedConnection()) {
                        try {
                            channel.disconnect();
                            channel.wait(State.DISCONNECTED);
                            try {
                                channel.connect(attemptTimeout, totalTimeout, delay);
                            } catch (Throwable e) {
                                // Disconnect succeeded but connect failed
                                LOGGER.warn(
                                        "Dead connection detected, channel was disconnected successfully but connecting failed. Creating a channel dropped event",
                                        e);
                                channel.setState(State.CONNECTED);
                                env.eventBus().publish(new ChannelDroppedEvent(channel, e));
                            }
                        } catch (Exception e) {
                            LOGGER.warn("Failure disconnecting a dead dcp channel. ignoring till next round", e);
                        }
                    }
                }
            }
        }
    }

    public static String getUuid(String uri) {
        int start = uri.indexOf(KEY_BUCKET_UUID);
        if (start < 0) {
            throw new IllegalArgumentException("uuid was not found in " + uri);
        }
        start += KEY_BUCKET_UUID.length();
        int end = uri.indexOf('&', start);
        return end > 0 ? uri.substring(start, end) : uri.substring(start);
    }
}
