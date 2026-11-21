/*
 * Copyright 2026-Present Couchbase, Inc.
 *
 * Use of this software is governed by the Business Source License included
 * in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 * in that file, in accordance with the Business Source License, use of this
 * software will be governed by the Apache License, Version 2.0, included in
 * the file licenses/APL2.txt.
 */
package com.couchbase.client.dcp.conductor;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.Assert;
import org.junit.Test;

import com.couchbase.client.core.config.BucketConfigParser;
import com.couchbase.client.core.config.CouchbaseBucketConfig;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBuf;
import com.couchbase.client.core.deps.io.netty.buffer.Unpooled;
import com.couchbase.client.core.deps.io.netty.channel.embedded.EmbeddedChannel;
import com.couchbase.client.core.deps.io.netty.util.ReferenceCountUtil;
import com.couchbase.client.core.node.StandardMemcachedHashingStrategy;
import com.couchbase.client.dcp.config.ClientEnvironment;
import com.couchbase.client.dcp.state.SessionState;

/**
 * A seqno response is only usable as a clock (MB-75316) if it is paired with the send time of the request it answers.
 * The pairing relies on a connection answering in request order, so it must survive two requests for the same
 * collection being outstanding at once- the sampler and a stats call overlapping.
 */
public class DcpChannelSeqnoSampleTest {

    private static final int CID = 0x8;
    private static final int OTHER_CID = 0x9;
    private static final int NUM_VBUCKETS = 2;

    private static final String CONFIG = "{\"name\":\"b\",\"uuid\":\"0123456789abcdef\","
            + "\"uri\":\"/pools/default/buckets/b?bucket_uuid=0123456789abcdef\",\"nodeLocator\":\"vbucket\","
            + "\"bucketType\":\"membase\",\"nodes\":[{\"hostname\":\"127.0.0.1:8091\","
            + "\"ports\":{\"direct\":11210}}],\"nodesExt\":[{\"hostname\":\"127.0.0.1\","
            + "\"services\":{\"mgmt\":8091,\"kv\":11210}}],\"vBucketServerMap\":{\"hashAlgorithm\":\"CRC\","
            + "\"numReplicas\":0,\"serverList\":[\"127.0.0.1:11210\"],\"vBucketMap\":[[0],[0]]}}";

    private record Sample(int cid, long sentNanos, short[] vbids, long[] seqnos) {
    }

    @Test
    public void testResponsesArePairedWithRequestsInOrderPerCid() {
        EmbeddedChannel embedded = new EmbeddedChannel();
        DcpChannel channel = connectedChannel(sessionState(), embedded);
        long before = System.nanoTime();
        channel.requestSeqnos(CID);
        channel.requestSeqnos(OTHER_CID);
        channel.requestSeqnos(CID);
        long after = System.nanoTime();
        drainOutbound(embedded);

        long first = channel.pollSeqnoRequestNanos(CID);
        long second = channel.pollSeqnoRequestNanos(CID);
        Assert.assertTrue("first request's time in range", first >= before && first <= after);
        Assert.assertTrue("the queue is FIFO", second >= first);
        Assert.assertTrue("the other cid has its own queue", channel.pollSeqnoRequestNanos(OTHER_CID) >= before);
        Assert.assertEquals("nothing left to answer", -1, channel.pollSeqnoRequestNanos(CID));
    }

    @Test
    public void testTheListenerSeesEachResponseWithItsSendTime() {
        SessionState sessionState = sessionState();
        List<Sample> samples = new ArrayList<>();
        sessionState.setSeqnoSampleListener(
                (cid, sentNanos, vbids, seqnos) -> samples.add(new Sample(cid, sentNanos, vbids, seqnos)));

        sessionState.handleSeqnoResponse(CID, 1234L, response(0, 17L, 1, -2L));

        Assert.assertEquals(1, samples.size());
        Sample sample = samples.get(0);
        Assert.assertEquals(CID, sample.cid());
        Assert.assertEquals(1234L, sample.sentNanos());
        Assert.assertArrayEquals(new short[] { 0, 1 }, sample.vbids());
        // seqnos are unsigned: the top bit must come through untouched
        Assert.assertArrayEquals(new long[] { 17L, -2L }, sample.seqnos());
        // and the response still does its original job
        Assert.assertEquals(17L, sessionState.getMasterSeqno(CID, (short) 0));
        Assert.assertEquals(-2L, sessionState.getMasterSeqno(CID, (short) 1));
    }

    @Test
    public void testAResponseWithoutASendTimeIsNotASample() {
        SessionState sessionState = sessionState();
        List<Sample> samples = new ArrayList<>();
        sessionState.setSeqnoSampleListener(
                (cid, sentNanos, vbids, seqnos) -> samples.add(new Sample(cid, sentNanos, vbids, seqnos)));
        sessionState.handleSeqnoResponse(CID, -1, response(0, 5L));
        Assert.assertTrue(samples.isEmpty());
        Assert.assertEquals(5L, sessionState.getMasterSeqno(CID, (short) 0));
    }

    @Test
    public void testAFailingListenerDoesNotFailTheResponse() {
        SessionState sessionState = sessionState();
        sessionState.setSeqnoSampleListener((cid, sentNanos, vbids, seqnos) -> {
            throw new IllegalStateException("listener bug");
        });
        sessionState.handleSeqnoResponse(CID, 1L, response(1, 9L));
        Assert.assertEquals(9L, sessionState.getMasterSeqno(CID, (short) 1));
    }

    private static ByteBuf response(Object... vbidSeqnoPairs) {
        ByteBuf buf = Unpooled.buffer();
        for (int i = 0; i < vbidSeqnoPairs.length; i += 2) {
            buf.writeShort(((Number) vbidSeqnoPairs[i]).shortValue());
            buf.writeLong((Long) vbidSeqnoPairs[i + 1]);
        }
        return buf;
    }

    private static void drainOutbound(EmbeddedChannel channel) {
        Object msg;
        while ((msg = channel.readOutbound()) != null) {
            ReferenceCountUtil.release(msg);
        }
    }

    private static SessionState sessionState() {
        CouchbaseBucketConfig config = (CouchbaseBucketConfig) BucketConfigParser.parse(CONFIG,
                StandardMemcachedHashingStrategy.INSTANCE, "127.0.0.1");
        return new SessionState(config);
    }

    private static DcpChannel connectedChannel(SessionState sessionState, EmbeddedChannel channel) {
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 11210);
        ClientEnvironment env = ClientEnvironment.builder().setClusterAt(Collections.singletonList(address)).build();
        DcpChannel dcpChannel = new DcpChannel(address, "127.0.0.1", env, sessionState, NUM_VBUCKETS, true);
        dcpChannel.setChannel(channel);
        dcpChannel.setState(State.CONNECTED);
        return dcpChannel;
    }
}
