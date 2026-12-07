/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.HttpProtocolStateException;
import net.hasor.neta.codec.http.TestReceiveEvent;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.frames.GoAwayFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponsePartitionInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2ResponsePartitionInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeImplicitResponseSurvivesDelayedPartitionAdmissionAndNoErrorReset() throws Exception {
        this.completeResponseSurvivesDelayedAdmission(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeAggregatedResponseSurvivesDelayedPartitionAdmissionAndNoErrorReset() throws Exception {
        this.completeResponseSurvivesDelayedAdmission(true);
    }

    private void completeResponseSurvivesDelayedAdmission(boolean aggregateBeforePartition) throws Exception {
        for (boolean streamLocal : new boolean[] { false, true }) {
            for (boolean reset : new boolean[] { false, true }) {
                try (Peer peer = new Peer(aggregateBeforePartition, streamLocal)) {
                    int stream = peer.open(true, !reset);
                    peer.blocked = true;
                    HttpField marker = new HttpField("x-control", "retained");
                    HttpFields fields = new HttpFields();
                    fields.put(HttpHeader.CONTENT_LENGTH, "4");
                    fields.add(marker);
                    peer.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
                    peer.data(stream, "body", true);
                    peer.barrier();

                    assertTrue(peer.blockedPasses.get() > 0);
                    assertFalse(peer.partitions.contains(PartitionKey.newKey(stream)));
                    assertFalse(peer.created.containsKey(stream));
                    if (reset) {
                        peer.remoteResets.add((long) stream);
                        CompletableFuture<Void> sent = new CompletableFuture<>();
                        peer.session.getStream(stream).reset(new ResetFrame(stream, 0), peer.callback(sent));
                        sent.get(5, TimeUnit.SECONDS);

                        assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) stream), 5000), peer.errors.toString());
                        assertEquals(Long.valueOf(0), peer.netaResets.get((long) stream));
                        peer.barrier();
                    }
                    peer.blocked = false;
                    TestReceiveEvent.publish(peer.headerContext);

                    assertEquals("retained", peer.awaitResponse(stream, "body").headers.get(marker.getName()));
                    peer.assertPartitionClosed(stream);
                    peer.control(marker);
                    peer.healthy();
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void acceptedQueuedResponseSurvivesNativeGoawayAndNoErrorReset() throws Exception {
        for (boolean aggregateBeforePartition : new boolean[] { false, true }) {
            for (boolean streamLocal : new boolean[] { false, true }) {
                try (Peer peer = new Peer(aggregateBeforePartition, streamLocal)) {
                    int accepted = peer.open(true, false);
                    int excluded = peer.open(false, true);
                    peer.blocked = true;
                    peer.response(accepted, 4, false);
                    peer.data(accepted, "body", true);
                    peer.barrier();

                    assertTrue(peer.blockedPasses.get() > 0);
                    assertFalse(peer.created.containsKey(accepted));
                    assertFalse(peer.received.containsKey(accepted));
                    peer.incompleteRemoteResets.put((long) excluded, Http2ErrorCode.REFUSED_STREAM);
                    peer.remoteResets.add((long) accepted);
                    peer.closing = true;
                    CompletableFuture<Void> goaway = new CompletableFuture<>();
                    assertTrue(((HTTP2Session) peer.session).goAway(new GoAwayFrame(accepted, 0, new byte[0]), peer.callback(goaway)));
                    goaway.get(5, TimeUnit.SECONDS);

                    assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) excluded), 5000), peer.errors.toString());
                    peer.assertPartitionClosed(excluded);
                    assertEquals(Long.valueOf(accepted), peer.childGoaways.get(excluded));
                    CompletableFuture<Void> retired = new CompletableFuture<>();
                    peer.session.getStream(excluded).reset(new ResetFrame(excluded, (int) Http2ErrorCode.CANCEL), peer.callback(retired));
                    retired.get(5, TimeUnit.SECONDS);
                    CompletableFuture<Void> stopped = new CompletableFuture<>();
                    peer.session.getStream(accepted).reset(new ResetFrame(accepted, 0), peer.callback(stopped));
                    stopped.get(5, TimeUnit.SECONDS);

                    assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) accepted), 5000), peer.errors.toString());
                    assertFalse(peer.childGoaways.containsKey(accepted), "GOAWAY may not notify an accepted stream");
                    assertFalse(peer.received.containsKey(accepted));
                    peer.blocked = false;
                    TestReceiveEvent.publish(peer.headerContext);
                    peer.awaitResponse(accepted, "body");
                    peer.assertPartitionClosed(accepted);
                    peer.channel.close().get(5, TimeUnit.SECONDS);

                    assertTrue(peer.peerClosed.await(5, TimeUnit.SECONDS), peer.errors.toString());
                    assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                    assertEquals(2, peer.netaResets.size());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void canceledQueuedResponsesDoNotRecreatePartitionsOrPoisonAggregation() throws Exception {
        for (boolean aggregateBeforePartition : new boolean[] { false, true }) {
            for (boolean streamLocal : new boolean[] { false, true }) {
                for (boolean goaway : new boolean[] { false, true }) {
                    try (Peer peer = new Peer(aggregateBeforePartition, streamLocal)) {
                        int sibling = peer.open(false, true);
                        int canceled = peer.open(true, false);
                        peer.blocked = true;
                        peer.response(canceled, 4, false);
                        peer.data(canceled, "bo", false);
                        peer.barrier();

                        assertFalse(peer.created.containsKey(canceled));
                        assertFalse(peer.received.containsKey(canceled));
                        long code = goaway ? Http2ErrorCode.REFUSED_STREAM : Http2ErrorCode.CANCEL;
                        peer.incompleteRemoteResets.put((long) canceled, code);
                        CompletableFuture<Void> stopped = new CompletableFuture<>();
                        if (goaway) {
                            peer.closing = true;
                            assertTrue(((HTTP2Session) peer.session).goAway(new GoAwayFrame(sibling, 0, new byte[0]), peer.callback(stopped)));
                        } else {
                            peer.session.getStream(canceled).reset(new ResetFrame(canceled, (int) code), peer.callback(stopped));
                        }
                        stopped.get(5, TimeUnit.SECONDS);
                        assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) canceled), 5000), peer.errors.toString());
                        if (goaway) {
                            CompletableFuture<Void> retired = new CompletableFuture<>();
                            peer.session.getStream(canceled).reset(new ResetFrame(canceled, (int) Http2ErrorCode.CANCEL), peer.callback(retired));
                            retired.get(5, TimeUnit.SECONDS);
                        }
                        peer.blocked = false;
                        TestReceiveEvent.publish(peer.headerContext);
                        HttpField marker = new HttpField("x-after-cancel", "retained");
                        HttpFields fields = new HttpFields();
                        fields.add(marker);
                        fields.put("content-length", "4");
                        peer.headers(sibling, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
                        peer.data(sibling, "good", true);
                        peer.awaitResponse(sibling, "good");

                        peer.assertPartitionClosed(sibling);
                        assertFalse(peer.created.containsKey(canceled), "canceled response recreated a partition");
                        assertFalse(peer.received.containsKey(canceled));
                        assertFalse(peer.rejected.containsKey(canceled));
                        if (goaway) {
                            peer.channel.close().get(5, TimeUnit.SECONDS);
                            assertTrue(peer.peerClosed.await(5, TimeUnit.SECONDS), peer.errors.toString());
                            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                        } else {
                            peer.control(marker);
                            peer.healthy();
                        }
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedChildInputSurvivesCompletionAndNoErrorReset() throws Exception {
        for (boolean streamLocal : new boolean[] { false, true }) {
            for (boolean goaway : new boolean[] { false, true }) {
                try (Peer peer = new Peer(false, streamLocal, true)) {
                    int stream = peer.open(false, false);
                    peer.response(stream, 4, false);
                    peer.barrier();
                    peer.leafBlocked = true;
                    peer.data(stream, "ab", false);
                    peer.data(stream, "cd", true);
                    peer.barrier();

                    assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                    assertFalse(peer.received.containsKey(stream));
                    if (goaway) {
                        peer.closing = true;
                        CompletableFuture<Void> sent = new CompletableFuture<>();
                        assertTrue(((HTTP2Session) peer.session).goAway(new GoAwayFrame(stream, 0, new byte[0]), peer.callback(sent)));
                        sent.get(5, TimeUnit.SECONDS);
                    }
                    peer.remoteResets.add((long) stream);
                    CompletableFuture<Void> stopped = new CompletableFuture<>();
                    peer.session.getStream(stream).reset(new ResetFrame(stream, 0), peer.callback(stopped));
                    stopped.get(5, TimeUnit.SECONDS);

                    assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) stream), 5000), peer.errors.toString());
                    assertTrue(peer.partitions.contains(PartitionKey.newKey(stream)));
                    peer.leafBlocked = false;
                    TestReceiveEvent.publish(peer.leafContext);
                    peer.awaitResponse(stream, "abcd");
                    peer.assertPartitionClosed(stream);
                    if (goaway) {
                        peer.channel.close().get(5, TimeUnit.SECONDS);
                        assertTrue(peer.peerClosed.await(5, TimeUnit.SECONDS), peer.errors.toString());
                        assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                    } else {
                        peer.barrier();
                        peer.healthy();
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionWideAggregatorReportsInterleavedStartsInsteadOfMergingThem() throws Exception {
        try (Peer peer = new Peer(true, false)) {
            peer.expectAggregationFailure = true;
            try {
                int first = peer.open(false, true);
                int second = peer.open(false, true);
                peer.response(first, 4, false);
                peer.data(first, "ab", false);
                peer.barrier();
                peer.response(second, 4, false);
                HttpProtocolStateException failure = peer.aggregationFailure.get(5, TimeUnit.SECONDS);
                assertEquals("new HTTP message before the previous message ended; multiplexed streams require separate aggregators", failure.getMessage());
                assertTrue(peer.received.isEmpty());
                assertTrue(peer.rejected.isEmpty());
                assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            } finally {
                peer.closing = true;
                peer.expectAbruptPeerClose = true;
                peer.channel.closeNow();
                assertTrue(peer.abruptPeerClose.await(5, TimeUnit.SECONDS), "native peer did not observe forced closure");
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void interleavedResponsesKeepTheirBodiesWhenASiblingIsCanceled() throws Exception {
        for (boolean streamLocal : new boolean[] { false, true }) {
            try (Peer peer = new Peer(false, streamLocal)) {
                int first = peer.open(false, true);
                int canceled = peer.open(false, true);
                int last = peer.open(false, true);
                peer.response(first, 4, false);
                peer.data(first, "ab", false);
                peer.response(canceled, 4, false);
                peer.data(canceled, "XX", false);
                peer.response(last, 4, false);
                peer.data(last, "12", false);
                peer.barrier();
                assertTrue(peer.received.isEmpty());
                peer.incompleteRemoteResets.put((long) canceled, Http2ErrorCode.CANCEL);
                CompletableFuture<Void> stopped = new CompletableFuture<>();
                peer.session.getStream(canceled).reset(new ResetFrame(canceled, (int) Http2ErrorCode.CANCEL), peer.callback(stopped));
                stopped.get(5, TimeUnit.SECONDS);
                peer.barrier();
                peer.assertPartitionClosed(canceled);
                peer.data(last, "34", true);
                peer.awaitResponse(last, "1234");
                assertFalse(peer.received.containsKey(first));
                peer.data(first, "cd", true);
                peer.awaitResponse(first, "abcd");

                peer.assertPartitionClosed(first);
                peer.assertPartitionClosed(last);
                assertFalse(peer.received.containsKey(canceled));
                assertFalse(peer.rejected.containsKey(canceled));

                peer.healthy();
            }
        }
    }
}
