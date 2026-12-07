/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.DefaultLastHttpContent;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2GoawayEvent;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.frames.SettingsFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},transport={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DuplexOutputOwnershipInteropTest extends Http2DuplexFlowTestSupport {
    public Http2DuplexOutputOwnershipInteropTest(boolean netaServer, String transport, boolean oneSlot) {
        super(netaServer, transport, oneSlot);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void releasedOutputCanCloseConnectionWithoutRepeatingCleanup() throws Exception {
        verifyOutputReleaseCallback(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void returningOutputReleasePreservesExactBodyAndSuccessor() throws Exception {
        verifyOutputReleaseCallback(false);
    }

    private void verifyOutputReleaseCallback(boolean closeFromRelease) throws Exception {
        byte[] bytes = payload(17, 91);
        ByteBuf body = ByteBuf.wrap(bytes);
        AtomicInteger releases = new AtomicInteger();
        DefaultLastHttpContent content = null;

        try {
            try (Exchange exchange = new Exchange(8192, 2)) {
                exchange.smallExchange();
                exchange.barriers();
                int stream = exchange.open(bytes.length);
                exchange.neta(stream).resume();
                exchange.jetty(stream).resume();
                exchange.jettyData(stream, bytes, true).get(5, TimeUnit.SECONDS);
                exchange.awaitComplete(exchange.neta(stream), bytes);
                if (closeFromRelease) {
                    exchange.closing = true;
                    exchange.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, netaServer ? stream : 0, 0, null));
                    exchange.channel.flush().get(5, TimeUnit.SECONDS);
                    assertTrue(waitUntil(() -> exchange.peerGoaways.get() > 0, 5000), exchange.errors.toString());
                    exchange.barriers();
                }
                content = new DefaultLastHttpContent(body.retain()) {
                    @Override
                    public void release() {
                        // Count duplicate cleanup without releasing a caller-owned pin twice.
                        if (releases.incrementAndGet() == 1) {
                            super.release();
                            if (closeFromRelease) {
                                exchange.channel.closeNow();
                            }
                        }
                    }
                };
                content.streamId(stream);
                try {
                    exchange.channel.sendData(content).get(5, TimeUnit.SECONDS);
                } catch (ExecutionException failure) {
                    if (!closeFromRelease || !exchange.channel.isClose()) {
                        throw failure;
                    }
                }
                if (closeFromRelease) {
                    assertTrue(exchange.channel.isClose());
                    assertTrue(waitUntil(exchange.session::isClosed, 5000), "native peer did not observe closure");
                } else {
                    exchange.awaitComplete(exchange.jetty(stream), bytes);
                    exchange.barriers();
                    exchange.smallExchange();
                    exchange.healthy();
                }

                assertEquals(1, releases.get(), "one admitted content object must have one cleanup");
                assertEquals(1, body.refCnt(), "the application pin must survive cleanup");
                assertArrayEquals(bytes, body.asByteArray());
                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            }
        } finally {
            if (content != null && releases.get() == 0) {
                content.release();
            }
            body.release();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void postHandshakeActionPreservesOrReleasesFlowBlockedBodies() throws Exception {
        for (Topology topology : Topology.values()) {
            try (Exchange exchange = new Exchange(8192, 1, topology, Probe.TLS_LIFECYCLE, 4096)) {
                int stream = exchange.open(131091);
                byte[] prefix = payload(8192, stream);
                exchange.jettyData(stream, prefix, false).get(5, TimeUnit.SECONDS);
                byte[] response = payload(131091, -stream);
                ByteBuf outgoing = exchange.netaData(stream, response, true);
                assertTrue(waitUntil(() -> exchange.wireBytes(stream) == 8192 && exchange.jetty(stream).size() == 8192 && !exchange.observedBodies.isEmpty(), 5000), exchange.errors.toString());
                exchange.barriers();
                assertEquals(1, outgoing.refCnt(), "output must still be flow-blocked");
                for (ByteBuf input : exchange.observedBodies)
                    assertEquals(1, input.refCnt());

                if (!StringUtils.equals(transport, "TCP")) {
                    exchange.peerHandshakeAction();
                }
                if (StringUtils.equals(transport, "TLSv1.2")) {
                    assertEquals(1L, exchange.tlsRejection.get(5, TimeUnit.SECONDS).longValue());
                    assertTrue(exchange.peerTransportClosed.await(5, TimeUnit.SECONDS), "peer transport remained open");
                    assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));
                    assertEquals(1, exchange.tlsRestarts.get());
                    assertTrue(exchange.channel.isClose());
                    assertEquals(0, exchange.neta(stream).ends.get(), "unfinished input was reported as complete");
                    assertEquals(0, exchange.jetty(stream).ends.get(), "flow-blocked output was reported as complete");
                    if (topology != Topology.CONNECTION) {
                        assertTrue(waitUntil(() -> exchange.closedPartitions.get(stream).get() == 1, 5000));
                        assertFalse(exchange.partitions.contains(PartitionKey.newKey(stream)));
                        assertTrue(waitUntil(() -> exchange.observedBodies.stream().allMatch(body -> body.refCnt() == 0), 5000));
                    } else {
                        ByteArrayOutputStream retainedInput = new ByteArrayOutputStream();
                        for (ByteBuf input : exchange.observedBodies) {
                            assertEquals(1, input.refCnt(), "close stole application-owned input");
                            retainedInput.writeBytes(input.asByteArray());
                        }
                        assertArrayEquals(prefix, retainedInput.toByteArray());
                        exchange.neta(stream).resume();
                        for (ByteBuf input : exchange.observedBodies)
                            assertEquals(0, input.refCnt());
                    }
                    assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
                } else {
                    // TCP is the no-handshake control; TLS 1.3 must survive an actual KeyUpdate.
                    exchange.barriers();
                    assertFalse(exchange.tlsRejection.isDone());
                    assertEquals(0, exchange.tlsRestarts.get());
                    assertEquals(1, outgoing.refCnt());
                    exchange.neta(stream).resume();
                    exchange.jetty(stream).resume();
                    byte[] request = Arrays.copyOf(prefix, 131091);
                    exchange.jettyData(stream, Arrays.copyOfRange(request, prefix.length, request.length), true).get(5, TimeUnit.SECONDS);
                    exchange.awaitComplete(exchange.neta(stream), request);
                    exchange.awaitComplete(exchange.jetty(stream), response);

                    assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));
                    assertTrue(waitUntil(() -> exchange.observedBodies.stream().allMatch(body -> body.refCnt() == 0), 5000));
                    exchange.smallExchange();
                    exchange.healthy();
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void zeroWindowMultiStreamResetReleasesOnlyCancelledBodies() throws Exception {
        for (Topology topology : Topology.values()) {
            List<ByteBuf> observed = new ArrayList<>();
            try (Exchange exchange = new Exchange(0, 8, topology)) {
                int[] streams = queueObservedBodies(exchange, observed);
                for (int i = 0; i < streams.length; i += 2) {
                    exchange.reset(streams[i], 8);
                }
                for (int i = 0; i < streams.length; i++) {
                    assertEquals(i % 2 == 0 ? 1 : 2, observed.get(i).refCnt(), "stream " + streams[i]);
                    exchange.assertBytes(streams[i], 0, 0);
                    if (i % 2 != 0) {
                        exchange.jetty(streams[i]).resume();
                    }
                }
                exchange.settings(List.of(Map.of(SettingsFrame.INITIAL_WINDOW_SIZE, 65535)));
                for (int i = 1; i < streams.length; i += 2) {
                    exchange.awaitComplete(exchange.jetty(streams[i]), payload(32785, streams[i]));
                    ByteBuf body = observed.get(i);
                    assertTrue(waitUntil(() -> body.refCnt() == 1, 5000), "completed output still retained");
                }
                exchange.barriers();
                exchange.healthy();
            } finally {
                observed.forEach(ByteBuf::release);
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void zeroWindowConnectionCloseReleasesAllObservedBodies() throws Exception {
        closeObservedBodies(false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedBodyReleaseMayCloseConnectionAgain() throws Exception {
        for (Topology topology : Topology.values()) {
            List<ByteBuf> pins = new ArrayList<>();
            List<AtomicInteger> releases = new ArrayList<>();

            try {
                try (Exchange exchange = new Exchange(0, 8, topology)) {
                    int last = 0;
                    for (int index = 0; index < 3; index++) {
                        int stream = exchange.open(17);
                        last = stream;
                        ByteBuf pin = ByteBuf.wrap(payload(17, stream));
                        pins.add(pin);
                        AtomicInteger count = new AtomicInteger();
                        releases.add(count);
                        DefaultLastHttpContent content = new DefaultLastHttpContent(pin.retain()) {
                            @Override
                            public void release() {
                                if (count.incrementAndGet() != 1) {
                                    return;
                                }

                                super.release();
                                exchange.channel.closeNow();
                            }
                        };
                        exchange.send(content.streamId(stream));
                        exchange.assertBytes(stream, 0, 0);
                    }
                    exchange.barriers();
                    for (ByteBuf pin : pins)
                        assertEquals(2, pin.refCnt());
                    for (AtomicInteger count : releases)
                        assertEquals(0, count.get());
                    exchange.closing = true;
                    exchange.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, netaServer ? last : 0, 0, null));
                    exchange.channel.flush().get(5, TimeUnit.SECONDS);
                    assertTrue(waitUntil(() -> exchange.peerGoaways.get() > 0, 5000), "peer did not receive GOAWAY");
                    exchange.barriers();
                    exchange.channel.closeNow();
                }
                for (ByteBuf pin : pins)
                    assertEquals(1, pin.refCnt(), "closed connection retains output");
                for (AtomicInteger count : releases)
                    assertEquals(1, count.get(), "duplicate body cleanup");
            } finally {
                pins.forEach(ByteBuf::release);
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void zeroWindowPeerCloseReleasesAllObservedBodies() throws Exception {
        closeObservedBodies(true);
    }

    private void closeObservedBodies(boolean peerClose) throws Exception {
        for (Topology topology : Topology.values()) {
            List<ByteBuf> observed = new ArrayList<>();
            try {
                try (Exchange exchange = new Exchange(0, 8, topology)) {
                    int[] streams = queueObservedBodies(exchange, observed);
                    exchange.closing = true;
                    if (peerClose) {
                        for (int stream : streams) {
                            exchange.expectedResets.put((long) stream, Http2ErrorCode.CANCEL);
                            exchange.expectedLocalResets.add((long) stream);
                            exchange.expectedPeerCloseResets.put(stream, Http2ErrorCode.CANCEL);
                        }
                        exchange.abortingPeer = true;
                        if (exchange.tls != null) {
                            // Jetty close() can retire the socket before its asynchronous TLS alert write.
                            ((HTTP2Session) exchange.session).getEndPoint().shutdownOutput();
                            assertTrue(waitUntil(() -> exchange.tlsCloseNotifies.get() == 1, 5000), "peer close_notify was not received");
                        }
                        ((HTTP2Session) exchange.session).getEndPoint().close();
                        assertTrue(waitUntil(exchange.channel::isInputClosed, 5000), "peer EOF did not end input");
                        for (ByteBuf body : observed) {
                            assertTrue(waitUntil(() -> body.refCnt() == 1, 5000), "peer EOF did not release blocked output");
                        }

                        // The writer releases the body before publishing its reset event.
                        assertTrue(waitUntil(() -> exchange.receivedResets.size() == streams.length, 5000), () -> "missing reset events after peer EOF: " + exchange.expectedResets);
                        assertTrue(exchange.expectedResets.isEmpty());
                        assertTrue(exchange.expectedLocalResets.isEmpty());
                    } else {
                        int last = netaServer ? streams[streams.length - 1] : 0;
                        exchange.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, last, 0, null));
                        exchange.channel.flush().get(5, TimeUnit.SECONDS);
                        assertTrue(waitUntil(() -> exchange.peerGoaways.get() > 0, 5000), "peer did not receive GOAWAY");
                        exchange.barriers();
                        for (ByteBuf body : observed)
                            assertEquals(2, body.refCnt(), "GOAWAY prematurely released an accepted stream");
                        exchange.channel.closeNow();
                    }
                }
                for (ByteBuf body : observed) {
                    assertEquals(1, body.refCnt(), "closed connection still retains output");
                }
            } finally {
                observed.forEach(ByteBuf::release);
            }
        }
    }
}
