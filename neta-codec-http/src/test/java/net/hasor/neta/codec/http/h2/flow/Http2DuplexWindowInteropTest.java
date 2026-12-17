/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.TestReceiveEvent;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2FrameStatus;
import net.hasor.neta.codec.http.h2.Http2StreamStatus;
import org.eclipse.jetty.http2.frames.SettingsFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},transport={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DuplexWindowInteropTest extends Http2DuplexFlowTestSupport {
    public Http2DuplexWindowInteropTest(boolean netaServer, String transport, boolean oneSlot) {
        super(netaServer, transport, oneSlot);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedPeerWindowChangesPreserveNegativeCreditAndDoNotChangeTheOtherDirection() throws Exception {
        try (Exchange exchange = new Exchange(8192, 1)) {
            exchange.auditSettings = true;
            int stream = exchange.open(20000);
            byte[] outgoing = payload(20000, stream);
            ByteBuf retained = exchange.netaData(stream, outgoing, true);
            exchange.awaitBytes(stream, 0, 8192);
            for (int window : new int[] { 0, 4096, 12288, 20000 }) {
                int acks = exchange.settingsAcks();
                exchange.settings(List.of(Map.of(SettingsFrame.INITIAL_WINDOW_SIZE, window)));
                exchange.barriers();
                assertEquals(acks + 1, exchange.settingsAcks());
                int expected = Math.max(8192, window);
                exchange.awaitBytes(stream, 0, expected);
                if (expected < outgoing.length) {
                    assertEquals(1, retained.refCnt());
                }
            }
            exchange.awaitComplete(exchange.jetty(stream), outgoing);
            assertTrue(waitUntil(() -> retained.refCnt() == 0, 5000));
            byte[] incoming = payload(20000, -stream);
            CompletableFuture<Void> sent = exchange.jettyData(stream, incoming, true);
            exchange.awaitBytes(stream, 8192, 20000);
            exchange.barriers();
            assertFalse(sent.isDone());
            exchange.neta(stream).resume();
            exchange.jetty(stream).resume();
            sent.get(5, TimeUnit.SECONDS);
            exchange.awaitComplete(exchange.neta(stream), incoming);
            exchange.smallExchange();
            exchange.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerStreamWindowIncreaseDoesNotGrantConnectionCredit() throws Exception {
        try (Exchange exchange = new Exchange(65535, 2)) {
            int first = exchange.open(65535);
            int second = exchange.open(17);
            byte[] firstBody = payload(65535, first);
            byte[] secondBody = payload(17, second);
            exchange.netaData(first, firstBody, true);
            exchange.awaitBytes(first, 0, 65535);
            ByteBuf held = exchange.netaData(second, secondBody, true);
            exchange.barriers();
            exchange.assertBytes(second, 0, 0);
            exchange.settings(List.of(Map.of(SettingsFrame.INITIAL_WINDOW_SIZE, 131070)));
            exchange.barriers();

            exchange.assertBytes(second, 0, 0);
            assertEquals(1, held.refCnt());
            exchange.jetty(first).resume();
            exchange.awaitComplete(exchange.jetty(second), secondBody);
            assertTrue(waitUntil(() -> held.refCnt() == 0, 5000));
            exchange.neta(first).resume();
            exchange.neta(second).resume();
            exchange.jetty(second).resume();
            exchange.jettyData(first, firstBody, true).get(5, TimeUnit.SECONDS);
            exchange.jettyData(second, secondBody, true).get(5, TimeUnit.SECONDS);
            exchange.awaitComplete(exchange.neta(first), firstBody);
            exchange.awaitComplete(exchange.neta(second), secondBody);
            exchange.smallExchange();
            exchange.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simultaneousStreamExhaustionResumesEachDirectionIndependently() throws Exception {
        try (Exchange exchange = new Exchange(8192, 1)) {
            for (int round = 0; round < 2; round++) {
                int stream = exchange.open(131091);
                byte[] toNeta = payload(131091, stream);
                byte[] toJetty = payload(131091, -stream);
                CompletableFuture<Void> sent = exchange.jettyData(stream, toNeta, true);
                ByteBuf outgoing = exchange.netaData(stream, toJetty, true);
                exchange.awaitBytes(stream, 8192, 8192);
                exchange.barriers();

                exchange.assertBytes(stream, 8192, 8192);
                assertFalse(sent.isDone());
                assertEquals(1, outgoing.refCnt());

                // Resume one receiver while the opposite direction remains window-blocked.
                if (round == 0) {
                    exchange.neta(stream).resume();
                    exchange.awaitComplete(exchange.neta(stream), toNeta);
                    sent.get(5, TimeUnit.SECONDS);
                    exchange.barriers();

                    assertEquals(8192, exchange.jetty(stream).size());
                    assertEquals(0, exchange.jetty(stream).ends.get());
                    exchange.jetty(stream).resume();
                } else {
                    exchange.jetty(stream).resume();
                    exchange.awaitComplete(exchange.jetty(stream), toJetty);
                    exchange.barriers();

                    assertEquals(8192, exchange.neta(stream).size());
                    assertEquals(0, exchange.neta(stream).ends.get());
                    assertFalse(sent.isDone());
                    exchange.neta(stream).resume();
                }
                exchange.awaitComplete(exchange.neta(stream), toNeta);
                exchange.awaitComplete(exchange.jetty(stream), toJetty);
                sent.get(5, TimeUnit.SECONDS);
                assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));

                exchange.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionStateIncludesFlowBlockedOutputAndClearsAfterBothHalvesEnd() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 1, topology)) {
                int stream = exchange.open(20000);
                byte[] body = payload(20000, stream);
                exchange.neta(stream).resume();
                exchange.jettyData(stream, body, true).get(5, TimeUnit.SECONDS);
                exchange.awaitComplete(exchange.neta(stream), body);
                ByteBuf retained = exchange.netaData(stream, body, true);
                exchange.awaitBytes(stream, body.length, 8192);
                exchange.barriers();

                assertEquals(1, retained.refCnt());
                assertTrue(activeExchange(exchange.channel));
                exchange.jetty(stream).resume();
                exchange.awaitComplete(exchange.jetty(stream), body);
                exchange.barriers();

                assertTrue(waitUntil(() -> !activeExchange(exchange.channel), 5000));
                assertEquals(0, retained.refCnt());
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }

    private static boolean activeExchange(NetChannel channel) {
        synchronized (channel) {
            Http2Context state = channel.findProtoContext(Http2Context.class);
            assertTrue(state.streams().stream().noneMatch(Http2StreamStatus::isTunnelEstablished));
            Http2FrameStatus frames = state.frameStatus();
            return !state.streams().isEmpty() || !frames.getDecodedMessageStreamIds().isEmpty() || frames.getPendingControls() != 0 || frames.getPendingPrefaceFrames() != 0 || frames.getInboundHeaderBlockStreamId() >= 0 || frames.getOutboundHeaderBlockStreamId() >= 0;
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simultaneousConnectionExhaustionAcrossStreamsRecovers() throws Exception {
        try (Exchange exchange = new Exchange(65535, 2)) {
            int first = exchange.open(49152);
            int second = exchange.open(49152);
            byte[] firstNeta = payload(49152, first);
            byte[] firstJetty = payload(49152, -first);
            byte[] secondNeta = payload(49152, second);
            byte[] secondJetty = payload(49152, -second);
            exchange.jettyData(first, firstNeta, true).get(5, TimeUnit.SECONDS);
            ByteBuf firstOutgoing = exchange.netaData(first, firstJetty, true);
            exchange.awaitBytes(first, 49152, 49152);
            CompletableFuture<Void> sent = exchange.jettyData(second, secondNeta, true);
            ByteBuf secondOutgoing = exchange.netaData(second, secondJetty, true);
            exchange.awaitBytes(second, 16383, 16383);
            exchange.barriers();

            exchange.assertBytes(second, 16383, 16383);
            assertFalse(sent.isDone());

            exchange.neta(first).resume();
            exchange.jetty(first).resume();
            assertTrue(waitUntil(() -> exchange.neta(second).size() > 16383 && exchange.jetty(second).size() > 16383, 5000));
            // A peer may batch credit; consuming the second stream releases any remaining threshold.
            exchange.neta(second).resume();
            exchange.jetty(second).resume();
            exchange.awaitComplete(exchange.neta(second), secondNeta);
            exchange.awaitComplete(exchange.jetty(second), secondJetty);
            sent.get(5, TimeUnit.SECONDS);
            assertTrue(waitUntil(() -> firstOutgoing.refCnt() == 0 && secondOutgoing.refCnt() == 0, 5000));
            exchange.awaitComplete(exchange.neta(first), firstNeta);
            exchange.awaitComplete(exchange.jetty(first), firstJetty);
            exchange.barriers();
            exchange.smallExchange();
            exchange.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedApplicationQueueDoesNotBlockDuplexControlOrCredit() throws Exception {
        try (Exchange exchange = new Exchange(8192, 1)) {
            int stream = exchange.open(65557);
            byte[] toNeta = payload(65557, stream);
            byte[] toJetty = payload(65557, -stream);
            exchange.blockReads = true;
            CompletableFuture<Void> sent = exchange.jettyData(stream, toNeta, true);
            ByteBuf outgoing = exchange.netaData(stream, toJetty, true);
            assertTrue(waitUntil(() -> exchange.wireBytes(stream) == 8192 && exchange.jetty(stream).size() == 8192, 5000));
            assertTrue(waitUntil(() -> exchange.blockedPasses.get() > 0, 5000), "application did not observe blocked content");
            assertEquals(0, exchange.neta(stream).size());
            exchange.barriers();

            assertEquals(8192, exchange.wireBytes(stream));
            assertEquals(8192, exchange.jetty(stream).size());
            assertFalse(sent.isDone());

            exchange.neta(stream).resume();
            exchange.blockReads = false;
            TestReceiveEvent.publish(exchange.applicationContext);
            exchange.awaitComplete(exchange.neta(stream), toNeta);
            sent.get(5, TimeUnit.SECONDS);
            exchange.barriers();
            assertEquals(8192, exchange.jetty(stream).size());
            exchange.jetty(stream).resume();
            exchange.awaitComplete(exchange.jetty(stream), toJetty);
            assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));
            exchange.smallExchange();
            exchange.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyEndStreamCrossesExhaustedWindows() throws Exception {
        try (Exchange exchange = new Exchange(8192, 1)) {
            int stream = exchange.open(8192);
            byte[] toNeta = payload(8192, stream);
            byte[] toJetty = payload(8192, -stream);
            exchange.jettyData(stream, toNeta, false).get(5, TimeUnit.SECONDS);
            ByteBuf outgoing = exchange.netaData(stream, toJetty, false);
            exchange.awaitBytes(stream, 8192, 8192);
            exchange.barriers();

            assertEquals(0, exchange.neta(stream).ends.get());
            assertEquals(0, exchange.jetty(stream).ends.get());
            exchange.jettyData(stream, new byte[0], true).get(5, TimeUnit.SECONDS);
            exchange.netaData(stream, new byte[0], true);
            exchange.awaitComplete(exchange.neta(stream), toNeta);
            exchange.awaitComplete(exchange.jetty(stream), toJetty);
            assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));
            exchange.neta(stream).resume();
            exchange.jetty(stream).resume();
            exchange.smallExchange();
            exchange.healthy();
        }
    }
}
