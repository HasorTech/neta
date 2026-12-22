/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.routing;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoReadTimeoutException;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpRouteDecoderTest extends AbstractHttpTest {
    private static final String H2_PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    @Test
    public void everyByteFragmentFreesTheInputSlotAndSelectsTheSameRoute() throws Throwable {
        String[] requests = { "GET /old\r\n", "GET /old\n", "GET / HTTP/1.1\r\nHost: a\r\n\r\n", "GET / HTTP/01.01\nHost: a\n\n", "GET / HTTP/1.1\r\nHost: a\n\r\n", H2_PREFACE, "PRI / HTTP/1.1\r\nHost: a\r\n\r\n", "PRI * HTTP/2.0\r\n\r\nSX", "get ", "\r\nGE", "GET / HTTP/1.1\nUpgrade: h2c\nConnection: Upgrade, HTTP2-Settings\nHTTP2-Settings: \n\n" };
        autoCloseNeta(manager -> {
            for (String wire : requests) {
                for (boolean direct : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager, 8192, 8192)) {
                        for (int i = 0; i < wire.length(); i++) {
                            ByteBuf empty = bytes("", direct);
                            assertTrue(h.src.offerMessage(empty));
                            h.run();
                            assertFalse(h.src.hasMore());

                            ByteBuf input = bytes(wire.substring(i, i + 1), direct);
                            assertTrue(h.src.offerMessage(input));
                            h.run();
                            assertFalse(h.src.hasMore(), "offset=" + i);
                            if (i + 1 < wire.length()) {
                                assertEquals(0, input.refCnt());
                                assertFalse(h.dst.hasMore());
                            }
                        }

                        assertEquals(1, h.dst.queueSize());
                        ByteBuf output = h.dst.peekMessage();
                        assertEquals(wire, text(output));

                        String branch = new HttpAggregatorRoute().route(h.context, h.dst, h.src);
                        assertEquals(StringUtils.equals(wire, H2_PREFACE) ? HttpRouteKey.BRANCH_H2 : wire.contains("h2c") ? HttpRouteKey.BRANCH_H2C : HttpRouteKey.BRANCH_H1, branch);
                        assertEquals(ProtoStatus.Next, eofDriver.process(h.decoder, h.context, h.src, h.dst));
                        assertTrue(eofDriver.isComplete(h.decoder));
                    }
                }
            }
        });
    }

    @Test
    public void completePacketAndLaterTrafficAreTransferredWithoutCopies() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, 14, 11)) {
                String head = "GET / HTTP/1.1\r\nHost: a\r\n\r\n";
                ByteBuf first = bytes(head + "x".repeat(100000), true);
                assertTrue(h.src.offerMessage(first));
                h.run();

                assertSame(first, h.dst.takeMessage());
                assertEquals(head + "x".repeat(100000), text(first));
                first.release();

                ByteBuf next = bytes("not an HTTP prefix", false);
                assertTrue(h.src.offerMessage(next));
                h.run();
                assertSame(next, h.dst.takeMessage());
                next.release();
            }
        });
    }

    @Test
    public void blockedOutputPreservesInputAndFragmentedBodyOrder() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, 64, 64)) {
                ByteBuf blocker = bytes("occupied", false);
                ByteBuf first = bytes("GET / HTTP/1.1\r\nHost:", false);
                assertTrue(h.dst.offerMessage(blocker));
                assertTrue(h.src.offerMessage(first));
                h.run();

                assertSame(first, h.src.peekMessage());
                assertEquals("GET / HTTP/1.1\r\nHost:", text(first));
                h.dst.skipMessage(1);
                h.run();
                assertEquals(0, first.refCnt());
                ByteBuf last = bytes(" a\r\n\r\nbody", true);
                assertTrue(h.src.offerMessage(last));
                h.run();

                assertEquals("GET / HTTP/1.1\r\nHost: a\r\n\r\n", text(h.dst.peekMessage()));
                assertSame(last, h.src.peekMessage());
                assertEquals("body", text(last));
                assertEquals(ProtoStatus.Next, eofDriver.process(h.decoder, h.context, h.src, h.dst));
                assertFalse(eofDriver.isComplete(h.decoder));
                h.dst.skipMessage(1);

                assertEquals(ProtoStatus.Next, eofDriver.process(h.decoder, h.context, h.src, h.dst));
                assertTrue(eofDriver.isComplete(h.decoder));
                assertSame(last, h.dst.peekMessage());
                assertEquals("body", text(last));
            }
        });
    }

    @Test
    public void limitsApplyToBothCompleteAndFragmentedPrefixes() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean fragmented : new boolean[] { false, true }) {
                for (String wire : new String[] { "GET / HTTP/1.1\r\nHost: a\r\n\r\n", "GET / HTTP/1.1\nHost: a\n\n", "PRI / HTTP/1.1\r\nHost: a\r\n\r\n" }) {
                    try (Harness h = new Harness(manager, 14, wire.contains("\r") ? 11 : 9)) {
                        feed(h, wire, fragmented);
                        assertEquals(wire, text(h.dst.peekMessage()));
                    }
                    try (Harness h = new Harness(manager, 13, 100)) {
                        assertThrows(HttpInitialLineTooLongException.class, () -> feed(h, wire, fragmented));
                        assertFalse(h.dst.hasMore());
                    }
                    try (Harness h = new Harness(manager, 14, wire.contains("\r") ? 10 : 8)) {
                        assertThrows(HttpHeaderTooLargeException.class, () -> feed(h, wire, fragmented));
                        assertFalse(h.dst.hasMore());
                    }
                }
                try (Harness h = new Harness(manager, 1, 1)) {
                    feed(h, H2_PREFACE, fragmented);
                    assertEquals(H2_PREFACE, text(h.dst.peekMessage()));
                }
            }
        });
    }

    @Test
    public void incompleteInputFailsAtEveryEofAndCloseIsIdempotent() throws Throwable {
        autoCloseNeta(manager -> {
            for (String wire : new String[] { "GET /old\r\n", "GET / HTTP/1.1\r\nHost: a\r\n\r\n", H2_PREFACE }) {
                for (int i = 1; i < wire.length(); i++) {
                    try (Harness h = new Harness(manager, 64, 64)) {
                        feed(h, wire.substring(0, i), false);
                        assertThrows(HttpProtocolException.class, () -> eofDriver.process(h.decoder, h.context, h.src, h.dst));
                        assertFalse(h.dst.hasMore());
                        h.decoder.onClose(h.context);
                        h.decoder.onClose(h.context);
                    }
                }
            }
            try (Harness h = new Harness(manager, 64, 64)) {
                assertEquals(ProtoStatus.Next, eofDriver.process(h.decoder, h.context, h.src, h.dst));
                assertTrue(eofDriver.isComplete(h.decoder));
            }
        });
    }

    @Test
    public void readIdleKeepsPrefixButTerminalErrorDiscardsIt() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, 64, 64)) {
                feed(h, "G", false);
                h.decoder.onError(h.context, new SoReadTimeoutException("idle"), null);
                feed(h, "ET /old\r\n", false);
                assertEquals("GET /old\r\n", text(h.dst.peekMessage()));
            }
            try (Harness h = new Harness(manager, 64, 64)) {
                feed(h, "G", false);
                h.decoder.onError(h.context, new HttpProtocolException("terminal"), null);
                feed(h, "ET /old\r\n", false);

                assertFalse(h.dst.hasMore());
                assertFalse(h.src.hasMore());
            }
        });
    }

    @Test
    public void completedShortMalformedHeadsDoNotOccupyTheRoutingSlot() throws Throwable {
        autoCloseNeta(manager -> {
            for (String wire : new String[] { "A\n\n", "\n\n" }) {
                for (boolean fragmented : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager, 64, 64)) {
                        feed(h, wire, fragmented);
                        assertEquals(wire, text(h.dst.peekMessage()));
                        assertEquals(HttpRouteKey.BRANCH_H1, new HttpAggregatorRoute().route(h.context, h.dst, h.src));
                    }
                }
            }
        });
    }

    @Test
    public void fragmentedProbeErrorsProduceOneResponseAndReleaseInput() throws Throwable {
        autoCloseNeta(manager -> {
            String[][] cases = { { "GET /too", "-long HTTP/1.1\r\nHost: a\r\n\r\n", "414" }, { "GET /\r", "", "400" }, { "GET / HTTP/1.1\r\nX:", " aaaaaaaa\r\n\r\n", "431" } };
            for (String[] values : cases) {
                HttpRouteDecoder decoder = new HttpRouteDecoder(StringUtils.equals(values[2], "414") ? 8 : 64, 8);
                VirtualPipe pipe = openVirtualPipe(manager, stack -> stack.addLastDecoder("probe", decoder), VrtSoConfig.asServer());
                ByteBuf first = bytes(values[0], true);
                ByteBuf second = bytes(values[1], false);
                List<Object> response = null;

                try {
                    assertTrue(receiveAndIntBound(pipe, first).isEmpty());
                    assertTrue(pipe.channelOutbound().isEmpty());
                    assertTrue(receiveAndIntBound(pipe, second).isEmpty());
                    if (StringUtils.isEmpty(values[1])) {
                        pipe.channel().notifyInputClosed();
                    }
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 5000));
                    // Close admission precedes completion of queued transport delivery.
                    pipe.channel().close().get(5, TimeUnit.SECONDS);
                    response = drainQueue(pipe.channelOutbound());
                    StringBuilder wire = new StringBuilder();
                    for (Object part : response)
                        wire.append(text((ByteBuf) part));

                    assertTrue(wire.toString().startsWith("HTTP/1.1 " + values[2] + " "), "expected " + values[2] + ", received: " + wire);
                    assertEquals(1, wire.toString().split("HTTP/1.1 ", -1).length - 1);
                    assertTrue(wire.toString().contains("\r\nContent-Length: 0\r\n"));
                    assertTrue(wire.toString().contains("\r\nDate: "));
                    assertTrue(wire.toString().endsWith("\r\n\r\n"));
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(response);
                    pipe.channel().closeNow();

                    assertEquals(0, first.refCnt());
                    assertEquals(0, second.refCnt());
                }
            }
        });
    }

    @Test
    public void fragmentedProbeCloseStartsBeforeErrorResponseDeliveryFinishes() throws Throwable {
        autoCloseNeta(manager -> {
            CountDownLatch delivering = new CountDownLatch(1);
            CountDownLatch allowDelivery = new CountDownLatch(1);
            VirtualPipe pipe = openVirtualPipe(manager, stack -> {
                stack.addLastDecoder("probe", new HttpRouteDecoder(64, 8));
            }, VrtSoConfig.asServer());
            pipe.interceptWrite(payload -> payload.isOutbound() && payload.getData() instanceof ByteBuf, payload -> {
                delivering.countDown();
                try {
                    assertTrue(allowDelivery.await(5, TimeUnit.SECONDS), "release held response");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            });
            ExecutorService sender = Executors.newSingleThreadExecutor();
            ByteBuf input = bytes("GET /\r", true);
            List<Object> response = null;

            try {
                assertTrue(receiveAndIntBound(pipe, input).isEmpty());
                java.util.concurrent.Future<?> eof = sender.submit(() -> {
                    try {
                        pipe.channel().notifyInputClosed();
                    } catch (Throwable failure) {
                        throw new AssertionError(failure);
                    }
                });
                assertTrue(delivering.await(5, TimeUnit.SECONDS), "response entered transport delivery");
                assertTrue(pipe.channel().isClose(), "protocol initiated close before delivery completed");
                assertTrue(pipe.channelOutbound().isEmpty(), "observer has not received held response");
                allowDelivery.countDown();
                eof.get(5, TimeUnit.SECONDS);
                pipe.channel().close().get(5, TimeUnit.SECONDS);
                response = drainQueue(pipe.channelOutbound());

                assertEquals(1, response.size());
                assertTrue(text((ByteBuf) response.get(0)).startsWith("HTTP/1.1 400 "));
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                allowDelivery.countDown();
                sender.shutdownNow();
                assertTrue(sender.awaitTermination(5, TimeUnit.SECONDS), "EOF worker stopped");
                pipe.channel().closeNow();
                free(response);
                free(drainQueue(pipe.channelOutbound()));
                assertEquals(0, input.refCnt());
            }
        });
    }

    @Test
    public void invalidLimitsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new HttpRouteDecoder(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new HttpRouteDecoder(1, 0));
        assertThrows(IllegalArgumentException.class, () -> new HttpRouteDecoder(-1, 1));
    }

    private static void feed(Harness h, String wire, boolean fragmented) throws Throwable {
        for (int i = 0; i < wire.length(); ) {
            int end = fragmented ? i + 1 : wire.length();
            assertTrue(h.src.offerMessage(bytes(wire.substring(i, end), fragmented)));
            h.run();
            i = end;
        }
    }

    private static String text(ByteBuf buffer) {
        return buffer.getString(0, buffer.readableBytes(), StandardCharsets.US_ASCII);
    }

    private static ByteBuf bytes(String value, boolean direct) {
        byte[] data = value.getBytes(StandardCharsets.US_ASCII);
        if (!direct) {
            return ByteBuf.wrap(data);
        }

        ByteBuffer nio = ByteBuffer.allocateDirect(data.length);
        nio.put(data).flip();
        return ByteBuf.wrap(nio.asReadOnlyBuffer());
    }

    private class Harness implements AutoCloseable {
        private final ProtoQueue<ByteBuf> src = new ProtoQueue<>(1);
        private final ProtoQueue<ByteBuf> dst = new ProtoQueue<>(1);
        private final HttpRouteDecoder    decoder;
        private final VirtualPipe         pipe;
        private       ProtoContext        context;

        private Harness(NetManager manager, int lineLimit, int headerLimit) throws Throwable {
            decoder = new HttpRouteDecoder(lineLimit, headerLimit) {
                @Override
                public void onInit(String name, int size, ProtoContext ctx) {
                    context = ctx;
                }
            };
            pipe = openVirtualPipe(manager, stack -> stack.addLastDecoder("probe", decoder), VrtSoConfig.asServer());
            assertNotNull(context);
        }

        private void run() throws Throwable {
            decoder.onMessage(context, src, dst);
        }

        @Override
        public void close() {
            pipe.channel().closeNow();
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }
}
