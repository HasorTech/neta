/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.HttpRequestAggregator;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(autoCloseArguments = false, name = "routed={0}, oneSlot={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestRejectionDrainTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { false, false }, { false, true }, { true, false }, { true, true } });
    }

    private final boolean routed;
    private final boolean oneSlot;

    public HttpRequestRejectionDrainTest(boolean routed, boolean oneSlot) {
        this.routed = routed;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedRequestDrainsTheCompleteRejectionBeforeClosing() throws Throwable {
        verifyRejection("Content-Length: 100\r\n", 413, "Payload Too Large");
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedExpectationDrainsTheCompleteRejectionBeforeClosing() throws Throwable {
        verifyRejection("Content-Length: 1\r\nExpect: unsupported\r\n", 417, "Expectation Failed");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedTransferCodingRejectsBeforeDispatchOrContinue() throws Throwable {
        for (String coding : new String[] { "gzip", "deflate", "custom; note=\"a,chunked\"" }) {
            for (String expect : new String[] { "Expect: 100-continue\r\n", "" }) {
                verifyRejection("Transfer-Encoding: " + coding + "\r\nTransfer-Encoding: chunked\r\n" + expect, 501, "Not Implemented");
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anAggregatedRequestWithARemainingCodingIsNotPlainServletContent() throws Throwable {
        verifyRejection("Transfer-Encoding: custom; note=\"a,chunked\", chunked\r\n", 501, "Not Implemented", true);
    }

    private void verifyRejection(String headers, int status, String reason) throws Throwable {
        verifyRejection(headers, status, reason, false);
    }

    private void verifyRejection(String headers, int status, String reason, boolean aggregate) throws Throwable {
        NetManager manager = new NetManager();
        BodyGate gate = new BodyGate();
        RejectedRequests callback = new RejectedRequests();
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        CountDownLatch headSent = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        ProtoConfig limits = new ProtoConfig();
        if (this.oneSlot) {
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
        }
        ServerConfig config = ServerConfig.builder().maxContentLength(2).build();
        ProtoInitializer initialize = ctx -> {
            ctx.addLastEncoder("body-gate", limits, gate);
            ctx.addLast("http", limits, new HttpServerDuplex());
            if (aggregate) {
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
            }
            ctx.addLastDecoder("requests", limits, new HttpRequestHandler(false, config, callback));
        };

        if (this.routed) {
            ProtoInitializer child = initialize;
            initialize = ctx -> {
                ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, src, dst) -> "http");
                route.addBranch("http", child);
                ctx.addLast("route", limits, route);
            };
        }
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initialize, VrtSoConfig.asServer());
            channel.onClose(c -> closed.countDown());
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf data) {
                    wire.writeBytes(data.asByteArray());
                    headSent.countDown();
                }
            });

            channel.receiveData(ByteBuf.wrap(("POST /upload HTTP/1.1\r\nHost: localhost\r\n" + headers + "\r\n" + (aggregate ? "1\r\na\r\n0\r\n\r\n" : "")).getBytes(StandardCharsets.US_ASCII)));

            assertTrue(headSent.await(3, TimeUnit.SECONDS), "response head was not sent");
            assertTrue(channel.isClose(), "rejection did not initiate connection closure");
            assertEquals(1, closed.getCount(), "transport closed while the response body was blocked");
            assertEquals(0, callback.dispatched.get());
            assertTrue(wire.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\n"));

            gate.open = true;
            assertTrue(closed.await(3, TimeUnit.SECONDS), "normal close did not drain the response");

            String response = wire.toString(StandardCharsets.US_ASCII);
            int end = response.indexOf("\r\n\r\n");
            String body = "<html><body><h1>" + status + " " + reason + "</h1></body></html>";
            assertTrue(response.startsWith("HTTP/1.1 " + status + " "), response);
            assertTrue(response.substring(0, end).contains("content-length: " + body.length()), response);
            assertEquals(body, response.substring(end + 4));
            assertEquals(0, callback.dispatched.get());
        } finally {
            gate.open = true;
            manager.shutdown();
        }
    }

    private static final class BodyGate implements ProtoHandler<ByteBuf, ByteBuf> {
        private volatile boolean open;
        private          boolean headPassed;

        @Override
        public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            while (src.hasMore() && dst.hasSlot() && (!this.headPassed || this.open)) {
                assertTrue(dst.offerMessage(src.takeMessage()));
                this.headPassed = true;
            }
            return ProtoStatus.Next;
        }
    }

    private static final class RejectedRequests implements RequestDispatchCallback {
        private final AtomicInteger dispatched = new AtomicInteger();

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest request, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            this.dispatched.incrementAndGet();
            body.close();
            headers.release();
            request.release();
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            this.dispatched.incrementAndGet();
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
        }
    }
}
