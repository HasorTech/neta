/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0},oneSlot={1},separate={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1DecodedModeResetTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (boolean request : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean separate : new boolean[] { false, true })
                    values.add(new Object[] { request, oneSlot, separate });
            }
        }

        return values;
    }

    private final boolean request;
    private final boolean oneSlot;
    private final boolean separate;

    public Http1DecodedModeResetTest(boolean request, boolean oneSlot, boolean separate) {
        this.request = request;
        this.oneSlot = oneSlot;
        this.separate = separate;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void abandonedStartHeadersAndContentCannotReenterAggregation() throws Throwable {
        checkAbandoned(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void switchingBackToHttpDoesNotReviveAbandonedParts() throws Throwable {
        checkAbandoned(false);
    }

    private void checkAbandoned(boolean transparent) throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                for (int stage = 0; stage <= 2; stage++) {
                    try (Harness h = new Harness(manager, oneSlot ? 1 : 16)) {
                        h.passBeforeBlock = stage;
                        ByteBuf old = ascii(start() + (stage > 0 ? headers(6) : "") + (stage > 1 ? "old" : ""));
                        h.receive(old);
                        h.reset(true, outbound);
                        h.reset(transparent, outbound);
                        h.unblock();
                        if (!transparent) {
                            h.prepareResponse();
                        }
                        ByteBuf fresh = ascii(transparent ? "opaque" : start() + headers(3) + "new");
                        h.pipe.channel().receiveData(fresh);
                        HttpObject result = h.take();
                        try {
                            if (transparent) {
                                assertInstanceOf(HttpByteBuf.class, result);
                                assertEquals(7, result.streamId());
                                assertEquals("opaque", ((HttpByteBuf) result).content().getString(0, 6, StandardCharsets.US_ASCII));
                            } else {
                                assertFull(result, "new");
                            }
                        } finally {
                            result.release();
                        }

                        assertEquals(0, old.refCnt());
                        assertEquals(0, fresh.refCnt());
                        h.assertClean();
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedMessageWithQueuedTerminalSurvivesResetAndClose() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, oneSlot ? 1 : 16)) {
                    h.passBeforeBlock = 2;
                    ByteBuf old = ascii(start() + headers(3) + "old");
                    h.receive(old);
                    h.reset(true, outbound);
                    h.reset(true, outbound);
                    h.unblock();
                    HttpObject complete = h.take();
                    try {
                        assertFull(complete, "old");

                        h.pipe.channel().receiveData(ascii("opaque"));
                        HttpObject raw = h.take();
                        try {
                            assertInstanceOf(HttpByteBuf.class, raw);
                        } finally {
                            raw.release();
                        }

                        h.reset(false, outbound);
                        h.pipe.channel().closeNow();

                        assertFull(complete, "old");
                        h.assertClean();
                    } finally {
                        complete.release();
                    }

                    assertEquals(0, old.refCnt());
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedQueuedMessageBeforeAbandonedStartIsPreserved() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, 16)) {
                    h.prepareResponse();
                    ByteBuf input = ascii(start() + headers(3) + "old" + start());
                    h.receive(input);
                    assertEquals(0, input.readableBytes());

                    h.reset(true, outbound);
                    h.unblock();
                    HttpObject complete = h.take();
                    try {
                        assertFull(complete, "old");
                    } finally {
                        complete.release();
                    }

                    h.pipe.channel().receiveData(ascii("opaque"));
                    HttpObject raw = h.take();
                    try {
                        assertInstanceOf(HttpByteBuf.class, raw);
                    } finally {
                        raw.release();
                    }

                    assertEquals(0, input.refCnt());
                    h.assertClean();
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetDoesNotDiscardUnparsedWireBytes() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, 1)) {
                    String unparsed = "X-Unparsed: wire\r\n";
                    ByteBuf input = ascii(start() + unparsed);
                    h.receive(input);
                    assertEquals(unparsed.length(), input.readableBytes());

                    h.reset(true, outbound);
                    h.unblock();
                    HttpObject result = h.take();
                    try {
                        assertInstanceOf(HttpByteBuf.class, result);
                        assertEquals(unparsed, ((HttpByteBuf) result).content().getString(0, unparsed.length(), StandardCharsets.US_ASCII));
                    } finally {
                        result.release();
                    }

                    assertEquals(0, input.refCnt());
                    h.assertClean();
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseReleasesAbandonedQueuedContent() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, oneSlot ? 1 : 16)) {
                h.passBeforeBlock = 2;
                ByteBuf old = ascii(start() + headers(6) + "old");
                h.receive(old);
                h.reset(true, true);
                h.pipe.channel().closeNow();

                assertEquals(0, old.refCnt());
                h.assertClean();
            }
        });
    }

    private String start() {
        return request ? "POST /old HTTP/1.1\r\n" : "HTTP/1.1 200 OK\r\n";
    }

    private String headers(int length) {
        return "Host: example.test\r\nContent-Length: " + length + "\r\n\r\n";
    }

    private void assertFull(HttpObject object, String expected) {
        assertFalse(object.isBad());
        ByteBuf content;
        if (request) {
            assertInstanceOf(FullHttpRequest.class, object);
            assertEquals("/old", ((FullHttpRequest) object).uri());
            content = ((FullHttpRequest) object).content();
        } else {
            assertInstanceOf(FullHttpResponse.class, object);
            assertEquals(200, ((FullHttpResponse) object).status().code());
            content = ((FullHttpResponse) object).content();
        }
        assertEquals(expected, content.getString(0, content.readableBytes(), StandardCharsets.US_ASCII));
    }

    private final class Harness implements AutoCloseable {
        final VirtualPipe pipe;
        ProtoContext context;
        int          passBeforeBlock;
        boolean      blocked = true;
        boolean      observed;

        private Harness(NetManager manager, int gateSlots) throws Throwable {
            pipe = openVirtualPipe(manager, stack -> {
                ProtoConfig limits = new ProtoConfig();
                limits.setRcvSlotSize(oneSlot ? 1 : 16);
                limits.setSndSlotSize(oneSlot ? 1 : 16);
                if (separate) {
                    if (request) {
                        stack.addLastEncoder("encode", limits, new HttpResponseEncoder());
                        stack.addLastDecoder("decode", limits, new HttpRequestDecoder());
                    } else {
                        stack.addLastEncoder("encode", limits, new HttpRequestEncoder());
                        stack.addLastDecoder("decode", limits, new HttpResponseDecoder());
                    }
                } else if (request) {
                    stack.addLast("http", limits, new HttpServerDuplex());
                } else {
                    stack.addLast("http", limits, new HttpClientDuplex());
                }
                ProtoConfig gate = new ProtoConfig();
                gate.setRcvSlotSize(gateSlots);
                stack.addLastDecoder("gate", gate, (ProtoHandler<HttpObject, HttpObject>) (ctx, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        if (blocked && passBeforeBlock == 0) {
                            observed = true;
                            break;
                        }

                        if (blocked) {
                            passBeforeBlock--;
                        }
                        assertTrue(dst.offerMessage(src.takeMessage()));
                    }
                    return ProtoStatus.Next;
                });
                if (request) {
                    stack.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                } else {
                    stack.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                }
                stack.addLastDecoder("capture", limits, new ProtoHandler<HttpObject, HttpObject>() {
                    @Override
                    public void onInit(String name, int size, ProtoContext ctx) {
                        context = ctx;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        while (src.hasMore() && dst.hasSlot())
                            assertTrue(dst.offerMessage(src.takeMessage()));
                        return ProtoStatus.Next;
                    }
                });
            }, request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            prepareResponse();
        }

        private void prepareResponse() throws Throwable {
            if (!request) {
                FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/old", ByteBuf.EMPTY);
                next.addHeader(HttpHeaderNames.HOST, "example.test");
                free(sendAndOutBound(pipe, next));
            }
        }

        private void receive(ByteBuf bytes) {
            pipe.channel().receiveData(bytes);
            assertTrue(observed, "decoded gate did not hold input: " + pipe.channelInboundErrors());
            assertTrue(pipe.channelInbound().isEmpty());
        }

        private void reset(boolean enabled, boolean outbound) throws Throwable {
            HttpThroughEvent event = new HttpThroughEvent(enabled, 7);
            if (outbound) {
                context.fireEventSnd(HttpThroughEvent.class, event);
            } else {
                pipe.channel().fireEvent(HttpThroughEvent.class, event);
            }
        }

        private void unblock() {
            blocked = false;
            TestReceiveEvent.publish(context);
        }

        private HttpObject take() {
            List<HttpObject> output = drainQueue(pipe.channelInbound());
            if (output.size() != 1) {
                free(output);
            }
            assertEquals(1, output.size(), pipe.channelInboundErrors().toString());
            return output.get(0);
        }

        private void assertClean() {
            assertTrue(pipe.channelInbound().isEmpty(), pipe.channelInbound().toString());
            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        }

        @Override
        public void close() {
            pipe.channel().closeNow();
            free(drainQueue(pipe.channelInbound()));
            free(drainQueue(pipe.channelOutbound()));
        }
    }
}
