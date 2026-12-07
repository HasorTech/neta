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
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0},separate={1},staged={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectRejectionTest extends AbstractHttpTest {
    private static final String PAYLOAD = "GET /not-a-request HTTP/1.1\r\nHost: localhost\r\n\r\n";

    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (boolean oneSlot : new boolean[] { false, true }) {
            for (boolean separate : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true })
                    values.add(new Object[] { oneSlot, separate, staged });
            }
        }

        return values;
    }

    private final boolean oneSlot;
    private final boolean separate;
    private final boolean staged;

    public Http1ConnectRejectionTest(boolean oneSlot, boolean separate, boolean staged) {
        this.oneSlot = oneSlot;
        this.separate = separate;
        this.staged = staged;
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectionCannotDispatchCoalescedOrSplitPayload() throws Throwable {
        String wire = connect("") + PAYLOAD;
        autoCloseNeta(manager -> {
            for (int split = 0; split < wire.length(); split++) {
                // Direct injection does not observe transport read backpressure; reserve both fragments.
                VirtualPipe pipe = open(manager, 2);
                List<HttpObject> requests = new ArrayList<>();
                List<ByteBuf> sources = new ArrayList<>();

                try {
                    if (split > 0) {
                        ByteBuf first = ascii(wire.substring(0, split));
                        sources.add(first);
                        requests.addAll(receiveAndIntBound(pipe, first));
                    }
                    ByteBuf last = ascii(wire.substring(split));
                    sources.add(last);
                    requests.addAll(receiveAndIntBound(pipe, last));

                    assertEquals(1, requests.size(), "CONNECT payload was dispatched at split " + split);
                    assertEquals(HttpMethod.CONNECT, ((FullHttpRequest) requests.get(0)).method());

                    free(requests);
                    requests.clear();
                    assertFalse(pipe.channel().isClose(), "split " + split + ": " + pipe.channelInboundErrors());

                    String response = reject(pipe, HttpStatus.FORBIDDEN);
                    assertTrue(response.endsWith("\r\n\r\ndenied"), response);
                    assertTrue(StringUtils.lowerCase(response, java.util.Locale.ROOT).contains("connection: close\r\n"), response);
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                    assertTrue(pipe.channelInbound().isEmpty());
                    healthy(pipe);
                } finally {
                    free(requests);
                    close(pipe);
                }
                for (ByteBuf source : sources)
                    assertTrue(waitUntil(() -> source.refCnt() == 0, 1000), "source retained at split " + split);
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectionClosesEvenWithoutOptimisticBytesOrAClientCloseOption() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpStatus status : new HttpStatus[] { HttpStatus.FOUND, HttpStatus.PROXY_AUTHENTICATION_REQUIRED, HttpStatus.BAD_GATEWAY }) {
                VirtualPipe pipe = open(manager);
                try {
                    List<FullHttpRequest> requests = receiveAndIntBound(pipe, ascii(connect("")));
                    try {
                        assertEquals(1, requests.size());
                        requests.get(0).method(HttpMethod.GET);
                    } finally {
                        free(requests);
                    }

                    String response = reject(pipe, status);
                    assertTrue(response.contains("connection: close\r\n"), response);
                    assertTrue(response.endsWith("denied"), response);
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                    healthy(pipe);
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void successResumesBufferedOpaqueBytesWithoutAnotherRead() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpStatus status : new HttpStatus[] { HttpStatus.OK, HttpStatus.NO_CONTENT, HttpStatus.RESET_CONTENT }) {
                for (String option : new String[] { "", "Connection: close\r\n" }) {
                    VirtualPipe pipe = open(manager);
                    ByteBuf source = ByteBuf.wrap((connect(option) + PAYLOAD + "\u0000\u00ff").getBytes(StandardCharsets.ISO_8859_1));

                    try {
                        List<HttpObject> requests = receiveAndIntBound(pipe, source);
                        try {
                            assertEquals(1, requests.size());
                            assertInstanceOf(FullHttpRequest.class, requests.get(0));
                        } finally {
                            free(requests);
                        }

                        assertFalse(pipe.channel().isClose());
                        accept(pipe, status);
                        assertTrue(waitUntil(() -> !pipe.channelInbound().isEmpty(), 1000), "buffered tunnel input was not resumed");

                        List<HttpObject> tunneled = drainQueue(pipe.channelInbound());
                        StringBuilder raw = new StringBuilder();

                        try {
                            for (HttpObject object : tunneled) {
                                assertInstanceOf(HttpByteBuf.class, object, object.getClass().getName());
                                ByteBuf body = ((HttpByteBuf) object).content();
                                raw.append(body.getString(0, body.readableBytes(), StandardCharsets.ISO_8859_1));
                            }
                        } finally {
                            free(tunneled);
                        }

                        assertEquals(PAYLOAD + "\u0000\u00ff", raw.toString());
                        assertFalse(pipe.channel().isClose());
                        healthy(pipe);
                    } finally {
                        close(pipe);
                    }

                    assertEquals(0, source.refCnt());
                }
            }
        });
    }

    @Test
    public void negotiatedUpgradeResumesBufferedProtocolInput() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager);
            ByteBuf source = ascii(connect("Connection: upgrade\r\nUpgrade: tunnel/1\r\n") + PAYLOAD);

            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, source);
                try {
                    assertEquals(1, requests.size());
                } finally {
                    free(requests);
                }

                accept(pipe, HttpStatus.SWITCHING_PROTOCOLS);
                assertTrue(waitUntil(() -> !pipe.channelInbound().isEmpty(), 1000), "negotiated upgrade did not resume buffered input");

                List<HttpObject> tunneled = drainQueue(pipe.channelInbound());
                try {
                    assertEquals(1, tunneled.size());
                    assertInstanceOf(HttpByteBuf.class, tunneled.get(0));
                    ByteBuf body = ((HttpByteBuf) tunneled.get(0)).content();
                    assertEquals(PAYLOAD, body.getString(0, body.readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    free(tunneled);
                }

                assertFalse(pipe.channel().isClose());
                healthy(pipe);
            } finally {
                close(pipe);
            }

            assertTrue(waitUntil(() -> source.refCnt() == 0, 1000));
        });
    }

    @Test
    public void earlierAndInformationalResponsesCannotReleaseConnectBarrier() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager);
            ByteBuf source = ascii(PAYLOAD + connect("") + PAYLOAD);

            try {
                List<FullHttpRequest> requests = receiveAndIntBound(pipe, source);
                try {
                    assertEquals(2, requests.size());
                    assertEquals(HttpMethod.GET, requests.get(0).method());
                    assertEquals(HttpMethod.CONNECT, requests.get(1).method());
                } finally {
                    free(requests);
                }

                FullHttpResponse earlier = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.EMPTY);
                earlier.addHeader("content-length", "0");
                free(sendAndOutBound(pipe, earlier));
                free(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE, ByteBuf.EMPTY)));

                assertTrue(pipe.channelInbound().isEmpty());
                assertFalse(pipe.channel().isClose());
                assertTrue(reject(pipe, HttpStatus.FORBIDDEN).endsWith("denied"));
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                assertTrue(pipe.channelInbound().isEmpty());
                healthy(pipe);
            } finally {
                close(pipe);
            }

            assertTrue(waitUntil(() -> source.refCnt() == 0, 1000));
        });
    }

    @Test
    public void closingWhileWaitingReleasesBufferedInput() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager);
            ByteBuf source = ascii(connect("") + PAYLOAD);

            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, source);
                try {
                    assertEquals(1, requests.size());
                } finally {
                    free(requests);
                }

                assertTrue(source.refCnt() > 0);
            } finally {
                close(pipe);
            }

            assertTrue(waitUntil(() -> source.refCnt() == 0, 1000));
            healthy(pipe);
        });
    }

    @Test
    public void ordinaryPipeliningStillPublishesBothRequests() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager);
            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, ascii(PAYLOAD + PAYLOAD));
                try {
                    assertEquals(2, requests.size());
                } finally {
                    free(requests);
                }
                for (int i = 0; i < 2; i++) {
                    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.EMPTY);
                    response.addHeader("content-length", "0");
                    free(sendAndOutBound(pipe, response));
                }

                assertFalse(pipe.channel().isClose());
                healthy(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    private void accept(VirtualPipe pipe, HttpStatus status) throws Throwable {
        if (this.staged) {
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            if (status == HttpStatus.SWITCHING_PROTOCOLS) {
                fields.addHeader("connection", "upgrade");
                fields.addHeader("upgrade", "tunnel/1");
            }
            free(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, status), fields, new DefaultLastHttpContent(ByteBuf.EMPTY)));
        } else {
            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, ByteBuf.EMPTY);
            if (status == HttpStatus.SWITCHING_PROTOCOLS) {
                response.addHeader("connection", "upgrade");
                response.addHeader("upgrade", "tunnel/1");
            }
            free(sendAndOutBound(pipe, response));
        }
    }

    private String reject(VirtualPipe pipe, HttpStatus status) throws Throwable {
        if (!this.staged) {
            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, ascii("denied"));
            response.addHeader("content-length", "6");
            if (status == HttpStatus.PROXY_AUTHENTICATION_REQUIRED) {
                response.addHeader("proxy-authenticate", "Basic realm=\"proxy\"");
            }
            return text(sendAndOutBound(pipe, response));
        }

        DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
        fields.addHeader("content-length", "6");
        if (status == HttpStatus.PROXY_AUTHENTICATION_REQUIRED) {
            fields.addHeader("proxy-authenticate", "Basic realm=\"proxy\"");
        }
        String start = text(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, status), fields, new DefaultHttpContent(ascii("den"))));
        assertFalse(pipe.channel().isClose(), "closed before the response body finished");
        return start + text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("ied"))));
    }

    private VirtualPipe open(NetManager manager) throws Throwable {
        return open(manager, 1);
    }

    private VirtualPipe open(NetManager manager, int inputSlots) throws Throwable {
        return openVirtualPipe(manager, context -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            ProtoConfig input = new ProtoConfig();
            if (this.oneSlot) {
                input.setRcvSlotSize(inputSlots);
                input.setSndSlotSize(1);
            }
            if (this.separate) {
                context.addLastDecoder("request", input, new HttpRequestDecoder());
                context.addLastEncoder("response", limits, new HttpResponseEncoder());
            } else {
                context.addLast("http", input, new HttpServerDuplex());
            }
            context.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
        }, VrtSoConfig.asServer());
    }

    private static String connect(String fields) {
        return "CONNECT target.example:443 HTTP/1.1\r\nHost: target.example:443\r\n" + fields + "\r\n";
    }

    private void healthy(VirtualPipe pipe) {
        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
    }

    private void close(VirtualPipe pipe) throws Throwable {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
