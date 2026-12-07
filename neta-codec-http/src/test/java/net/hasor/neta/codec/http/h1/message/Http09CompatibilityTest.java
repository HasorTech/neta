/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0},separate={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http09CompatibilityTest extends AbstractHttpTest {
    private static final HttpVersion HTTP_0_9 = new HttpVersion("HTTP", 0, 9, false);

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    private final boolean oneSlot;
    private final boolean separate;

    public Http09CompatibilityTest(boolean oneSlot, boolean separate) {
        this.oneSlot = oneSlot;
        this.separate = separate;
    }

    @Test
    public void simpleRequestEndsAtItsFirstLineAcrossEverySplit() throws Throwable {
        String wire = "GET /old?x=%2F\r\nHost: ignored\r\n\r\nGET /second HTTP/1.1\r\nHost: ignored\r\n\r\n";
        autoCloseNeta(manager -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = pipe(manager, true);
                List<HttpObject> result = new ArrayList<>();
                ByteBuf first = bytes(wire.substring(0, split), false);
                ByteBuf second = bytes(wire.substring(split), true);

                try {
                    result.addAll(receiveAndIntBound(pipe, first));
                    result.addAll(receiveAndIntBound(pipe, second));
                    assertEquals(1, result.size(), "split=" + split);
                    FullHttpRequest request = (FullHttpRequest) result.get(0);
                    assertEquals(HTTP_0_9, request.protocolVersion());
                    assertEquals(HttpMethod.GET, request.method());
                    assertEquals("/old?x=%2F", request.uri());
                    assertEquals(0, request.headerSize());
                    assertEquals(0, request.content().readableBytes());
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(result);
                    close(pipe);

                    assertEquals(0, first.refCnt());
                    assertEquals(0, second.refCnt());
                }
            }
        });
    }

    @Test
    public void simpleRequestRequiresGetAndAValidTarget() throws Throwable {
        autoCloseNeta(manager -> {
            for (String line : new String[] { "POST /", "get /", "HEAD /", "GET ", "GET relative", "GET /bad%xx", "GET /bad#fragment" }) {
                VirtualPipe pipe = pipe(manager, true);
                try {
                    List<HttpObject> result = receiveAndIntBound(pipe, bytes(line + "\r\n", false));
                    try {
                        assertTrue(result.isEmpty(), line);
                        assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty() || !pipe.channelInboundErrors().isEmpty(), 5000), line);

                        List<Object> reply = drainQueue(pipe.channelOutbound());
                        try {
                            assertTrue(!reply.isEmpty() || !pipe.channelInboundErrors().isEmpty(), line);
                        } finally {
                            free(reply);
                        }
                    } finally {
                        free(result);
                    }
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void defaultCleartextRoutingAcceptsEverySimpleRequestSplit() throws Throwable {
        routeAtEverySplit("GET /old\r\n", HTTP_0_9);
    }

    @Test
    public void defaultCleartextRoutingAcceptsLeadingEmptyLines() throws Throwable {
        routeAtEverySplit("\n\nGET /old\r\n", HTTP_0_9);
        routeAtEverySplit("\n\nGET /old HTTP/1.1\r\nHost: localhost\r\n\r\n", HttpVersion.HTTP_1_1);
    }

    @Test
    public void defaultCleartextRoutingAcceptsLeadingCrLfAcrossEverySplit() throws Throwable {
        routeAtEverySplit("\r\nGET /old HTTP/1.0\r\n\r\n", HttpVersion.HTTP_1_0);
        routeAtEverySplit("\r\nGET /old HTTP/1.1\r\nHost: localhost\r\n\r\n", HttpVersion.HTTP_1_1);
    }

    @Test
    public void defaultCleartextRoutingAcceptsEveryFullRequestSplit() throws Throwable {
        routeAtEverySplit("GET /old HTTP/1.1\r\nHost: localhost\r\n\r\n", HttpVersion.HTTP_1_1);
    }

    private void routeAtEverySplit(String wire, HttpVersion version) throws Throwable {
        autoCloseNeta(manager -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = openVirtualPipe(manager, stack -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    ProtoHelper.standard(limits).nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("route", new HttpAggregatorRoute(), routing -> {
                        routing.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -> {
                            if (separate) {
                                branch.addLastDecoder("in", limits, new HttpRequestDecoder());
                                branch.addLastEncoder("out", limits, new HttpResponseEncoder());
                            } else {
                                branch.addLast("http", limits, new HttpServerDuplex());
                            }
                            branch.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                        });
                    }).config(stack);
                }, VrtSoConfig.asServer());

                List<HttpObject> result = new ArrayList<>();
                ByteBuf first = bytes(wire.substring(0, split), false);
                ByteBuf second = bytes(wire.substring(split), true);

                try {
                    result.addAll(receiveAndIntBound(pipe, first));
                    result.addAll(receiveAndIntBound(pipe, second));

                    assertEquals(1, result.size(), "split=" + split + " errors=" + pipe.channelInboundErrors());
                    assertEquals(version, ((HttpRequest) result.get(0)).protocolVersion());
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                } finally {
                    free(result);
                    close(pipe);

                    assertEquals(0, first.refCnt());
                    assertEquals(0, second.refCnt(), "route split=" + split + " result=" + result.size() + " errors=" + pipe.channelInboundErrors());
                }
            }
        });
    }

    @Test
    public void responseUsesOriginalRequestVersionAndOnlyWritesBody() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean staged : new boolean[] { false, true }) {
                VirtualPipe pipe = pipe(manager, true);
                ByteBuf body = null;
                List<HttpObject> requests = null;

                try {
                    requests = receiveAndIntBound(pipe, bytes("GET /old\r\n", false));
                    assertEquals(1, requests.size());
                    body = bytes("HTTP/1.1 404 fake\r\n\0\u00ffbody", true);
                    ((HttpRequest) requests.get(0)).protocolVersion(HttpVersion.HTTP_1_1);
                    String wire;
                    if (staged) {
                        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                        headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                        headers.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                        wire = latin1(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), headers, new DefaultHttpContent(body), new DefaultLastHttpContent(ByteBuf.EMPTY)));
                    } else {
                        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
                        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.readableBytes()));
                        response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                        wire = latin1(sendAndOutBound(pipe, response));
                    }

                    assertEquals("HTTP/1.1 404 fake\r\n\0\u00ffbody", wire);
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                    assertTrue(pipe.channel().isClose());
                } finally {
                    free(requests);
                    close(pipe);
                    if (body != null) {
                        assertEquals(0, body.refCnt());
                    }
                }
            }
        });
    }

    @Test
    public void explicitSimpleRequestHasNoVersionOrHeaderTerminator() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean staged : new boolean[] { false, true }) {
                VirtualPipe pipe = pipe(manager, false);
                try {
                    String wire = staged ? latin1(sendAndOutBound(pipe, new DefaultHttpRequest(HTTP_0_9, HttpMethod.GET, "/old"), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY))) : latin1(sendAndOutBound(pipe, new DefaultFullHttpRequest(HTTP_0_9, HttpMethod.GET, "/old")));
                    assertEquals("GET /old\r\n", wire);
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void simpleResponseCompletesOnlyAtEofAndPreservesEveryByte() throws Throwable {
        for (HttpVersion sent : new HttpVersion[] { HTTP_0_9, HttpVersion.HTTP_1_0 }) {
            responseAtEverySplit(sent, "<html>\r\nX: value\r\n\r\n\0\u00fftail", "<html>\r\nX: value\r\n\r\n\0\u00fftail", HTTP_0_9);
        }
        responseAtEverySplit(HTTP_0_9, "HTTP/1.1 200 OK\r\nX: body\r\n\r\nraw", "HTTP/1.1 200 OK\r\nX: body\r\n\r\nraw", HTTP_0_9);
    }

    @Test
    public void http10StatusDiscriminationSurvivesPartialPrefixesAndEof() throws Throwable {
        for (String body : new String[] { "", "H", "HTTP/", "HTTP/1.", "HTTP/1.0 20", "HTTP/not-a-version", "\r\nbody", "HTTP/1.0 2x0 OK\r\nbody", "HTTP/1.0 2000 body", "HTTP/1.0 200\r\nbody", "HTTP/1.0\t200 body" }) {
            responseAtEverySplit(HttpVersion.HTTP_1_0, body, body, HTTP_0_9);
        }
        responseAtEverySplit(HttpVersion.HTTP_1_0, "HTTP/0001.000 200 OK\r\nX-Test: present\r\n\r\nbody", "body", HttpVersion.HTTP_1_0);
    }

    @Test
    public void simpleRequestsRejectMetadataAndContentInsteadOfSilentlyDroppingIt() throws Throwable {
        autoCloseNeta(manager -> {
            for (int invalid = 0; invalid < 4; invalid++) {
                VirtualPipe pipe = pipe(manager, false);
                ByteBuf body = invalid == 2 ? bytes("payload", true) : ByteBuf.EMPTY;
                FullHttpRequest request = new DefaultFullHttpRequest(HTTP_0_9, invalid == 0 ? HttpMethod.POST : HttpMethod.GET, "/old", body);
                if (invalid == 1) {
                    request.addHeader("X-Not-Representable", "value");
                }
                if (invalid == 3) {
                    request.trailingHeaders().addHeader("X-Trailer", "value");
                }
                try {
                    assertThrows(java.util.concurrent.ExecutionException.class, () -> free(sendAndOutBound(pipe, request)));
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 5000));
                } finally {
                    close(pipe);
                    if (body != ByteBuf.EMPTY) {
                        assertEquals(0, body.refCnt());
                    }
                }
            }
        });
    }

    @Test
    public void ambiguousVersionPrefixRemainsBoundedAndReleasesInput() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = pipe(manager, false);
            CountDownLatch closed = new CountDownLatch(1);

            pipe.channel().onClose(channel -> closed.countDown());
            ByteBuf first = null;
            ByteBuf second = null;
            boolean firstOffered = false;
            boolean secondOffered = false;

            try {
                sendRequest(pipe, HttpVersion.HTTP_1_0);
                // Keep fixture-owned references until asynchronous channel cleanup has completed.
                first = bytes("HTTP/" + "1".repeat(4096), false).retain();
                second = bytes("1".repeat(4096), true).retain();
                firstOffered = true;
                pipe.channel().receiveData(first);
                secondOffered = true;
                pipe.channel().receiveData(second);

                assertTrue(waitUntil(() -> !pipe.channelInboundErrors().isEmpty(), 5000));
                assertInstanceOf(HttpInitialLineTooLongException.class, pipe.channelInboundErrors().peek(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelInbound().isEmpty());
            } finally {
                try {
                    close(pipe);
                    assertTrue(closed.await(5, TimeUnit.SECONDS), "channel cleanup must complete");
                    if (first != null) {
                        assertEquals(firstOffered ? 1 : 2, first.refCnt());
                    }
                    if (second != null) {
                        assertEquals(secondOffered ? 1 : 2, second.refCnt());
                    }
                } finally {
                    if (first != null) {
                        first.release(firstOffered ? 1 : 2);
                    }
                    if (second != null) {
                        second.release(secondOffered ? 1 : 2);
                    }
                }
            }
        });
    }

    @Test
    public void simpleBodyIsNotBoundedByTheInitialLineLimit() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpVersion version : new HttpVersion[] { HTTP_0_9, HttpVersion.HTTP_1_0 }) {
                VirtualPipe pipe = pipe(manager, false);
                ByteBuf body = null;
                List<HttpObject> result = null;
                String text = "H-not-a-status\r\n\0\u00ff".repeat(2048);

                try {
                    sendRequest(pipe, version);
                    body = bytes(text, true);
                    pipe.channel().receiveData(body);
                    assertTrue(pipe.channelInbound().isEmpty());
                    pipe.channel().notifyInputClosed();
                    result = drainQueue(pipe.channelInbound());
                    assertEquals(1, result.size());
                    FullHttpResponse response = (FullHttpResponse) result.get(0);
                    assertEquals(HTTP_0_9, response.protocolVersion());
                    assertEquals(0, response.headerSize());
                    assertEquals(text, response.content().getString(0, response.content().readableBytes(), StandardCharsets.ISO_8859_1));
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(result);
                    close(pipe);
                    if (body != null) {
                        assertEquals(0, body.refCnt());
                    }
                }
            }
        });
    }

    @Test
    public void http11AndRecognizedHttp10NeverDowngradeMalformedMessages() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpVersion sent : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                String wire = sent == HttpVersion.HTTP_1_0 ? "HTTP/1.0 200 OK\r\nContent-Length: bad\r\n\r\nbody" : "not-http\r\nbody";
                VirtualPipe pipe = pipe(manager, false);

                try {
                    sendRequest(pipe, sent);
                    pipe.channel().receiveData(bytes(wire, false));
                    pipe.channel().notifyInputClosed();

                    assertTrue(pipe.channelInbound().isEmpty());
                    assertFalse(pipe.channelInboundErrors().isEmpty());
                } finally {
                    close(pipe);
                }
            }
        });
    }

    private void responseAtEverySplit(HttpVersion sent, String wire, String expected, HttpVersion received) throws Throwable {
        autoCloseNeta(manager -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = pipe(manager, false);
                ByteBuf first = null;
                ByteBuf second = null;
                List<HttpObject> result = null;

                try {
                    sendRequest(pipe, sent);
                    first = bytes(wire.substring(0, split), false);
                    second = bytes(wire.substring(split), true);
                    pipe.channel().receiveData(first);
                    pipe.channel().receiveData(second);
                    assertTrue(pipe.channelInbound().isEmpty(), "close-delimited response completed early");
                    pipe.channel().notifyInputClosed();
                    result = drainQueue(pipe.channelInbound());
                    assertEquals(1, result.size(), "sent=" + sent + " split=" + split + " errors=" + pipe.channelInboundErrors());
                    FullHttpResponse response = (FullHttpResponse) result.get(0);
                    assertEquals(received, response.protocolVersion());
                    assertEquals(HttpStatus.OK, response.status());
                    assertEquals(expected, response.content().getString(0, response.content().readableBytes(), StandardCharsets.ISO_8859_1));
                    assertEquals(received.equals(HTTP_0_9) ? 0 : 2, response.headerSize());
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(result);
                    close(pipe);
                    if (first != null) {
                        assertEquals(0, first.refCnt());
                    }
                    if (second != null) {
                        assertEquals(0, second.refCnt());
                    }
                }
            }
        });
    }

    private void sendRequest(VirtualPipe pipe, HttpVersion version) throws Throwable {
        FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.GET, "/old");
        if (version == HttpVersion.HTTP_1_1) {
            request.addHeader(HttpHeaderNames.HOST, "localhost");
        }
        free(sendAndOutBound(pipe, request));
    }

    private VirtualPipe pipe(NetManager manager, boolean server) throws Throwable {
        return openVirtualPipe(manager, stack -> {
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            if (separate) {
                if (server) {
                    stack.addLastDecoder("in", limits, new HttpRequestDecoder());
                    stack.addLastEncoder("out", limits, new HttpResponseEncoder());
                } else {
                    stack.addLastDecoder("in", limits, new HttpResponseDecoder());
                    stack.addLastEncoder("out", limits, new HttpRequestEncoder());
                }
            } else {
                if (server) {
                    stack.addLast("http", limits, new HttpServerDuplex());
                } else {
                    stack.addLast("http", limits, new HttpClientDuplex());
                }
            }
            if (server) {
                stack.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
            } else {
                stack.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
            }
        }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private static ByteBuf bytes(String text, boolean direct) {
        byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
        if (!direct) {
            return ByteBuf.wrap(bytes);
        }

        ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length);
        buffer.put(bytes).flip();
        return ByteBuf.wrap(buffer.asReadOnlyBuffer());
    }

    private String latin1(List<ByteBuf> buffers) {
        try {
            StringBuilder text = new StringBuilder();
            for (ByteBuf buffer : buffers)
                text.append(buffer.getString(0, buffer.readableBytes(), StandardCharsets.ISO_8859_1));

            return text.toString();
        } finally {
            free(buffers);
        }
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
