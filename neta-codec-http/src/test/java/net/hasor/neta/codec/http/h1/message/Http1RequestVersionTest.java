/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1RequestVersionTest extends AbstractHttpTest {
    private final boolean oneSlot;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    public Http1RequestVersionTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void serverCannotSendInformationalResponsesToHttp10() throws Throwable {
        autoCloseNeta(neta -> {
            for (int code : new int[] { 100, 102, 103, 199 }) {
                VirtualPipe pipe = server(neta, false);
                try {
                    free(receiveAndIntBound(pipe, ascii(request("GET", "HTTP/1.0"))));
                    reject(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.valueOf(code)));
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void transferEncodingRequiresAnHttp11RequestEvenForBodylessMetadata() throws Throwable {
        autoCloseNeta(neta -> {
            for (String method : new String[] { "GET", "HEAD" }) {
                for (HttpStatus status : new HttpStatus[] { HttpStatus.OK, HttpStatus.NOT_MODIFIED }) {
                    VirtualPipe pipe = server(neta, false);
                    ByteBuf body = ascii("abc");

                    try {
                        free(receiveAndIntBound(pipe, ascii(request(method, "HTTP/1.0"))));
                        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, body);
                        response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                        reject(pipe, response);
                        assertEquals(0, body.refCnt());
                    } finally {
                        close(pipe);
                    }
                }
            }
        });
    }

    @Test
    public void stagedTransferEncodingAlsoUsesTheRequestVersion() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            try {
                free(receiveAndIntBound(pipe, ascii(request("GET", "HTTP/1.0"))));
                free(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK)));
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                reject(pipe, headers);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void changingThePublishedRequestCannotChangePeerCapabilities() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            List<HttpObject> decoded = null;

            try {
                decoded = receiveAndIntBound(pipe, ascii(request("GET", "HTTP/1.0")));
                ((HttpRequest) decoded.get(0)).protocolVersion(HttpVersion.HTTP_1_1);
                reject(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE));
            } finally {
                free(decoded);
                close(pipe);
            }
        });
    }

    @Test
    public void http11FinalResponseWithLengthIsAllowedForHttp10() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            try {
                free(receiveAndIntBound(pipe, ascii(request("GET", "HTTP/1.0"))));
                assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\nabc", text(sendAndOutBound(pipe, fixedResponse())));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void pipelinedVersionsAdvanceOnlyAfterFinalResponses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            try {
                free(receiveAndIntBound(pipe, ascii(request("GET", "HTTP/1.0") + request("GET", "HTTP/1.1") + request("GET", "HTTP/1.0"))));
                free(sendAndOutBound(pipe, fixedResponse()));
                String interim = text(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE), new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.valueOf(103))));
                assertTrue(interim.startsWith("HTTP/1.1 100 Continue\r\n\r\n"), interim);

                FullHttpResponse chunked = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("abc"));
                chunked.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                String wire = text(sendAndOutBound(pipe, chunked));
                assertTrue(wire.endsWith("\r\n\r\n3\r\nabc\r\n0\r\n\r\n"), wire);
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());

                reject(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE));
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void http10ExpectationIsIgnoredWhileItsBodyStillAggregates() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, true);
            try {
                free(receiveAndIntBound(pipe, ascii("POST / HTTP/1.0\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n")));
                List<Object> automatic = drainQueue(pipe.channelOutbound());
                try {
                    assertTrue(automatic.isEmpty(), "HTTP/1.0 produced an interim response");
                } finally {
                    free(automatic);
                }

                List<HttpObject> completed = receiveAndIntBound(pipe, ascii("abc"));
                try {
                    assertEquals(1, completed.size());
                    FullHttpRequest request = (FullHttpRequest) completed.get(0);
                    assertEquals(HttpVersion.HTTP_1_0, request.protocolVersion());
                    assertEquals("abc", request.content().getString(0, 3, StandardCharsets.US_ASCII));
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                } finally {
                    free(completed);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void http10PostWithoutContentLengthFailsBeforeCompletingTheHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe full = client(neta);
            VirtualPipe staged = client(neta);
            try {
                rejectPostWithoutContentLength(full, new DefaultFullHttpRequest(HttpVersion.HTTP_1_0, HttpMethod.POST, "/"));
                assertEquals("POST / HTTP/1.0\r\n", text(sendAndOutBound(staged, new DefaultHttpRequest(HttpVersion.HTTP_1_0, HttpMethod.POST, "/"))));
                rejectPostWithoutContentLength(staged, new DefaultLastHttpHeaders());
            } finally {
                close(full);
                close(staged);
            }
        });
    }

    @Test
    public void http10PostCanDeclareAnEmptyOrNonemptyBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe full = client(neta);
            VirtualPipe staged = client(neta);
            try {
                DefaultFullHttpRequest empty = new DefaultFullHttpRequest(HttpVersion.HTTP_1_0, HttpMethod.POST, "/empty");
                empty.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                assertEquals("POST /empty HTTP/1.0\r\ncontent-length: 0\r\n\r\n", text(sendAndOutBound(full, empty)));
                assertEquals("POST /data HTTP/1.0\r\n", text(sendAndOutBound(staged, new DefaultHttpRequest(HttpVersion.HTTP_1_0, HttpMethod.POST, "/data"))));
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
                assertEquals("content-length: 3\r\n\r\nabc", text(sendAndOutBound(staged, headers, new DefaultLastHttpContent(ascii("abc")))));
                assertTrue(full.channelOutboundErrors().isEmpty());
                assertTrue(staged.channelOutboundErrors().isEmpty());
            } finally {
                close(full);
                close(staged);
            }
        });
    }

    @Test
    public void http11PostWithoutContentLengthStillUsesEmptyFraming() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                DefaultFullHttpRequest empty = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/empty");
                empty.addHeader(HttpHeaderNames.HOST, "localhost");
                assertEquals("POST /empty HTTP/1.1\r\nhost: localhost\r\n\r\n", text(sendAndOutBound(pipe, empty)));
                assertTrue(pipe.channelOutboundErrors().isEmpty());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void inboundHttp10PostWithoutLengthFailsWhenTheInitialHeadersFinish() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLastDecoder("http", limits, new HttpRequestDecoder());
            }, VrtSoConfig.asServer());
            try {
                List<HttpObject> prefix = receiveAndIntBound(pipe, ascii("POST / HTTP/1.0\r\nHost: localhost\r\n"));
                try {
                    assertTrue(prefix.stream().anyMatch(HttpRequest.class::isInstance));
                    assertFalse(prefix.stream().anyMatch(LastHttpHeaders.class::isInstance));
                } finally {
                    // The decoder must not rely on the published request object remaining live.
                    free(prefix);
                }
                free(receiveAndIntBound(pipe, ascii("\r")));
                assertTrue(pipe.channelInboundErrors().isEmpty());

                List<HttpObject> end = receiveAndIntBound(pipe, ascii("\n"));
                try {
                    assertTrue(end.isEmpty(), "framing failure published headers or an empty body");
                    HttpBadRequestException failure = assertInstanceOf(HttpBadRequestException.class, pipe.channelInboundErrors().poll());
                    assertEquals(HttpStatus.BAD_REQUEST, failure.status());
                } finally {
                    free(end);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void inboundPostPreservesExplicitHttp10LengthsAndImplicitHttp11EmptyFraming() throws Throwable {
        autoCloseNeta(neta -> {
            String[] messages = { "POST / HTTP/1.0\r\nContent-Length: 0\r\n\r\n", "POST / HTTP/1.0\r\nContent-Length: 3\r\n\r\nabc", "POST / HTTP/1.1\r\nHost: localhost\r\n\r\n" };
            for (int i = 0; i < messages.length; i++) {
                VirtualPipe pipe = this.server(neta, true);
                try {
                    String message = messages[i];
                    int split = message.indexOf("\r\n\r\n") + 3;
                    free(receiveAndIntBound(pipe, ascii(message.substring(0, split))));
                    List<HttpObject> received = receiveAndIntBound(pipe, ascii(message.substring(split)));
                    try {
                        assertEquals(1, received.size(), received.toString());
                        FullHttpRequest request = assertInstanceOf(FullHttpRequest.class, received.get(0));
                        assertEquals(i == 1 ? "abc" : "", request.content().getString(0, request.content().readableBytes(), StandardCharsets.US_ASCII));
                        assertTrue(pipe.channelInboundErrors().isEmpty());
                    } finally {
                        free(received);
                    }
                } finally {
                    close(pipe);
                }
            }
        });
    }

    private VirtualPipe client(NetManager neta) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            ctx.addLast("http", limits, new HttpClientDuplex());
        }, VrtSoConfig.asClient());
    }

    private void rejectPostWithoutContentLength(VirtualPipe pipe, HttpObject message) throws Throwable {
        try {
            assertEquals("", text(sendAndOutBound(pipe, message)));
        } catch (Exception expected) {
            // Check the normal outbound error and wire state independently of send-future timing.
        }

        HttpProtocolStateException failure = assertInstanceOf(HttpProtocolStateException.class, pipe.channelOutboundErrors().peek());
        assertEquals("missing Content-Length field in an outbound HTTP/1.0 POST request", failure.getMessage());
        assertEquals("", text(drainQueue(pipe.channelOutbound())));
        assertTrue(pipe.channel().isClose());
    }

    private VirtualPipe server(NetManager neta, boolean aggregate) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            ctx.addLast("http", limits, new HttpServerDuplex());
            if (aggregate) {
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
            }
        }, VrtSoConfig.asServer());
    }

    private static String request(String method, String version) {
        return method + " / " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
    }

    private static FullHttpResponse fixedResponse() {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("abc"));
        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
        return response;
    }

    private void reject(VirtualPipe pipe, HttpObject message) throws Throwable {
        try {
            free(sendAndOutBound(pipe, message));
        } catch (Exception expected) {
            // The normal outbound error path is required independently of send-future timing.
        }

        assertFalse(pipe.channelOutboundErrors().isEmpty(), "incompatible response was sent");
        assertTrue(pipe.channel().isClose());
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
