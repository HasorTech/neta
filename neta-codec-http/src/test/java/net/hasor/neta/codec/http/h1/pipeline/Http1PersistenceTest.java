/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.pipeline;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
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
public class Http1PersistenceTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public Http1PersistenceTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void requestCloseStopsCoalescedRequestsButWaitsForItsResponse() throws Throwable {
        checkClosingRequest(HttpVersion.HTTP_1_1, "Connection: keep-alive\r\nConnection: cLoSe\r\n");
        checkClosingRequest(HttpVersion.HTTP_1_0, "Connection: close, keep-alive\r\n");
    }

    @Test
    public void http10WithoutKeepAliveDoesNotDispatchAnotherRequest() throws Throwable {
        checkClosingRequest(HttpVersion.HTTP_1_0, "");
    }

    private void checkClosingRequest(HttpVersion version, String fields) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, ascii("POST /last " + version.text() + "\r\nHost: localhost\r\n" + fields + "Content-Length: 3\r\n\r\nabc" + request("/forbidden", HttpVersion.HTTP_1_1, "")));
                try {
                    assertEquals(1, requests.size(), "request following close was dispatched");
                    assertEquals("/last", ((HttpRequest) requests.get(0)).uri());
                    assertEquals("abc", ((FullHttpRequest) requests.get(0)).content().getString(0, 3, StandardCharsets.US_ASCII));
                    assertFalse(pipe.channel().isClose(), "connection closed before an asynchronous response");
                } finally {
                    free(requests);
                }

                String wire = text(sendAndOutBound(pipe, response(HttpVersion.HTTP_1_1, null)));
                assertTrue(wire.endsWith("\r\n\r\nabc"), wire);
                assertTrue(wire.contains("connection: close\r\n"), wire);
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000), "final response did not close connection");
                cleanErrors(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void closeRequestStillConsumesItsFragmentedBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            try {
                free(receiveAndIntBound(pipe, ascii("POST /last HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 3\r\n\r\na")));
                assertFalse(pipe.channel().isClose());

                List<HttpObject> requests = receiveAndIntBound(pipe, ascii("bc" + request("/forbidden", HttpVersion.HTTP_1_1, "")));
                try {
                    assertEquals(1, requests.size());
                    assertEquals("abc", ((FullHttpRequest) requests.get(0)).content().getString(0, 3, StandardCharsets.US_ASCII));
                } finally {
                    free(requests);
                }

                free(sendAndOutBound(pipe, response(HttpVersion.HTTP_1_1, null)));
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                cleanErrors(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void pipelinedCloseBelongsToItsFinalResponseNotEarlierResponses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, ascii(request("/first", HttpVersion.HTTP_1_1, "") + request("/last", HttpVersion.HTTP_1_1, "Connection: close\r\n") + request("/forbidden", HttpVersion.HTTP_1_1, "")));
                try {
                    assertEquals(2, requests.size());
                } finally {
                    free(requests);
                }

                free(sendAndOutBound(pipe, response(HttpVersion.HTTP_1_1, null)));
                assertFalse(pipe.channel().isClose(), "earlier response closed the connection");

                free(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE)));
                assertFalse(pipe.channel().isClose(), "interim response closed the connection");

                free(sendAndOutBound(pipe, response(HttpVersion.HTTP_1_1, null)));
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                cleanErrors(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void modifyingPublishedConnectionFieldsCannotReopenTheWire() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, ascii(request("/last", HttpVersion.HTTP_1_1, "Connection: close\r\n")));
                try {
                    ((FullHttpRequest) requests.get(0)).setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                } finally {
                    free(requests);
                }

                free(sendAndOutBound(pipe, response(HttpVersion.HTTP_1_1, "keep-alive")));
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                cleanErrors(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void responseCloseWaitsForTheLastContent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            try {
                free(receiveAndIntBound(pipe, ascii(request("/first", HttpVersion.HTTP_1_1, ""))));
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.CONNECTION, "x-option, close");
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
                String head = text(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), headers, new DefaultHttpContent(ascii("a"))));
                assertTrue(head.endsWith("\r\n\r\na"), head);
                assertFalse(pipe.channel().isClose(), "response closed before its terminal content");

                List<HttpObject> later = receiveAndIntBound(pipe, ascii(request("/forbidden", HttpVersion.HTTP_1_1, "")));
                try {
                    assertTrue(later.isEmpty(), "server accepted a request after announcing close");
                } finally {
                    free(later);
                }

                assertEquals("bc", text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("bc")))));
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                cleanErrors(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void http10ResponseNeedsExplicitKeepAlive() throws Throwable {
        checkResponsePersistence(HttpVersion.HTTP_1_0, null, false);
        checkResponsePersistence(HttpVersion.HTTP_1_0, "keep-alive", true);
        checkResponsePersistence(HttpVersion.HTTP_1_1, "x-close", true);
        checkResponsePersistence(HttpVersion.HTTP_1_1, "keep-alive, CLOSE", false);
    }

    @Test
    public void emptyHttp10ResponseHasAnExplicitZeroLength() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean keepAlive : new boolean[] { false, true }) {
                VirtualPipe pipe = open(neta, true);
                try {
                    String requestFields = keepAlive ? "Connection: keep-alive\r\n" : "";
                    free(receiveAndIntBound(pipe, ascii(request("/empty", HttpVersion.HTTP_1_0, requestFields))));
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_0, HttpStatus.OK);
                    if (keepAlive) {
                        response.setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                    }

                    String output = text(sendAndOutBound(pipe, response));
                    assertEquals("HTTP/1.0 200 OK\r\n" + (keepAlive ? "connection: keep-alive\r\n" : "") + "content-length: 0\r\n" + (keepAlive ? "" : "connection: close\r\n") + "\r\n", output);

                    if (keepAlive) {
                        List<HttpObject> next = receiveAndIntBound(pipe, ascii(request("/next", HttpVersion.HTTP_1_0, requestFields)));
                        try {
                            assertEquals(1, next.size());
                            assertEquals("/next", ((HttpRequest) next.get(0)).uri());
                        } finally {
                            free(next);
                        }
                    } else {
                        assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                    }
                    cleanErrors(pipe);
                } finally {
                    close(pipe);
                }
            }
        });
    }

    private void checkResponsePersistence(HttpVersion version, String option, boolean persistent) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            try {
                free(receiveAndIntBound(pipe, ascii(request("/first", HttpVersion.HTTP_1_1, ""))));
                free(sendAndOutBound(pipe, response(version, option)));
                if (persistent) {
                    assertFalse(pipe.channel().isClose());

                    List<HttpObject> next = receiveAndIntBound(pipe, ascii(request("/next", HttpVersion.HTTP_1_1, "")));
                    try {
                        assertEquals(1, next.size());
                    } finally {
                        free(next);
                    }
                } else {
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                }
                cleanErrors(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void receivedCloseResponseDiscardsCoalescedUnpromisedResponses() throws Throwable {
        checkClientResponse(HttpVersion.HTTP_1_1, "Connection: keep-alive\r\nConnection: CLOSE\r\n");
        checkClientResponse(HttpVersion.HTTP_1_0, "");
    }

    private void checkClientResponse(HttpVersion version, String fields) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            try {
                free(sendAndOutBound(pipe, get("/first", null), get("/not-guaranteed", null)));
                List<HttpObject> responses = receiveAndIntBound(pipe, ascii(version.text() + " 200 OK\r\n" + fields + "Content-Length: 3\r\n\r\nabcHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"));
                try {
                    assertEquals(1, responses.size(), "response after close was delivered");
                    assertEquals("abc", ((FullHttpResponse) responses.get(0)).content().getString(0, 3, StandardCharsets.US_ASCII));
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                    cleanErrors(pipe);
                } finally {
                    free(responses);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void sentCloseWaitsForTheCorrespondingFinalResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            try {
                free(sendAndOutBound(pipe, get("/first", null), get("/last", "close")));
                free(receiveAndIntBound(pipe, ascii("HTTP/1.1 204 No Content\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n")));
                assertFalse(pipe.channel().isClose(), "closed before the final response to /last");

                List<HttpObject> response = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"));
                try {
                    assertEquals(1, response.size());
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                    cleanErrors(pipe);
                } finally {
                    free(response);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void requestAfterSentCloseIsRejectedBeforeWirePublication() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            try {
                free(sendAndOutBound(pipe, get("/last", "close")));
                try {
                    free(sendAndOutBound(pipe, get("/forbidden", null)));
                } catch (Exception expected) {
                    // The outbound error queue is checked independently of send-future timing.
                }

                assertFalse(pipe.channelOutboundErrors().isEmpty(), "request after close was accepted");
                assertTrue(drainQueue(pipe.channelOutbound()).isEmpty());
            } finally {
                close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager neta, boolean server) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            ctx.addLast("http", limits, server ? new HttpServerDuplex() : new HttpClientDuplex());
            ctx.addLastDecoder("aggregate", limits, server ? new HttpRequestAggregator() : new HttpResponseAggregator());
        }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private static String request(String uri, HttpVersion version, String fields) {
        return "GET " + uri + " " + version.text() + "\r\nHost: localhost\r\n" + fields + "\r\n";
    }

    private static FullHttpRequest get(String uri, String option) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, uri);
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        if (option != null) {
            request.addHeader(HttpHeaderNames.CONNECTION, option);
        }
        return request;
    }

    private static FullHttpResponse response(HttpVersion version, String option) {
        FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK, ascii("abc"));
        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
        if (option != null) {
            response.addHeader(HttpHeaderNames.CONNECTION, option);
        }
        return response;
    }

    private void cleanErrors(VirtualPipe pipe) {
        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
