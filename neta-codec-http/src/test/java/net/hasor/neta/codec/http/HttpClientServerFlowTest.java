/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.ref.Tuple;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpClientServerFlowTest extends AbstractHttpTest {
    private       long              activeAllocations;
    private final List<HttpHeaders> receivedHeaders = new ArrayList<>();

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        for (HttpHeaders headers : this.receivedHeaders) {
            assertEquals(0, headers.headerSize(), "consumer must release the complete received message");
        }

        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "test-owned HTTP objects must be released");
    }

    private List<HttpObject> recordReceived(List<HttpObject> messages) {
        for (HttpObject message : messages) {
            if (message instanceof HttpHeaders) {
                this.receivedHeaders.add((HttpHeaders) message);
            }
        }
        return messages;
    }

    @Override
    protected List<HttpObject> clientSendRequestObjects(VirtualPipe pipe, HttpObject... messages) throws Throwable {
        return recordReceived(super.clientSendRequestObjects(pipe, messages));
    }

    @Override
    protected List<HttpObject> serverSendResponseObjects(VirtualPipe pipe, HttpObject... messages) throws Throwable {
        return recordReceived(super.serverSendResponseObjects(pipe, messages));
    }

    @Test
    public void serverInformationalResponsesPreserveHeadCorrelation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
            try {
                free(receiveAndIntBound(pipe, ascii("HEAD / HTTP/1.1\r\nHost: localhost\r\n\r\n")));
                for (HttpStatus status : new HttpStatus[] { HttpStatus.CONTINUE, new HttpStatus(103, "Early Hints"), HttpStatus.OK }) {
                    ByteBuf content = ascii("not-on-wire");
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "11");
                    if (status.code() < 200) {
                        response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                    }
                    String output = text(sendAndOutBound(pipe, response));
                    assertEquals("HTTP/1.1 " + status.code() + " " + status.reasonPhrase() + "\r\n" + (status.code() < 200 ? "" : "content-length: 11\r\n") + "\r\n", output);
                    assertTrue(content.isFree());
                }

                assertNull(pipe.channel().findProtoContext(HttpContextImpl.class).responseMethod(false));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void testClientEncoderToServerDecoderCompletesNormalRequestResponseFlow() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
                ctx.addLastDecoder("resp-agg", new HttpResponseAggregator());
            }, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
                ctx.addLast("server-agg", new HttpServerDuplexAggregator(16));
            });

            // batch_1
            List<HttpObject> batch1 = clientSendRequestObjects(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/flow"),//
                    joinHeaders(DefaultLastHttpHeaders.class,//
                            Tuple.of(HttpHeaderNames.HOST, "example.com"),//
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "4")),//
                    new DefaultLastHttpContent(ascii("Wiki")));

            try {
                assertEquals(1, batch1.size());
                assertInstanceOf(FullHttpRequest.class, batch1.get(0));
                FullHttpRequest request = (FullHttpRequest) batch1.get(0);
                assertEquals(HttpMethod.POST, request.method());
                assertEquals("/flow", request.uri());
                assertEquals("example.com", request.getString(HttpHeaderNames.HOST));
                assertEquals("4", request.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("Wiki", utf8(request.content()));
            } finally {
                free(batch1);
            }

            // batch_2
            DefaultFullHttpResponse res = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CREATED, ascii("done"));
            res.addHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain");
            res.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
            List<HttpObject> batch_2 = serverSendResponseObjects(pipe, res);
            try {
                assertEquals(1, batch_2.size());
                assertInstanceOf(FullHttpResponse.class, batch_2.get(0));
                FullHttpResponse fullResponse = (FullHttpResponse) batch_2.get(0);
                assertEquals(HttpStatus.CREATED, fullResponse.status());
                assertEquals("text/plain", fullResponse.getString(HttpHeaderNames.CONTENT_TYPE));
                assertEquals("4", fullResponse.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("done", utf8(fullResponse.content()));
            } finally {
                free(batch_2);
            }
        });
    }

    @Test
    public void testClientServerFlowHandlesExpectContinueBeforeSendingRequestBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
                ctx.addLastDecoder("resp-agg", new HttpResponseAggregator());
            }, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
                ctx.addLast("server-agg", new HttpServerDuplexAggregator(16));
            });

            List<HttpObject> beforeBody = clientSendRequestObjects(pipe,//
                    new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/continue"),//
                    joinHeaders(DefaultLastHttpHeaders.class, //
                            Tuple.of(HttpHeaderNames.HOST, "example.com"), //
                            Tuple.of(HttpHeaderNames.EXPECT, HttpHeaderValues.CONTINUE), //
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "4")));
            assertTrue(beforeBody.isEmpty());

            List<HttpObject> provisionalResponses = recordReceived(drainQueue(pipe.clientInbound()));
            try {
                assertEquals(1, provisionalResponses.size());
                assertInstanceOf(FullHttpResponse.class, provisionalResponses.get(0));
                FullHttpResponse provisional = (FullHttpResponse) provisionalResponses.get(0);
                assertEquals(HttpStatus.CONTINUE, provisional.status());
                assertNull(provisional.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", utf8(provisional.content()));
            } finally {
                free(provisionalResponses);
            }

            pipe.client().sendData(new DefaultLastHttpContent(ascii("Wiki"))).get();
            waitUntil(() -> !pipe.serverInbound().isEmpty() || !pipe.serverInboundErrors().isEmpty() || !pipe.clientOutboundErrors().isEmpty(), 200L);
            List<HttpObject> requests = recordReceived(drainQueue(pipe.serverInbound()));
            try {
                assertEquals(1, requests.size());
                assertInstanceOf(FullHttpRequest.class, requests.get(0));
                FullHttpRequest request = (FullHttpRequest) requests.get(0);
                assertEquals(HttpMethod.POST, request.method());
                assertEquals("/continue", request.uri());
                assertEquals("Wiki", utf8(request.content()));
            } finally {
                free(requests);
            }

            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("ack!"));
            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");

            List<HttpObject> finalResponses = serverSendResponseObjects(pipe, response);
            try {
                assertEquals(1, finalResponses.size());
                assertInstanceOf(FullHttpResponse.class, finalResponses.get(0));
                FullHttpResponse finalResponse = (FullHttpResponse) finalResponses.get(0);
                assertEquals(HttpStatus.OK, finalResponse.status());
                assertEquals("ack!", utf8(finalResponse.content()));
            } finally {
                free(finalResponses);
            }
        });
    }

    @Test
    public void testClientServerFlowAutoRepliesExpectationFailedForUnsupportedExpectation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
                ctx.addLastDecoder("resp-agg", new HttpResponseAggregator());
            }, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
                ctx.addLast("server-agg", new HttpServerDuplexAggregator(16));
            });

            List<HttpObject> requests = clientSendRequestObjects(pipe,//
                    new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/expectation"),//
                    joinHeaders(DefaultLastHttpHeaders.class,//
                            Tuple.of(HttpHeaderNames.HOST, "example.com"),//
                            Tuple.of(HttpHeaderNames.EXPECT, "custom-check"),//
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "4")),//
                    new DefaultLastHttpContent(ascii("Wiki")));
            assertTrue(requests.isEmpty());

            List<HttpObject> responses = recordReceived(drainQueue(pipe.clientInbound()));
            try {
                assertEquals(1, responses.size());
                assertInstanceOf(FullHttpResponse.class, responses.get(0));
                FullHttpResponse response = (FullHttpResponse) responses.get(0);
                assertEquals(HttpStatus.EXPECTATION_FAILED, response.status());
                assertEquals("0", response.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", utf8(response.content()));
            } finally {
                free(responses);
            }
        });
    }

    @Test
    public void testClientServerFlowAutoRepliesRequestEntityTooLarge() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
                ctx.addLastDecoder("resp-agg", new HttpResponseAggregator());
            }, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
                ctx.addLast("server-agg", new HttpServerDuplexAggregator(2));
            });

            List<HttpObject> requests = clientSendRequestObjects(pipe,//
                    new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/oversize"),//
                    joinHeaders(DefaultLastHttpHeaders.class, //
                            Tuple.of(HttpHeaderNames.HOST, "example.com"),//
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "4")),//
                    new DefaultLastHttpContent(ascii("Wiki")));
            assertTrue(requests.isEmpty());

            List<HttpObject> responses = recordReceived(drainQueue(pipe.clientInbound()));
            try {
                assertEquals(1, responses.size());
                assertInstanceOf(FullHttpResponse.class, responses.get(0));
                FullHttpResponse response = (FullHttpResponse) responses.get(0);
                assertEquals(HttpStatus.REQUEST_ENTITY_TOO_LARGE, response.status());
                assertEquals("0", response.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", utf8(response.content()));
            } finally {
                free(responses);
            }
        });
    }
}
