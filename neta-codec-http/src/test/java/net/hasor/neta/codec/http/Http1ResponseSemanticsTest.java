/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "{0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("versions")
public class Http1ResponseSemanticsTest extends AbstractHttpTest {
    public static Collection<Object[]> versions() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0 }, new Object[] { HttpVersion.HTTP_1_1 });
    }

    private final HttpVersion version;

    public Http1ResponseSemanticsTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    public void headLengthDoesNotConsumeNextResponseAcrossEverySplit() throws Throwable {
        assertClientSequence("200 OK\r\n" + keepAliveFields() + "Content-Length: 9999999999\r\n\r\n", "Content-Length", "9999999999");
    }

    @Test
    public void headTransferEncodingRequiresHttp11() throws Throwable {
        if (this.version == HttpVersion.HTTP_1_1) {
            assertClientSequence("200 OK\r\nTransfer-Encoding: chunked\r\n\r\n", "Transfer-Encoding", "chunked");
        } else {
            rejectHttp10TransferEncoding(HttpMethod.HEAD, "200 OK", "Content-Length: 5\r\n");
        }
    }

    @Test
    public void getNotModifiedTransferEncodingRequiresHttp11() throws Throwable {
        if (this.version == HttpVersion.HTTP_1_1) {
            assertClientSequence(HttpMethod.GET, "304 Not Modified\r\nTransfer-Encoding: chunked\r\n\r\n", "Transfer-Encoding", "chunked");
        } else {
            rejectHttp10TransferEncoding(HttpMethod.GET, "304 Not Modified", "");
            rejectHttp10TransferEncoding(HttpMethod.GET, "204 No Content", "");
        }
    }

    private void rejectHttp10TransferEncoding(HttpMethod method, String status, String fields) throws Throwable {
        String first = "HTTP/1.0 " + status + "\r\nConnection: keep-alive\r\n" + fields + "tRaNsFeR-EnCoDiNg: chunked\r\n\r\n";
        String next = "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc";
        autoCloseNeta(neta -> {
            for (int split = 0; split <= first.indexOf("chunked") + "chunked".length(); split++) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ctx.addLast("http", new HttpClientDuplex());
                    ctx.addLast("aggregate", new HttpClientDuplexAggregator());
                }, VrtSoConfig.asClient());

                List<HttpObject> objects = new ArrayList<>();
                try {
                    FullHttpRequest firstRequest = request(method);
                    firstRequest.protocolVersion(HttpVersion.HTTP_1_1);
                    FullHttpRequest nextRequest = request(HttpMethod.GET);
                    nextRequest.protocolVersion(HttpVersion.HTTP_1_1);
                    free(sendAndOutBound(pipe, firstRequest, nextRequest));
                    objects.addAll(receiveAndIntBound(pipe, ascii(first.substring(0, split))));
                    objects.addAll(receiveAndIntBound(pipe, ascii(first.substring(split) + next)));

                    assertTrue(objects.isEmpty(), "split=" + split);
                    HttpBadRequestException failure = assertInstanceOf(HttpBadRequestException.class, pipe.channelInboundErrors().peek());
                    assertEquals("Transfer-Encoding in HTTP/1.0", failure.getMessage());
                    assertTrue(pipe.channel().isClose(), "split=" + split);
                } finally {
                    free(objects);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void informationalResponsesDoNotConsumeTheHeadRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("http", new HttpClientDuplex());
                ctx.addLast("aggregate", new HttpClientDuplexAggregator());
            }, VrtSoConfig.asClient());
            try {
                free(sendAndOutBound(pipe, request(HttpMethod.HEAD), request(HttpMethod.GET)));
                String wire = this.version.text() + " 100 Continue\r\n" + keepAliveFields() + "\r\n" + this.version.text() + " 103 Early Hints\r\n" + keepAliveFields() + "Link: </a>\r\n\r\n" + this.version.text() + " 200 OK\r\n" + keepAliveFields() + "Content-Length: 12\r\n\r\n" + this.version.text() + " 200 OK\r\n" + keepAliveFields() + "Content-Length: 3\r\n\r\nabc";
                List<HttpObject> objects = receiveAndIntBound(pipe, ascii(wire));

                try {
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertEquals(4, objects.size());
                    assertEquals(100, ((FullHttpResponse) objects.get(0)).status().code());
                    assertEquals(103, ((FullHttpResponse) objects.get(1)).status().code());
                    assertEquals(0, ((FullHttpResponse) objects.get(2)).content().readableBytes());
                    assertEquals("abc", ((FullHttpResponse) objects.get(3)).content().getString(0, 3, StandardCharsets.US_ASCII));
                } finally {
                    free(objects);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void successfulConnectIgnoresFramingAndPreservesCoalescedTunnelBytes() throws Throwable {
        String wire = this.version.text() + " 200 Connection Established\r\nContent-Length: invalid\r\nTransfer-Encoding: nonsense\r\n\r\ntunnel-data";
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ctx.addLast("http", new HttpClientDuplex());
                    ctx.addLast("aggregate", new HttpClientDuplexAggregator());
                }, VrtSoConfig.asClient());

                List<HttpObject> objects = new ArrayList<>();

                try {
                    free(sendAndOutBound(pipe, request(HttpMethod.CONNECT)));
                    objects.addAll(receiveAndIntBound(pipe, ascii(wire.substring(0, split))));
                    objects.addAll(receiveAndIntBound(pipe, ascii(wire.substring(split))));

                    assertTrue(pipe.channelInboundErrors().isEmpty(), "split=" + split + ": " + pipe.channelInboundErrors());
                    assertInstanceOf(FullHttpResponse.class, objects.get(0));
                    assertEquals(0, ((FullHttpResponse) objects.get(0)).content().readableBytes());

                    StringBuilder raw = new StringBuilder();
                    for (int i = 1; i < objects.size(); i++) {
                        assertInstanceOf(HttpByteBuf.class, objects.get(i));
                        ByteBuf bytes = ((HttpByteBuf) objects.get(i)).content();
                        raw.append(bytes.getString(0, bytes.readableBytes(), StandardCharsets.US_ASCII));
                    }

                    assertEquals("tunnel-data", raw.toString());

                    List<ByteBuf> outbound = sendAndOutBound(pipe, DefaultHttpByteBuf.newInstance(ascii("outbound"), 0));
                    assertEquals("outbound", text(outbound));
                } finally {
                    free(objects);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void unsuccessfulConnectRemainsAnHttpExchange() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("http", new HttpClientDuplex());
                ctx.addLast("aggregate", new HttpClientDuplexAggregator());
            }, VrtSoConfig.asClient());
            try {
                free(sendAndOutBound(pipe, request(HttpMethod.CONNECT), request(HttpMethod.GET)));
                List<HttpObject> objects = receiveAndIntBound(pipe, ascii(this.version.text() + " 407 Proxy Authentication Required\r\n" + keepAliveFields() + "Content-Length: 2\r\n\r\nno" + this.version.text() + " 200 OK\r\n" + keepAliveFields() + "Content-Length: 3\r\n\r\nyes"));
                try {
                    assertEquals(2, objects.size());
                    assertEquals("no", ((FullHttpResponse) objects.get(0)).content().getString(0, 2, StandardCharsets.US_ASCII));
                    assertEquals("yes", ((FullHttpResponse) objects.get(1)).content().getString(0, 3, StandardCharsets.US_ASCII));
                } finally {
                    free(objects);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void unframedResponseBodyDoesNotRequireConnectionCloseHeader() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpClientDuplex()), VrtSoConfig.asClient());
            List<HttpObject> objects = new ArrayList<>();

            try {
                free(sendAndOutBound(pipe, request(HttpMethod.GET)));
                objects.addAll(receiveAndIntBound(pipe, ascii(this.version.text() + " 200 OK\r\n\r\nfirst")));
                objects.addAll(receiveAndIntBound(pipe, ascii("second")));
                StringBuilder content = new StringBuilder();
                for (HttpObject object : objects) {
                    assertFalse(object instanceof LastHttpContent);
                    if (object instanceof HttpContent) {
                        ByteBuf bytes = ((HttpContent) object).content();
                        content.append(bytes.getString(0, bytes.readableBytes(), StandardCharsets.US_ASCII));
                    }
                }

                assertEquals("firstsecond", content.toString());
            } finally {
                free(objects);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void idleClientDiscardsSplitEmptyLinesAndKeepsTheConnection() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("http", new HttpClientDuplex());
                ctx.addLast("aggregate", new HttpClientDuplexAggregator());
            }, VrtSoConfig.asClient());
            List<HttpObject> responses = new ArrayList<>();
            try {
                for (int round = 0; round < 2; round++) {
                    responses.addAll(receiveAndIntBound(pipe, ascii("\r")));
                    responses.addAll(receiveAndIntBound(pipe, ascii("\n\r")));
                    responses.addAll(receiveAndIntBound(pipe, ascii("\n")));
                    assertEquals(round, responses.size());
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                    assertFalse(pipe.channel().isClose());

                    free(sendAndOutBound(pipe, request(HttpMethod.GET)));
                    String body = Integer.toString(round);
                    responses.addAll(receiveAndIntBound(pipe, ascii(this.version.text() + " 200 OK\r\n" + keepAliveFields() + "Content-Length: 1\r\n\r\n" + body)));
                    assertEquals(round + 1, responses.size());
                    assertEquals(body, new String(((FullHttpResponse) responses.get(round)).content().asByteArray(), StandardCharsets.US_ASCII));
                }
                assertTrue(pipe.channelInboundErrors().isEmpty());
            } finally {
                free(responses);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void unsolicitedResponseIsNotAcceptedByClientDuplex() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpClientDuplex()), VrtSoConfig.asClient());
            List<HttpObject> objects = receiveAndIntBound(pipe, ascii(this.version.text() + " 200 OK\r\nContent-Length: 0\r\n\r\n"));

            try {
                assertTrue(objects.isEmpty());
                assertFalse(pipe.channelInboundErrors().isEmpty());
            } finally {
                free(objects);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void serverSuppressesHeadBodyButPreservesGetResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
            try {
                free(receiveAndIntBound(pipe, ascii("HEAD / " + this.version.text() + "\r\nHost: localhost\r\n" + keepAliveFields() + "\r\nGET / " + this.version.text() + "\r\nHost: localhost\r\n" + keepAliveFields() + "\r\n")));
                DefaultFullHttpResponse first = new DefaultFullHttpResponse(this.version, HttpStatus.OK, ascii("head-body"));
                first.addHeader(HttpHeaderNames.CONTENT_LENGTH, "9");
                keepAlive(first);
                DefaultFullHttpResponse second = new DefaultFullHttpResponse(this.version, HttpStatus.OK, ascii("get-body"));
                second.addHeader(HttpHeaderNames.CONTENT_LENGTH, "8");
                keepAlive(second);
                String output = text(sendAndOutBound(pipe, first, second));
                assertEquals(this.version.text() + " 200 OK\r\ncontent-length: 9\r\n" + keepAliveFields() + "\r\n" + this.version.text() + " 200 OK\r\ncontent-length: 8\r\n" + keepAliveFields() + "\r\nget-body", output);
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void lowercaseMethodsDoNotAcquireHeadOrConnectSemantics() throws Throwable {
        autoCloseNeta(neta -> {
            for (String method : new String[] { "head", "connect" }) {
                VirtualPipe server = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
                VirtualPipe client = openVirtualPipe(neta, ctx -> {
                    ctx.addLast("http", new HttpClientDuplex());
                    ctx.addLastDecoder("aggregate", new HttpResponseAggregator());
                }, VrtSoConfig.asClient());

                try {
                    List<HttpObject> inbound = receiveAndIntBound(server, ascii(method + " / " + this.version.text() + "\r\nHost: localhost\r\n\r\n"));
                    try {
                        assertEquals(method, ((HttpRequest) inbound.get(0)).method().name());
                    } finally {
                        free(inbound);
                    }

                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(this.version, HttpStatus.OK, ascii("abc"));
                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
                    String encoded = text(sendAndOutBound(server, response));
                    assertEquals(this.version.text() + " 200 OK\r\ncontent-length: 3\r\n" + closeFields() + "\r\nabc", encoded);

                    free(sendAndOutBound(client, request(HttpMethod.valueOf(method))));
                    List<HttpObject> decoded = receiveAndIntBound(client, ascii(encoded));
                    try {
                        assertEquals(1, decoded.size());
                        FullHttpResponse full = (FullHttpResponse) decoded.get(0);
                        assertEquals("abc", full.content().getString(0, 3, StandardCharsets.US_ASCII));
                        assertFalse(client.channel().findProtoContext(HttpContextImpl.class).isTransparentMode());
                        assertFalse(server.channel().findProtoContext(HttpContextImpl.class).isTransparentMode());
                    } finally {
                        free(decoded);
                    }
                } finally {
                    server.channel().closeNow();
                    client.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void methodNotAllowedRequiresAllowInFullAndStagedResponses() throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            for (String allow : new String[] { null, "", "GET, HEAD" }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
                    try {
                        free(receiveAndIntBound(pipe, ascii("GET / " + this.version.text() + "\r\nHost: localhost\r\n\r\n")));
                        HttpHeaders headers = staged ? new DefaultLastHttpHeaders() : new DefaultFullHttpResponse(this.version, HttpStatus.METHOD_NOT_ALLOWED);
                        if (allow != null) {
                            headers.addHeader(HttpHeaderNames.ALLOW, allow);
                        }

                        String start = staged ? text(sendAndOutBound(pipe, new DefaultHttpResponse(this.version, HttpStatus.METHOD_NOT_ALLOWED))) : "";
                        if (allow == null) {
                            ExecutionException failure = assertThrows(ExecutionException.class, () -> sendAndOutBound(pipe, headers));
                            assertInstanceOf(HttpProtocolStateException.class, failure.getCause());
                            assertTrue(failure.getCause().getMessage().contains("Allow"));
                            assertTrue(pipe.channelOutbound().isEmpty());
                        } else {
                            String response = start + text(sendAndOutBound(pipe, headers));
                            assertTrue(response.startsWith(this.version.text() + " 405 "), response);
                            assertTrue(response.contains("\r\nallow: " + allow + "\r\n"), response);
                            assertTrue(response.endsWith("\r\n\r\n"), response);
                        }
                    } finally {
                        pipe.channel().closeNow();
                    }
                });
            }
        }
    }

    @Test
    public void serverNoContentAndNotModifiedHaveNoPayload() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
            try {
                for (HttpStatus status : new HttpStatus[] { HttpStatus.NO_CONTENT, HttpStatus.NOT_MODIFIED }) {
                    free(receiveAndIntBound(pipe, ascii("GET / " + this.version.text() + "\r\nHost: localhost\r\n" + keepAliveFields() + "\r\n")));
                    ByteBuf content = ascii("unused");
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(this.version, status, content);
                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "6");
                    if (status == HttpStatus.NO_CONTENT) {
                        response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                    }
                    keepAlive(response);

                    assertEquals(this.version.text() + " " + status.code() + " " + status.reasonPhrase() + "\r\n" + (status == HttpStatus.NOT_MODIFIED ? "content-length: 6\r\n" : "") + keepAliveFields() + "\r\n", text(sendAndOutBound(pipe, response)));
                    assertTrue(content.isFree());
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void stagedHeadSuppressesEveryBodyPartAndChunkTerminator() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
            try {
                free(receiveAndIntBound(pipe, ascii("HEAD / " + this.version.text() + "\r\nHost: localhost\r\n\r\n")));
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                boolean chunked = this.version == HttpVersion.HTTP_1_1;
                headers.addHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : "6");
                String header = text(sendAndOutBound(pipe, new DefaultHttpResponse(this.version, HttpStatus.OK), headers));
                assertEquals(this.version.text() + " 200 OK\r\n" + (chunked ? "transfer-encoding: chunked" : "content-length: 6") + "\r\n" + closeFields() + "\r\n", header);

                DefaultHttpContent first = new DefaultHttpContent(ascii("abc"));
                DefaultLastHttpContent last = new DefaultLastHttpContent(ascii("def"));
                assertEquals("", text(sendAndOutBound(pipe, first, last)));
                assertNull(first.content());
                assertNull(last.content());
                assertNull(pipe.channel().findProtoContext(HttpContextImpl.class).responseMethod(false));
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void successfulConnectResponseStartsServerTunnel() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());
            try {
                free(receiveAndIntBound(pipe, ascii("CONNECT localhost:443 " + this.version.text() + "\r\nHost: localhost:443\r\n\r\n")));
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(this.version, HttpStatus.OK, ascii("unused"));
                response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "invalid");
                response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                assertEquals(this.version.text() + " 200 OK\r\n\r\n", text(sendAndOutBound(pipe, response)));

                List<HttpObject> inbound = receiveAndIntBound(pipe, ascii("raw-inbound"));
                try {
                    assertEquals(1, inbound.size());
                    ByteBuf bytes = ((HttpByteBuf) inbound.get(0)).content();
                    assertEquals("raw-inbound", bytes.getString(0, bytes.readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    free(inbound);
                }

                assertEquals("raw-outbound", text(sendAndOutBound(pipe, DefaultHttpByteBuf.newInstance(ascii("raw-outbound"), 0))));
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void oneSlotOutputAcceptsFullHeadWithoutReservingBodySlots() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            HttpResponseEncoder encoder = new HttpResponseEncoder() {
                @Override
                public void onInit(String name, int poolSize, ProtoContext ctx) {
                    super.onInit(name, poolSize, ctx);
                    context[0] = ctx;
                }
            };
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("request", new HttpRequestDecoder());
                ctx.addLastEncoder("response", encoder);
            }, VrtSoConfig.asServer());
            ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
            ProtoQueue<ByteBuf> dst = new ProtoQueue<>(1);

            try {
                free(receiveAndIntBound(pipe, ascii("HEAD / " + this.version.text() + "\r\nHost: localhost\r\n\r\n")));
                ByteBuf body = ascii("unused");
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(this.version, HttpStatus.OK, body);
                response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "6");

                assertTrue(src.offerMessage(response));
                assertEquals(ProtoStatus.Next, encoder.onMessage(context[0], src, dst));
                assertFalse(src.hasMore());
                assertEquals(1, dst.queueSize());
                assertEquals(this.version.text() + " 200 OK\r\ncontent-length: 6\r\n" + closeFields() + "\r\n", text(dst.takeMessage()));
                assertTrue(body.isFree());
            } finally {
                src.clearAndRelease();
                dst.clearAndRelease();
                pipe.channel().closeNow();
            }
        });
    }

    private void assertClientSequence(String firstResponse, String field, String value) throws Throwable {
        assertClientSequence(HttpMethod.HEAD, firstResponse, field, value);
    }

    private void assertClientSequence(HttpMethod firstMethod, String firstResponse, String field, String value) throws Throwable {
        String wire = this.version.text() + " " + firstResponse + this.version.text() + " 200 OK\r\n" + keepAliveFields() + "Content-Length: 3\r\n\r\nabc";
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ctx.addLast("http", new HttpClientDuplex());
                    ctx.addLast("aggregate", new HttpClientDuplexAggregator());
                }, VrtSoConfig.asClient());

                List<HttpObject> objects = new ArrayList<>();

                try {
                    free(sendAndOutBound(pipe, request(firstMethod), request(HttpMethod.GET)));
                    objects.addAll(receiveAndIntBound(pipe, ascii(wire.substring(0, split))));
                    objects.addAll(receiveAndIntBound(pipe, ascii(wire.substring(split))));

                    assertTrue(pipe.channelInboundErrors().isEmpty(), "split=" + split + ": " + pipe.channelInboundErrors());
                    assertEquals(2, objects.size(), "split=" + split);
                    FullHttpResponse first = (FullHttpResponse) objects.get(0);
                    FullHttpResponse second = (FullHttpResponse) objects.get(1);
                    assertEquals(value, first.getString(field));
                    assertEquals(0, first.content().readableBytes());
                    assertEquals("abc", second.content().getString(0, 3, StandardCharsets.US_ASCII));
                } finally {
                    free(objects);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private FullHttpRequest request(HttpMethod method) {
        FullHttpRequest request = new DefaultFullHttpRequest(this.version, method, method == HttpMethod.CONNECT ? "localhost:443" : "/", ByteBuf.EMPTY);
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        keepAlive(request);
        return request;
    }

    private void keepAlive(HttpHeaders headers) {
        if (this.version == HttpVersion.HTTP_1_0) {
            headers.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
        }
    }

    private String keepAliveFields() {
        return this.version == HttpVersion.HTTP_1_0 ? "connection: keep-alive\r\n" : "";
    }

    private String closeFields() {
        return this.version == HttpVersion.HTTP_1_0 ? "connection: close\r\n" : "";
    }
}
