/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpBodyCodingDecoder.DecodingStream;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class HttpBodyCodingPipelineTest extends AbstractHttpTest {
    @Test
    void bootNegotiatesOnlyEnabledCodingsAndPreservesUncompressedLength() throws Throwable {
        autoCloseNeta(manager -> {
            var client = HttpBoot.client().onHttp(ctx -> {
            }).build();
            var server = HttpBoot.server().compression(HttpBodyCoding.DEFLATE).onHttp(ctx -> {
            }).build();
            VirtualPipe pipe = openVirtualPipe(manager, client, server);
            try {
                for (boolean allowDeflate : new boolean[] { true, false }) {
                    String accept = allowDeflate ? "gzip, deflate;q=0.5" : "gzip, deflate;q=0, *;q=1";
                    var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
                    request.addHeader("host", "example.test").addHeader("accept-encoding", accept);
                    pipe.client().sendData(request).get(5, TimeUnit.SECONDS);
                    waitForEnd(pipe.serverInbound(), 0);
                    free(drainQueue(pipe.serverInbound()));

                    var response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("hello"));
                    pipe.server().sendData(response.addHeader("content-length", "5")).get(5, TimeUnit.SECONDS);
                    waitForEnd(pipe.clientInbound(), 0);
                    List<HttpObject> received = drainQueue(pipe.clientInbound());
                    try {
                        HttpHeaders fields = headers(received, 0);
                        if (allowDeflate) {
                            assertEquals("deflate", fields.getString("content-encoding"));
                            assertEquals("chunked", fields.getString("transfer-encoding"));
                            assertFalse(fields.containsHeader("content-length"));
                        } else {
                            assertFalse(fields.containsHeader("content-encoding"));
                            assertEquals("5", fields.getString("content-length"));
                            assertEquals("hello", payload(received, 0));
                        }
                    } finally {
                        free(received);
                    }
                }
            } finally {
                pipe.client().closeNow();
                pipe.server().closeNow();
            }
        });
    }

    @Test
    void http1StreamsThroughChunkedCompressionWithTrailersAndOneSlot() throws Throwable {
        autoCloseNeta(manager -> {
            var client = HttpBoot.client().queues(oneSlot()).decodedChunkBytes(1025).compression().maxDecodedBytes(1L << 32).onHttp(ctx -> {
            }).build();
            var server = HttpBoot.server().queues(oneSlot()).compression(HttpBodyCoding.GZIP).onHttp(ctx -> {
            }).build();
            VirtualPipe pipe = openVirtualPipe(manager, client, server);
            try {
                pipe.client().sendData(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/").addHeader("host", "example.test")).get(5, TimeUnit.SECONDS);
                waitForEnd(pipe.serverInbound(), 0);
                List<HttpObject> request = drainQueue(pipe.serverInbound());
                try {
                    assertEquals("gzip, deflate", headers(request, 0).getString("accept-encoding"));
                } finally {
                    free(request);
                }

                String body = "incremental response ".repeat(2048);
                pipe.server().sendData(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK)).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultLastHttpHeaders().addHeader("content-length", Integer.toString(body.length())).addHeader("etag", "\"binary\"").addHeader("trailer", "x-end")).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultHttpContent(ascii(body))).get(5, TimeUnit.SECONDS);

                assertTrue(waitUntil(() -> pipe.clientInbound().stream().anyMatch(message -> message instanceof HttpContent chunk && chunk.content() != null && chunk.content().readableBytes() > 0), 5000), () -> "expected decoded content before the terminal object: " + describe(pipe));
                assertFalse(pipe.clientInbound().stream().anyMatch(message -> message instanceof LastHttpContent));
                pipe.server().sendData(new DefaultTrailerHttpHeaders().addHeader("x-end", "done")).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultLastHttpContent(ByteBuf.EMPTY)).get(5, TimeUnit.SECONDS);
                waitForEnd(pipe.clientInbound(), 0);

                List<HttpObject> response = drainQueue(pipe.clientInbound());
                try {
                    HttpHeaders fields = headers(response, 0);
                    assertEquals("chunked", fields.getString("transfer-encoding"));
                    assertEquals("accept-encoding", fields.getString("vary"));
                    assertEquals("W/\"binary\"", fields.getString("etag"));
                    assertFalse(fields.containsHeader("content-length"));
                    assertFalse(fields.containsHeader("content-encoding"));
                    int largest = response.stream().filter(HttpContent.class::isInstance).map(HttpContent.class::cast).mapToInt(chunk -> chunk.content().readableBytes()).max().orElseThrow();
                    assertEquals(1025, largest);
                    assertEquals(body, payload(response, 0));
                    TrailerHttpHeaders trailers = assertInstanceOf(TrailerHttpHeaders.class, response.get(response.size() - 2));
                    assertEquals("done", trailers.getString("x-end"));
                } finally {
                    free(response);
                }
            } finally {
                free(drainQueue(pipe.clientInbound()));
                free(drainQueue(pipe.serverInbound()));
                pipe.client().closeNow();
                pipe.server().closeNow();
            }
        });
    }

    @Test
    void http10UsesConnectionCloseForCompressedStreamingResponse() throws Throwable {
        autoCloseNeta(manager -> {
            CompletableFuture<NetChannel> requestReceived = new CompletableFuture<>();
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLast("coding", new HttpBodyCodingDuplex());
                ctx.addLastDecoder("request", (context, src, dst) -> {
                    while (src.hasMore()) {
                        HttpObject part = (HttpObject) src.takeMessage();
                        part.release();
                        if (part instanceof LastHttpContent) {
                            requestReceived.complete((NetChannel) context.getChannel());
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, TcpProvider.newConfig());

            try (Socket socket = new Socket("127.0.0.1", listener.getListenPort())) {
                socket.setSoTimeout(5000);
                socket.getOutputStream().write("GET / HTTP/1.0\r\nAccept-Encoding: gzip\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                NetChannel server = requestReceived.get(5, TimeUnit.SECONDS);
                server.sendData(new DefaultHttpResponse(HttpVersion.HTTP_1_0, HttpStatus.OK)).get(5, TimeUnit.SECONDS);
                server.sendData(new DefaultLastHttpHeaders().addHeader("content-length", "6")).get(5, TimeUnit.SECONDS);
                server.sendData(new DefaultHttpContent(ascii("abc"))).get(5, TimeUnit.SECONDS);
                server.sendData(new DefaultLastHttpContent(ascii("def"))).get(5, TimeUnit.SECONDS);

                byte[] wire = socket.getInputStream().readAllBytes();
                String wireText = new String(wire, StandardCharsets.ISO_8859_1);
                int separator = wireText.indexOf("\r\n\r\n");
                assertTrue(separator > 0, wireText);
                String headers = wireText.substring(0, separator);
                assertTrue(headers.contains("connection: close"), headers);
                assertTrue(headers.contains("content-encoding: gzip"), headers);
                assertFalse(headers.contains("transfer-encoding"), headers);
                assertFalse(headers.contains("content-length"), headers);
                int bodyStart = separator + 4;
                try (GZIPInputStream body = new GZIPInputStream(new ByteArrayInputStream(wire, bodyStart, wire.length - bodyStart))) {
                    assertEquals("abcdef", new String(body.readAllBytes(), StandardCharsets.US_ASCII));
                }
            }
        });
    }

    @Test
    void http2NegotiatesAndTransformsInterleavedResponsesPerStream() throws Throwable {
        autoCloseNeta(manager -> {
            Map<Long, String> wireCodings = new ConcurrentHashMap<>();
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                addHttp2(ctx, false);
                ctx.addLastDecoder("observe-coded-headers", (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        Object item = src.takeMessage();
                        if (item instanceof LastHttpHeaders headers && headers.containsHeader("content-encoding")) {
                            wireCodings.put(headers.streamId(), headers.getString("content-encoding"));
                        }
                        dst.offerMessage(item);
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastDecoder("decode-content", oneSlot(), new HttpBodyCodingDecoder());
            }, ctx -> {
                addHttp2(ctx, true);
                ctx.addLast("coding", oneSlot(), new HttpBodyCodingDuplex());
            });
            try {
                pipe.client().sendData(request(1, "gzip;q=0, DEFLATE;q=0.8")).get(5, TimeUnit.SECONDS);
                pipe.client().sendData(request(3, "gzip, deflate;q=0")).get(5, TimeUnit.SECONDS);
                waitForEnd(pipe.serverInbound(), 1);
                waitForEnd(pipe.serverInbound(), 3);
                free(drainQueue(pipe.serverInbound()));

                for (long id : new long[] { 1, 3 }) {
                    pipe.server().sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(id)).get(5, TimeUnit.SECONDS);
                    pipe.server().sendData(new DefaultLastHttpHeaders().addHeader("content-length", "6").streamId(id)).get(5, TimeUnit.SECONDS);
                }
                pipe.server().sendData(new DefaultHttpContent(ascii("abc")).streamId(1)).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultHttpContent(ascii("xyz")).streamId(3)).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultLastHttpContent(ascii("123")).streamId(3)).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultLastHttpContent(ascii("456")).streamId(1)).get(5, TimeUnit.SECONDS);
                assertTrue(waitUntil(() -> pipe.clientInbound().stream().anyMatch(item -> item instanceof LastHttpContent last && last.streamId() == 1), 5000), () -> describe(pipe));
                waitForEnd(pipe.clientInbound(), 3);

                List<HttpObject> response = drainQueue(pipe.clientInbound());
                try {
                    assertEquals(Map.of(1L, "deflate", 3L, "gzip"), wireCodings);
                    assertEquals("abc456", payload(response, 1));
                    assertEquals("xyz123", payload(response, 3));
                    for (long id : new long[] { 1, 3 }) {
                        HttpHeaders fields = headers(response, id);
                        assertEquals("accept-encoding", fields.getString("vary"));
                        assertFalse(fields.containsHeader("transfer-encoding"));
                        assertFalse(fields.containsHeader("content-encoding"));
                        assertFalse(fields.containsHeader("content-length"));
                    }
                } finally {
                    free(response);
                }
            } finally {
                free(drainQueue(pipe.clientInbound()));
                free(drainQueue(pipe.serverInbound()));
                pipe.client().closeNow();
                pipe.server().closeNow();
            }
        });
    }

    @Test
    void invalidCompressedHttp2BodyResetsItsStreamAndKeepsTheConnection() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                addHttp2(ctx, false);
                ctx.addLastDecoder("content-decoder", oneSlot(), new HttpBodyCodingDecoder());
            }, ctx -> addHttp2(ctx, true));
            try {
                pipe.client().sendData(request(1, "gzip")).get(5, TimeUnit.SECONDS);
                pipe.client().sendData(request(3, "gzip")).get(5, TimeUnit.SECONDS);
                waitForEnd(pipe.serverInbound(), 1);
                waitForEnd(pipe.serverInbound(), 3);
                free(drainQueue(pipe.serverInbound()));

                pipe.server().sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(1)).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultLastHttpHeaders().addHeader("content-encoding", "gzip").streamId(1)).get(5, TimeUnit.SECONDS);
                pipe.server().sendData(new DefaultHttpContent(ascii("this is not gzip")).streamId(1)).get(5, TimeUnit.SECONDS);
                assertTrue(waitUntil(() -> pipe.serverEvents().stream().anyMatch(event -> event.getData() instanceof Http2ResetEvent reset && reset.streamId() == 1 && reset.errorCode() == Http2ErrorCode.PROTOCOL_ERROR), 5000), () -> describe(pipe));

                pipe.server().sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ascii("sibling")).streamId(3)).get(5, TimeUnit.SECONDS);
                waitForEnd(pipe.clientInbound(), 3);
                assertFalse(pipe.client().isClose());
                List<HttpObject> response = drainQueue(pipe.clientInbound());
                try {
                    assertEquals("sibling", payload(response, 3));
                } finally {
                    free(response);
                }
            } finally {
                free(drainQueue(pipe.clientInbound()));
                free(drainQueue(pipe.serverInbound()));
                pipe.client().closeNow();
                pipe.server().closeNow();
            }
        });
    }

    @Test
    void standaloneEncoderSkips206AndEncodesFullRequestsWithoutAggregation() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ctx.addLastEncoder("encode-content", oneSlot(), new HttpBodyCodingEncoder(HttpBodyCoding.GZIP));
            }, VrtSoConfig.asServer());
            try {
                List<HttpObject> partial = sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ascii("abc")).addHeader("content-range", "bytes 0-2/9").addHeader("content-length", "3"));
                try {
                    FullHttpResponse unchanged = assertInstanceOf(FullHttpResponse.class, partial.get(0));
                    assertEquals("3", unchanged.getString("content-length"));
                    assertFalse(unchanged.containsHeader("content-encoding"));
                    assertEquals("abc", payload(partial, 0));
                } finally {
                    free(partial);
                }

                List<HttpObject> encoded = sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", ascii("long input")).addHeader("content-length", "10"));
                try {
                    HttpHeaders fields = headers(encoded, 0);
                    assertEquals("gzip", fields.getString("content-encoding"));
                    assertEquals("chunked", fields.getString("transfer-encoding"));
                    assertFalse(fields.containsHeader("content-length"));
                    ByteArrayOutputStream decoded = new ByteArrayOutputStream();
                    try (DecodingStream decoder = HttpBodyCodingDecoder.openStream(List.of(HttpBodyCoding.GZIP), 0, data -> {
                        byte[] bytes = new byte[data.readableBytes()];
                        data.getBytes(0, bytes, 0, bytes.length);
                        decoded.writeBytes(bytes);
                    })) {
                        for (HttpObject item : encoded) {
                            if (item instanceof HttpContent content) {
                                decoder.accept(content.content());
                            }
                        }
                        decoder.finish();
                    }
                    assertEquals("long input", decoded.toString(StandardCharsets.US_ASCII));
                    assertInstanceOf(LastHttpContent.class, encoded.get(encoded.size() - 1));
                } finally {
                    free(encoded);
                }
            } finally {
                free(drainQueue(pipe.channelOutbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    void fullDestinationPausesNestedDecodingAndKeepsInputInItsStreamView() throws Throwable {
        autoCloseNeta(neta -> {
            try (CodingQueueHarness harness = new CodingQueueHarness(neta)) {
                String text = "a".repeat(64 * 1024);
                byte[] gzip = encode(HttpBodyCoding.GZIP, text.getBytes(StandardCharsets.US_ASCII));
                byte[] compressed = encode(HttpBodyCoding.DEFLATE, gzip);
                assertTrue(compressed.length < DecodingStream.CHUNK_BYTES);
                ByteBuf body = ByteBuf.wrap(compressed);
                assertTrue(harness.source.offerMessage(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body).addHeader("content-encoding", "gzip, deflate").streamId(1)));
                harness.run();
                assertInstanceOf(HttpResponse.class, harness.destination.peekMessage());
                harness.destination.skipMessage(1);
                harness.run();
                assertInstanceOf(LastHttpHeaders.class, harness.destination.peekMessage());
                harness.destination.skipMessage(1);
                harness.run();

                HttpContent first = assertInstanceOf(HttpContent.class, harness.destination.peekMessage());
                StringBuilder decoded = new StringBuilder();
                assertEquals(16 * 1024, first.content().readableBytes());
                assertEquals(1, body.refCnt());
                assertEquals(1, harness.source.slotSize());
                assertFalse(harness.source.queueNames().isEmpty());

                assertTrue(harness.source.offerMessage(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ascii("sibling")).streamId(3)));
                for (int attempt = 0; attempt < 3; attempt++) {
                    harness.run();
                    assertSame(first, harness.destination.peekMessage());
                    assertFalse(harness.source.hasSlot());
                    assertEquals(1, body.refCnt());
                }

                boolean sibling = false;
                boolean finished = false;
                for (int round = 0; round < 20 && !finished; round++) {
                    HttpObject output = harness.destination.takeMessage();
                    assertNotNull(output, "a freed slot must resume decoding without new input");
                    try {
                        if (output.streamId() == 3) {
                            assertInstanceOf(FullHttpResponse.class, output);
                            sibling = true;
                        } else {
                            HttpContent content = assertInstanceOf(HttpContent.class, output);
                            ByteBuf buf = content.content();
                            decoded.append(buf.getString(0, buf.readableBytes(), StandardCharsets.US_ASCII));
                            finished = output instanceof LastHttpContent;
                            if (finished) {
                                assertTrue(sibling, "stream 3 must run before stream 1 is exhausted");
                            }
                        }
                    } finally {
                        output.release();
                    }
                    harness.run();
                }
                assertTrue(finished);
                assertEquals(text, decoded.toString());
                assertEquals(0, body.refCnt());
                assertTrue(harness.source.queueNames().isEmpty());
            }
        });
    }

    @Test
    void defaultDecoderStreamsBeyond16MiBThroughOneSlot() throws Throwable {
        autoCloseNeta(neta -> {
            try (CodingQueueHarness harness = new CodingQueueHarness(neta)) {
                int chunk = 16 * 1024;
                byte[] block = new byte[chunk];
                ByteArrayOutputStream encoded = new ByteArrayOutputStream();
                try (var gzip = HttpBodyCodingEncoder.wrap(encoded, HttpBodyCoding.GZIP)) {
                    for (int i = 0; i < 1025; i++) {
                        gzip.write(block);
                    }
                    gzip.write(42);
                }
                assertTrue(harness.source.offerMessage(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK)));
                assertTrue(harness.source.offerMessage(new DefaultLastHttpHeaders().addHeader("content-encoding", "gzip")));
                for (int i = 0; i < 2; i++) {
                    harness.run();
                    harness.destination.skipMessage(1);
                }

                ByteBuf body = ByteBuf.wrap(encoded.toByteArray());
                assertTrue(harness.source.offerMessage(new DefaultHttpContent(body)));
                for (int i = 0; i < 1026; i++) {
                    harness.run();
                    HttpContent content = assertInstanceOf(HttpContent.class, harness.destination.peekMessage());
                    ByteBuf output = content.content();
                    assertSame(harness.context.byteBufAllocator(), output.alloc());
                    assertEquals(i == 1025 ? 1 : chunk, output.readableBytes());
                    if (i == 1025) {
                        assertEquals(42, output.getByte(0));
                    }
                    harness.run();
                    assertSame(content, harness.destination.peekMessage());
                    assertEquals(1, body.refCnt());
                    harness.destination.skipMessage(1);
                }
                harness.run();
                assertFalse(harness.destination.hasMore());
                assertEquals(0, body.refCnt());
                assertTrue(harness.source.offerMessage(new DefaultLastHttpContent(ByteBuf.EMPTY)));
                harness.run();
                assertInstanceOf(LastHttpContent.class, harness.destination.peekMessage());
            }
        });
    }

    @Test
    void limitAppliesAcrossChunksOnlyAfterBackpressureReleases() throws Throwable {
        autoCloseNeta(neta -> {
            try (CodingQueueHarness harness = new CodingQueueHarness(neta, new HttpBodyCodingDecoder(2048L, 1024))) {
                ByteBuf body = ByteBuf.wrap(encode(HttpBodyCoding.DEFLATE, new byte[2049]));
                assertTrue(harness.source.offerMessage(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body).addHeader("content-encoding", "deflate")));
                for (int i = 0; i < 2; i++) {
                    harness.run();
                    harness.destination.skipMessage(1);
                }
                for (int i = 0; i < 2; i++) {
                    harness.run();
                    HttpContent chunk = assertInstanceOf(HttpContent.class, harness.destination.peekMessage());
                    assertEquals(1024, chunk.content().readableBytes());
                    harness.run();
                    assertSame(chunk, harness.destination.peekMessage());
                    harness.destination.skipMessage(1);
                }
                var failure = assertThrows(HttpContentTooLargeException.class, harness::run);
                assertEquals(2048L, failure.limit());
                assertEquals(2049L, failure.actual());
                assertFalse(harness.destination.hasMore());
            }
        });
    }

    @Test
    void aggregatorStillRejectsOversizedDecodedRequests() throws Throwable {
        autoCloseNeta(manager -> {
            var client = HttpBoot.client().onHttp(ctx -> {
            }).build();
            var server = HttpBoot.server().compression().decodedChunkBytes(1024).onHttp(ctx -> ctx.addLastDecoder("aggregate", new HttpRequestAggregator(2048))).build();
            VirtualPipe pipe = openVirtualPipe(manager, client, server);
            try {
                byte[] compressed = encode(HttpBodyCoding.GZIP, new byte[2049]);
                assertTrue(compressed.length < 2048);
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", ByteBuf.wrap(compressed));
                request.addHeader("host", "example.test").addHeader("content-encoding", "gzip").addHeader("content-length", Integer.toString(compressed.length));
                pipe.client().sendData(request).get(5, TimeUnit.SECONDS);
                waitForEnd(pipe.clientInbound(), 0);
                HttpResponse response = assertInstanceOf(HttpResponse.class, pipe.clientInbound().peek());
                assertEquals(413, response.status().code());
                assertTrue(pipe.serverInbound().isEmpty());
            } finally {
                free(drainQueue(pipe.clientInbound()));
                free(drainQueue(pipe.serverInbound()));
                pipe.client().closeNow();
                pipe.server().closeNow();
            }
        });
    }

    @Test
    void decodingSettingsValidateLimitsIndependently() {
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.client().maxDecodedBytes(-1));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().decodedChunkBytes(0));
        assertThrows(IllegalArgumentException.class, () -> new HttpBodyCodingDecoder(0, -1));
        assertThrows(IllegalArgumentException.class, () -> new HttpBodyCodingDuplex(-1));
        assertDoesNotThrow(() -> HttpBoot.server().maxDecodedBytes(0).compression().decodedChunkBytes(1).onHttp(ctx -> {
        }).build());
    }

    @Test
    void downstreamBackpressureDefersDecodingErrorsPastTheFirstOutput() throws Throwable {
        autoCloseNeta(neta -> {
            try (CodingQueueHarness harness = new CodingQueueHarness(neta)) {
                byte[] compressed = encode(HttpBodyCoding.GZIP, "a".repeat(32 * 1024).getBytes(StandardCharsets.US_ASCII));
                assertTrue(compressed.length < DecodingStream.CHUNK_BYTES);
                compressed[compressed.length - 8] ^= 1;
                ByteBuf body = ByteBuf.wrap(compressed);
                assertTrue(harness.source.offerMessage(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body).addHeader("content-encoding", "gzip")));
                for (int headers = 0; headers < 2; headers++) {
                    harness.run();
                    harness.destination.skipMessage(1);
                }
                harness.run();
                HttpContent first = assertInstanceOf(HttpContent.class, harness.destination.peekMessage());
                assertEquals(16 * 1024, first.content().readableBytes());
                harness.run();
                assertSame(first, harness.destination.peekMessage());
                assertEquals(1, body.refCnt());

                harness.destination.skipMessage(1);
                harness.run();
                HttpContent second = assertInstanceOf(HttpContent.class, harness.destination.peekMessage());
                assertEquals(16 * 1024, second.content().readableBytes());
                harness.destination.skipMessage(1);
                HttpProtocolException failure = assertThrows(HttpProtocolException.class, harness::run);
                assertTrue(failure.getMessage().contains("checksum"), failure.getMessage());
                assertFalse(harness.destination.hasMore());
            }
        });
    }

    @Test
    void resetDiscardsPausedInputAndKeepsTheBadTerminal() throws Throwable {
        autoCloseNeta(neta -> {
            try (CodingQueueHarness harness = new CodingQueueHarness(neta)) {
                ByteBuf body = ByteBuf.wrap(encode(HttpBodyCoding.GZIP, "a".repeat(32 * 1024).getBytes(StandardCharsets.US_ASCII)));
                assertTrue(harness.source.offerMessage(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body).addHeader("content-encoding", "gzip").streamId(1)));
                for (int headers = 0; headers < 2; headers++) {
                    harness.run();
                    harness.destination.skipMessage(1);
                }
                harness.run();
                assertInstanceOf(HttpContent.class, harness.destination.peekMessage());
                assertEquals(1, body.refCnt());

                HttpObject terminal = new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1).markBad("peer reset");
                assertTrue(harness.source.offerMessage(terminal));
                harness.decoder.onEvent(harness.context, SoEventObject.of(harness.pipe.channel(), Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL).remote(true)));
                assertEquals(0, body.refCnt());
                assertTrue(harness.source.queueNames().isEmpty());

                harness.destination.skipMessage(1);
                harness.run();
                assertSame(terminal, harness.destination.peekMessage());
                assertFalse(harness.source.hasMore());
            }
        });
    }

    private static byte[] encode(HttpBodyCoding coding, byte[] bytes) throws IOException {
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        try (var compressed = HttpBodyCodingEncoder.wrap(result, coding)) {
            compressed.write(bytes);
        }
        return result.toByteArray();
    }

    private final class CodingQueueHarness implements AutoCloseable {
        private final ProtoQueue<HttpObject> source      = new ProtoQueue<>(2);
        private final ProtoQueue<HttpObject> destination = new ProtoQueue<>(1);
        private final HttpBodyCodingDecoder  decoder;
        private final ProtoContext           context;
        private final VirtualPipe            pipe;

        private CodingQueueHarness(NetManager manager) throws Throwable {
            this(manager, new HttpBodyCodingDecoder());
        }

        private CodingQueueHarness(NetManager manager, HttpBodyCodingDecoder decoder) throws Throwable {
            this.decoder = decoder;
            AtomicReference<ProtoContext> captured = new AtomicReference<>();
            this.pipe = openVirtualPipe(manager, ctx -> ctx.addLastDecoder("capture-context", new ProtoHandler<HttpObject, HttpObject>() {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    captured.set(context);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                    return ProtoStatus.Next;
                }
            }), VrtSoConfig.asClient());
            this.context = captured.get();
            this.decoder.onInit("coding", 1, this.context);
        }

        private void run() throws Throwable {
            this.decoder.onMessage(this.context, this.source, this.destination);
        }

        @Override
        public void close() {
            this.decoder.onClose(this.context);
            this.source.clearAndRelease();
            this.destination.clearAndRelease();
            this.pipe.channel().closeNow();
        }
    }

    private static String describe(VirtualPipe pipe) {
        return "received=" + pipe.clientInbound() + ", clientErr=" + pipe.clientInboundErrors() + ", serverErr=" + pipe.serverOutboundErrors() + ", clientEvents=" + pipe.clientEvents() + ", serverEvents=" + pipe.serverEvents();
    }

    private static DefaultFullHttpRequest request(long streamId, String acceptEncoding) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
        request.scheme("http").streamId(streamId);
        request.addHeader("host", "example.test").addHeader("accept-encoding", acceptEncoding);
        return request;
    }

    private static void addHttp2(ProtoBuildContext context, boolean server) {
        context.addLast("frame", new Http2FrameDuplex(server));
        context.addLast("http", new Http2ObjectDuplex(server));
    }

    private static ProtoConfig oneSlot() {
        ProtoConfig config = new ProtoConfig();
        config.setRcvSlotSize(1);
        config.setSndSlotSize(1);
        return config;
    }

    private void waitForEnd(Queue<Object> queue, long streamId) throws InterruptedException {
        assertTrue(waitUntil(() -> queue.stream().anyMatch(item -> item instanceof LastHttpContent last && last.streamId() == streamId), 5000));
    }

    private static HttpHeaders headers(List<HttpObject> objects, long streamId) {
        return (HttpHeaders) objects.stream().filter(item -> item.streamId() == streamId && item instanceof LastHttpHeaders).findFirst().orElseThrow();
    }

    private static String payload(List<HttpObject> objects, long streamId) {
        StringBuilder result = new StringBuilder();
        for (HttpObject item : objects) {
            if (item.streamId() == streamId && item instanceof HttpContent content && content.content() != null) {
                ByteBuf data = content.content();
                result.append(data.getString(0, data.readableBytes(), StandardCharsets.US_ASCII));
            }
        }
        return result.toString();
    }
}
