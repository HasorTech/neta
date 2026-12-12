/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.routing.H2CUpgradeServerDuplex;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class H2CUpgradeServerDuplexerTest extends AbstractHttp2Test {
    private long activeAllocations;
    private long activeBytes;

    @BeforeEach
    public void captureAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        this.activeAllocations = metric.totalActiveAllocations();
        this.activeBytes = metric.totalActiveBytes();
    }

    @AfterEach
    public void verifyReleasedBuffers() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        assertEquals(this.activeAllocations, metric.totalActiveAllocations(), "test-owned buffers must be released");
        assertEquals(this.activeBytes, metric.totalActiveBytes());
    }

    private static final int    MAX_CONTENT_LENGTH = 1048576;
    private static final String ENCODED_SETTINGS   = Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] { 0x00, 0x03, 0x00, 0x00, 0x00, 0x64 });

    @Test
    public void invalidSettingsReleaseAssembledRequest() throws Throwable {
        checkRejectedUpgradeOwnership("AQ", false, "");
    }

    @Test
    public void invalidSettingsReleaseFragmentedRequest() throws Throwable {
        checkRejectedUpgradeOwnership("%%%", true, "");
    }

    @Test
    public void invalidSettingValueRejectsBeforeContinue() throws Throwable {
        byte[] frameSize = { 0x00, Http2Settings.SETTINGS_MAX_FRAME_SIZE, 0x00, 0x00, 0x00, 0x01 };
        String settings = Base64.getUrlEncoder().withoutPadding().encodeToString(frameSize);
        checkRejectedUpgradeOwnership(settings, true, "Expect: 100-continue\r\n");
    }

    private void checkRejectedUpgradeOwnership(String settings, boolean split, String additionalHeaders) throws Throwable {
        List<ByteBuf> observedInputs = new ArrayList<>();
        try {
            autoCloseNeta(manager -> {
                VirtualPipe pipe = openVirtualPipe(manager, (ProtoInitializer) ctx -> {
                    ProtoHelper.standard().nextDecoder("probe", new HttpRouteDecoder()).nextRouteAsStatic("route", new HttpAggregatorRoute(), routing -> {
                        ProtoRoutingControl control = routing.control();
                        routing.branch(HttpRouteKey.BRANCH_H2C, branch -> branch.nextDuplex("http", new HttpServerDuplex()).nextDecoder("observe-body", (ProtoHandler<HttpObject, HttpObject>) (context, src, dst) -> {
                            while (src.hasMore() && dst.hasSlot()) {
                                HttpObject item = src.peekMessage();
                                if (!dst.offerMessage(item)) {
                                    break;
                                }

                                src.takeMessage();
                                if (item instanceof HttpContent) {
                                    observedInputs.add(((HttpContent) item).content().retain());
                                }
                            }
                            return ProtoStatus.Next;
                        }).nextDuplex("upgrade", new H2CUpgradeServerDuplex(control))).branch(HttpRouteKey.BRANCH_H2, branch -> branch.nextDuplex("frames", new Http2FrameDuplex(true)).nextDuplex("messages", new Http2ObjectDuplex(true, control)));
                    }).config(ctx);
                }, VrtSoConfig.asServer());
                try {
                    CountDownLatch closed = new CountDownLatch(1);
                    pipe.channel().onClose(channel -> closed.countDown());

                    ByteBuf first = ascii("POST /upgrade HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: " + settings + "\r\nContent-Length: 5\r\n" + additionalHeaders + "\r\n" + (split ? "he" : "hello"));
                    observedInputs.add(first.retain());
                    pipe.channel().receiveData(first);
                    assertTrue(closed.await(5, TimeUnit.SECONDS), "rejected upgrade must close after sending the response");
                    String response = text(drainQueue(pipe.channelOutbound()));

                    assertTrue(response.startsWith("HTTP/1.1 400 Bad Request\r\n"), response);
                    assertTrue(StringUtils.containsIgnoreCase(response, "\r\nConnection: close\r\n"), response);
                    assertFalse(StringUtils.containsIgnoreCase(response, "\r\nUpgrade:"), response);
                    assertFalse(StringUtils.contains(response, "HTTP/1.1 101"), response);
                    assertTrue(pipe.channelInbound().isEmpty(), "rejected upgrade must not publish a request");
                    assertTrue(pipe.channel().isClose());
                } finally {
                    pipe.channel().closeNow();
                    free(drainQueue(pipe.channelInbound()));
                    free(drainQueue(pipe.channelOutbound()));
                }
            });
            for (ByteBuf input : observedInputs) {
                assertEquals(1, input.refCnt(), "only the test observer may retain rejected upgrade input");
            }
        } finally {
            observedInputs.forEach(ByteBuf::release);
        }
    }

    @Test
    public void promotionPreservesTargetSchemeAndOmitsItForClassicConnect() throws Throwable {
        autoCloseNeta(manager -> {
            for (String[] sample : new String[][] { { "GET", "/upgrade", "http" }, { "GET", "https://example.test/upgrade", "https" }, { "CONNECT", "[::1]:443", null } }) {
                VirtualPipe pipe = openVirtualPipe(manager, (ProtoInitializer) ctx -> {
                    ProtoHelper.standard().nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("route", new HttpAggregatorRoute(), routing -> {
                        ProtoRoutingControl control = routing.control();
                        routing.branch(HttpRouteKey.BRANCH_H2C, branch -> branch.nextDuplex("http", new HttpServerDuplex()).nextDuplex("upgrade", new H2CUpgradeServerDuplex(control))).branch(HttpRouteKey.BRANCH_H2, branch -> branch.nextDuplex("frames", new Http2FrameDuplex(true)).nextDuplex("messages", new Http2ObjectDuplex(true, control)).nextDecoder("aggregate", new HttpRequestAggregator()));
                    }).config(ctx);
                }, VrtSoConfig.asServer());
                List<HttpObject> received = receiveAndIntBound(pipe, ascii(sample[0] + " " + sample[1] + " HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: " + ENCODED_SETTINGS + "\r\nX-Forwarded-Proto: ignored\r\n\r\n"));

                try {
                    assertEquals(1, received.size(), sample[0] + " " + sample[1] + ": " + pipe.channelInboundErrors() + ", queued=" + pipe.channelInbound().size() + ", closed=" + pipe.channel().isClose());
                    FullHttpRequest request = (FullHttpRequest) received.get(0);
                    assertEquals(HttpVersion.HTTP_2_0, request.protocolVersion());
                    assertEquals(1, request.streamId());
                    assertEquals(sample[2], request.scheme(), sample[1]);
                    assertEquals("ignored", request.getString("x-forwarded-proto"));
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(received);
                    free(receiveAndOutBound(pipe));
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @ParameterizedTest(name = "splitConnectionFields={0}")
    @ValueSource(booleans = { false, true })
    @Timeout(value = 15, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void absoluteFormUpgradeNormalizesStreamOneAndReusesTheTcpConnection(boolean splitConnectionFields) throws Exception {
        NetManager manager = new NetManager();
        LinkedBlockingQueue<FullHttpRequest> requests = new LinkedBlockingQueue<>();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        try (Socket socket = new Socket()) {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.getChannel().subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
                ProtoHelper.standard().nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("route", new HttpAggregatorRoute(), routing -> {
                    ProtoRoutingControl control = routing.control();
                    routing.branch(HttpRouteKey.BRANCH_H2C, branch -> branch.nextDuplex("http", new HttpServerDuplex()).nextDuplex("upgrade", new H2CUpgradeServerDuplex(control)));
                    routing.branch(HttpRouteKey.BRANCH_H2, branch -> branch.nextDuplex("frames", new Http2FrameDuplex(true)).nextDuplex("messages", new Http2ObjectDuplex(true, control)).nextDecoder("aggregate", new HttpRequestAggregator()).nextDecoder("respond", (context, src, dst) -> {
                        while (src.hasMore()) {
                            HttpObject item = src.takeMessage();
                            if (!(item instanceof FullHttpRequest request)) {
                                item.release();
                                throw new AssertionError("expected an aggregated HTTP/2 request");
                            }
                            long stream = request.streamId();
                            String target = request.uri();
                            requests.add(request);
                            context.sendData(textResponse(stream, target)).onFailed(done -> errors.add(done.getCause()));
                        }
                        return ProtoStatus.Next;
                    }));
                }).config(ctx);
            }, TcpProvider.newConfig()).getListenPort();

            socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            socket.setSoTimeout(5000);
            DataInputStream input = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            OutputStream output = socket.getOutputStream();
            String authority = "127.0.0.1:" + port;
            String path = "/public?q=value";
            String connection = splitConnectionFields ? "Connection: Upgrade\r\nConnection: HTTP2-Settings, X-TeMpOrArY\r\n" : "Connection: Upgrade, HTTP2-Settings, X-TeMpOrArY\r\n";
            output.write(("GET http://" + authority + path + " HTTP/1.1\r\nHost: " + authority + "\r\n" + connection + "Upgrade: h2c\r\nHTTP2-Settings: " + ENCODED_SETTINGS + "\r\nX-Temporary: remove\r\nX-End-To-End: retained\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            String headers = readUpgradeHeaders(input);
            assertTrue(headers.startsWith("HTTP/1.1 101 "), headers);
            assertTrue(StringUtils.lowerCase(headers, Locale.ROOT).contains("\r\nupgrade: h2c\r\n"), headers);

            output.write(concat(CLIENT_PREFACE, frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0)));
            FullHttpRequest promoted = requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(promoted, errors.toString());
            try {
                assertAll("promoted request", () -> assertEquals(HttpVersion.HTTP_2_0, promoted.protocolVersion()), () -> assertEquals(HttpMethod.GET, promoted.method()), () -> assertEquals(1, promoted.streamId()), () -> assertEquals(path, promoted.uri()), () -> assertEquals("http", promoted.scheme()), () -> assertEquals(authority, promoted.getString(HttpHeaderNames.HOST)), () -> assertNull(promoted.getString("x-temporary")), () -> assertEquals("retained", promoted.getString("x-end-to-end")));
            } finally {
                promoted.release();
            }

            HpackDecoder peerHeaders = new HpackDecoder(4096, 8192);
            assertEquals(path, readH2Response(input, output, peerHeaders, 1));

            String nextPath = "/after-upgrade";
            HttpHeaders fields = headers(HttpHeaderNames.PSEUDO_METHOD, "GET", HttpHeaderNames.PSEUDO_SCHEME, "http", HttpHeaderNames.PSEUDO_AUTHORITY, authority, HttpHeaderNames.PSEUDO_PATH, nextPath);
            try {
                byte[] block = encodeHeaders(fields);
                output.write(frame(block.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, 3, block));
            } finally {
                fields.release();
            }
            assertEquals(nextPath, readH2Response(input, output, peerHeaders, 3));
            FullHttpRequest next = requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(next, errors.toString());
            try {
                assertEquals(3, next.streamId());
                assertEquals(nextPath, next.uri());
            } finally {
                next.release();
            }
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            manager.shutdown();
            free(drainQueue(requests));
        }
    }

    private static String readUpgradeHeaders(DataInputStream input) throws IOException {
        ByteArrayOutputStream headers = new ByteArrayOutputStream();
        byte[] end = { '\r', '\n', '\r', '\n' };
        int matched = 0;
        while (matched < end.length) {
            int value = input.readUnsignedByte();
            assertTrue(headers.size() < 4096, "upgrade response headers exceeded the fixture limit");
            headers.write(value);
            matched = value == end[matched] ? matched + 1 : value == '\r' ? 1 : 0;
        }
        return headers.toString(StandardCharsets.US_ASCII);
    }

    private static String readH2Response(DataInputStream input, OutputStream output, HpackDecoder peerHeaders, int stream) throws IOException {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        boolean started = false;
        while (true) {
            int length = (input.readUnsignedShort() << 8) | input.readUnsignedByte();
            int type = input.readUnsignedByte();
            int flags = input.readUnsignedByte();
            int streamId = input.readInt() & Integer.MAX_VALUE;
            byte[] block = input.readNBytes(length);
            assertEquals(length, block.length);
            assertNotEquals(Http2FrameType.GOAWAY, type);
            if (streamId == 0) {
                if (type == Http2FrameType.SETTINGS && !Http2Flags.ack(flags)) {
                    output.write(frame(0, Http2FrameType.SETTINGS, Http2Flags.ACK, 0));
                }
                continue;
            }

            assertEquals(stream, streamId);
            if (type == Http2FrameType.HEADERS) {
                assertFalse(started);
                assertTrue(Http2Flags.endHeaders(flags));
                HttpHeaders headers = peerHeaders.decode(block, 0, block.length);
                try {
                    assertEquals("200", headers.getString(HttpHeaderNames.PSEUDO_STATUS));
                } finally {
                    headers.release();
                }
                started = true;
            } else {
                assertTrue(started);
                assertEquals(Http2FrameType.DATA, type);
                content.writeBytes(block);
            }
            if (Http2Flags.endStream(flags)) {
                return content.toString(StandardCharsets.US_ASCII);
            }
        }
    }

    @Test
    public void testUpgradeSingleEnd() throws Throwable {
        autoCloseNeta(neta -> {
            // server
            VirtualPipe serverPipe = openVirtualPipe(neta, (ProtoInitializer) ctx -> {
                ProtoHelper.standard().nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), r -> {
                    ProtoRoutingControl routingControl = r.control();
                    r.branch(HttpRouteKey.BRANCH_H1, b -> b//
                                    .nextDuplex("http-codec", new HttpServerDuplex())//
                                    .nextDecoder("http-aggregator", new HttpRequestAggregator(MAX_CONTENT_LENGTH))//
                                    .nextDecoder("http-handler", new InlineDispatchHandler("h1")))//
                            .branch(HttpRouteKey.BRANCH_H2, b -> b//
                                    .nextDuplex("h2-frame", new Http2FrameDuplex(true))//
                                    .nextDuplex("h2-message", new Http2ObjectDuplex(true, routingControl))//
                                    .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), p -> {
                                        Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                                        p.policy(policy).byDefault(partitionCtx -> {
                                            partitionCtx.addLast("h2-control-lifecycle", new Http2ObjectStreamManager(p.control(), policy));
                                        }).byInitializer(partitionCtx -> {
                                            partitionCtx.addLast("h2-aggregator", new HttpServerDuplexAggregator(MAX_CONTENT_LENGTH));
                                            partitionCtx.addLastDecoder("h2-handler", new InlineDispatchHandler("h2"));
                                        });
                                    }))//
                            .branch(HttpRouteKey.BRANCH_H2C, b -> b//
                                    .nextDuplex("http-codec", new HttpServerDuplex())//
                                    .nextDuplex("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl))//
                                    .nextDecoder("h2c-handler", new InlineDispatchHandler("h2c")));
                }).config(ctx);
            }, VrtSoConfig.asServer());

            // client
            VirtualPipe clientDecoder = openVirtualPipe(neta, ctx -> {
                ProtoHelper.standard()//
                        .nextDuplex("h2-frame", new Http2FrameDuplex(false))//
                        .nextDuplex("h2-message", new Http2ObjectDuplex(false))//
                        .nextDuplex("h2-client-aggregator", new HttpClientDuplexAggregator(MAX_CONTENT_LENGTH))//
                        .config(ctx);
            }, VrtSoConfig.asClient());

            serverPipe.channel().receiveData(ascii("GET /upgrade HTTP/1.1\r\n"//
                    + "Host: example.com\r\n"//
                    + "Connection: Upgrade, HTTP2-Settings\r\n"//
                    + "Upgrade: h2c\r\n"//
                    + "HTTP2-Settings: " + ENCODED_SETTINGS + "\r\n"//
                    + "\r\n"));

            assertTrue(waitUntil(() -> !serverPipe.channelOutbound().isEmpty() || !serverPipe.channelInboundErrors().isEmpty() || !serverPipe.channelOutboundErrors().isEmpty(), 1000L));
            assertTrue(serverPipe.channelInboundErrors().isEmpty());
            assertTrue(serverPipe.channelOutboundErrors().isEmpty());

            byte[] firstOutbound = drainRawBytes(serverPipe.channelOutbound());
            int headerEnd = findHeaderEnd(firstOutbound);
            assertTrue(headerEnd > 0);

            String responseHead = new String(firstOutbound, 0, headerEnd, StandardCharsets.US_ASCII);
            byte[] handshakeBytes = Arrays.copyOfRange(firstOutbound, headerEnd, firstOutbound.length);
            assertTrue(responseHead.startsWith("HTTP/1.1 101"));
            assertTrue(StringUtils.lowerCase(responseHead, Locale.ROOT).contains("upgrade: h2c"));
            acceptH2cUpgrade(clientDecoder);

            List<HttpObject> handshakeObjects = receiveAndIntBound(clientDecoder, ByteBuf.wrap(handshakeBytes));
            try {
                assertEquals(1, handshakeObjects.size());
                FullHttpResponse upgradedResponse = (FullHttpResponse) handshakeObjects.get(0);
                assertEquals(1, upgradedResponse.streamId());
                assertEquals(HttpStatus.OK, upgradedResponse.status());
                assertEquals("h2:/upgrade", utf8(upgradedResponse.content()));
            } finally {
                free(handshakeObjects);
            }
            free(drainQueue(clientDecoder.channelOutbound()));

            VirtualPipe frameDecoder = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(false));
            }, VrtSoConfig.asClient());
            List<Http2Frame> serverPreface = receiveAndIntBound(frameDecoder, ByteBuf.wrap(handshakeBytes));

            try {
                assertTrue(serverPreface.size() >= 1);
                assertEquals(Http2FrameType.SETTINGS, serverPreface.get(0).type());
                assertEquals(0, serverPreface.get(0).streamId());
            } finally {
                free(serverPreface);
            }

            serverPipe.channel().receiveData(ByteBuf.wrap(concat(CLIENT_PREFACE, frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0), frame(0, Http2FrameType.SETTINGS, Http2Flags.ACK, 0))));

            assertTrue(waitUntil(() -> !serverPipe.channelOutbound().isEmpty() || !serverPipe.channelInboundErrors().isEmpty() || !serverPipe.channelOutboundErrors().isEmpty(), 1000L));
            assertTrue(serverPipe.channelInboundErrors().isEmpty());
            assertTrue(serverPipe.channelOutboundErrors().isEmpty());

            List<HttpObject> decoded = receiveAndIntBound(clientDecoder, ByteBuf.wrap(drainRawBytes(serverPipe.channelOutbound())));
            try {
                free(drainQueue(clientDecoder.channelOutbound()));
                assertTrue(decoded.isEmpty());
            } finally {
                free(decoded);
            }
        });
    }

    @Test
    public void testUpgradeDualEnd() throws Throwable {
        autoCloseNeta(neta -> {
            // server
            VirtualPipe transport = openVirtualPipe(neta, null, ctx -> {
                ProtoHelper.standard().nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), routing -> {
                    ProtoRoutingControl routingControl = routing.control();
                    routing.branch(HttpRouteKey.BRANCH_H1, b -> b//
                                    .nextDuplex("http-codec", new HttpServerDuplex())//
                                    .nextDecoder("http-aggregator", new HttpRequestAggregator(MAX_CONTENT_LENGTH))//
                                    .nextDecoder("http-handler", new InlineDispatchHandler("h1")))//
                            .branch(HttpRouteKey.BRANCH_H2C, b -> b//
                                    .nextDuplex("http-codec", new HttpServerDuplex())//
                                    .nextDuplex("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl))//
                                    .nextDecoder("h2c-handler", new InlineDispatchHandler("h2c")))//
                            .branch(HttpRouteKey.BRANCH_H2, b -> b//
                                    .nextDuplex("h2-frame", new Http2FrameDuplex(true))//
                                    .nextDuplex("h2-message", new Http2ObjectDuplex(true, routingControl))//
                                    .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), partition -> {
                                        Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                                        partition.policy(policy).byDefault(partitionCtx -> {
                                            partitionCtx.addLast("h2-control-lifecycle", new Http2ObjectStreamManager(partition.control(), policy));
                                        }).byInitializer(partitionCtx -> {
                                            partitionCtx.addLast("h2-aggregator", new HttpServerDuplexAggregator(MAX_CONTENT_LENGTH));
                                            partitionCtx.addLastDecoder("h2-handler", new InlineDispatchHandler("h2"));
                                        });
                                    }));
                }).config(ctx);
            });

            // client
            VirtualPipe clientDecoder = openVirtualPipe(neta, ctx -> {
                ProtoHelper.standard().nextDuplex("h2-frame", new Http2FrameDuplex(false)).nextDuplex("h2-message", new Http2ObjectDuplex(false)).nextDuplex("h2-client-aggregator", new HttpClientDuplexAggregator(MAX_CONTENT_LENGTH)).build().config(ctx);
            }, VrtSoConfig.asClient());

            transport.client().sendData(ascii("GET /upgrade HTTP/1.1\r\n"//
                    + "Host: example.com\r\n"//
                    + "Connection: Upgrade, HTTP2-Settings\r\n"//
                    + "Upgrade: h2c\r\n"//
                    + "HTTP2-Settings: " + ENCODED_SETTINGS + "\r\n"//
                    + "\r\n")).get();

            assertTrue(waitUntil(() -> !transport.clientInbound().isEmpty() || !transport.serverInboundErrors().isEmpty() || !transport.clientOutboundErrors().isEmpty(), 1000L));
            byte[] firstOutbound = drainRawBytes(transport.clientInbound());
            int headerEnd = findHeaderEnd(firstOutbound);
            assertTrue(headerEnd > 0);

            String responseHead = new String(firstOutbound, 0, headerEnd, StandardCharsets.US_ASCII);
            assertTrue(responseHead.startsWith("HTTP/1.1 101"));
            assertTrue(StringUtils.lowerCase(responseHead, Locale.ROOT).contains("upgrade: h2c"));

            acceptH2cUpgrade(clientDecoder);
            List<HttpObject> handshakeObjects = receiveAndIntBound(clientDecoder, ByteBuf.wrap(Arrays.copyOfRange(firstOutbound, headerEnd, firstOutbound.length)));
            try {
                assertEquals(1, handshakeObjects.size());
                FullHttpResponse upgradedResponse = (FullHttpResponse) handshakeObjects.get(0);
                assertEquals(1, upgradedResponse.streamId());
                assertEquals("h2:/upgrade", utf8(upgradedResponse.content()));
            } finally {
                free(handshakeObjects);
            }
            free(drainQueue(clientDecoder.channelOutbound()));

            transport.client().sendData(ByteBuf.wrap(concat(CLIENT_PREFACE, frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0), frame(0, Http2FrameType.SETTINGS, Http2Flags.ACK, 0)))).get();
            byte[] headerBlock = encodeHeaders(headers(HttpHeaderNames.PSEUDO_METHOD, HttpMethod.GET.name(), HttpHeaderNames.PSEUDO_PATH, "/after", HttpHeaderNames.PSEUDO_SCHEME, "http", HttpHeaderNames.PSEUDO_AUTHORITY, "example.com"));
            prepareHttp2ResponseDecoder(clientDecoder, 3, HttpMethod.GET, "/after");
            transport.client().sendData(ByteBuf.wrap(frame(headerBlock.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, 3, headerBlock))).get();

            List<FullHttpResponse> responses = new ArrayList<FullHttpResponse>();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1500L);

            while (System.nanoTime() - deadline < 0 && responses.size() < 1) {
                if (!transport.clientInbound().isEmpty()) {
                    List<HttpObject> decoded = receiveAndIntBound(clientDecoder, ByteBuf.wrap(drainRawBytes(transport.clientInbound())));
                    for (HttpObject item : decoded) {
                        if (item instanceof FullHttpResponse) {
                            responses.add((FullHttpResponse) item);
                        } else {
                            item.release();
                        }
                    }
                    free(drainQueue(clientDecoder.channelOutbound()));
                    continue;
                }
                Thread.sleep(10L);
            }

            try {
                assertTrue(transport.clientInboundErrors().isEmpty());
                assertTrue(transport.serverInboundErrors().isEmpty());
                assertTrue(transport.clientOutboundErrors().isEmpty());
                assertTrue(transport.serverOutboundErrors().isEmpty());
                assertEquals(1, responses.size());
                assertEquals(3, responses.get(0).streamId());
                assertEquals("h2:/after", utf8(responses.get(0).content()));
            } finally {
                free(responses);
            }
        });
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 8 })
    public void testUpgradePreservesRequestBodyAcrossBufferedParts(int receiveSlots) throws Throwable {
        ProtoConfig http1 = new ProtoConfig();
        http1.setRcvSlotSize(receiveSlots);
        autoCloseNeta(neta -> {
            VirtualPipe serverPipe = openVirtualPipe(neta, (ProtoInitializer) ctx -> {
                ProtoHelper.standard().nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), r -> {
                    ProtoRoutingControl routingControl = r.control();
                    r.branch(HttpRouteKey.BRANCH_H1, b -> b//
                                    .nextDuplex("http-codec", new HttpServerDuplex())//
                                    .nextDecoder("http-aggregator", new HttpRequestAggregator(MAX_CONTENT_LENGTH))//
                                    .nextDecoder("http-handler", new InlineDispatchHandler("h1")))//
                            .branch(HttpRouteKey.BRANCH_H2, b -> b//
                                    .nextDuplex("h2-frame", new Http2FrameDuplex(true))//
                                    .nextDuplex("h2-message", new Http2ObjectDuplex(true, routingControl))//
                                    .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), p -> {
                                        Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                                        p.policy(policy).byDefault(partitionCtx -> {
                                            partitionCtx.addLast("h2-control-lifecycle", new Http2ObjectStreamManager(p.control(), policy));
                                        }).byInitializer(partitionCtx -> {
                                            partitionCtx.addLast("h2-aggregator", new HttpServerDuplexAggregator(MAX_CONTENT_LENGTH));
                                            partitionCtx.addLastDecoder("h2-handler", new BodyEchoDispatchHandler("h2"));
                                        });
                                    }))//
                            .branch(HttpRouteKey.BRANCH_H2C, b -> b//
                                    .nextDuplex("http-codec", http1, new HttpServerDuplex())//
                                    .nextDuplex("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl))//
                                    .nextDecoder("h2c-handler", new InlineDispatchHandler("h2c")));
                }).config(ctx);
            }, VrtSoConfig.asServer());

            VirtualPipe clientDecoder = openVirtualPipe(neta, ctx -> {
                ProtoHelper.standard()//
                        .nextDuplex("h2-frame", new Http2FrameDuplex(false))//
                        .nextDuplex("h2-message", new Http2ObjectDuplex(false))//
                        .nextDuplex("h2-client-aggregator", new HttpClientDuplexAggregator(MAX_CONTENT_LENGTH))//
                        .config(ctx);
            }, VrtSoConfig.asClient());

            assertNull(serverPipe.channel().findProtoContext(Http2Context.class));

            serverPipe.channel().receiveData(ascii("POST /upgrade HTTP/1.1\r\n"//
                    + "Host: example.com\r\n"//
                    + "Connection: Upgrade, HTTP2-Settings\r\n"//
                    + "Upgrade: h2c\r\n"//
                    + "HTTP2-Settings: " + ENCODED_SETTINGS + "\r\n"//
                    + "Content-Length: 5\r\n"//
                    + "\r\n"//
                    + "he"));
            assertTrue(waitUntil(() -> serverPipe.channel().findProtoContext(HttpContext.class) != null, 1000L));
            assertNull(serverPipe.channel().findProtoContext(Http2Context.class));
            assertTrue(serverPipe.channelOutbound().isEmpty());

            serverPipe.channel().receiveData(ascii("llo"));

            assertTrue(waitUntil(() -> !serverPipe.channelOutbound().isEmpty() || !serverPipe.channelInboundErrors().isEmpty() || !serverPipe.channelOutboundErrors().isEmpty(), 1000L));
            assertTrue(serverPipe.channelInboundErrors().isEmpty());
            assertTrue(serverPipe.channelOutboundErrors().isEmpty());

            byte[] firstOutbound = drainRawBytes(serverPipe.channelOutbound());
            int headerEnd = findHeaderEnd(firstOutbound);
            assertTrue(headerEnd > 0);

            String responseHead = new String(firstOutbound, 0, headerEnd, StandardCharsets.US_ASCII);
            byte[] handshakeBytes = Arrays.copyOfRange(firstOutbound, headerEnd, firstOutbound.length);
            assertTrue(responseHead.startsWith("HTTP/1.1 101"));
            assertTrue(StringUtils.lowerCase(responseHead, Locale.ROOT).contains("upgrade: h2c"));

            acceptH2cUpgrade(clientDecoder);
            byte[] settings = frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0);
            serverPipe.channel().receiveData(ByteBuf.wrap(concat(CLIENT_PREFACE, settings)));

            List<HttpObject> handshakeObjects = new ArrayList<>();
            try {
                if (handshakeBytes.length > 0) {
                    handshakeObjects.addAll(receiveAndIntBound(clientDecoder, ByteBuf.wrap(handshakeBytes)));
                }
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (handshakeObjects.isEmpty() && !serverPipe.channel().isClose() && System.nanoTime() < deadline) {
                    if (waitUntil(() -> !serverPipe.channelOutbound().isEmpty() || serverPipe.channel().isClose(), 100)) {
                        byte[] bytes = drainRawBytes(serverPipe.channelOutbound());
                        if (bytes.length > 0) {
                            handshakeObjects.addAll(receiveAndIntBound(clientDecoder, ByteBuf.wrap(bytes)));
                        }
                    }
                }
                assertTrue(serverPipe.channelInboundErrors().isEmpty());
                assertTrue(serverPipe.channelOutboundErrors().isEmpty());
                assertNotNull(serverPipe.channel().findProtoContext(Http2Context.class));
                assertNull(serverPipe.channel().findProtoContext(HttpContext.class));
                assertEquals(1, handshakeObjects.size());
                FullHttpResponse upgradedResponse = (FullHttpResponse) handshakeObjects.get(0);
                assertEquals(1, upgradedResponse.streamId());
                assertEquals(HttpStatus.OK, upgradedResponse.status());
                assertEquals("h2:/upgrade:hello", utf8(upgradedResponse.content()));
            } finally {
                serverPipe.channel().closeNow();
                free(drainQueue(serverPipe.channelInbound()));
                free(drainQueue(serverPipe.channelOutbound()));
                free(handshakeObjects);
                free(drainQueue(clientDecoder.channelOutbound()));
            }
        });
    }

    private byte[] drainRawBytes(Queue<Object> inboundQueue) {
        List<ByteBuf> payload = new ArrayList<ByteBuf>();
        for (Object item : drainQueue(inboundQueue)) {
            if (item instanceof ByteBuf) {
                payload.add((ByteBuf) item);
            }
        }

        return payload.isEmpty() ? new byte[0] : bytes(payload.toArray(new ByteBuf[0]));
    }

    private int findHeaderEnd(byte[] rawBytes) {
        for (int i = 0; i <= rawBytes.length - 4; i++) {
            if (rawBytes[i] == '\r' && rawBytes[i + 1] == '\n' && rawBytes[i + 2] == '\r' && rawBytes[i + 3] == '\n') {
                return i + 4;
            }
        }
        return -1;
    }

    private record InlineDispatchHandler(String routeTag) implements ProtoHandler<HttpObject, Object> {

        @Override
        public void onInit(String name, int poolSize, ProtoContext context) {
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
            while (src.hasMore()) {
                HttpObject item = src.takeMessage();
                try {
                    if (item instanceof FullHttpRequest request) {
                        context.sendData(textResponse(request.streamId(), this.routeTag + ":" + request.uri())).onFailed(failed -> context.getChannel().closeNow());
                    }
                } finally {
                    item.release();
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            return true;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof InlineDispatchHandler other && Objects.equals(this.routeTag, other.routeTag);
        }

        @Override
        public String toString() {
            return "InlineDispatchHandler[routeTag=" + this.routeTag + "]";
        }
    }

    private record BodyEchoDispatchHandler(String routeTag) implements ProtoHandler<HttpObject, Object> {

        @Override
        public void onInit(String name, int poolSize, ProtoContext context) {
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
            while (src.hasMore()) {
                HttpObject item = src.takeMessage();
                try {
                    if (item instanceof FullHttpRequest request) {
                        context.sendData(textResponse(request.streamId(), this.routeTag + ":" + request.uri() + ":" + utf8(request.content()))).onFailed(failed -> context.getChannel().closeNow());
                    }
                } finally {
                    item.release();
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            return true;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof BodyEchoDispatchHandler other && Objects.equals(this.routeTag, other.routeTag);
        }

        @Override
        public String toString() {
            return "BodyEchoDispatchHandler[routeTag=" + this.routeTag + "]";
        }
    }
}
