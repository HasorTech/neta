/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.routing.H2CUpgradeServerDuplex;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpAggregatorRouteTest extends AbstractHttp2Test {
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
    public void testRouteH1() throws Throwable {
        autoCloseNeta(neta -> {
            // server
            VirtualPipe transport = openVirtualPipe(neta, null, ctx -> ProtoHelper.standard()//
                    .nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), routing -> {
                        ProtoRoutingControl routingControl = routing.control();

                        routing.branch(HttpRouteKey.BRANCH_H1, b -> b//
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
                                .branch(HttpRouteKey.BRANCH_H2C, b -> b //
                                        .nextDuplex("http-codec", new HttpServerDuplex())  //
                                        .nextDuplex("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl))//
                                        .nextDecoder("h2c-handler", new InlineDispatchHandler("h2c")));
                    }).config(ctx));
            // client
            VirtualPipe clientHttp = openVirtualPipe(neta, ctx -> {
                ctx.addLast("http-client", new HttpClientDuplex());
                ctx.addLastDecoder("http-agg", new HttpResponseAggregator());
            }, VrtSoConfig.asClient());

            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/plain", ByteBuf.EMPTY);
            request.addHeader(HttpHeaderNames.HOST, "example.com");
            List<ByteBuf> encodedRequest = sendAndOutBound(clientHttp, request);
            transport.client().sendData(encodedRequest.toArray()).get();

            assertTrue(waitUntil(() -> !transport.clientInbound().isEmpty() || !transport.serverInboundErrors().isEmpty() || !transport.clientOutboundErrors().isEmpty(), 1000L));
            List<ByteBuf> rawResponse = new ArrayList<ByteBuf>();
            for (Object item : drainQueue(transport.clientInbound())) {
                if (item instanceof ByteBuf) {
                    rawResponse.add((ByteBuf) item);
                }
            }

            List<HttpObject> decoded = receiveAndIntBound(clientHttp, ByteBuf.wrap(bytes(rawResponse.toArray(new ByteBuf[0]))));
            assertTrue(transport.clientOutboundErrors().isEmpty());
            assertTrue(transport.serverInboundErrors().isEmpty());
            assertEquals(1, decoded.size());
            try {
                FullHttpResponse response = (FullHttpResponse) decoded.get(0);
                assertEquals(HttpStatus.OK, response.status());
                assertEquals("h1:/plain", utf8(response.content()));
            } finally {
                free(decoded);
            }
        });
    }

    @Test
    public void testRouteH2Prior() throws Throwable {
        autoCloseNeta(neta -> {
            // server
            VirtualPipe transport = openVirtualPipe(neta, null, ctx -> {
                ProtoHelper.standard()//
                        .nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), routing -> {
                            ProtoRoutingControl routingControl = routing.control();

                            routing.branch(HttpRouteKey.BRANCH_H1, b -> b//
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
                                    .branch(HttpRouteKey.BRANCH_H2C, b -> b //
                                            .nextDuplex("http-codec", new HttpServerDuplex())  //
                                            .nextDuplex("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl))//
                                            .nextDecoder("h2c-handler", new InlineDispatchHandler("h2c")));
                        }).config(ctx);
            });
            // client
            VirtualPipe clientH2 = openVirtualPipe(neta, ctx -> {
                ProtoHelper.standard()//
                        .nextDuplex("h2-frame", new Http2FrameDuplex(false))//
                        .nextDuplex("h2-message", new Http2ObjectDuplex(false))//
                        .nextDuplex("h2-client-aggregator", new HttpClientDuplexAggregator(MAX_CONTENT_LENGTH))//
                        .config(ctx);
            }, VrtSoConfig.asClient());

            byte[] headerBlock = encodeHeaders(headers(//
                    HttpHeaderNames.PSEUDO_METHOD, HttpMethod.GET.name(),//
                    HttpHeaderNames.PSEUDO_PATH, "/direct",//
                    HttpHeaderNames.PSEUDO_SCHEME, "http",//
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com"));
            prepareHttp2ResponseDecoder(clientH2, 1, HttpMethod.GET, "/direct");
            transport.client().sendData(ByteBuf.wrap(concat(//
                    CLIENT_PREFACE,//
                    frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0),//
                    frame(headerBlock.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, 1, headerBlock)))).get();

            assertTrue(waitUntil(() -> !transport.clientInbound().isEmpty() || !transport.serverInboundErrors().isEmpty() || !transport.clientOutboundErrors().isEmpty(), 1000L));
            List<ByteBuf> rawResponse = new ArrayList<ByteBuf>();
            for (Object item : drainQueue(transport.clientInbound())) {
                if (item instanceof ByteBuf) {
                    rawResponse.add((ByteBuf) item);
                }
            }

            List<HttpObject> decoded = receiveAndIntBound(clientH2, ByteBuf.wrap(bytes(rawResponse.toArray(new ByteBuf[0]))));
            free(drainQueue(clientH2.channelOutbound()));

            assertTrue(transport.clientOutboundErrors().isEmpty());
            assertTrue(transport.serverInboundErrors().isEmpty());
            assertEquals(1, decoded.size());
            try {
                FullHttpResponse response = (FullHttpResponse) decoded.get(0);
                assertEquals(1, response.streamId());
                assertEquals(HttpStatus.OK, response.status());
                assertEquals("h2:/direct", utf8(response.content()));
            } finally {
                free(decoded);
            }
        });
    }

    @Test
    public void fullHttp2PrefaceAndSettingsPassAtEverySplitWithOneSlot() throws Throwable {
        byte[] settings = frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0);
        byte[] wire = concat(CLIENT_PREFACE, settings);
        autoCloseNeta(manager -> {
            ProtoConfig oneSlot = new ProtoConfig();
            oneSlot.setRcvSlotSize(1);
            for (int split = 0; split <= wire.length; split++) {
                VirtualPipe pipe = openVirtualPipe(manager, stack -> ProtoHelper.standard(oneSlot).nextDecoder("http-probe", new HttpRouteDecoder(1, 1)).nextRouteAsStatic("route", new HttpAggregatorRoute(), routes -> routes.branchByInitializer(HttpRouteKey.BRANCH_H2, branch -> branch.addLastDecoder("http2", oneSlot, new Http2FrameDecoder(true)))).config(stack), VrtSoConfig.asServer());
                List<Object> messages = new ArrayList<>();
                try {
                    messages.addAll(receiveAndIntBound(pipe, ByteBuf.wrap(Arrays.copyOf(wire, split))));
                    messages.addAll(receiveAndIntBound(pipe, ByteBuf.wrap(Arrays.copyOfRange(wire, split, wire.length))));

                    String position = "split=" + split + ", errors=" + pipe.channelInboundErrors();
                    assertTrue(pipe.channelInboundErrors().isEmpty(), position);
                    assertEquals(1, messages.size(), position);
                    Http2Frame frame = assertInstanceOf(Http2Frame.class, messages.get(0), position);
                    assertEquals(Http2FrameType.SETTINGS, frame.type(), position);
                    assertEquals(0, frame.streamId(), position);
                } finally {
                    free(messages);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void testRouteH2cUpgrade() throws Throwable {
        autoCloseNeta(neta -> {
            // server
            VirtualPipe transport = openVirtualPipe(neta, null, ctx -> ProtoHelper.standard()//
                    .nextDecoder("http-probe", new HttpRouteDecoder()).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), routing -> {
                        ProtoRoutingControl routingControl = routing.control();

                        routing.branch(HttpRouteKey.BRANCH_H1, b -> b//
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
                                .branch(HttpRouteKey.BRANCH_H2C, b -> b //
                                        .nextDuplex("http-codec", new HttpServerDuplex())  //
                                        .nextDuplex("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl))//
                                        .nextDecoder("h2c-handler", new InlineDispatchHandler("h2c")));
                    }).config(ctx));
            // client
            VirtualPipe clientH2 = openVirtualPipe(neta, ctx -> {
                ProtoHelper.standard()//
                        .nextDuplex("h2-frame", new Http2FrameDuplex(false))//
                        .nextDuplex("h2-message", new Http2ObjectDuplex(false))//
                        .nextDuplex("h2-client-aggregator", new HttpClientDuplexAggregator(MAX_CONTENT_LENGTH))//
                        .config(ctx);
            }, VrtSoConfig.asClient());

            transport.client().sendData(ascii("GET /upgrade HTTP/1.1\r\n"//
                    + "Host: example.com\r\n"//
                    + "Connection: Upgrade, HTTP2-Settings\r\n"//
                    + "Upgrade: h2c\r\n"//
                    + "HTTP2-Settings: " + ENCODED_SETTINGS + "\r\n"//
                    + "\r\n")).get();

            assertTrue(waitUntil(() -> !transport.clientInbound().isEmpty() || !transport.serverInboundErrors().isEmpty() || !transport.clientOutboundErrors().isEmpty(), 1000L));
            List<ByteBuf> firstBatch = new ArrayList<ByteBuf>();
            for (Object item : drainQueue(transport.clientInbound())) {
                if (item instanceof ByteBuf) {
                    firstBatch.add((ByteBuf) item);
                }
            }
            byte[] firstOutbound = bytes(firstBatch.toArray(new ByteBuf[0]));
            int headerEnd = -1;

            for (int i = 0; i <= firstOutbound.length - 4; i++) {
                if (firstOutbound[i] == '\r' && firstOutbound[i + 1] == '\n' && firstOutbound[i + 2] == '\r' && firstOutbound[i + 3] == '\n') {
                    headerEnd = i + 4;
                    break;
                }
            }
            assertTrue(headerEnd > 0);

            String responseHead = new String(firstOutbound, 0, headerEnd, StandardCharsets.US_ASCII);
            assertTrue(responseHead.startsWith("HTTP/1.1 101"));
            assertTrue(StringUtils.lowerCase(responseHead, Locale.ROOT).contains("upgrade: h2c"));

            acceptH2cUpgrade(clientH2);
            List<HttpObject> handshakeObjects = receiveAndIntBound(clientH2, ByteBuf.wrap(Arrays.copyOfRange(firstOutbound, headerEnd, firstOutbound.length)));
            try {
                assertEquals(1, handshakeObjects.size());
                FullHttpResponse upgradedResponse = (FullHttpResponse) handshakeObjects.get(0);
                assertEquals(1, upgradedResponse.streamId());
                assertEquals("h2:/upgrade", utf8(upgradedResponse.content()));
            } finally {
                free(handshakeObjects);
            }
            free(drainQueue(clientH2.channelOutbound()));

            byte[] afterHeaderBlock = encodeHeaders(headers(//
                    HttpHeaderNames.PSEUDO_METHOD, HttpMethod.GET.name(),//
                    HttpHeaderNames.PSEUDO_PATH, "/after",//
                    HttpHeaderNames.PSEUDO_SCHEME, "http",//
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com"));
            prepareHttp2ResponseDecoder(clientH2, 3, HttpMethod.GET, "/after");
            transport.client().sendData(ByteBuf.wrap(concat(//
                    CLIENT_PREFACE,//
                    frame(0, Http2FrameType.SETTINGS, Http2Flags.NONE, 0),//
                    frame(0, Http2FrameType.SETTINGS, Http2Flags.ACK, 0),//
                    frame(afterHeaderBlock.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, 3, afterHeaderBlock)))).get();

            List<FullHttpResponse> responses = new ArrayList<FullHttpResponse>();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1500L);

            while (System.nanoTime() - deadline < 0 && responses.size() < 1) {
                if (!transport.clientInbound().isEmpty()) {
                    List<ByteBuf> rawBatch = new ArrayList<ByteBuf>();
                    for (Object item : drainQueue(transport.clientInbound())) {
                        if (item instanceof ByteBuf) {
                            rawBatch.add((ByteBuf) item);
                        }
                    }
                    List<HttpObject> decoded = receiveAndIntBound(clientH2, ByteBuf.wrap(bytes(rawBatch.toArray(new ByteBuf[0]))));
                    for (HttpObject item : decoded) {
                        if (item instanceof FullHttpResponse) {
                            responses.add((FullHttpResponse) item);
                        } else {
                            item.release();
                        }
                    }
                    free(drainQueue(clientH2.channelOutbound()));
                    continue;
                }
                Thread.sleep(10L);
            }

            assertTrue(transport.clientOutboundErrors().isEmpty());
            assertTrue(transport.serverInboundErrors().isEmpty());
            assertTrue(transport.serverOutboundErrors().isEmpty());
            assertEquals(1, responses.size());
            try {
                assertEquals(3, responses.get(0).streamId());
                assertEquals("h2:/after", utf8(responses.get(0).content()));
            } finally {
                free(responses);
            }
        });
    }

    private static final class InlineDispatchHandler implements ProtoHandler<HttpObject, Object> {
        private final String routeTag;

        private InlineDispatchHandler(String routeTag) {
            this.routeTag = routeTag;
        }

        @Override
        public void onInit(String name, int poolSize, ProtoContext context) {
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
            while (src.hasMore()) {
                HttpObject item = src.takeMessage();
                if (!(item instanceof FullHttpRequest request)) {
                    item.release();
                    continue;
                }

                try {
                    byte[] body = (this.routeTag + ":" + request.uri()).getBytes(StandardCharsets.UTF_8);
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                    if (request.streamId() > 0) {
                        response.streamId(request.streamId());
                    }
                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(body.length));
                    response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
                    context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
                } finally {
                    request.release();
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            return true;
        }

        public String getRouteTag() {
            return this.routeTag;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof InlineDispatchHandler other
                && java.util.Objects.equals(this.routeTag, other.routeTag);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.routeTag);
        }

        @Override
        public String toString() {
            return "InlineDispatchHandler[routeTag=" + this.routeTag + "]";
        }
    }
}
