/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class Http2EventFlowTest extends AbstractHttp2Test {
    private static ByteBuf wrapPingPayload() {
        return ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
    }

    @Test
    public void testClientPingEventProducesClientSidePongEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(false));
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(true));
                ctx.addLast("h2-message", new Http2ObjectDuplex(true));
            }, VrtTransfer.direct());

            byte[] payload = new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 };
            pipe.client().fireEvent(Http2PingEvent.class, new Http2PingEvent(1, ByteBuf.wrap(payload)));

            assertTrue(waitUntil(() -> findEvent(pipe.clientEvents(), Http2PongEvent.class) != null, 1000L), "clientEvents=" + pipe.clientEvents() + ", serverEvents=" + pipe.serverEvents() + ", clientInboundErrors=" + pipe.clientInboundErrors() + ", clientOutboundErrors=" + pipe.clientOutboundErrors() + ", serverInboundErrors=" + pipe.serverInboundErrors() + ", serverOutboundErrors=" + pipe.serverOutboundErrors());
            Http2PongEvent pongEvent = findEvent(pipe.clientEvents(), Http2PongEvent.class);
            assertNotNull(pongEvent);
            assertTrue(pongEvent.isRemote());
            try {
                byte[] actual = new byte[8];
                pongEvent.getData().getBytes(0, actual, 0, actual.length);
                assertArrayEquals(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 }, actual);
            } finally {
                pongEvent.release();
            }

            assertNull(findEvent(pipe.serverEvents(), Http2PongEvent.class));
            assertTrue(pipe.clientInboundErrors().isEmpty());
            assertTrue(pipe.clientOutboundErrors().isEmpty());
            assertTrue(pipe.serverInboundErrors().isEmpty());
            assertTrue(pipe.serverOutboundErrors().isEmpty());
        });
    }

    @Test
    public void testClientPingEventProducesOutboundFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(false));
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(true));
            });

            pipe.client().fireEvent(Http2PingEvent.class, new Http2PingEvent(1, wrapPingPayload()));

            assertTrue(waitUntil(() -> !pipe.serverInbound().isEmpty() || !pipe.serverInboundErrors().isEmpty() || !pipe.clientOutboundErrors().isEmpty(), 1000L), "serverInbound=" + pipe.serverInbound() + ", serverInboundErrors=" + pipe.serverInboundErrors() + ", clientOutboundErrors=" + pipe.clientOutboundErrors());
            assertTrue(pipe.serverInboundErrors().isEmpty());
            assertTrue(pipe.clientOutboundErrors().isEmpty());
            List<Http2Frame> outbound = drainQueue(pipe.serverInbound());
            assertEquals(2, outbound.size(), "outbound size=" + outbound.size());
            assertEquals(Http2FrameType.SETTINGS, outbound.get(0).type());
            assertEquals(Http2FrameType.PING, outbound.get(1).type());
            assertEquals(Http2Flags.NONE, outbound.get(1).flags());
            assertArrayEquals(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 }, outbound.get(1).payload());
        });
    }

    @Test
    public void testDecoderTurnsPingAckIntoPongEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            var metric = ByteBufAllocator.DEFAULT.metric();
            long activeBytes = metric.totalActiveBytes();
            long activeAllocations = metric.totalActiveAllocations();
            byte[] payload = new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 };
            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.ping(Http2Flags.ACK, payload));
            assertTrue(out.isEmpty());
            assertEquals(1, pipe.channelEvents().size());

            Http2PongEvent pongEvent = findEvent(pipe.channelEvents(), Http2PongEvent.class);
            assertNotNull(pongEvent);
            assertTrue(pongEvent.isRemote());
            try {
                assertEquals(activeBytes, metric.totalActiveBytes(), "an unread ACK owns no ByteBuf");
                assertEquals(activeAllocations, metric.totalActiveAllocations());

                byte[] actual = new byte[8];
                ByteBuf data = pongEvent.getData();
                data.getBytes(0, actual, 0, actual.length);
                assertArrayEquals(payload, actual);
                assertSame(data, pongEvent.getData());
            } finally {
                pongEvent.release();
            }
            assertEquals(activeBytes, metric.totalActiveBytes());
            assertEquals(activeAllocations, metric.totalActiveAllocations());
        });
    }

    @Test
    public void testDecoderConsumesInboundPingWithoutPublishingEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.ping(Http2Flags.NONE, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 }));
            assertTrue(out.isEmpty());
            assertTrue(pipe.channelEvents().isEmpty());
        });
    }

    @Test
    public void testPriorityEventProducesOutboundPriorityFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(false));
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(true));
            });

            pipe.client().fireEvent(Http2PriorityEvent.class, new Http2PriorityEvent(3, 1, 16, false));

            assertTrue(waitUntil(() -> !pipe.serverInbound().isEmpty() || !pipe.serverInboundErrors().isEmpty() || !pipe.clientOutboundErrors().isEmpty(), 1000L));
            assertTrue(pipe.serverInboundErrors().isEmpty());
            assertTrue(pipe.clientOutboundErrors().isEmpty());
            List<Http2Frame> outbound = drainQueue(pipe.serverInbound());
            assertEquals(2, outbound.size());
            assertEquals(Http2FrameType.SETTINGS, outbound.get(0).type());
            assertEquals(Http2FrameType.PRIORITY, outbound.get(1).type());
            assertEquals(3, outbound.get(1).streamId());
        });
    }

    @Test
    public void testServerPushPromiseEventProducesOutboundFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(false));
            }, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(true));
                ctx.addLast("h2-message", new Http2ObjectDuplex(true));
            });

            HttpHeaders request = headers(":method", "GET", ":scheme", "https", ":authority", "example.com", ":path", "/");

            try {
                byte[] block = encodeHeaders(request);
                pipe.client().sendData(ByteBuf.wrap(concat(CLIENT_PREFACE, frame(0, Http2FrameType.SETTINGS, 0, 0), frame(block.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, 1, block)))).get();
                free(drainQueue(pipe.serverInbound()));
            } finally {
                request.release();
            }
            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.addHeader(HttpHeaderNames.PSEUDO_METHOD, "GET");
            headers.addHeader(HttpHeaderNames.PSEUDO_SCHEME, "https");
            headers.addHeader(HttpHeaderNames.PSEUDO_PATH, "/asset.css");
            headers.addHeader(HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            pipe.server().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, headers));
            headers.release();

            assertTrue(waitUntil(() -> !pipe.clientInbound().isEmpty() || !pipe.clientInboundErrors().isEmpty() || !pipe.serverOutboundErrors().isEmpty(), 1000L));
            assertTrue(pipe.clientInboundErrors().isEmpty());
            assertTrue(pipe.serverOutboundErrors().isEmpty());
            List<Http2Frame> outbound = drainQueue(pipe.clientInbound());
            Http2Frame settingsFrame = findFrame(outbound, Http2FrameType.SETTINGS);
            Http2Frame pushPromiseFrame = findFrame(outbound, Http2FrameType.PUSH_PROMISE);
            assertNotNull(settingsFrame);
            assertNotNull(pushPromiseFrame);
            assertEquals(1, pushPromiseFrame.streamId());
        });
    }

    @Test
    public void testDecoderTurnsGoAwayIntoEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            byte[] payload = new byte[] { 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x02, 'b', 'y', 'e' };
            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.goaway(payload));
            assertTrue(out.isEmpty());
            assertEquals(1, pipe.channelEvents().size());

            Http2GoawayEvent goawayEvent = findEvent(pipe.channelEvents(), Http2GoawayEvent.class);
            assertNotNull(goawayEvent);
            assertEquals(3L, goawayEvent.lastAcceptedId());
            assertEquals(2L, goawayEvent.errorCode());
            assertTrue(goawayEvent.isRemote());
            assertArrayEquals("bye".getBytes(StandardCharsets.US_ASCII), goawayEvent.debugData());
        });
    }

    @Test
    public void testDecoderTurnsResetStreamIntoEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders request = headers(":method", "GET", ":scheme", "https", ":authority", "example.com", ":path", "/");

            try {
                free(receiveAndIntBound(pipe, Http2Frame.headers(7, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(request))));
            } finally {
                request.release();
            }
            pipe.channelEvents().clear();

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.rstStream(7, new byte[] { 0x00, 0x00, 0x00, 0x08 }));
            assertTrue(out.isEmpty());
            assertEquals(1, pipe.channelEvents().size());

            Http2ResetEvent resetEvent = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(resetEvent);
            assertEquals(7L, resetEvent.streamId());
            assertEquals(8L, resetEvent.errorCode());
            assertTrue(resetEvent.isRemote());
        });
    }

    @Test
    public void unknownErrorCodesStillRespectResetScopeAndGoawayBoundary() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());

            long unknownCode = 0xfedcba98L;
            for (int id : new int[] { 1, 3, 5 }) {
                prepareHttp2ResponseDecoder(pipe, id, HttpMethod.GET, "/" + id);
            }

            byte[] resetPayload = ByteBuffer.allocate(4).putInt((int) unknownCode).array();
            free(receiveAndIntBound(pipe, Http2Frame.rstStream(5, resetPayload)));
            Http2ResetEvent peerReset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(peerReset);
            assertEquals(5, peerReset.streamId());
            assertEquals(unknownCode, peerReset.errorCode());
            assertTrue(peerReset.isRemote());
            pipe.channelEvents().clear();
            assertFalse(pipe.channel().isClose());

            byte[] goawayPayload = ByteBuffer.allocate(8).putInt(1).putInt((int) unknownCode).array();
            free(receiveAndIntBound(pipe, Http2Frame.goaway(goawayPayload)));
            Http2GoawayEvent goaway = findEvent(pipe.channelEvents(), Http2GoawayEvent.class);
            assertNotNull(goaway);
            assertEquals(1, goaway.lastAcceptedId());
            assertEquals(unknownCode, goaway.errorCode());
            assertTrue(goaway.isRemote());

            Http2ResetEvent refused = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(refused);
            assertEquals(3, refused.streamId());
            assertEquals(Http2ErrorCode.REFUSED_STREAM, refused.errorCode());

            List<HttpObject> accepted = receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, new byte[] { (byte) 0x88 }));
            try {
                assertFalse(accepted.isEmpty());
                assertEquals(1, accepted.get(0).streamId());
                assertFalse(accepted.get(0).isBad(), accepted.get(0).badReason());
            } finally {
                free(accepted);
            }
            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
        });
    }

    @Test
    public void testServerStreamResetEventProducesOutboundRstStreamFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(false));
            }, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(true));
                ctx.addLast("h2-message", new Http2ObjectDuplex(true));
            });

            HttpHeaders request = headers(":method", "GET", ":scheme", "https", ":authority", "example.com", ":path", "/");

            try {
                byte[] block = encodeHeaders(request);
                pipe.client().sendData(ByteBuf.wrap(concat(CLIENT_PREFACE, frame(0, Http2FrameType.SETTINGS, 0, 0), frame(block.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, 7, block)))).get();
                free(drainQueue(pipe.serverInbound()));
                free(drainQueue(pipe.clientInbound()));
            } finally {
                request.release();
            }

            pipe.server().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(7, Http2ResetEvent.CANCEL));

            assertTrue(waitUntil(() -> !pipe.clientInbound().isEmpty() || !pipe.clientInboundErrors().isEmpty() || !pipe.serverOutboundErrors().isEmpty(), 1000L));
            assertTrue(pipe.clientInboundErrors().isEmpty());
            assertTrue(pipe.serverOutboundErrors().isEmpty());
            List<Http2Frame> outbound = drainQueue(pipe.clientInbound());
            Http2Frame rstStreamFrame = findFrame(outbound, Http2FrameType.RST_STREAM);
            assertNotNull(rstStreamFrame);
            assertEquals(7, rstStreamFrame.streamId());
            assertArrayEquals(new byte[] { 0x00, 0x00, 0x00, 0x08 }, rstStreamFrame.payload());
        });
    }

    @ParameterizedTest
    @ValueSource(longs = { Http2ErrorCode.REFUSED_STREAM, Http2ResetEvent.REFUSED })
    public void publishedPostCannotBeRefusedAsUnprocessed(long refusal) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(false)), ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(true));
                ctx.addLast("h2-message", new Http2ObjectDuplex(true));
            });

            HpackEncoder encoder = new HpackEncoder(4096);
            byte[] post = encodeRequestFrame(encoder, 1, "POST", "/orders");
            byte[] sibling = encodeRequestFrame(encoder, 3, "GET", "/catalog");
            pipe.client().sendData(ByteBuf.wrap(concat(CLIENT_PREFACE, frame(0, Http2FrameType.SETTINGS, 0, 0), post, sibling))).get(5, TimeUnit.SECONDS);
            assertTrue(waitUntil(() -> pipe.serverInbound().stream().anyMatch(object -> object instanceof HttpRequest request && request.streamId() == 3), 3000), "sibling request was not delivered");
            List<HttpObject> requests = drainQueue(pipe.serverInbound());
            try {
                assertTrue(requests.stream().anyMatch(object -> object instanceof HttpRequest request && request.streamId() == 1 && HttpMethod.POST.equals(request.method())), "POST was not delivered before the application reset");
            } finally {
                free(requests);
            }
            free(drainQueue(pipe.clientInbound()));

            pipe.server().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, refusal));
            assertTrue(waitUntil(() -> pipe.clientInbound().stream().anyMatch(object -> object instanceof Http2Frame f && f.type() == Http2FrameType.RST_STREAM), 3000), "the peer did not receive a reset");
            List<Http2Frame> outbound = drainQueue(pipe.clientInbound());
            Http2Frame reset = findFrame(outbound, Http2FrameType.RST_STREAM);
            assertNotNull(reset);
            assertEquals(1, reset.streamId());
            assertEquals(4, reset.payloadLength());
            assertEquals(Http2ErrorCode.CANCEL, ByteBuffer.wrap(reset.payload(), reset.payloadOffset(), reset.payloadLength()).getInt());

            assertTrue(waitUntil(() -> findEvent(pipe.serverEvents(), Http2ResetEvent.class) != null, 3000), "the application did not receive a reset result");
            Http2ResetEvent outcome = findEvent(pipe.serverEvents(), Http2ResetEvent.class);
            assertEquals(1, outcome.streamId());
            assertFalse(outcome.isRemote());
            assertEquals(Http2ErrorCode.CANCEL, outcome.errorCode());

            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ascii("catalog"));
            response.streamId(3);
            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "7");
            pipe.server().sendData(response).get(5, TimeUnit.SECONDS);
            assertTrue(waitUntil(() -> pipe.clientInbound().stream().anyMatch(object -> object instanceof Http2Frame f && f.streamId() == 3 && f.type() == Http2FrameType.DATA && Http2Flags.endStream(f.flags())), 3000), "sibling response did not finish on the same connection");

            List<Http2Frame> siblingResponse = drainQueue(pipe.clientInbound());
            Http2Frame initial = findFrame(siblingResponse, Http2FrameType.HEADERS);
            assertNotNull(initial);
            assertEquals(3, initial.streamId());
            HttpHeaders responseFields = new HpackDecoder(4096, 8192).decode(initial.payload(), initial.payloadOffset(), initial.payloadLength());
            try {
                assertEquals("200", responseFields.getString(HttpHeaderNames.PSEUDO_STATUS));
            } finally {
                responseFields.release();
            }
            Http2Frame content = findFrame(siblingResponse, Http2FrameType.DATA);
            assertNotNull(content);
            assertEquals("catalog", new String(content.payload(), content.payloadOffset(), content.payloadLength(), StandardCharsets.US_ASCII));
            assertNull(findFrame(siblingResponse, Http2FrameType.GOAWAY));
            assertTrue(pipe.serverInboundErrors().isEmpty(), pipe.serverInboundErrors().toString());
            assertTrue(pipe.serverOutboundErrors().isEmpty(), pipe.serverOutboundErrors().toString());
            assertTrue(pipe.clientInboundErrors().isEmpty(), pipe.clientInboundErrors().toString());
            assertFalse(pipe.server().isClose());
        });
    }

    private static byte[] encodeRequestFrame(HpackEncoder encoder, int streamId, String method, String path) {
        HttpHeaders fields = headers(":method", method, ":scheme", "https", ":authority", "example.com", ":path", path);
        try {
            byte[] block = encoder.encode(fields);
            return frame(block.length, Http2FrameType.HEADERS, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, streamId, block);
        } finally {
            fields.release();
        }
    }

    @Test
    public void testServerGoAwayEventProducesOutboundGoawayFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(false));
            }, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(true));
                ctx.addLast("h2-message", new Http2ObjectDuplex(true));
            });

            pipe.server().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 3, Http2ErrorCode.PROTOCOL_ERROR, "bye".getBytes(StandardCharsets.US_ASCII)));

            assertTrue(waitUntil(() -> !pipe.clientInbound().isEmpty() || !pipe.clientInboundErrors().isEmpty() || !pipe.serverOutboundErrors().isEmpty(), 1000L));
            assertTrue(pipe.clientInboundErrors().isEmpty());
            assertTrue(pipe.serverOutboundErrors().isEmpty());
            List<Http2Frame> outbound = drainQueue(pipe.clientInbound());
            Http2Frame goAwayFrame = findFrame(outbound, Http2FrameType.GOAWAY);
            assertNotNull(goAwayFrame);
            assertArrayEquals(new byte[] { 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01, 'b', 'y', 'e' }, goAwayFrame.payload());
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void localResetOnAnIdleStreamDoesNotSendAFrameOrConsumeItsId(boolean server) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(server)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            try {
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                List<Http2Frame> first = receiveAndOutBound(pipe);
                try {
                    assertNull(findFrame(first, Http2FrameType.RST_STREAM));
                    assertNull(findFrame(first, Http2FrameType.GOAWAY));
                } finally {
                    free(first);
                }

                if (server) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                } else {
                    DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
                    request.scheme("https");
                    request.addHeader(HttpHeaderNames.HOST, "example.test");
                    List<Http2Frame> sent = sendAndOutBound(pipe, request.streamId(1));
                    try {
                        Http2Frame headers = findFrame(sent, Http2FrameType.HEADERS);
                        assertNotNull(headers);
                        assertEquals(1, headers.streamId());
                    } finally {
                        free(sent);
                    }
                }

                assertFalse(pipe.channel().isClose());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    @Test
    public void testInvalidPriorityOnIdleStreamProducesLocalEventWithoutIllegalResetFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(false));
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(true));
            });

            pipe.client().fireEvent(Http2PriorityEvent.class, new Http2PriorityEvent(3, 3, 16, false));

            assertTrue(waitUntil(() -> findEvent(pipe.clientEvents(), Http2ResetEvent.class) != null, 1000L));
            assertTrue(pipe.serverInboundErrors().isEmpty());
            assertTrue(pipe.clientOutboundErrors().isEmpty());

            List<Http2Frame> outbound = drainQueue(pipe.serverInbound());
            Http2Frame rstStreamFrame = findFrame(outbound, Http2FrameType.RST_STREAM);
            assertNull(rstStreamFrame);
            free(outbound);

            Http2ResetEvent resetEvent = findEvent(pipe.clientEvents(), Http2ResetEvent.class);
            assertNotNull(resetEvent);
            assertFalse(resetEvent.isRemote());
            assertEquals(3L, resetEvent.streamId());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, resetEvent.errorCode());
            assertFalse(pipe.client().isClose());
        });
    }

    @Test
    public void testClientPushPromiseEventProducesLocalGoawayAndClose() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-frame", new Http2FrameDuplex(false));
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, ctx -> {
                ctx.addLastDecoder("h2-frame-decoder", new Http2FrameDecoder(true));
            });

            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.addHeader(HttpHeaderNames.PSEUDO_METHOD, "GET");
            headers.addHeader(HttpHeaderNames.PSEUDO_PATH, "/invalid-push");
            headers.addHeader(HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            pipe.client().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, headers));

            assertTrue(waitUntil(() -> pipe.serverInbound().stream().anyMatch(item -> item instanceof Http2Frame frame && frame.type() == Http2FrameType.GOAWAY), 1000L), "GOAWAY was not delivered");
            assertTrue(pipe.serverInboundErrors().isEmpty());
            assertTrue(pipe.clientOutboundErrors().isEmpty());
            assertTrue(pipe.client().isClose());
            pipe.client().close().get(1, TimeUnit.SECONDS);

            List<Http2Frame> outbound = drainQueue(pipe.serverInbound());
            try {
                assertNotNull(findFrame(outbound, Http2FrameType.GOAWAY));
            } finally {
                free(outbound);
            }

            Http2GoawayEvent goawayEvent = findEvent(pipe.clientEvents(), Http2GoawayEvent.class);
            assertNotNull(goawayEvent);
            assertFalse(goawayEvent.isRemote());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, goawayEvent.errorCode());
            assertTrue(new String(goawayEvent.debugData(), StandardCharsets.UTF_8).contains("must not send PUSH_PROMISE"));
        });
    }
}
