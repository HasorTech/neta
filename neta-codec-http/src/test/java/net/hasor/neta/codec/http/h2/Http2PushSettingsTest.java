/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class Http2PushSettingsTest extends AbstractHttp2Test {
    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void duplicateSingletonPromiseIsRejectedBeforeReservingOrEncoding() throws Throwable {
        for (int slots : new int[] { 1, 16 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ProtoConfig config = new ProtoConfig();
                    config.setSndSlotSize(slots);
                    config.setRcvSlotSize(slots);
                    ctx.addLast("h2", config, new Http2ObjectDuplex(true));
                }, VrtSoConfig.asServer());
                HttpHeaders pushed = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "content-type", "text/plain", "Content-Type", "text/plain");

                try {
                    openRequest(pipe, 1);
                    pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, pushed));
                    List<Http2Frame> rejected = receiveAndOutBound(pipe);
                    try {
                        assertTrue(rejected.isEmpty(), "invalid promise produced frames");
                    } finally {
                        free(rejected);
                    }

                    assertNull(pipe.channel().findProtoContext(Http2DecoderContent.class).getStream(2));
                    assertFalse(pipe.channelInboundErrors().isEmpty());
                    assertFalse(pipe.channel().isClose());
                    pushed.removeHeader("content-type");
                    pushed.addHeader("content-type", "text/plain");
                    pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, pushed));
                    HpackDecoder peer = new HpackDecoder(4096, 65536);
                    List<Http2Frame> accepted = receiveAndOutBound(pipe);

                    try {
                        HttpHeaders decoded = decode(peer, accepted, true);
                        try {
                            assertEquals(List.of("text/plain"), decoded.getValues("content-type"));
                        } finally {
                            decoded.release();
                        }
                    } finally {
                        free(accepted);
                    }
                    List<Http2Frame> parent = sendAndOutBound(pipe, response(1));
                    try {
                        HttpHeaders decoded = decode(peer, parent, false);
                        try {
                            assertEquals("original-entry", decoded.getString("x-response"));
                        } finally {
                            decoded.release();
                        }
                    } finally {
                        free(parent);
                    }
                } finally {
                    pushed.release();
                    pipe.channel().closeNow();
                    free(drainQueue(pipe.channelInbound()));
                    free(drainQueue(pipe.channelOutbound()));
                }
            });
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverCannotPushOnAnEstablishedTunnel() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            HttpHeaders request = headers(":method", "CONNECT", ":authority", "example.test:443");
            HttpHeaders pushed = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");

            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(request))));
                free(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY).streamId(1)));
                Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
                assertTrue(state.getStream(1).isTunnelEstablished());
                pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, pushed));
                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertFalse(frames.stream().anyMatch(frame -> frame.type() == Http2FrameType.PUSH_PROMISE), "push emitted on tunnel");
                    assertFalse(frames.stream().anyMatch(frame -> frame.type() == Http2FrameType.GOAWAY || frame.type() == Http2FrameType.RST_STREAM));
                } finally {
                    free(frames);
                }

                assertNull(state.getStream(2), "unsent promise retained");
                assertFalse(pipe.channelInboundErrors().isEmpty(), "local misuse must be reported");
                assertFalse(pipe.channel().isClose());
                byte[] bytes = new byte[] { 1, 0, -1 };
                frames = sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.wrap(bytes)).streamId(1));
                try {
                    Http2Frame data = frames.stream().filter(frame -> frame.type() == Http2FrameType.DATA).findFirst().orElseThrow();
                    assertEquals(1, data.streamId());
                    assertEquals(bytes.length, data.payloadLength());
                    assertArrayEquals(bytes, Arrays.copyOfRange(data.payload(), data.payloadOffset(), data.payloadOffset() + data.payloadLength()));
                    assertTrue(Http2Flags.endStream(data.flags()));
                } finally {
                    free(frames);
                }
            } finally {
                request.release();
                pushed.release();
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                SoEvent event;
                while ((event = pipe.channelEvents().poll()) != null) {
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                    }
                }
            }
        });
    }

    @Test
    public void pushAndResponseHeadersShareOneCompressionContext() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            HpackDecoder peer = new HpackDecoder(4096, 65536);
            openRequest(pipe, 1);
            openRequest(pipe, 3);
            List<Http2Frame> first = sendAndOutBound(pipe, response(1));
            try {
                decode(peer, first, false).release();
            } finally {
                free(first);
            }
            HttpHeaders pushed = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-push", "new-entry");
            try {
                pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(3, 2, pushed));
                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    HttpHeaders decoded = decode(peer, frames, true);
                    try {
                        assertEquals("new-entry", decoded.getString("x-push"));
                    } finally {
                        decoded.release();
                    }
                } finally {
                    free(frames);
                }
            } finally {
                pushed.release();
            }

            List<Http2Frame> last = sendAndOutBound(pipe, response(3));
            try {
                HttpHeaders decoded = decode(peer, last, false);
                try {
                    assertEquals("original-entry", decoded.getString("x-response"));
                } finally {
                    decoded.release();
                }
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                free(last);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void pushUsesPeerTableLimitAndCannotBeSentAfterPeerDisablesIt() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            openRequest(pipe, 1);
            free(receiveAndOutBound(pipe, setting(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 0)));
            HttpHeaders pushed = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");
            try {
                pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, pushed));
                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    Http2Frame frame = frames.stream().filter(f -> f.type() == Http2FrameType.PUSH_PROMISE).findFirst().orElseThrow();
                    assertEquals(0x20, frame.payload()[frame.payloadOffset() + 4] & 255);
                    decode(new HpackDecoder(0, 65536), frames, true).release();
                } finally {
                    free(frames);
                }
                free(receiveAndOutBound(pipe, setting(Http2Settings.SETTINGS_ENABLE_PUSH, 0)));
                pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 4, pushed));
                List<Http2Frame> forbidden = receiveAndOutBound(pipe);
                try {
                    assertFalse(forbidden.stream().anyMatch(f -> f.type() == Http2FrameType.PUSH_PROMISE));
                    assertFalse(pipe.channelInboundErrors().isEmpty());
                } finally {
                    free(forbidden);
                }
            } finally {
                pushed.release();
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void disabledPushAllowsInflightPromiseOnlyBeforeSettingsAck() throws Throwable {
        for (boolean acknowledged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false, new Http2Settings().enablePush(false))), VrtSoConfig.asClient());
                free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY).scheme("https")));
                HttpHeaders response = headers(":status", "200");
                HttpHeaders pushed = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");

                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(response))));
                    if (acknowledged) {
                        free(receiveAndOutBound(pipe, Http2Frame.settingsAck()));
                    }
                    HpackEncoder encoder = new HpackEncoder(4096);
                    byte[] block = encoder.encode(pushed);
                    byte[] payload = ByteBuffer.allocate(4 + block.length).putInt(2).put(block).array();
                    List<Http2Frame> frames = receiveAndOutBound(pipe, new Http2Frame(Http2FrameType.PUSH_PROMISE, Http2Flags.END_HEADERS, 1, payload));

                    try {
                        if (acknowledged) {
                            assertTrue(waitUntil(() -> pipe.channel().isClose() && (findFrame(frames, Http2FrameType.GOAWAY) != null || pipe.channelOutbound().stream().anyMatch(value -> value instanceof Http2Frame && ((Http2Frame) value).type() == Http2FrameType.GOAWAY)), 1000));
                            frames.addAll(receiveAndOutBound(pipe));

                            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                        }
                        Http2Frame goaway = frames.stream().filter(f -> f.type() == Http2FrameType.GOAWAY).findFirst().orElse(null);
                        if (acknowledged) {
                            assertNotNull(goaway);
                            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                            assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                        } else {
                            assertNull(goaway);
                            Http2PushPromiseEvent promise = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                            assertNotNull(promise);
                            promise.release();
                        }
                    } finally {
                        free(frames);
                    }
                } finally {
                    response.release();
                    pushed.release();
                    pipe.channel().closeNow();
                }
            });
        }
    }

    private void openRequest(VirtualPipe pipe, long id) throws Throwable {
        HttpHeaders request = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
        try {
            free(receiveAndIntBound(pipe, Http2Frame.headers(id, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(request))));
            free(receiveAndOutBound(pipe));
        } finally {
            request.release();
        }
    }

    private static FullHttpResponse response(long stream) {
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY);
        response.streamId(stream);
        response.addHeader("x-response", "original-entry");
        return response;
    }

    private static Http2Frame setting(int id, int value) {
        return Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) id).putInt(value).array());
    }

    private static HttpHeaders decode(HpackDecoder decoder, List<Http2Frame> frames, boolean push) {
        Http2Frame frame = frames.stream().filter(f -> f.type() == (push ? Http2FrameType.PUSH_PROMISE : Http2FrameType.HEADERS)).findFirst().orElseThrow();
        int prefix = push ? 4 : 0;
        assertTrue(Http2Flags.endHeaders(frame.flags()));
        return decoder.decode(frame.payload(), frame.payloadOffset() + prefix, frame.payloadLength() - prefix);
    }
}
