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
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

abstract class Http2InboundFlowControlTestSupport extends AbstractHttp2Test {
    public static Collection<Object[]> roles() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    final boolean server;

    Http2InboundFlowControlTestSupport(boolean server) {
        this.server = server;
    }

    VirtualPipe open(NetManager neta, int window, boolean ack, AtomicBoolean paused) throws Throwable {
        return open(neta, window, ack, paused, null);
    }

    VirtualPipe open(NetManager neta, int window, boolean ack, AtomicBoolean paused, AtomicInteger ends) throws Throwable {
        return open(neta, window, ack, paused, ends, null);
    }

    VirtualPipe open(NetManager neta, int window, boolean ack, AtomicBoolean paused, AtomicInteger ends, AtomicBoolean writePaused) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
            if (writePaused != null) {
                ProtoConfig config = new ProtoConfig();
                config.setSndSlotSize(1);
                ctx.addLastEncoder("transport", config, (context, src, dst) -> {
                    while (!writePaused.get() && src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
            }
            ctx.addLast("h2", new Http2ObjectDuplex(this.server, new Http2Settings().initialWindowSize(window).maxHeaderListSize(65535)));
            if (paused != null) {
                ProtoConfig config = new ProtoConfig();
                config.setRcvSlotSize(1);
                ctx.addLastDecoder("consumer", config, new ProtoHandler<HttpObject, HttpObject>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (ends != null && event.getEventType() == Http2StreamCloseEvent.class && ((Http2StreamCloseEvent) event.getData()).inbound()) {
                            ends.incrementAndGet();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        while (!paused.get() && src.hasMore() && dst.hasSlot()) {
                            dst.offerMessage(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }
                });
            }
        }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        if (!this.server) {
            for (long id : new long[] { 1, 3 }) {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY);
                request.scheme("https");
                request.streamId(id);
                free(sendAndOutBound(pipe, request));
            }
        }
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        if (ack) {
            free(receiveAndOutBound(pipe, Http2Frame.settingsAck()));
        }
        HpackEncoder peer = new HpackEncoder(4096);
        free(receiveAndIntBound(pipe, initialHeaders(1, peer), initialHeaders(3, peer)));
        free(receiveAndOutBound(pipe));
        return pipe;
    }

    Http2Frame initialHeaders(long id, HpackEncoder peer) {
        HttpHeaders headers = this.server ? headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
        try {
            return Http2Frame.headers(id, Http2Flags.END_HEADERS, peer.encode(headers));
        } finally {
            headers.release();
        }
    }

    static int credit(List<Http2Frame> frames, long stream) {
        return frames.stream().filter(frame -> frame.type() == Http2FrameType.WINDOW_UPDATE && frame.streamId() == stream).mapToInt(frame -> ByteBuffer.wrap(frame.payload()).getInt(frame.payloadOffset()) & 0x7fffffff).sum();
    }

    static void assertError(List<Http2Frame> frames, int type, long code) {
        Http2Frame error = frames.stream().filter(frame -> frame.type() == type).findFirst().orElseThrow(() -> new AssertionError("missing error frame: " + frames));
        assertEquals(code, ByteBuffer.wrap(error.payload()).getInt(error.payloadOffset() + (type == Http2FrameType.GOAWAY ? 4 : 0)));
    }
}
