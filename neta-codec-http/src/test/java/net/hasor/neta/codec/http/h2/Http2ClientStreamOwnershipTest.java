/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "slots={0},staged={1},responseStarted={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ClientStreamOwnershipTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (int slots : new int[] { 1, 16 }) {
            for (boolean staged : new boolean[] { false, true }) {
                for (boolean responseStarted : new boolean[] { false, true }) {
                    result.add(new Object[] { slots, staged, responseStarted });
                }
            }
        }

        return result;
    }

    private final int     slots;
    private final boolean staged;
    private final boolean responseStarted;

    public Http2ClientStreamOwnershipTest(int slots, boolean staged, boolean responseStarted) {
        this.slots = slots;
        this.staged = staged;
        this.responseStarted = responseStarted;
    }

    @Test
    public void requestsCannotUseReceivedPushStreamsOrCorruptFollowingRequests() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoConfig limits = new ProtoConfig();
            limits.setRcvSlotSize(this.slots);
            limits.setSndSlotSize(this.slots);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", limits, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            ByteBuf body = ascii("rejected").retain();

            try {
                HpackDecoder requests = new HpackDecoder(4096, 8192);
                this.validRequest(pipe, requests, 1);
                HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");
                try {
                    free(receiveAndIntBound(pipe, pushPromiseFrames(1, 2, fields, 4096, 16384).toArray()));
                } finally {
                    fields.release();
                }
                Http2PushPromiseEvent promise = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                assertNotNull(promise);
                promise.release();
                pipe.channelEvents().clear();
                if (this.responseStarted) {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(2, Http2Flags.END_HEADERS, new byte[] { (byte) 0x88 })));
                }
                List<Http2Frame> frames;
                if (this.staged) {
                    HttpHeaders outgoing = new DefaultLastHttpHeaders();
                    outgoing.addHeader("x-owner", "must-not-enter-dictionary");
                    frames = sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/invalid").scheme("https").streamId(2), outgoing.streamId(2), new DefaultLastHttpContent(body).streamId(2));
                } else {
                    FullHttpRequest outgoing = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/invalid", body);
                    outgoing.scheme("https");
                    outgoing.addHeader("x-owner", "must-not-enter-dictionary");
                    frames = sendAndOutBound(pipe, outgoing.streamId(2));
                }
                try {
                    assertTrue(frames.stream().noneMatch(frame -> frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.DATA), "client must never send request frames on a push stream");
                    Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
                    assertNotNull(reset);
                    assertEquals(2, reset.streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                    assertEquals(1, frames.stream().filter(frame -> frame.type() == Http2FrameType.RST_STREAM).count());
                    assertEquals(1, body.refCnt());
                    Http2ResetEvent local = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertNotNull(local);
                    assertFalse(local.isRemote());
                    assertEquals(2, local.streamId());
                } finally {
                    free(frames);
                }
                this.validRequest(pipe, requests, 3);
                this.validRequest(pipe, requests, 5);
                free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, new byte[] { (byte) 0x88 })));

                assertFalse(pipe.channel().isClose());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                body.release();
            }
        });
    }

    private void validRequest(VirtualPipe pipe, HpackDecoder decoder, int id) throws Throwable {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/audit");
        request.scheme("https");
        request.addHeader("host", "example.test");
        request.addHeader("x-owner", "must-not-enter-dictionary");
        List<Http2Frame> frames = sendAndOutBound(pipe, request.streamId(id));
        try {
            Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
            assertNotNull(frame);
            assertEquals(id, frame.streamId());
            HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
            try {
                assertEquals("/audit", fields.getString(":path"));
                assertEquals("must-not-enter-dictionary", fields.getString("x-owner"));
            } finally {
                fields.release();
            }
        } finally {
            free(frames);
        }
    }
}
