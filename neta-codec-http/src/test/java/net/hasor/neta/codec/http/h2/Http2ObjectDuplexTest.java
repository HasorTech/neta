/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2ObjectDuplexTest extends AbstractHttp2Test {
    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    @Test
    public void failedReceiveCannotBeResumedByOutboundProgress() throws Throwable {
        assertFailedReceiveAborts(false);
    }

    @Test
    public void inputEndAfterReceiveFailureDoesNotPublishAnotherError() throws Throwable {
        assertFailedReceiveAborts(true);
    }

    private void assertFailedReceiveAborts(boolean inputEnd) throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            Http2ObjectDuplex duplex = new Http2ObjectDuplex(true) {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext ctx) throws Throwable {
                    super.onInit(name, rcvSize, sndSize, ctx);
                    context[0] = ctx;
                }
            };
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", duplex), VrtSoConfig.asServer());
            ProtoQueue<Http2Frame> rcvUp = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> rcvDown = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> sndUp = new ProtoQueue<>(1);
            ProtoQueue<Http2Frame> sndDown = new ProtoQueue<>(8);

            try {
                context[0].context(Http2DecoderContent.class).failReceiving();
                assertTrue(rcvUp.offerMessage(Http2Frame.ping(0, new byte[8])));
                ProtoStatus result = inputEnd ? eofDriver.process(duplex, context[0], rcvUp, rcvDown, sndUp, sndDown) : duplex.onMessage(context[0], true, rcvUp, rcvDown, sndUp, sndDown);
                assertEquals(ProtoStatus.Abort, result);
                assertTrue(rcvUp.hasMore(), "failed receive leaves queued input for close cleanup");
                assertFalse(rcvDown.hasMore());
                assertFalse(sndDown.hasMore());
            } finally {
                rcvUp.clearAndRelease();
                rcvDown.clearAndRelease();
                sndUp.clearAndRelease();
                sndDown.clearAndRelease();
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void testClientMessageDuplexeDecodesInboundFramesAndEncodesOutboundObjects() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());

            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/duplexe");
            request.scheme("https");
            request.addHeader(HttpHeaderNames.HOST, "example.com");
            List<Http2Frame> outbound = sendAndOutBound(pipe, request);
            try {
                assertEquals(3, outbound.size());
                assertEquals(Http2FrameType.PREFACE, outbound.get(0).type());
                assertEquals(Http2FrameType.SETTINGS, outbound.get(1).type());
                assertEquals(Http2FrameType.HEADERS, outbound.get(2).type());
                assertEquals(1, outbound.get(2).streamId());
                HttpHeaders decoded = decodeHeaderBlock(outbound.get(2));
                try {
                    assertEquals("GET", decoded.getString(HttpHeaderNames.PSEUDO_METHOD));
                    assertEquals("/duplexe", decoded.getString(HttpHeaderNames.PSEUDO_PATH));
                } finally {
                    decoded.release();
                }
                assertTrue(Http2Flags.endStream(outbound.get(2).flags()));
            } finally {
                free(outbound);
            }

            HttpHeaders fields = headers(HttpHeaderNames.PSEUDO_STATUS, "200", HttpHeaderNames.CONTENT_TYPE, "text/plain");
            byte[] headerBlock;
            try {
                headerBlock = encodeHeaders(fields);
            } finally {
                fields.release();
            }
            List<HttpObject> inbound = receiveAndIntBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck(), Http2Frame.headers(1, Http2Flags.END_HEADERS, headerBlock), Http2Frame.data(1, Http2Flags.END_STREAM, "done".getBytes(StandardCharsets.US_ASCII)));
            try {
                assertEquals(3, inbound.size());
                assertInstanceOf(HttpResponse.class, inbound.get(0));
                assertInstanceOf(LastHttpHeaders.class, inbound.get(1));
                assertInstanceOf(LastHttpContent.class, inbound.get(2));
                assertEquals(1, inbound.get(0).streamId());
                List<Http2Frame> autoFrames = drainQueue(pipe.channelOutbound());
                try {
                    assertEquals(1, autoFrames.size());
                    assertEquals(Http2FrameType.SETTINGS, autoFrames.get(0).type());
                    assertTrue(Http2Flags.ack(autoFrames.get(0).flags()));
                } finally {
                    free(autoFrames);
                }
            } finally {
                free(inbound);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void testServerMessageDuplexeDoesNotEmitClientPrefaceOnFirstSend() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> inbound = receiveAndIntBound(pipe, Http2Frame.settings(Http2Flags.NONE, new byte[] { 0x00, 0x01, 0x00, 0x00, 0x10, 0x00 }));
            assertTrue(inbound.isEmpty());
            assertTrue(pipe.channelEvents().isEmpty());
            List<Http2Frame> autoFrames = drainQueue(pipe.channelOutbound());
            assertEquals(2, autoFrames.size());
            assertEquals(Http2FrameType.SETTINGS, autoFrames.get(0).type());
            assertEquals(Http2Flags.NONE, autoFrames.get(0).flags());
            assertEquals(Http2FrameType.SETTINGS, autoFrames.get(1).type());
            assertEquals(Http2Flags.ACK, autoFrames.get(1).flags());

            prepareHttp2ResponseEncoder(pipe, 3);
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.NO_CONTENT);
            response.addHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain");

            response.streamId(3);
            List<Http2Frame> outbound = sendAndOutBound(pipe, response);
            assertEquals(1, outbound.size());
            assertEquals(Http2FrameType.HEADERS, outbound.get(0).type());
            assertEquals(3, outbound.get(0).streamId());
            assertTrue(Http2Flags.endStream(outbound.get(0).flags()));

            HttpHeaders decoded = decodeHeaderBlock(outbound.get(0));
            assertEquals("204", decoded.getString(HttpHeaderNames.PSEUDO_STATUS));
            assertEquals("text/plain", decoded.getString(HttpHeaderNames.CONTENT_TYPE));
        });
    }

    @Test
    public void testClientMessageDuplexeQueuesPrefaceBeforeAutoSettingsAck() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());

            List<HttpObject> inbound = receiveAndIntBound(pipe, Http2Frame.settings(Http2Flags.NONE, new byte[] { 0x00, 0x01, 0x00, 0x00, 0x10, 0x00 }));
            assertTrue(inbound.isEmpty());
            List<Http2Frame> outbound = drainQueue(pipe.channelOutbound());
            assertEquals(3, outbound.size());
            assertEquals(Http2FrameType.PREFACE, outbound.get(0).type());
            assertEquals(Http2FrameType.SETTINGS, outbound.get(1).type());
            assertEquals(Http2FrameType.SETTINGS, outbound.get(2).type());
            assertEquals(Http2Flags.ACK, outbound.get(2).flags());
        });
    }
}
