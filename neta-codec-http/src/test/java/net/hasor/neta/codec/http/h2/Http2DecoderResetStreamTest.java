/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2DecoderResetStreamTest extends Http2ObjectDecoderTestSupport {
    @Test
    public void lateDataAfterNoErrorResetKeepsTheCompletedResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());

            // 请求体还未发完，服务端先返回完整响应，再用 NO_ERROR 停止上传。
            DefaultHttpRequest upload = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
            upload.scheme("https");
            upload.streamId(1);
            pipe.channel().sendData(upload).get(5, TimeUnit.SECONDS);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader("host", "example.com");
            headers.streamId(1);
            pipe.channel().sendData(headers).get(5, TimeUnit.SECONDS);
            free(receiveAndOutBound(pipe));

            List<HttpObject> response = receiveAndIntBound(pipe, okResponse());
            try {
                free(receiveAndIntBound(pipe, Http2Frame.rstStream(1, new byte[4])));
                Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                assertNotNull(reset);
                assertTrue(reset.isResponseComplete());

                // 应用仍持有起始行，重置后的迟到数据不能关闭连接或再次交付正文。
                List<HttpObject> late = receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.NONE, new byte[1]));
                try {
                    assertTrue(late.isEmpty());
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                    assertFalse(pipe.channel().isClose());
                    assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
                    assertInstanceOf(HttpResponse.class, response.get(0));
                    assertInstanceOf(LastHttpContent.class, response.get(response.size() - 1));
                } finally {
                    free(late);
                }
            } finally {
                free(response);
            }
        });
    }

    @Test
    public void lateDataAfterRemoteEndClosesTheConnectionWhileResponseIsHeld() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());
            acceptH2cUpgrade(pipe);
            List<HttpObject> response = receiveAndIntBound(pipe, okResponse());
            try {
                assertInstanceOf(HttpResponse.class, response.get(0));
                free(receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.NONE, new byte[1])));
                assertGoAway(pipe, 0, Http2ErrorCode.STREAM_CLOSED, "closed by END_STREAM");
            } finally {
                free(response);
            }
        });
    }

    private static Http2Frame okResponse() {
        // HPACK 静态表第 8 项为 :status 200。
        return Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, new byte[] { (byte) 0x88 });
    }

    @Test
    public void testDecoderRejectsRstStreamWrongPayloadSize() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.rstStream(1, new byte[] { 0x01, 0x02 }));
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, "4 bytes");
        });
    }

    @Test
    public void testDecoderEmitsBadLastContentWhenResetTerminatesOpenObjectStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders header1 = headers(HttpHeaderNames.PSEUDO_METHOD, "POST", HttpHeaderNames.PSEUDO_SCHEME, "http", HttpHeaderNames.PSEUDO_PATH, "/reset", HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            List<HttpObject> out1 = receiveAndIntBound(pipe, Http2Frame.headers(3, Http2Flags.END_HEADERS, encodeHeaders(header1)));

            try {
                assertEquals(2, out1.size());
                assertInstanceOf(HttpRequest.class, out1.get(0));
                assertInstanceOf(LastHttpHeaders.class, out1.get(1));
            } finally {
                free(out1);
            }

            List<HttpObject> out2 = receiveAndIntBound(pipe, Http2Frame.rstStream(3, new byte[] { 0x00, 0x00, 0x00, 0x08 }));
            try {
                assertEquals(1, out2.size());
                assertInstanceOf(LastHttpContent.class, out2.get(0));
                assertTrue(out2.get(0).isBad());
                assertEquals("HTTP/2 stream reset: CANCEL", out2.get(0).badReason());
                assertEquals(3, out2.get(0).streamId());
            } finally {
                free(out2);
            }

            Http2ResetEvent event = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(event);
            assertEquals(3L, event.streamId());
            assertEquals(Http2ErrorCode.CANCEL, event.errorCode());
        });
    }

    @Test
    public void testDecoderDoesNotEmitSecondLastContentWhenResetArrivesAfterNormalEnd() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders header1 = headers(HttpHeaderNames.PSEUDO_METHOD, "GET", HttpHeaderNames.PSEUDO_SCHEME, "http", HttpHeaderNames.PSEUDO_PATH, "/done", HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            List<HttpObject> out1 = receiveAndIntBound(pipe, Http2Frame.headers(3, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(header1)));

            try {
                assertEquals(3, out1.size());
                assertInstanceOf(LastHttpContent.class, out1.get(2));
                assertFalse(out1.get(2).isBad());
            } finally {
                free(out1);
            }

            List<HttpObject> out2 = receiveAndIntBound(pipe, Http2Frame.rstStream(3, new byte[] { 0x00, 0x00, 0x00, 0x08 }));
            assertTrue(out2.isEmpty());

            Http2ResetEvent event = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(event);
            assertEquals(3L, event.streamId());
            assertEquals(Http2ErrorCode.CANCEL, event.errorCode());
        });
    }
}
