/*
 * Copyright 2015-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2ResponseTeCompatibilityTest extends AbstractHttp2Test {
    @Test
    public void defaultClientRejectsResponseTe() throws Throwable {
        // 默认配置继续拒绝响应中的请求专用字段。
        assertRejectedResponse(false, ":status", "200", "te", "trailers");
    }

    @Test
    public void enabledClientDiscardsResponseTeAndPreservesContent() throws Throwable {
        autoCloseNeta(neta -> {
            // 客户端在安装编解码器前开启单字段兼容。
            VirtualPipe pipe = open(neta, false, true);
            try {
                HpackEncoder encoder = new HpackEncoder(4096);
                Http2Frame initial = block(encoder, 1, false, ":status", "200", "te", "trailers", "x-value", "kept");
                List<HttpObject> result = receiveAndIntBound(pipe, initial, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[] { 'o', 'k' }));

                try {
                    // 仅丢弃 TE，普通头和业务正文继续交付。
                    assertEquals(3, result.size());
                    HttpHeaders headers = (HttpHeaders) result.get(1);
                    assertFalse(headers.containsHeader("te"));
                    assertEquals("kept", headers.getString("x-value"));
                    assertEquals("ok", utf8(((HttpContent) result.get(2)).content()));
                    assertFalse(result.get(2).isBad());
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void enabledClientDiscardsCaseInsensitiveTrailersValue() {
        // TE 值的大小写不影响单字段兼容。
        HttpHeaders headers = decodeResponse(":status", "200", "te", "Trailers");
        try {
            assertFalse(headers.containsHeader("te"));
        } finally {
            headers.release();
        }
    }

    @Test
    public void fragmentedResponseHeadersRetainCompatibility() throws Throwable {
        autoCloseNeta(neta -> {
            // 将同一字段块拆到 HEADERS 和 CONTINUATION。
            VirtualPipe pipe = open(neta, false, true);
            try {
                Http2Frame complete = block(new HpackEncoder(4096), 1, true, ":status", "200", "te", "trailers", "x-value", "fragmented");
                byte[] bytes = complete.payload();
                int middle = bytes.length / 2;
                Http2Frame first = Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOfRange(bytes, 0, middle));
                Http2Frame rest = Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(bytes, middle, bytes.length));

                // 完整重组后去掉 TE，后续字段正常交付。
                List<HttpObject> result = receiveAndIntBound(pipe, first, rest);

                try {
                    assertEquals(3, result.size());
                    HttpHeaders headers = (HttpHeaders) result.get(1);
                    assertFalse(headers.containsHeader("te"));
                    assertEquals("fragmented", headers.getString("x-value"));
                    assertFalse(result.get(2).isBad());
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void ignoredResponseTeStillUpdatesSharedCompressionDictionary() throws Throwable {
        autoCloseNeta(neta -> {
            // 两个响应复用同一编码字典，第二个字段块引用第一个的动态项。
            VirtualPipe pipe = open(neta, false, true);
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                free(receiveAndIntBound(pipe, block(encoder, 1, true, ":status", "200", "te", "trailers", "x-value", "indexed")));
                prepareHttp2ResponseDecoder(pipe, 3, HttpMethod.GET, "/next");

                // 被忽略的字段仍经过 HPACK，不能打断后续流的字典同步。
                List<HttpObject> result = receiveAndIntBound(pipe, block(encoder, 3, true, ":status", "200", "te", "trailers", "x-value", "indexed"));
                try {
                    assertEquals(3, result.size());
                    assertEquals(3, result.get(0).streamId());
                    HttpHeaders headers = (HttpHeaders) result.get(1);
                    assertFalse(headers.containsHeader("te"));
                    assertEquals("indexed", headers.getString("x-value"));
                    assertFalse(result.get(2).isBad());
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void enabledClientRejectsResponseTeGzip() throws Throwable {
        // 兼容只接受 trailers，不接受传输编码值。
        assertRejectedResponse(true, ":status", "200", "te", "gzip");
    }

    @Test
    public void enabledClientRejectsResponseTeValueList() throws Throwable {
        // 列表中出现 trailers 不能使整个非法值获得豁免。
        assertRejectedResponse(true, ":status", "200", "te", "trailers, gzip");
    }

    @Test
    public void enabledClientRejectsEmptyResponseTe() throws Throwable {
        // 空值仍然是非法响应 TE。
        assertRejectedResponse(true, ":status", "200", "te", "");
    }

    @Test
    public void enabledClientRejectsUppercaseFieldName() throws Throwable {
        // HTTP/2 字段名语法在兼容判断前执行。
        assertRejectedResponse(true, ":status", "200", "TE", "trailers");
    }

    @Test
    public void enabledClientRejectsOuterWhitespace() throws Throwable {
        // 不通过 trim 放宽字段值的语法。
        assertRejectedResponse(true, ":status", "200", "te", " trailers");
    }

    @Test
    public void enabledClientRejectsInjectedFieldValue() throws Throwable {
        // 兼容路径继续拒绝控制字符注入。
        assertRejectedResponse(true, ":status", "200", "te", "trailers\r\nx-value: injected");
    }

    @Test
    public void enabledClientRejectsPseudoHeaderAfterIgnoredTe() throws Throwable {
        // 即使 TE 不交付给业务，它依然是先于伪头出现的普通字段。
        assertRejectedResponse(true, "te", "trailers", ":status", "200");
    }

    @Test
    public void enabledClientRejectsOtherConnectionFields() throws Throwable {
        // TE 兼容不能放过同一字段块中的其他连接专用字段。
        assertRejectedResponse(true, ":status", "200", "te", "trailers", "connection", "close");
    }

    @Test
    public void enabledClientRejectsResponseTeInTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            // 先接收合法初始响应，再发送非法 TE 尾部。
            VirtualPipe pipe = open(neta, false, true);
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                free(receiveAndIntBound(pipe, block(encoder, 1, false, ":status", "200")));
                free(receiveAndOutBound(pipe, block(encoder, 1, true, "te", "trailers")));

                // 初始响应头的兼容不扩展到尾部。
                assertLocalReset(pipe, 1);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void enabledServerKeepsLegalRequestTe() throws Throwable {
        autoCloseNeta(neta -> {
            // 服务端接收的是请求，不能丢弃合法的请求 TE。
            VirtualPipe pipe = open(neta, true, true);
            try {
                List<HttpObject> result = receiveAndIntBound(pipe, block(new HpackEncoder(4096), 1, true, ":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/", "te", "trailers"));
                try {
                    assertEquals(3, result.size());
                    assertEquals("trailers", ((HttpHeaders) result.get(1)).getString("te"));
                    assertFalse(result.get(2).isBad());
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void enabledServerRejectsInvalidRequestTe() throws Throwable {
        autoCloseNeta(neta -> {
            // 即使显式开启兼容，服务端请求校验仍保持严格。
            VirtualPipe pipe = open(neta, true, true);
            try {
                free(receiveAndOutBound(pipe, block(new HpackEncoder(4096), 1, true, ":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/", "te", "gzip")));
                assertLocalReset(pipe, 1);
                assertTrue(pipe.channelInbound().isEmpty());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void enabledCodecStillRejectsResponseTeDuringEncoding() throws Throwable {
        autoCloseNeta(neta -> {
            // 通过合法请求建立服务端响应资格。
            VirtualPipe pipe = open(neta, true, true);
            try {
                prepareHttp2ResponseEncoder(pipe, 1);
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(1);
                response.addHeader("te", "trailers");

                // 解码选项不能使出站编码器发送非法响应。
                List<Http2Frame> output = sendAndOutBound(pipe, response);
                try {
                    assertNotNull(findFrame(output, Http2FrameType.RST_STREAM));
                    assertNull(findFrame(output, Http2FrameType.HEADERS));
                    assertLocalReset(pipe, 1);
                } finally {
                    free(output);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void ignoredResponseTeStillCountsTowardHeaderSizeLimit() {
        // :status 为 42 字节，TE 为 42 字节；只忽略交付，不忽略解码资源限额。
        HpackDecoder decoder = new HpackDecoder(4096, 70);
        Http2MessageFields fields = new Http2MessageFields(1, false, false, false);
        fields.ignoreResponseTe = true;
        Http2Frame frame = block(new HpackEncoder(4096), 1, true, ":status", "200", "te", "trailers");
        try {
            assertThrows(HttpHeaderTooLargeException.class, () -> decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength(), fields));
        } finally {
            decoder.release();
        }
    }

    private HttpHeaders decodeResponse(String... fields) {
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        Http2MessageFields validator = new Http2MessageFields(1, false, false, false);
        validator.ignoreResponseTe = true;
        Http2Frame frame = block(new HpackEncoder(4096), 1, true, fields);
        try {
            return decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength(), validator);
        } finally {
            decoder.release();
        }
    }

    private void assertRejectedResponse(boolean compatible, String... fields) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, compatible);
            try {
                free(receiveAndOutBound(pipe, block(new HpackEncoder(4096), 1, true, fields)));
                assertLocalReset(pipe, 1);
                assertTrue(pipe.channelInbound().isEmpty(), "invalid response headers reached application");
            } finally {
                close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager neta, boolean server, boolean compatible) throws Throwable {
        Http2Settings settings = Http2Settings.defaultLocalSettings(server).ignoreResponseTe(compatible);
        Http2ObjectDuplex codec = new Http2ObjectDuplex(server, settings);
        VrtSoConfig config = server ? VrtSoConfig.asServer() : VrtSoConfig.asClient();
        VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("h2", codec), config);
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck()));
        if (!server) {
            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
        }
        return pipe;
    }

    private static Http2Frame block(HpackEncoder encoder, int stream, boolean endStream, String... fields) {
        encoder.beginEncode();
        for (int i = 0; i < fields.length; i += 2) {
            encoder.encodeHeaderDirect(fields[i], fields[i + 1]);
        }
        byte[] bytes = Arrays.copyOf(encoder.encodedBuffer(), encoder.encodedLength());
        int flags = Http2Flags.END_HEADERS;
        if (endStream) {
            flags |= Http2Flags.END_STREAM;
        }
        return Http2Frame.headers(stream, flags, bytes);
    }

    private void assertLocalReset(VirtualPipe pipe, long streamId) {
        Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
        assertNotNull(reset, pipe.channelInboundErrors().toString());
        assertEquals(streamId, reset.streamId());
        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
        assertFalse(reset.isRemote());
        assertFalse(pipe.channel().isClose());
    }

    private void close(VirtualPipe pipe) {
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
        pipe.channel().closeNow();
    }
}
