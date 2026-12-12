/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3.interop;
import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.*;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.qpack.Decoder;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 在真实 QUIC 通道上的 Huffman 往返：Kwik 客户端默认不使用 Huffman（{@code Encoder.Builder} 的默认值
 * 是关闭），这里强制打开它的 Huffman 编码，验证本端在真实传输上解码 Huffman 字段区段；反向断言本端
 * 发出的响应区段里确实带有 Huffman 编码的字符串，并且 Kwik 能解出。
 */
@Timeout(30)
public class Http3HuffmanInteropTest {

    @Test
    public void huffmanRoundTripOnARealQuicConnection() throws Exception {
        var tls = new SslCertConfig();
        Path ca = Path.of("../neta-core/src/test/resources/ssl/ca");
        try (var cert = Files.newInputStream(ca.resolve("server.crt")); var key = Files.newInputStream(ca.resolve("server.pem"))) {
            tls.setCertChainDirect(SslUtils.toX509Certificates(cert));
            tls.setPrivateKeyDirect(SslUtils.toPrivateKey(key, null));
        }
        tls.setAppProtocol(new String[] { "h3" });
        var settings = Http3Settings.defaultLocalSettings(true);
        var quic = new QuicSoConfig().setQuicVersion(QuicVersion.V1);
        quic.setSslConfig(tls);
        quic.setTicketPolicy(new net.hasor.neta.codec.http.h3.Http3TicketPolicy(settings));
        var trust = java.security.KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("server", tls.getCertChainDirect()[0]);

        var requests = new LinkedBlockingQueue<String>();
        var replies = new LinkedBlockingQueue<java.util.concurrent.Future<?>>();
        var sawHeadersFrame = new AtomicBoolean();
        ProtoInitializer initializer = new Http3ConnectionHandler(settings, ctx -> {
            assertTrue(ctx.context(Http3Context.class).isServer());
            ctx.addLast("quic-bytes", new QuicMessageByteBufDuplex());
            ctx.addLast("h3-frame", new Http3FrameDuplex(true, settings));
            ctx.addLastDecoder("observe-frames", (ProtoHandler<Http3Frame, Http3Frame>) (handler, src, dst) -> {
                Http3Frame frame = src.peekMessage();
                if (frame != null && frame.type() == Http3FrameType.HEADERS) {
                    sawHeadersFrame.set(true);
                }
                return dst.offerMessage(src) ? ProtoStatus.Next : ProtoStatus.Stop;
            });
            ctx.addLast("h3-object", new Http3ObjectDuplex(true, settings));
            ctx.addLast("aggregator", new HttpServerDuplexAggregator(4096));
            ctx.addLastDecoder("http", (ProtoHandler<FullHttpRequest, Object>) (handler, src, dst) -> {
                while (src.hasMore()) {
                    var req = src.takeMessage();
                    try {
                        requests.add(req.uri());
                        var response = new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK,//
                                ByteBuf.wrap(req.content().asByteArray()));
                        // A literal value that is not in any table: it can only travel as a
                        // Huffman-encoded string, which the client asserts on the wire.
                        response.addHeader("x-huffman-probe", "aaaaabbbbbcccccdddddeeeee");
                        replies.add(handler.sendData(response));
                    } finally {
                        req.release();
                    }
                }
                return ProtoStatus.Next;
            });
        });
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, quic);
            int port = listener.getListenPort();
            var client = QuicClientConnection.newBuilder().host("localhost").preferIPv4().port(port)//
                    .customTrustStore(trust).version(tech.kwik.core.QuicConnection.QuicVersion.V1).applicationProtocol("h3").build();
            try {
                client.connect();
                var stream = client.createStream(true);
                // Kwik 默认关闭 Huffman，这里强制打开，发出 Huffman 编码的字段区段。
                stream.getOutputStream().write(requestHuffman("/huffman"));
                stream.getOutputStream().close();

                // 本端解码 Huffman 区段：请求按原样到达回显处理器。
                assertEquals("/huffman", requests.poll(3, TimeUnit.SECONDS), "the Huffman-encoded request path");
                assertTrue(sawHeadersFrame.get(), "the custom handler ran between the frame and object codecs");
                assertNotNull(replies.poll(3, TimeUnit.SECONDS), "the response was written");

                var input = stream.getInputStream();
                assertEquals(1, input.read(), "response HEADERS on the request stream");
                byte[] section = input.readNBytes(input.read());

                // 反向：本端发出的响应区段带有 Huffman 字符串，Kwik 能解出。
                assertTrue(sectionHasHuffmanStrings(section), "the response section contains Huffman-encoded strings");
                var decoded = Decoder.newBuilder().build().decodeStream(new ByteArrayInputStream(section));
                assertTrue(decoded.contains(Map.entry(":status", "200")));

                assertEquals(0, input.read(), "response DATA on the request stream");
                assertEquals("payload:/huffman", new String(input.readNBytes(input.read()), StandardCharsets.US_ASCII));
                assertEquals(-1, input.read(), "the response ended the stream");
            } finally {
                client.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    /** Kwik 默认关闭 Huffman，这里强制打开后按 HEADERS/DATA 组帧。 */
    private static byte[] requestHuffman(String target) {
        var encoded = tech.kwik.qpack.Encoder.newBuilder().useHuffmanEncoding(true).build()//
                .compressHeaders(java.util.List.of(java.util.Map.entry(":method", "GET"), java.util.Map.entry(":scheme", "https"),//
                        java.util.Map.entry(":authority", "localhost"), java.util.Map.entry(":path", target)));
        encoded.flip();
        byte[] headers = new byte[encoded.remaining()];
        encoded.get(headers);
        byte[] body = "payload:/huffman".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        var frames = new java.io.ByteArrayOutputStream();
        frames.write(1);
        frames.write(headers.length);
        frames.writeBytes(headers);
        frames.write(0);
        frames.write(body.length);
        frames.writeBytes(body);
        return frames.toByteArray();
    }

    // ========================= 极简 QPACK 区段扫描 =========================

    /**
     * 扫描一个编码字段区段（无动态表：对端没有通告表容量），判断是否出现 Huffman 字符串。
     * 字符串的第一个字节高位是 H 标志，见 RFC 9204 第 4.1.1 节。
     */
    private static boolean sectionHasHuffmanStrings(byte[] section) {
        int[] pos = { 0 };
        readVarint(section, pos, 7); // Encoded Insert Count
        readVarint(section, pos, 7); // Delta Base
        while (pos[0] < section.length) {
            int b = section[pos[0]++] & 0xFF;
            if ((b & 0x80) != 0) {
                // Indexed Field Line: only an index follows.
                continue;
            }
            if ((b & 0xC0) == 0x40) {
                // Literal Field Line with Name Reference: name index, then the value string.
                readVarint(section, pos, 4);
                return readString(section, pos);
            }
            if ((b & 0xE0) == 0x20) {
                // Literal Field Line with Literal Name: the H flag is bit 3 of this byte and the
                // name length uses a 3-bit prefix (RFC 9204 Section 4.5.6); the value string follows.
                if ((b & 0x08) != 0) {
                    return true;
                }
                long nameLen = varintFromPrefix(section, pos, b & 0x07, 7);
                pos[0] += nameLen;
                return readString(section, pos);
            }
            // Dynamic-table and post-base variants do not appear without a dynamic table.
            return false;
        }
        return false;
    }

    private static long readVarint(byte[] data, int[] pos, int prefixBits) {
        return varintFromPrefix(data, pos, data[pos[0]++] & (0xFF >> prefixBits), prefixBits);
    }

    /** 可变长整数：{@code prefix} 是首字节里已经读出的低几位。 */
    private static long varintFromPrefix(byte[] data, int[] pos, long prefix, int prefixBits) {
        long max = (0xFFL >> prefixBits) & 0xFF;
        if (prefix != max) {
            return prefix; // the value fits in the prefix bits
        }
        long result = prefix;
        int shift = 0;
        while ((data[pos[0]] & 0x80) != 0) {
            result += (long) (data[pos[0]++] & 0x7F) << shift;
            shift += 7;
        }
        result += (long) (data[pos[0]++] & 0x7F) << shift;
        return result;
    }

    /** 读一个字符串；H 标志在首字节高位，长度用 7-bit 前缀。 */
    private static boolean readString(byte[] data, int[] pos) {
        int first = data[pos[0]++] & 0xFF;
        boolean huffman = (first & 0x80) != 0;
        long length = varintFromPrefix(data, pos, first & 0x7F, 7);
        pos[0] += length;
        return huffman;
    }
}
