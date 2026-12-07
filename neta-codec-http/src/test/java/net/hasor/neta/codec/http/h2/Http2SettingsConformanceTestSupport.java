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
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;

abstract class Http2SettingsConformanceTestSupport extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    final boolean server;

    Http2SettingsConformanceTestSupport(boolean server) {
        this.server = server;
    }

    VirtualPipe open(NetManager neta, Http2Settings local) throws Throwable {
        return openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(this.server, local)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    HttpObject message(long stream, String value, ByteBuf body) {
        HttpObject result = this.server ? new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body) : new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", body).scheme("https");
        result.streamId(stream);
        ((HttpHeaders) result).addHeader("x-repeat", value);
        return result;
    }

    static Http2Frame settings(long... values) {
        ByteBuffer payload = ByteBuffer.allocate(values.length / 2 * 6);
        for (int i = 0; i < values.length; i += 2) {
            payload.putShort((short) values[i]).putInt((int) values[i + 1]);
        }

        return Http2Frame.settings(0, payload.array());
    }

    static HttpHeaders decodeMessage(HpackDecoder decoder, List<Http2Frame> frames) {
        int length = frames.stream().filter(frame -> frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.CONTINUATION).mapToInt(Http2Frame::payloadLength).sum();
        ByteBuffer block = ByteBuffer.allocate(length);

        for (Http2Frame frame : frames) {
            if (frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.CONTINUATION) {
                block.put(frame.payload(), frame.payloadOffset(), frame.payloadLength());
            }
        }

        return decoder.decode(block.array(), 0, length);
    }
}
