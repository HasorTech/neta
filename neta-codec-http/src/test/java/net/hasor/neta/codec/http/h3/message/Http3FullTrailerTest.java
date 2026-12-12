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
package net.hasor.neta.codec.http.h3.message;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3FrameType;
import net.hasor.neta.codec.http.h3.Http3Loopback;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}, body={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http3FullTrailerTest extends Http3CodecTestSupport {
    public static List<Object[]> parameters() {
        return Arrays.asList(new Object[] { Boolean.TRUE, Boolean.TRUE }, new Object[] { Boolean.TRUE, Boolean.FALSE }, new Object[] { Boolean.FALSE, Boolean.TRUE }, new Object[] { Boolean.FALSE, Boolean.FALSE });
    }

    private final boolean request;
    private final boolean body;

    public Http3FullTrailerTest(boolean request, boolean body) {
        this.request = request;
        this.body = body;
    }

    @Test
    public void fullFormSplitsIntoHeadsetDataAndTrailingHeaders() throws Exception {
        Http3Loopback loop = new Http3Loopback(this::openCodecContext, Http3CodecTestSupport.CLIENT_H3_SETTINGS, Http3CodecTestSupport.SERVER_H3_SETTINGS).start();

        ByteBuf content = this.body ? ascii("abc") : ByteBuf.EMPTY;
        HttpObject full;
        if (this.request) {
            DefaultFullHttpRequest r = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/trailers", content);
            r.scheme("https");
            full = r;
        } else {
            full = new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK, content);
        }
        ((HttpHeaders) full).addHeader("x-initial", "first");
        TrailerHttpHeaders trailers = this.request ? ((FullHttpRequest) full).trailingHeaders() : ((FullHttpResponse) full).trailingHeaders();
        trailers.addHeader("x-end", "yes");

        Http3Loopback.Stream stream = loop.request();
        Http3Loopback.Receiver target;
        List<byte[]> wire;
        if (this.request) {
            assertTrue(stream.send(full));
            target = stream.remote;
            wire = target.wire;
        } else {
            // A response needs the request on the wire first.
            assertTrue(stream.send(request("/")));
            stream.takeRemote();
            assertTrue(stream.reply(full));
            target = stream.inbound;
            wire = target.wire;
        }

        // The wire is HEADERS (no fin), DATA (only with a body), trailing HEADERS with fin.
        // Frames arrive in one batch; the receivers keep them per feed, so the frames are re-parsed here.
        byte[] data = wire.get(wire.size() - 1);
        List<long[]> frames = new ArrayList<>();
        int position = 0;
        while (position < data.length) {
            long[] type = QuicVarInt.decode(data, position);
            position += (int) type[1];
            long[] length = QuicVarInt.decode(data, position);
            position += (int) length[1];
            frames.add(new long[] { type[0], length[0] });
            position += (int) length[0];
        }
        assertEquals(this.body ? 3 : 2, frames.size(), "the full form becomes frame sequence " + frames.size());
        assertEquals(Http3FrameType.HEADERS, frames.get(0)[0]);
        int last = frames.size() - 1;
        if (this.body) {
            assertEquals(Http3FrameType.DATA, frames.get(1)[0]);
        }
        assertEquals(Http3FrameType.HEADERS, frames.get(last)[0], "the trailer section is a HEADERS frame");

        // The peer sees the trailer as its own object and the message closes cleanly.
        List<HttpObject> decoded = target.take();
        int expected = this.body ? 5 : 4;
        assertEquals(expected, decoded.size(), "start line, fields, [content], trailers, final marker");
        assertInstanceOf(TrailerHttpHeaders.class, decoded.get(decoded.size() - 2));
        assertEquals("yes", ((TrailerHttpHeaders) decoded.get(decoded.size() - 2)).getString("x-end"));
        assertEquals("first", ((net.hasor.neta.codec.http.HttpHeaders) decoded.get(1)).getString("x-initial"));
    }

    private static FullHttpRequest request(String uri) {
        DefaultFullHttpRequest r = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, uri);
        r.scheme("https");
        return r;
    }

    private static ByteBuf ascii(String text) {
        ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(text.length());
        buffer.writeString(text, java.nio.charset.StandardCharsets.US_ASCII);
        buffer.markWriter();
        return buffer;
    }
}
