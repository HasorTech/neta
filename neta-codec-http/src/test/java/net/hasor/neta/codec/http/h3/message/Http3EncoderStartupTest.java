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
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3Loopback;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** 编码路径的消息状态机：分开形式、CONNECT、CONNECT 之后的隧道数据，见 RFC 9114 第 4.1 节和第 4.4 节。 */
public class Http3EncoderStartupTest extends Http3CodecTestSupport {

    private static ByteBuf asciiBuf(String text) {
        ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(text.length());
        buffer.writeString(text, java.nio.charset.StandardCharsets.US_ASCII);
        buffer.markWriter();
        return buffer;
    }

    private Http3Loopback loop() throws Exception {
        return new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, SERVER_H3_SETTINGS).start();
    }

    @Test
    void encodedRequestIsReleasedOnceByItsQueue() throws Exception {
        class CountedRequest extends DefaultFullHttpRequest {
            private int releases;

            CountedRequest() {
                super(HttpVersion.HTTP_3_0, HttpMethod.GET, "/once");
                this.scheme("https");
            }

            @Override
            public void release() {
                this.releases++;
                super.release();
            }
        }

        Http3Loopback.Stream stream = this.loop().request();
        CountedRequest request = new CountedRequest();
        assertTrue(stream.send(request));
        stream.takeRemote().forEach(HttpObject::release);
        assertEquals(1, request.releases);
    }

    @Test
    public void testSplitFormCarriesFinOnTheLastContent() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();

        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/split");
        start.scheme("https");
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        assertTrue(stream.send(start, headers), "the start line and its fields");
        List<HttpObject> decoded = stream.takeRemote();
        assertEquals(2, decoded.size());

        // The HEADERS frame must not end the stream while content may still follow.
        assertTrue(stream.send(HttpObjectUtils.newLastContent(asciiBuf("abc"))), "the body");
        decoded = stream.takeRemote();
        assertEquals(1, decoded.size());

        // The body's DATA frame already ended the stream: the trailing empty marker writes nothing.
        assertFalse(stream.send(HttpObjectUtils.newLastContent()), "the message is already closed");
    }

    @Test
    public void testStagedStartLineCannotRepeat() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();

        DefaultHttpRequest first = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/once");
        first.scheme("https");
        DefaultHttpRequest second = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/twice");
        second.scheme("https");
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        assertTrue(stream.send(first, headers));
        assertFalse(stream.send(second, headers), "RFC 9114 Section 4.1: a client sends a single request");
    }

    @Test
    public void testHeadersWithoutStartLineAreRejected() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader("x-lonely", "field");
        assertFalse(stream.send(headers), "fields without a start line have no message to belong to");
    }

    @Test
    public void testTrailerEndsTheMessage() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();

        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/with-trailers");
        start.scheme("https");
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        assertTrue(stream.send(start, headers));
        DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
        trailers.addHeader("x-checksum", "abc");
        assertTrue(stream.send(trailers), "the trailer section ends the sending direction");

        // Anything after the trailers is refused.
        assertFalse(stream.send(HttpObjectUtils.newLastContent(asciiBuf("late"))), "no content follows the trailers");
        List<HttpObject> decoded = stream.takeRemote();
        assertEquals(4, decoded.size(), "start line, fields, trailers and the final marker");
        assertEquals("abc", ((TrailerHttpHeaders) decoded.get(2)).getString("x-checksum"));
    }
}
