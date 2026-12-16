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
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3ErrorCode;
import net.hasor.neta.codec.http.h3.Http3Loopback;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** 解码路径的生命周期语义：对象顺序、版本标记、对端复位后的收尾，见 RFC 9114 第 4.1 节。 */
public class Http3ObjectDecoderLifecycleTest extends Http3CodecTestSupport {

    private Http3Loopback loop() throws Exception {
        return new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, SERVER_H3_SETTINGS).start();
    }

    private static FullHttpRequest request(HttpMethod method, String uri) {
        FullHttpRequest request = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, method, uri);
        request.scheme("https");
        return request;
    }

    @Test
    public void testObjectsArriveInOrder() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.GET, "/order")));

        List<HttpObject> decoded = stream.takeRemote();
        assertEquals(3, decoded.size());
        assertInstanceOf(HttpRequest.class, decoded.get(0), "the start line comes first");
        assertInstanceOf(HttpHeaders.class, decoded.get(1), "the fields follow");
        assertInstanceOf(LastHttpContent.class, decoded.get(2), "the final marker closes the message");
        assertFalse(decoded.get(2).isBad(), "a complete message is not bad");
    }

    @Test
    public void testHttpVersionAndScopeAreInstalled() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.GET, "/version")));
        stream.takeRemote();

        assertEquals(HttpVersion.HTTP_3_0, stream.remote.context.context(HttpVersion.class), "the pipeline carries the HTTP/3 version");
        assertEquals(net.hasor.neta.codec.http.HttpScope.STREAM, stream.remote.context.context(net.hasor.neta.codec.http.HttpScope.class), "HTTP/3 messages live on a stream scope");
    }

    @Test
    public void testPeerResetMarksTheMessageBad() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/aborted");
        start.scheme("https");
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        assertTrue(stream.send(start, headers), "the request started");

        // The peer resets the stream before sending any content.
        loop.server.receiver(stream.streamId).reset(Http3ErrorCode.H3_NO_ERROR);

        List<HttpObject> decoded = stream.takeRemote();
        assertEquals(3, decoded.size(), "start line, headers and a bad final marker");
        net.hasor.neta.codec.http.LastHttpContent last = (net.hasor.neta.codec.http.LastHttpContent) decoded.get(2);
        assertTrue(last.isBad(), "the incomplete message ends with a bad final marker");
    }

    @Test
    void localInputCloseEndsAnIncompleteRequestOnce() throws Exception {
        Http3Loopback.Stream stream = this.loop().request();
        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/stopped");
        start.scheme("https");
        assertTrue(stream.send(start, new DefaultLastHttpHeaders()));
        stream.takeRemote().forEach(HttpObject::release);

        stream.remote.closeInput(true);
        stream.remote.process();

        List<HttpObject> decoded = stream.takeRemote();
        try {
            assertEquals(1, decoded.size());
            LastHttpContent last = assertInstanceOf(LastHttpContent.class, decoded.get(0));
            assertTrue(last.isBad());
        } finally {
            decoded.forEach(HttpObject::release);
        }
    }

    @Test
    public void testTrailersArriveAsTheirOwnObject() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/trailered");
        start.scheme("https");
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        assertTrue(stream.send(start, headers));
        DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
        trailers.addHeader("x-end", "yes");
        assertTrue(stream.send(trailers));
        // The trailers already ended the stream, so the empty marker writes nothing.
        assertFalse(stream.send(HttpObjectUtils.newLastContent()));

        List<HttpObject> decoded = stream.takeRemote();
        assertEquals(4, decoded.size(), "start line, headers, trailers and the final marker");
        assertInstanceOf(TrailerHttpHeaders.class, decoded.get(2), "the trailer section is its own object");
        assertEquals("yes", ((TrailerHttpHeaders) decoded.get(2)).getString("x-end"));
    }
}
