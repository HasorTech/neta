/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.message;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3ErrorCode;
import net.hasor.neta.codec.http.h3.Http3Loopback;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http3MessageRoundTripTest extends Http3CodecTestSupport {

    private Http3Loopback loop() throws Exception {
        return new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, SERVER_H3_SETTINGS).start();
    }

    /** A request with the scheme HTTP/3 requires. */
    private static FullHttpRequest request(HttpMethod method, String uri) {
        FullHttpRequest request = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, method, uri);
        request.scheme("https");
        return request;
    }

    private static FullHttpResponse response(HttpStatus status) {
        return HttpObjectUtils.newFullResponse(HttpVersion.HTTP_3_0, status);
    }

    private static FullHttpRequest requestWithBody(HttpMethod method, String uri, String body) {
        FullHttpRequest request = request(method, uri);
        ByteBuf content = body.length() == 0 ? ByteBuf.EMPTY : ascii(body);
        DefaultFullHttpRequest full = new DefaultFullHttpRequest(request.protocolVersion(), request.method(), request.uri(), content);
        full.scheme("https");
        return full;
    }

    private static FullHttpResponse responseWithBody(HttpStatus status, String body) {
        ByteBuf content = body.length() == 0 ? ByteBuf.EMPTY : ascii(body);
        return new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, status, content);
    }

    private static ByteBuf ascii(String text) {
        ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(text.length());
        buffer.writeString(text, StandardCharsets.US_ASCII);
        buffer.markWriter();
        return buffer;
    }

    private static String text(ByteBuf buffer) {
        byte[] bytes = new byte[buffer.readableBytes()];
        buffer.getBytes(0, bytes, 0, bytes.length);
        return new String(bytes, StandardCharsets.US_ASCII);
    }

    @SuppressWarnings("unchecked")
    private static <T extends HttpObject> T find(List<HttpObject> objects, Class<T> type) {
        for (HttpObject object : objects) {
            if (type.isInstance(object)) {
                return type.cast(object);
            }
        }
        return null;
    }

    // ========================= 请求 =========================

    @Test
    public void testGetRequestRoundTrip() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = request(HttpMethod.GET, "/index.html");
        request.addHeader("host", "www.example.com");
        request.addHeader("accept", "text/html");
        assertTrue(stream.send(request));

        List<HttpObject> decoded = stream.takeRemote();
        assertEquals(3, decoded.size(), "start line, headers, final marker");
        HttpRequest received = find(decoded, HttpRequest.class);
        assertNotNull(received);
        assertEquals(HttpMethod.GET, received.method());
        assertEquals("/index.html", received.uri());
        assertEquals(HttpVersion.HTTP_3_0, received.protocolVersion());
        HttpHeaders headers = (HttpHeaders) decoded.get(1);
        assertEquals("text/html", headers.getString("accept"));
        // RFC 9114 Section 4.3.1: :authority becomes the Host field.
        assertEquals("www.example.com", headers.getString("host"));
        assertNotNull(find(decoded, LastHttpContent.class), "the request ends with a final marker");
    }

    @Test
    public void testPostRequestWithBody() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        String body = "{\"key\":\"value\",\"number\":42}";
        FullHttpRequest request = requestWithBody(HttpMethod.POST, "/api/data", body);
        request.addHeader("content-type", "application/json");
        assertTrue(stream.send(request));

        List<HttpObject> decoded = stream.takeRemote();
        HttpRequest received = find(decoded, HttpRequest.class);
        assertNotNull(received);
        assertEquals(HttpMethod.POST, received.method());
        assertEquals("/api/data", received.uri());
        LastHttpContent last = find(decoded, LastHttpContent.class);
        assertNotNull(last);
        assertEquals(body, text(last.content()));
    }

    @Test
    public void testHeadRequest() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.HEAD, "/status")));
        assertEquals(HttpMethod.HEAD, find(stream.takeRemote(), HttpRequest.class).method());
    }

    @Test
    public void testPutRequestWithBody() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = requestWithBody(HttpMethod.PUT, "/resource/1", "updated content");
        assertTrue(stream.send(request));
        List<HttpObject> decoded = stream.takeRemote();
        assertEquals("/resource/1", find(decoded, HttpRequest.class).uri());
        assertEquals("updated content", text(find(decoded, LastHttpContent.class).content()));
    }

    @Test
    public void testDeleteAndOptionsAndPatch() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream delete = loop.request();
        assertTrue(delete.send(request(HttpMethod.DELETE, "/resource/42")));
        assertEquals(HttpMethod.DELETE, find(delete.takeRemote(), HttpRequest.class).method());

        Http3Loopback.Stream options = loop.request();
        assertTrue(options.send(request(HttpMethod.OPTIONS, "*")));
        HttpRequest received = find(options.takeRemote(), HttpRequest.class);
        assertEquals(HttpMethod.OPTIONS, received.method());
        assertEquals("*", received.uri());

        Http3Loopback.Stream patch = loop.request();
        assertTrue(patch.send(requestWithBody(HttpMethod.PATCH, "/resource/1", "{\"op\":\"replace\"}")));
        assertEquals(HttpMethod.PATCH, find(patch.takeRemote(), HttpRequest.class).method());
    }

    @Test
    public void testConnectCarriesAuthorityOnly() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.CONNECT, "proxy.example.com:443")));
        List<HttpObject> decoded = stream.takeRemote();
        HttpRequest received = find(decoded, HttpRequest.class);
        assertEquals(HttpMethod.CONNECT, received.method());
        assertEquals("proxy.example.com:443", received.uri());
        // RFC 9114 Section 4.4: classic CONNECT omits :scheme and :path.
        assertNull(((HttpHeaders) decoded.get(1)).getString(":scheme"));
    }

    @Test
    public void testUriVariants() throws Exception {
        Http3Loopback loop = this.loop();
        String longUri = "/path?";
        for (int i = 0; i < 200; i++) {
            longUri += (i > 0 ? "&" : "") + "param" + i + "=value" + i;
        }
        Http3Loopback.Stream longStream = loop.request();
        assertTrue(longStream.send(request(HttpMethod.GET, longUri)));
        assertEquals(longUri, find(longStream.takeRemote(), HttpRequest.class).uri());

        Http3Loopback.Stream special = loop.request();
        String specialUri = "/path/to/resource?q=hello%20world&lang=en&special=%E4%B8%AD%E6%96%87";
        assertTrue(special.send(request(HttpMethod.GET, specialUri)));
        assertEquals(specialUri, find(special.takeRemote(), HttpRequest.class).uri());
    }

    @Test
    public void testHeaderVariants() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = request(HttpMethod.GET, "/multi");
        request.addHeader("accept", "text/html");
        request.addHeader("accept-language", "en-US");
        request.addHeader("cache-control", "no-cache");
        request.addHeader("user-agent", "Neta/1.0");
        for (int i = 0; i < 50; i++) {
            request.addHeader("x-header-" + i, "value-" + i);
        }
        request.addHeader("x-empty", "");
        assertTrue(stream.send(request));

        List<HttpObject> decoded = stream.takeRemote();
        HttpHeaders headers = (HttpHeaders) decoded.get(1);
        assertEquals("text/html", headers.getString("accept"));
        assertEquals("en-US", headers.getString("accept-language"));
        assertEquals("no-cache", headers.getString("cache-control"));
        assertEquals("", headers.getString("x-empty"), "an empty field value survives");
        assertEquals("value-49", headers.getString("x-header-49"));
    }

    @Test
    public void testSensitiveFlagIsPreserved() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = request(HttpMethod.GET, "/secret");
        request.addHeader("authorization", "bearer token", true);
        assertTrue(stream.send(request));

        HttpHeaders headers = (HttpHeaders) stream.takeRemote().get(1);
        boolean[] sensitive = { false };
        headers.forEachHeader((name, value, flag) -> {
            if (name.equals("authorization")) {
                sensitive[0] = flag;
            }
        });
        assertTrue(sensitive[0], "the sensitive flag travels through QPACK");
    }

    @Test
    public void testCookiesAreJoined() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = request(HttpMethod.GET, "/cookie");
        request.addHeader("cookie", "a=1");
        request.addHeader("cookie", "b=2");
        assertTrue(stream.send(request));

        // RFC 9114 Section 4.2.2: multiple cookie fields are joined with "; ".
        HttpHeaders headers = (HttpHeaders) stream.takeRemote().get(1);
        assertEquals("a=1; b=2", headers.getString("cookie"));
    }

    @Test
    public void testAbsoluteFormTarget() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = request(HttpMethod.GET, "https://www.example.com/folder?q=1");
        assertTrue(stream.send(request));
        List<HttpObject> decoded = stream.takeRemote();
        HttpRequest received = find(decoded, HttpRequest.class);
        assertEquals("/folder?q=1", received.uri());
        HttpHeaders headers = (HttpHeaders) decoded.get(1);
        assertEquals("www.example.com", headers.getString("host"));
    }

    // ========================= 响应 =========================

    @Test
    public void testResponseRoundTrip() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.GET, "/hello")));
        stream.takeRemote();

        FullHttpResponse resp = responseWithBody(HttpStatus.OK, "Hello, HTTP/3!");
        resp.addHeader("content-type", "text/plain");
        assertTrue(stream.reply(resp), "the server encoded the response");

        List<HttpObject> decoded = stream.takeInbound();
        HttpResponse received = find(decoded, HttpResponse.class);
        assertNotNull(received);
        assertEquals(HttpStatus.OK, received.status());
        assertEquals("Hello, HTTP/3!", text(find(decoded, LastHttpContent.class).content()));
    }

    @Test
    public void testStatusVariants() throws Exception {
        Http3Loopback loop = this.loop();
        HttpStatus[] statuses = { HttpStatus.NOT_FOUND, HttpStatus.INTERNAL_SERVER_ERROR, HttpStatus.SERVICE_UNAVAILABLE, HttpStatus.NO_CONTENT, HttpStatus.NOT_MODIFIED };
        for (HttpStatus status : statuses) {
            Http3Loopback.Stream stream = loop.request();
            assertTrue(stream.send(request(HttpMethod.GET, "/status")));
            stream.takeRemote();
            assertTrue(stream.reply(response(status)), status.codeAsString());
            List<HttpObject> decoded = stream.takeInbound();
            assertEquals(status, find(decoded, HttpResponse.class).status(), status.codeAsString());
            assertNotNull(find(decoded, LastHttpContent.class), "every response ends with a final marker");
        }
    }

    @Test
    void notModifiedKeepsTheDeclaredLengthWithoutRequiringData() throws Exception {
        Http3Loopback.Stream stream = this.loop().request();
        assertTrue(stream.send(request(HttpMethod.GET, "/cached")));
        stream.takeRemote().forEach(HttpObject::release);

        // 304 的长度描述缓存实体，当前响应可以直接结束。
        FullHttpResponse response = response(HttpStatus.NOT_MODIFIED);
        response.addHeader("content-length", "123");
        assertTrue(stream.reply(response));

        List<HttpObject> decoded = stream.takeInbound();
        try {
            assertEquals(3, decoded.size());
            HttpHeaders headers = assertInstanceOf(HttpHeaders.class, decoded.get(1));
            assertEquals("123", headers.getString("content-length"));
            LastHttpContent last = assertInstanceOf(LastHttpContent.class, decoded.get(2));
            assertFalse(last.isBad());
            assertEquals(0, last.content().readableBytes());
        } finally {
            decoded.forEach(HttpObject::release);
        }
    }

    @Test
    public void testResponseHeadersSurvive() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.GET, "/redirect")));
        stream.takeRemote();

        FullHttpResponse resp = response(HttpStatus.MOVED_PERMANENTLY);
        resp.addHeader("location", "https://new.example.com/path");
        resp.addHeader("x-request-id", "req-123-abc");
        resp.addHeader("cache-control", "no-store");
        assertTrue(stream.reply(resp));

        HttpHeaders headers = (HttpHeaders) stream.takeInbound().get(1);
        assertEquals("https://new.example.com/path", headers.getString("location"));
        assertEquals("req-123-abc", headers.getString("x-request-id"));
        assertEquals("no-store", headers.getString("cache-control"));
    }

    @Test
    public void testInterimResponseThenFinal() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.GET, "/slow")));
        stream.takeRemote();

        // The split form: an interim response carries no content and does not end the stream.
        DefaultHttpResponse interim = new DefaultHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.CONTINUE);
        assertTrue(stream.reply(interim, new DefaultLastHttpHeaders()));
        FullHttpResponse resp = response(HttpStatus.OK);
        assertTrue(stream.reply(resp));

        List<HttpObject> decoded = stream.takeInbound();
        assertInstanceOf(HttpResponse.class, decoded.get(0), "the interim response arrives as a response");
        assertEquals(HttpStatus.CONTINUE, ((HttpResponse) decoded.get(0)).status());
        assertInstanceOf(HttpResponse.class, decoded.get(1), "the final response follows the interim one");
        assertEquals(HttpStatus.OK, ((HttpResponse) decoded.get(1)).status());
    }

    @Test
    public void testLargeBodyRoundTrip() throws Exception {
        Http3Loopback loop = this.loop();
        byte[] bodyBytes = new byte[16384];
        for (int i = 0; i < bodyBytes.length; i++) {
            bodyBytes[i] = (byte) ('A' + (i % 26));
        }
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = request(HttpMethod.POST, "/large");
        ByteBuf content = ByteBufAllocator.DEFAULT.buffer(bodyBytes.length);
        content.writeBytes(bodyBytes, 0, bodyBytes.length);
        content.markWriter();
        DefaultFullHttpRequest full = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/large", content);
        full.scheme("https");
        assertTrue(stream.send(full));

        List<HttpObject> decoded = stream.takeRemote();
        LastHttpContent last = find(decoded, LastHttpContent.class);
        assertNotNull(last);
        assertEquals(bodyBytes.length, last.content().readableBytes(), "the whole body arrives");
        byte[] received = new byte[bodyBytes.length];
        last.content().getBytes(0, received, 0, received.length);
        assertArrayEquals(bodyBytes, received);
    }

    // ========================= 多流 =========================

    @Test
    public void testSequentialRequestsOnSeparateStreams() throws Exception {
        Http3Loopback loop = this.loop();
        int requests = 0;
        for (int i = 0; i < 10; i++) {
            Http3Loopback.Stream stream = loop.request();
            assertTrue(stream.send(request(HttpMethod.GET, "/page/" + i)));
            HttpRequest received = find(stream.takeRemote(), HttpRequest.class);
            assertNotNull(received);
            assertEquals("/page/" + i, received.uri());
            requests++;
        }
        assertEquals(10, requests);
        assertEquals(36L, loop.server.connection.lastStreamId(), "the last request stream was 36");
    }

    @Test
    public void testResponsesOnDifferentStreams() throws Exception {
        Http3Loopback loop = this.loop();
        HttpStatus[] statuses = { HttpStatus.OK, HttpStatus.NOT_FOUND, HttpStatus.ACCEPTED, HttpStatus.NO_CONTENT };
        for (int i = 0; i < statuses.length; i++) {
            Http3Loopback.Stream stream = loop.request();
            assertTrue(stream.send(request(HttpMethod.GET, "/r" + i)));
            stream.takeRemote();
            assertTrue(stream.reply(response(statuses[i])));
            assertEquals(statuses[i], find(stream.takeInbound(), HttpResponse.class).status());
        }
    }

    // ========================= 消息语义错误 =========================

    @Test
    public void testSecondRequestOnOneStreamIsRefused() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(request(HttpMethod.GET, "/first")));
        assertFalse(stream.send(request(HttpMethod.GET, "/second")), "RFC 9114 Section 4.1: one request per stream");
    }

    @Test
    public void testContentLengthMismatchIsNotSent() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/short");
        start.scheme("https");
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader("content-length", "5");
        assertTrue(stream.send(start, headers), "the headers went out");

        // Completing the message with 3 of the promised 5 bytes is rejected before anything is sent.
        assertFalse(stream.send(HttpObjectUtils.newLastContent(ascii("abc"))), "a short body cannot complete the message");
        assertEquals(-1L, loop.server.closedWith, "nothing invalid ever reached the connection");
        List<HttpObject> onServer = stream.takeRemote();
        assertEquals(2, onServer.size(), "the server saw the started request only");
        assertNull(find(onServer, net.hasor.neta.codec.http.HttpContent.class), "the short body never arrived");
    }

    @Test
    public void testDataBeforeHeadersIsConnectionError() throws Exception {
        Http3Loopback loop = this.loop();
        // A raw DATA frame without any HEADERS on a request stream, RFC 9114 Section 4.1.
        Http3Loopback.Stream stream = loop.request();
        loop.server.receiver(stream.streamId).feed(Http3CodecTestSupport.hex("00 03 616263"), false);
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, loop.server.closedWith);
    }

    @Test
    public void testStreamEndedWithoutHeaders() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        loop.server.receiver(stream.streamId).feed(new byte[0], true);
        // RFC 9114 Section 4.1: the request is aborted with H3_REQUEST_INCOMPLETE — a stream error,
        // the connection itself stays usable.
        assertEquals(-1L, loop.server.closedWith, "a stream error does not tear down the connection");
    }
}
