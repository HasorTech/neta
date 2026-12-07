/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.http.client;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.client.HttpRangeBody;
import net.hasor.nhttp.client.Response;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "legacy={0}", quoteTextArguments = false)
@MethodSource("cases")
public class ResponseHeaderSemanticsTest {
    private static final URI RESPONSE_URI      = URI.create("http://example.test/");
    private static final int MAX_DECODED_BYTES = 1024 * 1024;

    public static Object[][] cases() {
        return new Object[][] { { false }, { true } };
    }

    private final boolean            legacy;
    private       Response           response;
    private       HttpClientResponse legacyResponse;

    public ResponseHeaderSemanticsTest(boolean legacy) {
        this.legacy = legacy;
    }

    @Test
    public void mixedCaseNamesProduceOneOrderedValueGroup() {
        FullHttpResponse source = source();
        source.addHeader("X-Order", "one").addHeader("X-Other", "other").addHeader("x-order", "two").addHeader("X-ORDER", "three");
        snapshot(source);

        assertEquals(List.of("X-Order", "X-Other"), new ArrayList<>(allHeaders().keySet()));
        assertEquals(List.of("one", "two", "three"), headers("x-OrDeR"));
        assertEquals(List.of("one", "two", "three"), allHeaders().get("X-Order"));
    }

    @Test
    public void cookieLinesAndQuotedCommasAreNotSplitOrRepeated() {
        String cookie = "a=1; Expires=Wed, 09 Jun 2027 10:18:14 GMT";
        FullHttpResponse source = source();
        source.addHeader("Set-Cookie", cookie).addHeader("set-cookie", "b=2; Path=/").addHeader("WWW-Authenticate", "Basic realm=\"a,b\"").addHeader("www-authenticate", "Bearer realm=\"c\"");
        snapshot(source);

        assertEquals(2, allHeaders().size());
        assertEquals(List.of(cookie, "b=2; Path=/"), headers("SET-COOKIE"));
        assertEquals(List.of("Basic realm=\"a,b\"", "Bearer realm=\"c\""), headers("www-authenticate"));
    }

    @Test
    public void snapshotListsAndEntriesAreReadOnly() {
        FullHttpResponse source = source();
        source.addHeader("X-One", "first");
        snapshot(source);

        assertThrows(UnsupportedOperationException.class, () -> allHeaders().get("X-One").add("changed"));
        assertThrows(UnsupportedOperationException.class, () -> allHeaders().put("X-Two", List.of("changed")));
        assertThrows(UnsupportedOperationException.class, () -> allHeaders().entrySet().iterator().next().setValue(List.of("changed")));
        assertThrows(UnsupportedOperationException.class, () -> headers("x-one").clear());
        assertEquals("first", header("X-ONE"));
    }

    @Test
    public void queriesUseAsciiCaseWithoutUnicodeAliases() {
        FullHttpResponse source = source();
        source.addHeader("X-Key", "ascii").addHeader("X_Key", "underscore").addHeader("X-Sign", "sign").addHeader("X-Id", "id");
        snapshot(source);

        assertEquals("ascii", header("x-kEy"));
        assertEquals("underscore", header("x_key"));
        assertNull(header("X-\u212Aey"));
        assertNull(header("X-\u017Fign"));
        assertNull(header("X-\u0130d"));
        assertNull(header(null));
        assertTrue(headers("absent").isEmpty());
    }

    @Test
    public void snapshotSurvivesSourceReleaseWithoutReleasingBorrowedContent() {
        byte[] bytes = new byte[] { 0, 1, 2, 3 };
        ByteBuf content = ByteBuf.wrap(bytes);
        content.skipReadableBytes(1);
        content.retain();
        FullHttpResponse source = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, content);
        source.addHeader("X-One", "first");
        try {
            snapshot(source);
            assertEquals(1, content.refCnt());
            assertEquals(1, content.readerIndex());
            bytes[1] = 99;

            assertArrayEquals(new byte[] { 1, 2, 3 }, this.legacy ? this.legacyResponse.bodyBytes() : this.response.bodyBytes());
            assertEquals(List.of("first"), headers("X-ONE"));
        } finally {
            while (content.refCnt() > 0)
                content.release();
        }
        assertEquals("first", header("x-one"));
    }

    @Test
    public void emptyAndRepeatedValuesRemainDistinct() {
        FullHttpResponse source = source();
        source.addHeader("X-Values", "").addHeader("x-values", "same").addHeader("X-Values", "same").addHeader("x-values", "");
        snapshot(source);

        assertEquals(1, allHeaders().size());
        assertEquals(List.of("", "same", "same", ""), headers("X-VALUES"));
        assertEquals("", header("x-values"));
    }

    @Test
    public void directAndReadOnlyContentCopiesOnlyTheReadableRegion() {
        for (boolean readOnly : new boolean[] { false, true }) {
            ByteBuffer bytes = ByteBuffer.allocateDirect(6);
            bytes.put(new byte[] { 9, 8, 1, 2, 3, 7 }).flip();
            bytes.limit(5);
            ByteBuf content = ByteBuf.wrap(readOnly ? bytes.asReadOnlyBuffer() : bytes);
            content.skipReadableBytes(2);
            content.retain();
            try {
                snapshot(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, content));
                assertEquals(1, content.refCnt());
                assertEquals(2, content.readerIndex());
                bytes.put(2, (byte) 99);
                assertArrayEquals(new byte[] { 1, 2, 3 }, this.legacy ? this.legacyResponse.bodyBytes() : this.response.bodyBytes());
            } finally {
                while (content.refCnt() > 0)
                    content.release();
            }
        }
    }

    @Test
    public void conversionFailureStillReleasesTransferredContent() {
        for (boolean failHeaders : new boolean[] { false, true }) {
            IllegalStateException expected = new IllegalStateException("injected snapshot failure");
            ByteBuf content = ByteBuf.wrap(new byte[] { 1, 2, 3 });
            content.retain();
            ByteBuf failing = new ByteBufProxy(content) {
                @Override
                public int getBytes(int offset, byte[] bytes, int start, int length) {
                    throw expected;
                }
            };
            FullHttpResponse source = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, failing) {
                @Override
                public void forEachHeader(HeaderConsumer consumer) {
                    if (failHeaders) {
                        throw expected;
                    }
                    super.forEachHeader(consumer);
                }
            };
            source.addHeader("X-One", "first");
            try {
                assertSame(expected, assertThrows(IllegalStateException.class, () -> snapshot(source)));
                assertEquals(1, content.refCnt());
                assertEquals(0, content.readerIndex());
            } finally {
                while (content.refCnt() > 0)
                    content.release();
            }
        }
    }

    @Test
    public void invalidPartialContentReleasesTheAggregate() {
        ByteBuf content = ByteBuf.wrap(new byte[] { 0, 1, 2, 3 });
        content.skipReadableBytes(1);
        content.retain();
        FullHttpResponse source = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, content);
        source.addHeader(HttpHeaderNames.CONTENT_RANGE, "bytes 0-3/4");
        try {
            assertThrows(HttpProtocolException.class, () -> snapshot(source));
            assertEquals(1, content.refCnt());
            assertEquals(1, content.readerIndex());
        } finally {
            while (content.refCnt() > 0) {
                content.release();
            }
        }
    }

    @Test
    public void headPartialContentRetainsRangeMetadataWithoutAResponseBody() {
        FullHttpResponse source = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.EMPTY);
        source.addHeader(HttpHeaderNames.CONTENT_RANGE, "bytes 8-10/20");
        source.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
        snapshot(source, HttpMethod.HEAD);

        HttpRangeBody partial = this.legacy ? this.legacyResponse.partialResponse() : this.response.partialResponse();
        assertNotNull(partial);
        assertFalse(partial.multipart());
        assertEquals(1, partial.parts().size());
        HttpRangeBody.Part part = partial.parts().get(0);
        assertEquals("bytes 8-10/20", part.contentRange());
        assertEquals("8", part.firstByte());
        assertEquals("10", part.lastByte());
        assertEquals("20", part.completeLength());
        assertEquals(0, part.bodyBytes().length);
    }

    @Test
    public void connectSuccessDoesNotRequireRangeMetadata() {
        FullHttpResponse source = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.EMPTY);
        snapshot(source, HttpMethod.CONNECT);

        assertEquals(206, this.legacy ? this.legacyResponse.statusCode() : this.response.statusCode());
        assertNull(this.legacy ? this.legacyResponse.partialResponse() : this.response.partialResponse());
    }

    private FullHttpResponse source() {
        return new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.EMPTY);
    }

    private void snapshot(FullHttpResponse source) {
        if (this.legacy) {
            snapshot(source, HttpMethod.GET);
        } else {
            this.response = Response.of(RESPONSE_URI, source);
        }
    }

    private void snapshot(FullHttpResponse source, HttpMethod method) {
        if (this.legacy) {
            this.legacyResponse = HttpClientResponse.of(RESPONSE_URI, method, source, MAX_DECODED_BYTES);
        } else {
            this.response = Response.of(RESPONSE_URI, method, source, MAX_DECODED_BYTES);
        }
    }

    private Map<String, List<String>> allHeaders() {
        return this.legacy ? this.legacyResponse.allHeaders() : this.response.allHeaders();
    }

    private List<String> headers(String name) {
        return this.legacy ? this.legacyResponse.headers(name) : this.response.headers(name);
    }

    private String header(String name) {
        return this.legacy ? this.legacyResponse.header(name) : this.response.header(name);
    }
}
