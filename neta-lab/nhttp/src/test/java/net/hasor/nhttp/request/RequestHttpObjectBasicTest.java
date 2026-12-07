/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.request;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class RequestHttpObjectBasicTest extends RequestHttpObjectTestSupport {
    @Test
    public void extendedConnectKeepsPathAndScheme() throws Exception {
        HttpObject[] objects = write(new Request.Builder().url("https://example.test/socket?token=%2f").method(HttpMethod.CONNECT).header(HttpHeaderNames.PSEUDO_PROTOCOL, "websocket").build(), HttpVersion.HTTP_2_0);
        try {
            assertEquals("/socket?token=%2f", requestLine(objects).uri());
            assertEquals("https", headers(objects).getString(HttpHeaderNames.PSEUDO_SCHEME));
            assertEquals("websocket", headers(objects).getString(HttpHeaderNames.PSEUDO_PROTOCOL));
        } finally {
            release(objects);
        }
    }

    @Test
    public void http2SchemeComesFromTheRequestUri() throws Exception {
        for (String scheme : new String[] { "http", "https" }) {
            for (String override : new String[] { null, "X-Forwarded-Proto", HttpHeaderNames.PSEUDO_SCHEME }) {
                Request.Builder request = new Request.Builder().url(scheme + "://example.test/scheme");
                if (override != null) {
                    request.header(override, StringUtils.equals(scheme, "http") ? "https" : "http");
                }
                HttpObject[] objects = write(request.build(), HttpVersion.HTTP_2_0);
                try {
                    assertEquals(scheme, headers(objects).getString(HttpHeaderNames.PSEUDO_SCHEME));
                } finally {
                    release(objects);
                }
            }
        }
        HttpObject[] objects = write(new Request.Builder().url("http://example.test/scheme").build(), HttpVersion.HTTP_1_1);
        try {
            assertFalse(headers(objects).containsHeader(HttpHeaderNames.PSEUDO_SCHEME));
        } finally {
            release(objects);
        }
        objects = write(new Request.Builder().url("https://example.test:8443/").method(HttpMethod.CONNECT).build(), HttpVersion.HTTP_2_0);
        try {
            assertFalse(headers(objects).containsHeader(HttpHeaderNames.PSEUDO_SCHEME));
        } finally {
            release(objects);
        }
    }

    @Test
    public void explicitEmptyQuerySurvivesRequestGeneration() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (String path : new String[] { "/", "/query", "/a%2Fb/" }) {
                for (String query : new String[] { "", "flag", "flag=", "x=%2F&&" }) {
                    HttpObject[] objects = write(new Request.Builder().url("http://example.test" + path + "?" + query).build(), version);
                    try {
                        assertEquals(path + "?" + query, requestLine(objects).uri());
                    } finally {
                        release(objects);
                    }
                }
            }
        }
    }

    @Test
    public void testGetRequestWithoutBody() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1/basic/get")//
                .get()//
                .build());
        // @formatter:on
        try {
            assertEquals(HttpMethod.GET, requestLine(objects).method());
            assertEquals("/basic/get", requestLine(objects).uri());
            assertEquals("127.0.0.1", headers(objects).getString(HttpHeaderNames.HOST));
            assertFalse(headers(objects).containsHeader(HttpHeaderNames.CONTENT_LENGTH));
            assertEquals(3, objects.length);
            assertEquals(0, contents(objects).get(0).content().readableBytes());
        } finally {
            release(objects);
        }
    }

    @Test
    public void testDeleteRequestWithoutBody() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1/basic/item/1")//
                .delete()//
                .build());
        // @formatter:on
        try {
            assertEquals(HttpMethod.DELETE, requestLine(objects).method());
            assertEquals("/basic/item/1", requestLine(objects).uri());
            assertFalse(headers(objects).containsHeader(HttpHeaderNames.CONTENT_LENGTH));
            assertFalse(headers(objects).containsHeader(HttpHeaderNames.TRANSFER_ENCODING));
        } finally {
            release(objects);
        }
    }

    @Test
    public void testPostRequestWithBody() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1/basic/post")//
                .post(ContentBody.text("payload"))//
                .build());
        // @formatter:on
        try {
            assertEquals(HttpMethod.POST, requestLine(objects).method());
            assertEquals("/basic/post", requestLine(objects).uri());
            assertEquals("7", headers(objects).getString(HttpHeaderNames.CONTENT_LENGTH));
            assertTrue(headers(objects).getString(HttpHeaderNames.CONTENT_TYPE).startsWith("text/plain"));
            assertEquals("payload", aggregateText(objects));
        } finally {
            release(objects);
        }
    }

    @Test
    public void testUrlEncodingQueryParameters() throws Exception {
        // @formatter:off
        HttpUrl httpUrl = HttpUrl.builder("http://127.0.0.1/basic/query")//
                .addQueryParameter("name", "冯.诺伊曼")//
                .addQueryParameter("city", "hz west")//
                .build();
        HttpObject[] objects = write(new Request.Builder()//
                .url(httpUrl)//
                .get()//
                .build());

        // @formatter:on
        try {
            assertEquals("/basic/query?name=%E5%86%AF.%E8%AF%BA%E4%BC%8A%E6%9B%BC&city=hz+west", requestLine(objects).uri());
        } finally {
            release(objects);
        }
    }

    @Test
    public void testOriginFormFallsBackToSlashAndDropsFragment() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1?alpha=1#tail")//
                .get()//
                .build());
        // @formatter:on
        try {
            assertEquals("/?alpha=1", requestLine(objects).uri());
            assertEquals("127.0.0.1", headers(objects).getString(HttpHeaderNames.HOST));
        } finally {
            release(objects);
        }
    }

    @Test
    public void testHeadRequestStillEmitsTerminalLastContent() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1/basic/head")//
                .method(HttpMethod.HEAD)//
                .build());
        // @formatter:on
        try {
            assertEquals(HttpMethod.HEAD, requestLine(objects).method());
            assertEquals("/basic/head", requestLine(objects).uri());
            assertEquals(1, contents(objects).size());
            assertEquals(0, contents(objects).get(0).content().readableBytes());
        } finally {
            release(objects);
        }
    }

    @Test
    public void testExplicitDefaultPortIsPreservedInHostHeader() throws Exception {
        // @formatter:off
        HttpObject[] httpObjects = write(new Request.Builder()//
                .url("http://example.com:80/basic/host")//
                .get()//
                .build());
        HttpObject[] httpsObjects = write(new Request.Builder()//
                .url("https://name:secret@[::1]:443/basic/host")//
                .get()//
                .build());

        // @formatter:on
        try {
            assertEquals("example.com:80", headers(httpObjects).getString(HttpHeaderNames.HOST));
            assertEquals("[::1]:443", headers(httpsObjects).getString(HttpHeaderNames.HOST));
        } finally {
            release(httpObjects);
            release(httpsObjects);
        }
    }

    @Test
    public void testNonDefaultPortIsRetainedInHostHeader() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("https://example.com:8443/basic/host")//
                .get()//
                .build());
        // @formatter:on
        try {
            assertEquals("example.com:8443", headers(objects).getString(HttpHeaderNames.HOST));
        } finally {
            release(objects);
        }
    }

    @Test
    public void testCustomMethodAndProtocolVersionAreSerialized() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1/basic/custom")//
                .method(new HttpMethod("PROPFIND"))//
                .build(), HttpVersion.HTTP_1_0);
        // @formatter:on
        try {
            assertEquals("PROPFIND", requestLine(objects).method().name());
            assertEquals(HttpVersion.HTTP_1_0.text(), requestLine(objects).protocolVersion().text());
            assertEquals("/basic/custom", requestLine(objects).uri());
            assertFalse(headers(objects).containsHeader(HttpHeaderNames.CONNECTION));
        } finally {
            release(objects);
        }
    }

    @Test
    public void testHttp11AddsDefaultKeepAliveHeader() throws Exception {
        // @formatter:off
        HttpObject[] objects = write(new Request.Builder()//
                .url("http://127.0.0.1/basic/http11")//
                .get()//
                .build(), HttpVersion.HTTP_1_1);
        // @formatter:on
        try {
            assertEquals("keep-alive", headers(objects).getString(HttpHeaderNames.CONNECTION));
        } finally {
            release(objects);
        }
    }
}
