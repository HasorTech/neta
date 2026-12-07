/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.request;
import net.hasor.neta.codec.http.HttpScheme;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class HttpUrlTest {
    @Test
    public void encodedComponentsPreserveAllowedDelimitersAndEscapedData() {
        assertEquals("http://example.test/a:b@c!$&'()*+,;=?a?b/c:+?=x=y?z/w:;@!$'()*+,", HttpUrl.builder("http://example.test").addEncodedPathSegment("/a:b@c!$&'()*+,;=/").addEncodedQueryParameter("a?b/c:+?", "x=y?z/w:;@!$'()*+,").build().toString());
        assertEquals("http://example.test/%2F%3F%23%26%3D%40?n%26%3D=v%23%26", HttpUrl.builder("http://example.test").addEncodedPathSegment("%2F%3F%23%26%3D%40").addEncodedQueryParameter("n%26%3D", "v%23%26").build().toString());
    }

    @Test
    public void invalidComponentDoesNotMutateTheBuilder() {
        String original = "http://example.test/base?keep=1";
        HttpUrl.Builder builder = HttpUrl.builder(original);
        assertThrows(IllegalArgumentException.class, () -> builder.scheme("http?query"));
        assertThrows(IllegalArgumentException.class, () -> builder.host("other.test/path"));
        assertThrows(IllegalArgumentException.class, () -> builder.addEncodedPathSegment("tail?query"));
        assertThrows(IllegalArgumentException.class, () -> builder.addEncodedQueryParameter("name&extra", "value"));
        assertThrows(IllegalArgumentException.class, () -> builder.addEncodedQueryParameter("name", "value#fragment"));
        assertEquals(original, builder.build().toString());
    }

    @Test
    public void hostValidationPreservesExistingUriRepresentations() {
        assertEquals("HTTP://example.test/", HttpUrl.builder().scheme("HTTP").host("example.test").build().toString());
        assertEquals("custom+1.-://example.test/", HttpUrl.builder().scheme("custom+1.-").host("example.test").build().toString());
        for (String host : new String[] { "LOCALHOST", "example.test.", "127.0.0.1", "[::1]", "xn--fa-hia.test", "%41.test" }) {
            assertEquals("http://" + host + "/", HttpUrl.builder().scheme("http").host(host).build().toString());
        }
    }

    @Test
    public void rebuildingAnExistingUriPreservesItsPathAndQuery() {
        for (String suffix : new String[] { "", "/", "//", "/a/", "/a//", "/a//b/", "/a%2Fb/", "/?", "/a?flag", "/a?flag=", "/a?flag&&x=%2F&", "/a?&", "/a?x=%20&x=+" }) {
            String original = "http://example.test" + suffix;
            assertEquals(original, HttpUrl.builder(original).build().toString());
        }
    }

    @Test
    public void addingAQueryParameterDoesNotChangeTheExistingPathOrFlags() {
        assertEquals("http://example.test/a//?flag&&x=%2F&next=value", HttpUrl.builder("http://example.test/a//?flag&&x=%2F").addQueryParameter("next", "value").build().toString());
    }

    @Test
    public void plainPathSpacesAreNotConvertedToLiteralPlusSigns() {
        assertEquals("http://example.test/a%20b", HttpUrl.builder("http://example.test").path("/a b").build().toString());
        assertEquals("http://example.test/a%20b", HttpUrl.builder("http://example.test").addPathSegment("a b").build().toString());
    }

    @Test
    public void testBuildFullUrlFromIndependentParts() {
        // @formatter:off
        HttpUrl httpUrl = HttpUrl.builder()
                .scheme(HttpScheme.HTTPS)
                .userInfo("demo user:pwd")
                .host("example.com")
                .port(9443)
                .addPathSegment("api")
                .addPathSegment("v1")
                .addPathSegment("user list")
                .addQueryParameter("page", "1")
                .addQueryParameter("sort", "name asc")
                .fragment("section 2")
                .build();
        // @formatter:on

        assertEquals("https://demo%20user%3Apwd@example.com:9443/api/v1/user%20list?page=1&sort=name+asc#section%202", httpUrl.toString());
    }

    @Test
    public void appendingSegmentsAndExplicitClearsKeepTheirContracts() {
        assertEquals("http://example.test/a/tail", HttpUrl.builder("http://example.test/a/").addPathSegment("tail").build().toString());
        assertEquals("http://example.test/a//tail", HttpUrl.builder("http://example.test/a//").addEncodedPathSegment("tail").build().toString());
        assertEquals("http://example.test/", HttpUrl.builder("http://example.test?").clearQuery().clearPath().build().toString());
        assertEquals("http://example.test/a//", HttpUrl.builder("http://example.test").path("/a//").build().toString());
        assertEquals("http://example.test/%20", HttpUrl.builder("http://example.test").path(" ").build().toString());
    }

    @Test
    public void testBuildWebSocketUrlWithTypedScheme() {
        // @formatter:off
        HttpUrl httpUrl = HttpUrl.builder()
                .scheme(HttpScheme.WSS)
                .host("example.com")
                .addPathSegment("socket")
                .addQueryParameter("room", "alpha")
                .build();
        // @formatter:on

        assertEquals("wss://example.com/socket?room=alpha", httpUrl.toString());
    }

    @Test
    public void testBuildPlainWebSocketUrlWithTypedScheme() {
        // @formatter:off
        HttpUrl httpUrl = HttpUrl.builder()
                .scheme(HttpScheme.WS)
                .host("example.com")
                .addPathSegment("chat")
                .addQueryParameter("client", "demo")
                .build();
        // @formatter:on

        assertEquals("ws://example.com/chat?client=demo", httpUrl.toString());
    }

    @Test
    public void testMutateExistingUrl() {
        // @formatter:off
        HttpUrl httpUrl = HttpUrl.builder("http://127.0.0.1/base/path?from=test")
                .addPathSegment("next")
                .addQueryParameter("page", "2")
                .fragment("tail")
                .build();
        // @formatter:on

        assertEquals("http://127.0.0.1/base/path/next?from=test&page=2#tail", httpUrl.toString());
    }

    @Test
    public void testReplacePathAndQuery() {
        // @formatter:off
        HttpUrl httpUrl = HttpUrl.builder("https://example.com/old?a=1")
                .path("/new/path")
                .clearQuery()
                .addQueryParameter("keyword", "hello world")
                .build();
        // @formatter:on

        assertEquals("https://example.com/new/path?keyword=hello+world", httpUrl.toString());
    }
}
