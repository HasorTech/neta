/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.request;
import java.util.Arrays;
import java.util.Collection;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

@ParameterizedClass(autoCloseArguments = false, name = "{0}", quoteTextArguments = false)
@MethodSource("versions")
public class RequestHttpObjectTargetTest extends RequestHttpObjectTestSupport {

    public static Collection<Object[]> versions() {
        return Arrays.asList(new Object[][] { { HttpVersion.HTTP_1_0 }, { HttpVersion.HTTP_1_1 }, { HttpVersion.HTTP_2_0 } });
    }

    @Parameter
    public HttpVersion version;

    @Test
    public void serverOptionsUsesAsteriskWithoutLosingResourceQueries() throws Exception {
        for (String scheme : new String[] { "http", "https" }) {
            String origin = scheme + "://example.test";
            assertTarget(origin, "OPTIONS", "*");
            assertTarget(origin + "#fragment", "OPTIONS", "*");
            assertTarget(origin + "/", "OPTIONS", "/");
            assertTarget(origin + "?", "OPTIONS", "/?");
            assertTarget(origin + "?flag", "OPTIONS", "/?flag");
            assertTarget(origin + "/?", "OPTIONS", "/?");
            assertTarget(origin + "/path?x=%2f", "OPTIONS", "/path?x=%2f");
            assertTarget(origin, "options", "/");
            assertTarget(origin, "GET", "/");
        }
    }

    @Test
    public void classicConnectUsesHostAndExplicitDestinationPort() throws Exception {
        for (String[] entry : new String[][] { { "http://example.test", "example.test:80" }, { "https://example.test", "example.test:443" }, { "https://example.test:443/path?query#fragment", "example.test:443" }, { "http://example.test:8080/path", "example.test:8080" }, { "https://[::1]", "[::1]:443" }, { "http://[2001:db8::1]:8080/", "[2001:db8::1]:8080" } }) {
            assertTarget(entry[0], "CONNECT", entry[1]);
        }
        assertTarget("https://example.test/path?query", "connect", "/path?query");
    }

    private void assertTarget(String uri, String method, String expected) throws Exception {
        HttpObject[] objects = write(new Request.Builder().url(uri).method(method).build(), version);
        try {
            assertEquals(expected, requestLine(objects).uri(), method + " " + uri);
            if (StringUtils.equals("CONNECT", method)) {
                assertFalse(headers(objects).containsHeader(HttpHeaderNames.PSEUDO_SCHEME));
            }
        } finally {
            release(objects);
        }
    }
}
