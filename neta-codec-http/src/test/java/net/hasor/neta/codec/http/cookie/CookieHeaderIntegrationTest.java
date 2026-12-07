/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import java.util.List;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CookieHeaderIntegrationTest extends CookieTestSupport {
    @Test
    public void testIntegrationReadCookieFromHeader() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("Cookie", "user=bob; role=admin");

        String cookieHeader = headers.getString("cookie");
        List<Cookie> cookies = CookieDecoder.decode(cookieHeader);

        assertEquals(2, cookies.size());
        assertEquals("user", cookies.get(0).name());
        assertEquals("bob", cookies.get(0).value());
        assertEquals("role", cookies.get(1).name());
        assertEquals("admin", cookies.get(1).value());
    }

    @Test
    public void testIntegrationWriteSetCookieToHeader() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        DefaultCookie c = new DefaultCookie("session", "tok").setPath("/").setHttpOnly(true).setMaxAge(1800);
        headers.addHeader("Set-Cookie", ServerCookieEncoder.encode(c));

        String setCookieHeader = headers.getString("set-cookie");
        DefaultCookie decoded = ServerCookieDecoder.decode(setCookieHeader);

        assertNotNull(decoded);
        assertEquals("tok", decoded.value());
        assertEquals("/", decoded.path());
        assertTrue(decoded.isHttpOnly());
        assertEquals(1800L, decoded.maxAge());
    }

    @Test
    public void testIntegrationMultipleSetCookieHeaders() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("Set-Cookie", ServerCookieEncoder.encode(new DefaultCookie("a", "1").setPath("/")));
        headers.addHeader("Set-Cookie", ServerCookieEncoder.encode(new DefaultCookie("b", "2").setSecure(true)));

        List<String> setCookies = headers.getValues("Set-Cookie");
        assertEquals(2, setCookies.size());

        DefaultCookie c1 = ServerCookieDecoder.decode(setCookies.get(0));
        DefaultCookie c2 = ServerCookieDecoder.decode(setCookies.get(1));

        assertEquals("a", c1.name());
        assertEquals("/", c1.path());
        assertEquals("b", c2.name());
        assertTrue(c2.isSecure());
    }

    @Test
    public void testIntegrationDuplicateSetCookieHeadersPreserved() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("Set-Cookie", ServerCookieEncoder.encode(new DefaultCookie("sid", "old").setPath("/legacy")));
        headers.addHeader("Set-Cookie", ServerCookieEncoder.encode(new DefaultCookie("sid", "new").setPath("/app")));

        List<String> setCookies = headers.getValues("Set-Cookie");
        assertEquals(2, setCookies.size());

        DefaultCookie c1 = ServerCookieDecoder.decode(setCookies.get(0));
        DefaultCookie c2 = ServerCookieDecoder.decode(setCookies.get(1));

        assertEquals("sid", c1.name());
        assertEquals("old", c1.value());
        assertEquals("/legacy", c1.path());
        assertEquals("sid", c2.name());
        assertEquals("new", c2.value());
        assertEquals("/app", c2.path());
    }
}
