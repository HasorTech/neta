/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class DefaultCookieTest extends CookieTestSupport {
    @Test
    public void testDefaultCookieBasicConstruction() {
        DefaultCookie c = new DefaultCookie("session", "abc123");

        assertEquals("session", c.name());
        assertEquals("abc123", c.value());
        assertNull(c.domain());
        assertNull(c.path());
        assertEquals(DefaultCookie.UNDEFINED_MAX_AGE, c.maxAge());
        assertNull(c.expires());
        assertFalse(c.isSecure());
        assertFalse(c.isHttpOnly());
        assertNull(c.sameSite());
    }

    @Test
    public void testDefaultCookieNullNameThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new DefaultCookie(null, "value");
        });
    }

    @Test
    public void testDefaultCookieEmptyNameThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new DefaultCookie("", "value");
        });
    }

    @Test
    public void testDefaultCookieNullValueThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new DefaultCookie("name", null);
        });
    }

    @Test
    public void testDefaultCookieBuilderChain() {
        DefaultCookie c = new DefaultCookie("token", "xyz")//
                .setDomain("example.com")//
                .setPath("/api")         //
                .setMaxAge(7200L)        //
                .setExpires("Thu, 01 Jan 2099 00:00:00 GMT") //
                .setSecure(true)         //
                .setHttpOnly(true)       //
                .setSameSite("Strict");

        assertEquals("example.com", c.domain());
        assertEquals("/api", c.path());
        assertEquals(7200L, c.maxAge());
        assertEquals("Thu, 01 Jan 2099 00:00:00 GMT", c.expires());
        assertTrue(c.isSecure());
        assertTrue(c.isHttpOnly());
        assertEquals("Strict", c.sameSite());
    }

    @Test
    public void testDefaultCookieSetValue() {
        DefaultCookie c = new DefaultCookie("k", "old");
        c.setValue("new");

        assertEquals("new", c.value());
    }

    @Test
    public void testDefaultCookieSetNullValueThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new DefaultCookie("k", "v").setValue(null);
        });
    }

    @Test
    public void testDefaultCookieMaxAgeZeroMeansDelete() {
        DefaultCookie c = new DefaultCookie("k", "v").setMaxAge(0);

        assertEquals(0L, c.maxAge());
    }

    @Test
    public void testDefaultCookieToStringMinimal() {
        DefaultCookie c = new DefaultCookie("name", "value");

        assertEquals("name=value", c.toString());
    }

    @Test
    public void testDefaultCookieToStringFull() {
        DefaultCookie c = new DefaultCookie("session", "abc") //
                .setDomain("example.com")//
                .setPath("/")            //
                .setMaxAge(3600)         //
                .setExpires("Mon, 01 Jan 2099 00:00:00 GMT")//
                .setSecure(true)         //
                .setHttpOnly(true)       //
                .setSameSite("Lax");

        String s = c.toString();
        assertTrue(s.contains("session=abc"));
        assertTrue(s.contains("Domain=example.com"));
        assertTrue(s.contains("Path=/"));
        assertTrue(s.contains("Max-Age=3600"));
        assertTrue(s.contains("Expires=Mon, 01 Jan 2099 00:00:00 GMT"));
        assertTrue(s.contains("Secure"));
        assertTrue(s.contains("HttpOnly"));
        assertTrue(s.contains("SameSite=Lax"));
    }

    @Test
    public void testDefaultCookieEqualsSameNameValue() {
        DefaultCookie c1 = new DefaultCookie("k", "v");
        DefaultCookie c2 = new DefaultCookie("k", "v");

        assertEquals(c1, c2);
        assertEquals(c1.hashCode(), c2.hashCode());
    }

    @Test
    public void testDefaultCookieNotEqualsDifferentValue() {
        DefaultCookie c1 = new DefaultCookie("k", "v1");
        DefaultCookie c2 = new DefaultCookie("k", "v2");

        assertNotEquals(c1, c2);
    }

    @Test
    public void testDefaultCookieNotEqualsNonCookie() {
        DefaultCookie c = new DefaultCookie("k", "v");

        assertNotEquals(c, "k=v");
    }

    @Test
    public void testDefaultCookieAcceptsGenericCharSequence() {
        DefaultCookie cookie = new DefaultCookie(new StringBuilder("session"), new StringBuilder("abc123"));

        assertTrue(cookie.isResolved());
        assertEquals("session", cookie.name());
        assertEquals("abc123", cookie.value());
    }

    @Test
    public void testCookieInterfaceResolveIsNoOpForResolvedValue() {
        Cookie cookie = new DefaultCookie(new StringBuilder("session"), new StringBuilder("abc123"));

        assertTrue(cookie.isResolved());
        assertSame(cookie, cookie.resolve());
        assertTrue(cookie.isResolved());
        assertEquals("session", cookie.name());
        assertEquals("abc123", cookie.value());
    }

    @Test
    public void testDefaultCookieReleaseKeepsResolvedValues() {
        DefaultCookie cookie = new DefaultCookie(new StringBuilder("session"), new StringBuilder("abc123"));
        cookie.setDomain("example.com");
        cookie.setPath("/api");
        cookie.setExpires("Thu, 01 Jan 2099 00:00:00 GMT");
        cookie.setSameSite("Strict");

        assertTrue(cookie.isResolved());

        cookie.release();

        assertTrue(cookie.isResolved());
        assertEquals("session", cookie.name());
        assertEquals("abc123", cookie.value());
        assertEquals("example.com", cookie.domain());
        assertEquals("/api", cookie.path());
        assertEquals("Thu, 01 Jan 2099 00:00:00 GMT", cookie.expires());
        assertEquals("Strict", cookie.sameSite());
    }
}
