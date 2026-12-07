/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ServerCookieDecoderTest extends CookieTestSupport {
    @Test
    public void testServerCookieDecoderMinimal() {
        DefaultCookie c = ServerCookieDecoder.decode("session=abc");

        assertNotNull(c);
        assertEquals("session", c.name());
        assertEquals("abc", c.value());
        assertNull(c.domain());
        assertNull(c.path());
        assertEquals(DefaultCookie.UNDEFINED_MAX_AGE, c.maxAge());
        assertFalse(c.isSecure());
        assertFalse(c.isHttpOnly());
    }

    @Test
    public void testServerCookieDecoderFullAttributes() {
        String header = "session=abc; Domain=example.com; Path=/api; Max-Age=3600; " + "Expires=Thu, 01 Jan 2099 00:00:00 GMT; Secure; HttpOnly; SameSite=Strict";
        DefaultCookie c = ServerCookieDecoder.decode(header);

        assertNotNull(c);
        assertEquals("session", c.name());
        assertEquals("abc", c.value());
        assertEquals("example.com", c.domain());
        assertEquals("/api", c.path());
        assertEquals(3600L, c.maxAge());
        assertEquals("Thu, 01 Jan 2099 00:00:00 GMT", c.expires());
        assertTrue(c.isSecure());
        assertTrue(c.isHttpOnly());
        assertEquals("Strict", c.sameSite());
    }

    @Test
    public void testServerCookieDecoderCaseInsensitiveAttributes() {
        DefaultCookie c = ServerCookieDecoder.decode("k=v; SECURE; HTTPONLY; SAMESITE=lax; PATH=/; DOMAIN=foo.com; MAX-AGE=60");

        assertTrue(c.isSecure());
        assertTrue(c.isHttpOnly());
        assertEquals("lax", c.sameSite());
        assertEquals("/", c.path());
        assertEquals("foo.com", c.domain());
        assertEquals(60L, c.maxAge());
    }

    @Test
    public void testServerCookieDecoderNullReturnsNull() {
        assertNull(ServerCookieDecoder.decode((String) null));
    }

    @Test
    public void testServerCookieDecoderEmptyReturnsNull() {
        assertNull(ServerCookieDecoder.decode(""));
    }

    @Test
    public void testServerCookieDecoderMissingEqualsThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            ServerCookieDecoder.decode("noequalssign");
        });
    }

    @Test
    public void testServerCookieDecoderQuotedValue() {
        DefaultCookie c = ServerCookieDecoder.decode("token=\"secret-value\"");

        assertEquals("secret-value", c.value());
    }

    @Test
    public void testServerCookieDecoderZeroMaxAge() {
        DefaultCookie c = ServerCookieDecoder.decode("old=gone; Max-Age=0");

        assertEquals(0L, c.maxAge());
    }

    @Test
    public void testServerCookieDecoderUnknownAttributeIgnored() {
        // RFC 6265: unknown attributes are silently ignored
        DefaultCookie c = ServerCookieDecoder.decode("x=y; FutureAttr=somevalue");

        assertEquals("x", c.name());
        assertEquals("y", c.value());
    }

    @Test
    public void testServerCookieDecoderSameSiteLax() {
        DefaultCookie c = ServerCookieDecoder.decode("id=1; SameSite=Lax");

        assertEquals("Lax", c.sameSite());
    }

    @Test
    public void testServerCookieDecoderSameSiteNone() {
        DefaultCookie c = ServerCookieDecoder.decode("id=1; SameSite=None; Secure");

        assertEquals("None", c.sameSite());
        assertTrue(c.isSecure());
    }

    @Test
    public void testByteBufServerCookieDecoderMinimal() {
        ByteBuf input = toBuf("session=abc");
        DefaultCookie c;
        try {
            c = ServerCookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertNotNull(c);
        assertEquals("session", c.name());
        assertEquals("abc", c.value());
    }

    @Test
    public void testByteBufServerCookieDecoderFullAttributes() {
        String header = "session=abc; Domain=example.com; Path=/api; Max-Age=3600; Expires=Thu, 01 Jan 2099 00:00:00 GMT; Secure; HttpOnly; SameSite=Strict";
        ByteBuf input = toBuf(header);
        DefaultCookie c;
        try {
            c = ServerCookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertNotNull(c);
        assertEquals("session", c.name());
        assertEquals("abc", c.value());
        assertEquals("example.com", c.domain());
        assertEquals("/api", c.path());
        assertEquals(3600L, c.maxAge());
        assertEquals("Thu, 01 Jan 2099 00:00:00 GMT", c.expires());
        assertTrue(c.isSecure());
        assertTrue(c.isHttpOnly());
        assertEquals("Strict", c.sameSite());
    }

    @Test
    public void testByteBufServerCookieDecoderCaseInsensitive() {
        ByteBuf input = toBuf("k=v; SECURE; HTTPONLY; SAMESITE=lax; PATH=/; DOMAIN=foo.com; MAX-AGE=60");
        DefaultCookie c;
        try {
            c = ServerCookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertTrue(c.isSecure());
        assertTrue(c.isHttpOnly());
        assertEquals("lax", c.sameSite());
        assertEquals("/", c.path());
        assertEquals("foo.com", c.domain());
        assertEquals(60L, c.maxAge());
    }

    @Test
    public void testByteBufServerCookieDecoderNullReturnsNull() {
        assertNull(ServerCookieDecoder.decode((ByteBuf) null));
    }

    @Test
    public void testByteBufServerCookieDecoderQuotedValue() {
        ByteBuf input = toBuf("token=\"secret-value\"");
        DefaultCookie c;
        try {
            c = ServerCookieDecoder.decode(input);
        } finally {
            input.release();
        }
        assertEquals("secret-value", c.value());
    }

    @Test
    public void testByteBufServerCookieDecoderDirectlyResolvesAttributes() {
        ByteBuf buf = toBuf("session=abc; Domain=example.com; Path=/api; Expires=Thu, 01 Jan 2099 00:00:00 GMT; SameSite=Strict");
        DefaultCookie c = ServerCookieDecoder.decode(buf);
        assertTrue(c.isResolved());

        buf.free();

        assertEquals("session", c.name());
        assertEquals("abc", c.value());
        assertEquals("example.com", c.domain());
        assertEquals("/api", c.path());
        assertEquals("Thu, 01 Jan 2099 00:00:00 GMT", c.expires());
        assertEquals("Strict", c.sameSite());
        assertTrue(c.isResolved());
    }
}
