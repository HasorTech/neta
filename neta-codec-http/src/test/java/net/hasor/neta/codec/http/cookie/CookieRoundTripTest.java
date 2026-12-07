/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CookieRoundTripTest extends CookieTestSupport {
    @Test
    public void testRoundTripRequestCookie() {
        Cookie original1 = new DefaultCookie("lang", "en");
        Cookie original2 = new DefaultCookie("theme", "dark");

        String headerValue = CookieEncoder.encode(original1, original2);
        List<Cookie> decoded = CookieDecoder.decode(headerValue);

        assertEquals(2, decoded.size());
        assertEquals("lang", decoded.get(0).name());
        assertEquals("en", decoded.get(0).value());
        assertEquals("theme", decoded.get(1).name());
        assertEquals("dark", decoded.get(1).value());
    }

    @Test
    public void testRoundTripResponseCookie() {
        DefaultCookie original = new DefaultCookie("session", "s3cr3t")//
                .setDomain("example.com")//
                .setPath("/")            //
                .setMaxAge(86400)        //
                .setSecure(true)         //
                .setHttpOnly(true)       //
                .setSameSite("Lax");

        String headerValue = ServerCookieEncoder.encode(original);
        DefaultCookie decoded = ServerCookieDecoder.decode(headerValue);

        assertNotNull(decoded);
        assertEquals("session", decoded.name());
        assertEquals("s3cr3t", decoded.value());
        assertEquals("example.com", decoded.domain());
        assertEquals("/", decoded.path());
        assertEquals(86400L, decoded.maxAge());
        assertTrue(decoded.isSecure());
        assertTrue(decoded.isHttpOnly());
        assertEquals("Lax", decoded.sameSite());
    }

    @Test
    public void testRoundTripMinimalCookie() {
        DefaultCookie original = new DefaultCookie("key", "val");
        String headerValue = ServerCookieEncoder.encode(original);
        DefaultCookie decoded = ServerCookieDecoder.decode(headerValue);

        assertEquals("key", decoded.name());
        assertEquals("val", decoded.value());
        assertEquals(DefaultCookie.UNDEFINED_MAX_AGE, decoded.maxAge());
        assertFalse(decoded.isSecure());
        assertFalse(decoded.isHttpOnly());
    }

    @Test
    public void testRoundTripDeleteCookie() {
        // Deleting a cookie: Max-Age=0
        DefaultCookie del = new DefaultCookie("expired", "").setMaxAge(0).setPath("/");
        String headerValue = ServerCookieEncoder.encode(del);
        DefaultCookie decoded = ServerCookieDecoder.decode(headerValue);

        assertEquals(0L, decoded.maxAge());
        assertEquals("/", decoded.path());
    }

    @Test
    public void testByteBufRoundTripRequestCookie() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            Cookie original1 = new DefaultCookie("lang", "en");
            Cookie original2 = new DefaultCookie("theme", "dark");
            CookieEncoder.encode(buf, original1, original2);
            buf.markWriter();

            List<Cookie> decoded = CookieDecoder.decode(buf);

            assertEquals(2, decoded.size());
            assertEquals("lang", decoded.get(0).name());
            assertEquals("en", decoded.get(0).value());
            assertEquals("theme", decoded.get(1).name());
            assertEquals("dark", decoded.get(1).value());
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufRoundTripResponseCookie() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            DefaultCookie original = new DefaultCookie("session", "s3cr3t").setDomain("example.com").setPath("/").setMaxAge(86400).setSecure(true).setHttpOnly(true).setSameSite("Lax");
            ServerCookieEncoder.encode(buf, original);
            buf.markWriter();

            DefaultCookie decoded = ServerCookieDecoder.decode(buf);

            assertNotNull(decoded);
            assertEquals("session", decoded.name());
            assertEquals("s3cr3t", decoded.value());
            assertEquals("example.com", decoded.domain());
            assertEquals("/", decoded.path());
            assertEquals(86400L, decoded.maxAge());
            assertTrue(decoded.isSecure());
            assertTrue(decoded.isHttpOnly());
            assertEquals("Lax", decoded.sameSite());
        } finally {
            buf.free();
        }
    }
}
