/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link DefaultHttpSession}.
 */
public class DefaultHttpSessionTest {

    @Test
    public void testSessionCreation() {
        DefaultHttpSession session = new DefaultHttpSession("test-id", 1800);
        assertEquals("test-id", session.getId());
        assertTrue(session.isValid());
        assertTrue(session.isNew());
        assertEquals(1800, session.getMaxInactiveInterval());
        assertTrue(session.getCreationTime() > 0);
        assertTrue(session.getLastAccessedTime() > 0);
    }

    @Test
    public void testSessionAttributes() {
        DefaultHttpSession session = new DefaultHttpSession("s1", 1800);
        assertNull(session.getAttribute("key"));

        session.setAttribute("key", "value");
        assertEquals("value", session.getAttribute("key"));

        session.setAttribute("key2", 42);
        assertEquals(42, session.getAttribute("key2"));

        Map<String, Object> attrs = session.getAttributes();
        assertEquals(2, attrs.size());
        assertEquals("value", attrs.get("key"));

        session.removeAttribute("key");

        assertNull(session.getAttribute("key"));
        assertEquals(1, session.getAttributes().size());
    }

    @Test
    public void testSessionSetAttributeNull() {
        DefaultHttpSession session = new DefaultHttpSession("s1", 1800);
        session.setAttribute("key", "value");
        assertEquals("value", session.getAttribute("key"));

        session.setAttribute("key", null);
        assertNull(session.getAttribute("key"));
    }

    @Test
    public void testSessionTouch() {
        DefaultHttpSession session = new DefaultHttpSession("s1", 1800);
        assertTrue(session.isNew());

        long beforeTouch = session.getLastAccessedTime();
        session.touch();

        assertFalse(session.isNew());
        assertTrue(session.getLastAccessedTime() >= beforeTouch);
    }

    @Test
    public void testSessionInvalidate() {
        DefaultHttpSession session = new DefaultHttpSession("s1", 1800);
        session.setAttribute("key", "value");

        assertTrue(session.isValid());
        session.invalidate();
        assertFalse(session.isValid());
    }

    @Test
    public void testInvalidatedSessionThrows() {
        Assertions.assertThrows(IllegalStateException.class, () -> {
            DefaultHttpSession session = new DefaultHttpSession("s1", 1800);
            session.invalidate();
            session.getAttribute("key"); // should throw
        });
    }

    @Test
    public void testSessionTimeout() {
        DefaultHttpSession session = new DefaultHttpSession("s1", 1);
        assertTrue(session.isValid());

        // Both zero and negative intervals disable expiration.
        session.setMaxInactiveInterval(0);
        assertTrue(session.isValid());

        session.setMaxInactiveInterval(-1);
        assertTrue(session.isValid());
    }

    @Test
    public void testMaxInactiveInterval() {
        DefaultHttpSession session = new DefaultHttpSession("s1", 600);
        assertEquals(600, session.getMaxInactiveInterval());

        session.setMaxInactiveInterval(300);
        assertEquals(300, session.getMaxInactiveInterval());
    }
}
