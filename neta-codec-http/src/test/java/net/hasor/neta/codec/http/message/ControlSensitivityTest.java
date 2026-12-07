/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.message;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ControlSensitivityTest {
    @Test
    public void requestCopiesAndAggregationOwnSensitivity() {
        DefaultHttpRequest source = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/private");
        source.method(HttpMethod.GET, true).uri("/private", true).scheme("https", true).streamId(7);
        DefaultHttpRequest copy = new DefaultHttpRequest(source);
        DefaultFullHttpRequest full = new DefaultFullHttpRequest(copy, new HttpHeaders[0], ByteBuf.EMPTY);
        source.release();
        try {
            assertTrue(full.isMethodSensitive());
            assertTrue(full.isUriSensitive());
            assertTrue(full.isSchemeSensitive());
            assertEquals("https", full.scheme());
            assertEquals(7, full.streamId());
            full.method(HttpMethod.POST).uri("/changed").scheme("web+demo");

            assertTrue(copy.isMethodSensitive());
            assertTrue(copy.isUriSensitive());
            assertTrue(copy.isSchemeSensitive());

            DefaultHttpRequest detached = new DefaultHttpRequest(full);
            try {
                full.release();
                assertTrue(detached.isMethodSensitive());
                assertTrue(detached.isUriSensitive());
                assertTrue(detached.isSchemeSensitive());
                assertEquals("web+demo", detached.scheme());
                assertEquals(HttpMethod.POST, detached.method());
                assertEquals("/changed", detached.uri());
            } finally {
                detached.release();
            }

            assertFalse(copy.isMethodSensitive());
            assertFalse(copy.isUriSensitive());
            assertFalse(copy.isSchemeSensitive());
            assertNull(copy.scheme());
        } finally {
            full.release();
        }
    }

    @Test
    public void responseCopiesPreserveOpaqueReasonAndSensitivity() {
        DefaultHttpResponse source = new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
        source.status(HttpStatus.OK, true).reasonText("opaque reason").streamId(9);
        source.markBad("copy marker");
        DefaultFullHttpResponse full = new DefaultFullHttpResponse(new DefaultHttpResponse(source), ByteBuf.EMPTY);
        source.release();
        try {
            assertTrue(full.isStatusSensitive());
            assertEquals("opaque reason", full.reasonText());
            assertEquals(9, full.streamId());
            assertTrue(full.isBad());
            assertEquals("copy marker", full.badReason());
            full.status(HttpStatus.CREATED).reasonText("changed");
            assertTrue(full.isStatusSensitive());

            DefaultHttpResponse detached = new DefaultHttpResponse(full);
            try {
                full.release();
                assertTrue(detached.isStatusSensitive());
                assertEquals(201, detached.status().code());
                assertEquals("changed", detached.reasonText());
            } finally {
                detached.release();
            }

            assertFalse(full.isStatusSensitive());
        } finally {
            full.release();
        }
    }

    @Test
    public void explicitAttributesAreIndependentAndValidationIsAtomic() {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);

        try {
            assertFalse(request.isMethodSensitive());
            assertFalse(request.isUriSensitive());
            assertFalse(request.isSchemeSensitive());
            assertNull(request.scheme());
            assertFalse(response.isStatusSensitive());
            request.method(HttpMethod.GET, true).uri("/", true).scheme("https", true);
            response.status(HttpStatus.OK, true);

            assertThrows(IllegalArgumentException.class, () -> request.method(null, false));
            assertThrows(IllegalArgumentException.class, () -> request.uri(null, false));
            assertThrows(IllegalArgumentException.class, () -> response.status(null, false));
            assertTrue(request.isMethodSensitive());
            assertTrue(request.isUriSensitive());
            assertTrue(request.isSchemeSensitive());
            assertTrue(response.isStatusSensitive());
            request.method(HttpMethod.POST, false);

            assertFalse(request.isMethodSensitive());
            assertTrue(request.isUriSensitive());
            request.uri("/public", false);
            request.scheme(null, false);
            response.status(HttpStatus.OK, false);

            assertFalse(request.isUriSensitive());
            assertFalse(request.isSchemeSensitive());
            assertNull(request.scheme());
            assertFalse(response.isStatusSensitive());
        } finally {
            request.release();
            response.release();
        }
    }
}
