/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.message;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class HttpObjectUtilsTest {
    @Test
    void automaticResponsesWithoutBodiesOmitContentLength() {
        for (HttpStatus status : new HttpStatus[] { HttpStatus.CONTINUE, HttpStatus.NO_CONTENT, HttpStatus.NOT_MODIFIED }) {
            DefaultFullHttpResponse response = HttpObjectUtils.automaticResponse(HttpVersion.HTTP_1_1, status);
            try {
                assertEquals(status, response.status());
                assertEquals(0, response.content().readableBytes());
                assertNull(response.getString(HttpHeaderNames.CONTENT_LENGTH));
            } finally {
                response.release();
            }
        }
    }

    @Test
    void emptyEndMarkersHaveIndependentStreamIds() {
        LastHttpHeaders firstHeaders = HttpObjectUtils.newLastHeaders();
        LastHttpHeaders secondHeaders = HttpObjectUtils.newLastHeaders();
        LastHttpContent firstContent = HttpObjectUtils.newLastContent();
        LastHttpContent secondContent = HttpObjectUtils.newLastContent();

        try {
            firstHeaders.streamId(1);
            secondHeaders.streamId(3);
            firstContent.streamId(1);
            secondContent.streamId(3);
            assertEquals(1L, firstHeaders.streamId());
            assertEquals(3L, secondHeaders.streamId());
            assertEquals(1L, firstContent.streamId());
            assertEquals(3L, secondContent.streamId());
        } finally {
            firstHeaders.release();
            secondHeaders.release();
            firstContent.release();
            secondContent.release();
        }
    }
}
