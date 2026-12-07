/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.message;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.StringView;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpResponseLineMutationTest extends DefaultHttpResponseTestSupport {
    @Test
    public void typedResponseReasonMutationInvalidatesStatusCache() {
        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        try {
            assertSame(response, response.reasonText("Custom"));
            assertEquals("Custom", response.reasonText());
            assertEquals("Custom", response.status().reasonPhrase());
            assertEquals("200", response.statusText());
            assertEquals(200, response.status().code());
            assertTrue(response.toString().contains("200 Custom"));
        } finally {
            response.release();
        }
    }

    @Test
    public void rawResponseMutationIsIndependentOfGetterOrder() {
        for (boolean resolveFirst : new boolean[] { false, true }) {
            DefaultHttpResponse response = new DefaultHttpResponse("HTTP/1.0", "471", "Original");
            try {
                if (resolveFirst) {
                    assertEquals("Original", response.status().reasonPhrase());
                }
                response.reasonText("Changed");

                assertEquals("Changed", response.status().reasonPhrase());
                assertEquals("Changed", response.reasonText());
                assertEquals("471", response.statusText());
                assertEquals(HttpVersion.HTTP_1_0, response.protocolVersion());
            } finally {
                response.release();
            }
        }
    }

    @Test
    public void nullAndEmptyReasonBothRepresentAnAbsentPhrase() {
        for (String reason : new String[] { null, "" }) {
            DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
            try {
                response.reasonText(reason);
                assertEquals("", response.reasonText());
                assertEquals("", response.status().reasonPhrase());
                assertEquals(200, response.status().code());
            } finally {
                response.release();
            }
        }
    }

    @Test
    public void repeatedStatusAndVersionMutationsKeepOneConsistentValue() {
        DefaultHttpResponse response = new DefaultHttpResponse("HTTP/1.1", "200", "OK");
        try {
            for (int i = 0; i < 50; i++) {
                response.status(HttpStatus.NOT_FOUND).protocolVersion(HttpVersion.HTTP_1_0).reasonText("Missing " + i);
                assertEquals("404", response.statusText());
                assertEquals("Missing " + i, response.status().reasonPhrase());
                assertEquals("Missing " + i, response.reasonText());
                assertEquals("HTTP/1.0", response.protocolVersionText());
                response.status(HttpStatus.OK).protocolVersion(HttpVersion.HTTP_1_1);

                assertSame(HttpStatus.OK, response.status());
                assertEquals("OK", response.reasonText());
                response.reasonText("OK");
                assertSame(HttpStatus.OK, response.status());
            }
        } finally {
            response.release();
        }
    }

    @Test
    public void fullResponseDelegatesMutationsWithoutReplacingItsOwner() {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        try {
            response.streamId(3);
            response.addHeader("X-Keep", "value");

            assertSame(response, response.reasonText("Changed"));
            assertEquals("Changed", response.status().reasonPhrase());
            assertSame(response, response.status(HttpStatus.CREATED));
            assertEquals("Created", response.reasonText());
            assertEquals(3, response.streamId());
            assertEquals("value", response.getString("X-Keep"));
        } finally {
            response.release();
        }
    }

    @Test
    public void invalidTypedSettersLeaveThePreviousValueIntact() {
        assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse(null, HttpStatus.OK));
        assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse(HttpVersion.HTTP_1_1, null));

        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        try {
            assertThrows(IllegalArgumentException.class, () -> response.status(null));
            assertThrows(IllegalArgumentException.class, () -> response.protocolVersion(null));
            assertSame(HttpStatus.OK, response.status());
            assertSame(HttpVersion.HTTP_1_1, response.protocolVersion());
        } finally {
            response.release();
        }
    }

    @Test
    public void replacingLazyReasonReleasesOnlyTheOldOwnedView() {
        ByteBuf source = source(0, "HTTP/1.1 200 Original");
        DefaultHttpResponse response = new DefaultHttpResponse(StringView.request(source, 0, 8), StringView.request(source, 9, 3), StringView.request(source, 13, 8));

        try {
            assertEquals(4, source.refCnt());
            response.reasonText("Changed");

            assertEquals(3, source.refCnt());
            assertEquals("Changed", response.status().reasonPhrase());
            assertEquals(2, source.refCnt());
            assertSame(HttpVersion.HTTP_1_1, response.protocolVersion());
            assertEquals(1, source.refCnt());
        } finally {
            response.release();
            assertEquals(1, source.refCnt());

            source.release();
        }
    }

    @Test
    public void statusAndVersionSettersReleaseUnmaterializedViews() {
        ByteBuf source = source(0, "HTTP/1.1 200 Original");
        DefaultHttpResponse response = new DefaultHttpResponse(StringView.request(source, 0, 8), StringView.request(source, 9, 3), StringView.request(source, 13, 8));

        try {
            response.status(HttpStatus.CREATED);
            assertEquals(2, source.refCnt());
            assertEquals("201", response.statusText());
            assertEquals("Created", response.reasonText());
            response.protocolVersion(HttpVersion.HTTP_1_0);

            assertEquals(1, source.refCnt());
            assertEquals("HTTP/1.0", response.protocolVersionText());
        } finally {
            response.release();
            assertEquals(1, source.refCnt());

            source.release();
        }
    }

    @Test
    public void changedLiveStatusIsRevalidatedAndReleasedAfterFailure() {
        byte[] code = "200".getBytes(StandardCharsets.US_ASCII);
        ByteBuf source = ByteBuf.wrap(code);
        DefaultHttpResponse response = new DefaultHttpResponse("HTTP/1.1", StringView.request(source, 0, 3), "OK");

        try {
            code[0] = 'x';
            assertThrows(IllegalArgumentException.class, response::status);
            assertEquals("x00", response.statusText());
            assertEquals(1, source.refCnt());
            response.status(HttpStatus.OK);

            assertEquals(1, source.refCnt());
            assertSame(HttpStatus.OK, response.status());
        } finally {
            response.release();
            source.release();
        }
    }
}
