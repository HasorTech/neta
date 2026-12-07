/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.StringView;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class HttpResponseBorrowedLineTest extends DefaultHttpResponseTestSupport {
    @Test
    public void borrowedStatusLineUsesReadableOffsetsWithoutConsumingOrRetaining() {
        String text = "HTTP/1.0 471 Custom reason";
        for (int kind = 0; kind < 4; kind++) {
            ByteBuf source = source(kind, "skip" + text);
            try {
                source.skipReadableBytes(4);
                int reader = source.readerIndex();
                int writer = source.writerIndex();
                int refs = source.refCnt();
                DefaultHttpResponse response = new DefaultHttpResponse(source);

                try {
                    assertEquals(HttpVersion.HTTP_1_0, response.protocolVersion(), "kind=" + kind);
                    assertEquals(471, response.status().code());
                    assertEquals("Custom reason", response.reasonText());
                    assertEquals(reader, source.readerIndex());
                    assertEquals(writer, source.writerIndex());
                    assertEquals(refs, source.refCnt());
                } finally {
                    response.release();
                }
            } finally {
                source.release();
            }
        }
    }

    @Test
    public void borrowedStatusLinePreservesOpaqueReasonOctets() {
        StringBuilder reason = new StringBuilder("A\t ");
        for (char ch = 128; ch < 256; ch++) {
            reason.append(ch);
        }
        for (int kind = 0; kind < 4; kind++) {
            ByteBuf source = source(kind, "HTTP/1.1 200 " + reason);
            DefaultHttpResponse response;
            try {
                response = new DefaultHttpResponse(source);
            } finally {
                source.release();
            }
            try {
                assertEquals(reason.toString(), response.reasonText(), "kind=" + kind);
                assertEquals(reason.toString(), response.status().reasonPhrase());
            } finally {
                response.release();
            }
        }
    }

    @Test
    public void borrowedStatusLineRequiresBothSeparatorsAndThreeDigitStatus() {
        for (String text : new String[] { "", "HTTP/1.1", "HTTP/1.1 200", " HTTP/1.1 200 OK", "HTTP/1.1  OK", "HTTP/1.1 0200 OK", "HTTP/1.1 4294967496 OK", "HTTP/1.1 20 OK", "HTTP/1.1 2a0 OK" }) {
            ByteBuf source = source(0, text);
            try {
                assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse(source), text);
                assertEquals(1, source.refCnt());
                assertEquals(0, source.readerIndex());
            } finally {
                source.release();
            }
        }
        ByteBuf source = source(0, "HTTP/1.1 200 ");
        try {
            DefaultHttpResponse response = new DefaultHttpResponse(source);
            try {
                assertEquals("", response.status().reasonPhrase());
            } finally {
                response.release();
            }
        } finally {
            source.release();
        }
    }

    @Test
    public void failedRawConstructionDoesNotTakeOwnershipOfViews() {
        ByteBuf source = source(0, "HTTP/1.1 0200 Original");
        StringView version = StringView.request(source, 0, 8);
        StringView status = StringView.request(source, 9, 4);
        StringView reason = StringView.request(source, 14, 8);

        try {
            assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse(version, status, reason));
            assertEquals(4, source.refCnt());
            assertEquals("0200", status.toString());
        } finally {
            version.release();
            status.release();
            reason.release();
            source.release();
        }
    }

    @Test
    public void nullFullStartLineDoesNotInspectOrAcquireBorrowedFields() {
        ByteBuf field = source(0, "Name:value");
        ByteBuf body = source(0, "body");
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeaderEntry(DefaultHttpHeaderEntry.materializeDecodedEntry(field, 0, 4, 5, 5, null, null));
        try {
            assertThrows(IllegalArgumentException.class, () -> new DefaultFullHttpResponse(null, body, headers));
            assertEquals(1, field.refCnt(), "failed construction must not materialize the caller's fields");
            assertEquals(1, body.refCnt());
            assertEquals(0, body.readerIndex());
        } finally {
            headers.release();
            body.release();
        }
    }
}
