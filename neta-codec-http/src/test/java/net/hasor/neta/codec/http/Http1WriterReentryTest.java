/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

public class Http1WriterReentryTest {
    @Test
    public void nestedMetadataWritePreservesBothOutputs() {
        DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/path");
        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        DefaultHttpHeaders fields = new DefaultHttpHeaders().addHeader("Color", "green");
        DefaultHttpHeaders trace = new DefaultHttpHeaders().addHeader("Trace", "nested metadata");
        ByteBuf nested = ByteBuf.wrap(new byte[512], true);
        ByteBuf output = new ByteBufProxy(ByteBuf.wrap(new byte[128], true)) {
            @Override
            public int writeBytes(byte[] src, int offset, int length) {
                Http1Writer.headers(nested, trace, null);
                return super.writeBytes(src, offset, length);
            }
        };

        try {
            Http1Writer.requestLine(output, request);
            Http1Writer.statusLine(output, response, false);
            Http1Writer.headers(output, fields, null);
            Http1Writer.chunkSize(output, 42);
            output.markWriter();
            nested.markWriter();
            assertEquals("GET /path HTTP/1.1\r\nHTTP/1.1 200 OK\r\nColor: green\r\n2a", output.getString(0, output.readableBytes(), StandardCharsets.US_ASCII));
            String traceLine = "Trace: nested metadata\r\n";
            String traceWire = nested.getString(0, nested.readableBytes(), StandardCharsets.US_ASCII);
            assertFalse(traceWire.isEmpty());
            assertEquals(traceLine.repeat(traceWire.length() / traceLine.length()), traceWire);
        } finally {
            output.release();
            nested.release();
            fields.release();
            trace.release();
            request.release();
            response.release();
        }
    }
}
