/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.aggregation;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1TransferAggregationTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean request;

    public Http1TransferAggregationTest(boolean request) {
        this.request = request;
    }

    @Test
    public void dechunkingKeepsPrecedingCompressionAndDoesNotAddConflictingLength() throws Throwable {
        ByteArrayOutputStream encoded = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(encoded)) {
            gzip.write("payload".getBytes(StandardCharsets.US_ASCII));
        }
        for (String fields : new String[] { "Transfer-Encoding: gzip, chunked\r\n", "Transfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n" }) {
            assertAggregated(fields, encoded.toByteArray(), "gzip");
        }
    }

    @Test
    public void onlyTheFinalCodingIsRemovedIncludingAcrossEmptyListElements() throws Throwable {
        for (String fields : new String[] { "Transfer-Encoding: custom; p=\"a,chunked\", chunked\r\n", "Transfer-Encoding: custom; p=\"a,chunked\"\r\nTransfer-Encoding: , ChUnKeD, ,\r\nTransfer-Encoding: ,\r\n" }) {
            assertAggregated(fields, new byte[] { 'a', 'b', 'c' }, "custom; p=\"a,chunked\"");
        }
    }

    @Test
    public void plainChunkedBecomesOneUnambiguousLength() throws Throwable {
        for (String fields : new String[] { "Transfer-Encoding: chunked\r\n", "Transfer-Encoding: , ChUnKeD, ,\r\n", "Transfer-Encoding: \r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: ,\r\n" }) {
            assertAggregated(fields, new byte[] { 'a', 'b', 'c' }, null);
        }
    }

    private void assertAggregated(String fields, byte[] body, String remainingCoding) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("decoder", this.request ? new HttpRequestDecoder() : new HttpResponseDecoder());
                ctx.addLastDecoder("aggregate", this.request ? new HttpRequestAggregator() : new HttpResponseAggregator());
            }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            String line = this.request ? "POST / HTTP/1.1\r\n" : "HTTP/1.1 200 OK\r\n";
            String wire = line + "Host: example.test\r\n" + fields + "\r\n" + Integer.toHexString(body.length) + "\r\n" + new String(body, StandardCharsets.ISO_8859_1) + "\r\n0\r\n\r\n";
            List<HttpObject> out = receiveAndIntBound(pipe, ByteBuf.wrap(wire.getBytes(StandardCharsets.ISO_8859_1)));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertEquals(1, out.size());
                HttpHeaders headers = (HttpHeaders) out.get(0);
                assertEquals(remainingCoding, headers.getString(HttpHeaderNames.TRANSFER_ENCODING), fields);
                assertEquals(remainingCoding == null ? List.of(Integer.toString(body.length)) : List.of(), headers.getValues(HttpHeaderNames.CONTENT_LENGTH));
                ByteBuf content = ((HttpContent) out.get(0)).content();
                byte[] actual = new byte[content.readableBytes()];
                content.getBytes(0, actual);
                assertArrayEquals(body, actual);
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }
}
