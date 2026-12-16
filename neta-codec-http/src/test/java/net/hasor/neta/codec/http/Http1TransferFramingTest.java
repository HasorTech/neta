/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1TransferFramingTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean request;

    public Http1TransferFramingTest(boolean request) {
        this.request = request;
    }

    @Test
    public void chunkedTokenAndExtensionsSurviveEverySplit() throws Throwable {
        for (String value : new String[] { "chunked", "ChUnKeD", ", chunked, ," }) {
            checkEverySplit("HTTP/1.1", "Transfer-Encoding: " + value + "\r\n", "3;tag=ok;flag\r\nabc\r\n0\r\n\r\n", "abc", true, false);
        }
        checkEverySplit("HTTP/1.1", "Transfer-Encoding: chunked\r\n", "3 \t; tag = \"a;b,\\\"c\"\r\nabc\r\n0;end\r\nX-End: yes\r\n\r\n", "abc", true, false);
    }

    @Test
    public void precedingCodingsAndQuotedCommasDoNotHideTheFinalCoding() throws Throwable {
        ByteArrayOutputStream encoded = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(encoded)) {
            gzip.write("abc".getBytes(StandardCharsets.US_ASCII));
        }

        String body = encoded.toString(StandardCharsets.ISO_8859_1);
        String wireBody = Integer.toHexString(encoded.size()) + "\r\n" + body + "\r\n0\r\n\r\n";
        checkEverySplit("HTTP/1.1", "Transfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n", wireBody, body, true, false);
        checkEverySplit("HTTP/1.1", "Transfer-Encoding: custom; p=\"a,chunked\", chunked\r\n", "3\r\nabc\r\n0\r\n\r\n", "abc", true, false);
        checkEverySplit("HTTP/1.1", "Transfer-Encoding: custom; p \t= \"a,chunked\", chunked\r\n", "3\r\nabc\r\n0\r\n\r\n", "abc", true, false);
    }

    @Test
    public void duplicateChunkedAndMalformedCodingSyntaxAreRejected() throws Throwable {
        for (String value : new String[] { "chunked,chunked", "gzip,chunked,chunked", "chunked;p=v", "chunked / gzip", "gzip;p=\"unfinished,chunked", "gzip;p,chunked", "gzip;p=,chunked", "gzip;p=\"a\rB\",chunked" }) {
            checkEverySplit("HTTP/1.1", "Transfer-Encoding: " + value + "\r\n", "", "", false, true);
        }
        checkEverySplit("HTTP/1.1", "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n", "", "", false, true);
    }

    @Test
    public void registeredCompressionCodingsDoNotAcceptParameters() throws Throwable {
        for (String coding : new String[] { "gzip", "x-gzip", "deflate", "compress", "x-compress", "GzIp" }) {
            checkEverySplit("HTTP/1.1", "Transfer-Encoding: " + coding + "; level=1, chunked\r\n", "0\r\n\r\n", "", false, true);
        }
    }

    @Test
    public void transferEncodingAndContentLengthCannotCoexistInEitherOrder() throws Throwable {
        for (String fields : new String[] { "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n", "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n" }) {
            checkEverySplit("HTTP/1.1", fields, "0\r\n\r\n", "", false, true);
        }
    }

    @Test
    public void http10TransferEncodingIsFaultyFraming() throws Throwable {
        checkEverySplit("HTTP/1.0", "Transfer-Encoding: chunked\r\n", "0\r\n\r\n", "", false, true);
    }

    @Test
    public void nonChunkedFinalCodingCannotFrameARequest() throws Throwable {
        for (String value : new String[] { "notchunked", "chunkedx", "gzip", "chunked, gzip", "custom; p=\"chunked\"", "" }) {
            checkEverySplit("HTTP/1.1", "Transfer-Encoding: " + value + "\r\n", "opaque", "opaque", false, this.request);
        }
    }

    @Test
    public void invalidChunkSyntaxNeverProducesASuccessfulTerminalObject() throws Throwable {
        for (String body : new String[] { "Z\r\n", " 3\r\n", "+3\r\n", "0x3\r\n", "\r\n", "8000000000000000\r\n", "3;\r\n", "3;p=\r\n", "3;p=\"unterminated\r\n", "3\r\nabcX", "3\r\nabc\rX" }) {
            checkEverySplit("HTTP/1.1", "Transfer-Encoding: chunked\r\n", body, "", false, true);
        }
    }

    @Test
    public void chunkFramingRequiresCrLfAcrossEverySplit() throws Throwable {
        String fields = "Transfer-Encoding: chunked\r\n";
        checkEverySplit("HTTP/1.1", fields, "3\r\nabc\r\n0\r\nX-End: yes\r\n\r\n", "abc", true, false);
        for (String body : new String[] { "3\nabc\r\n0\r\n\r\n", "3\r\nabc\n0\r\n\r\n", "3\r\nabc\r\n0\n\r\n", "0\r\nX-End: yes\n\r\n", "0\r\nX-End: yes\r\n\n", "0\r\n\n" }) {
            checkEverySplit("HTTP/1.1", fields, body, "", false, true);
        }
    }

    @Test
    public void framingFieldsInTrailersAreRejected() throws Throwable {
        for (String trailer : new String[] { "Content-Length: 0", "Transfer-Encoding: chunked" }) {
            checkEverySplit("HTTP/1.1", "Transfer-Encoding: chunked\r\n", "0\r\n" + trailer + "\r\n\r\n", "", false, true);
        }
    }

    @Test
    public void oversizedUnterminatedChunkLineDoesNotAccumulateWithoutLimit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 64);
            List<HttpObject> out = receiveAndIntBound(pipe, bytes(initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\n\r\n" + "1".repeat(66)));

            try {
                assertFalse(pipe.channelInboundErrors().isEmpty());
                assertFalse(out.stream().anyMatch(LastHttpContent.class::isInstance));
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void chunkLineLimitSurvivesEveryFragmentAndReleasesScratch() throws Throwable {
        autoCloseNeta(neta -> {
            for (int length : new int[] { 64, 65 }) {
                String chunkLine = "0;" + "x".repeat(length - 2) + "\r\n\r\n";
                for (int split = 0; split <= chunkLine.length(); split++) {
                    VirtualPipe pipe = open(neta, 64);
                    List<HttpObject> out = new ArrayList<>();

                    try {
                        out.addAll(receiveAndIntBound(pipe, bytes(initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\n\r\n")));
                        out.addAll(receiveAndIntBound(pipe, bytes(chunkLine.substring(0, split))));
                        if (pipe.channelInboundErrors().isEmpty()) {
                            out.addAll(receiveAndIntBound(pipe, bytes(chunkLine.substring(split))));
                        }
                        String label = "length=" + length + ", split=" + split;
                        assertEquals(length == 64, pipe.channelInboundErrors().isEmpty(), label);
                        assertEquals(length == 64 ? 1 : 0, out.stream().filter(LastHttpContent.class::isInstance).count(), label);
                        HttpContextImpl http = pipe.channel().findProtoContext(HttpContextImpl.class);
                        assertFalse((this.request ? http.req : http.resp).hasPendingInitialBytes(), label);
                    } finally {
                        free(out);
                        pipe.channel().closeNow();
                    }
                }
            }
        });
    }

    @Test
    public void chunkExtensionBudgetResetsPerRequestAndLeavesResponseFramingUnchanged() throws Throwable {
        String head = initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\n\r\n";
        String extension = ";x=" + "a".repeat(29);
        String start = "1" + extension + "\r\nx\r\n";
        String exact = head + start + "0" + extension + "\r\n\r\n";
        String overflow = "0" + extension + "a\r\n\r\n";

        autoCloseNeta(neta -> {
            for (int split = 0; split <= overflow.length(); split++) {
                VirtualPipe pipe = open(neta, 64);
                List<HttpObject> out = new ArrayList<>();
                try {
                    out.addAll(receiveAndIntBound(pipe, bytes(exact + exact)));
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                    assertEquals(2, out.stream().filter(LastHttpContent.class::isInstance).count());
                    out.addAll(receiveAndIntBound(pipe, bytes(head + start + overflow.substring(0, split))));
                    if (pipe.channelInboundErrors().isEmpty()) {
                        out.addAll(receiveAndIntBound(pipe, bytes(overflow.substring(split))));
                    }
                    assertEquals(!this.request, pipe.channelInboundErrors().isEmpty(), "split=" + split);
                    assertEquals(this.request ? 2 : 3, out.stream().filter(LastHttpContent.class::isInstance).count());
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void largeChunkLengthIsStreamedWithoutIntegerTruncation() throws Throwable {
        for (String size : new String[] { "80000000", "7fffffffffffffff" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, 8192);
                List<HttpObject> out = receiveAndIntBound(pipe, bytes(initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\n\r\n" + size + "\r\na"));

                try {
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                    assertFalse(out.stream().anyMatch(LastHttpContent.class::isInstance));
                    assertEquals("a", content(out));
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void aLaterFramingErrorDoesNotReleaseAlreadyPublishedHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 8192);
            List<HttpObject> first = receiveAndIntBound(pipe, bytes(initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\nX-Owned: retained\r\n\r\n"));
            List<HttpObject> failed = receiveAndIntBound(pipe, bytes("Z\r\n"));

            try {
                assertFalse(pipe.channelInboundErrors().isEmpty());
                HttpHeaders headers = (HttpHeaders) first.stream().filter(HttpHeaders.class::isInstance).findFirst().orElseThrow();
                assertEquals("retained", headers.getString("X-Owned"));
            } finally {
                free(first);
                free(failed);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void closingTheDecoderDoesNotReleaseAlreadyPublishedHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 8192);
            List<HttpObject> out = receiveAndIntBound(pipe, bytes(initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\nX-Owned: retained\r\n\r\n"));

            try {
                pipe.channel().closeNow();
                HttpHeaders headers = (HttpHeaders) out.stream().filter(HttpHeaders.class::isInstance).findFirst().orElseThrow();
                assertEquals("retained", headers.getString("X-Owned"));
            } finally {
                free(out);
            }
        });
    }

    @Test
    public void closingTheDecoderReleasesItsUnpublishedTrailer() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 8192);
            List<HttpObject> out = receiveAndIntBound(pipe, bytes(initialLine("HTTP/1.1") + "Host: example.test\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Pending: yes\r\nX-Unfinished: "));

            try {
                HttpContextImpl context = pipe.channel().findProtoContext(HttpContextImpl.class);
                HttpHeaders pending = (this.request ? context.req : context.resp).pendingHeaders;
                assertEquals("yes", pending.getString("X-Pending"));

                var scratchMetric = ByteBufUtils.POOLED_HEAP_ALLOCATOR.metric();
                long activeBeforeClose = scratchMetric.totalActiveAllocations();
                pipe.channel().closeNow();

                assertEquals(0, pending.headerSize());
                assertTrue(scratchMetric.totalActiveAllocations() < activeBeforeClose);
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    private void checkEverySplit(String version, String fields, String body, String expectedBody, boolean complete, boolean invalid) throws Throwable {
        String wire = initialLine(version) + "Host: example.test\r\n" + fields + "\r\n" + body;
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = open(neta, 8192);
                List<HttpObject> out = new ArrayList<>();

                try {
                    out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(0, split))));
                    if (pipe.channelInboundErrors().isEmpty()) {
                        out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(split))));
                    }
                    String description = fields + " at split=" + split;
                    if (invalid) {
                        assertFalse(pipe.channelInboundErrors().isEmpty(), description);
                        assertFalse(out.stream().anyMatch(LastHttpContent.class::isInstance), description);
                    } else {
                        assertTrue(pipe.channelInboundErrors().isEmpty(), description);
                        assertEquals(expectedBody, content(out), description);
                        assertEquals(complete ? 1 : 0, out.stream().filter(LastHttpContent.class::isInstance).count(), description);
                    }
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private String initialLine(String version) {
        return this.request ? "POST /echo " + version + "\r\n" : version + " 200 OK\r\n";
    }

    private VirtualPipe open(NetManager neta, int headerLimit) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            if (this.request) {
                ctx.addLastDecoder("decode", new HttpRequestDecoder(4096, headerLimit, 8192));
            } else {
                ctx.addLastDecoder("decode", new HttpResponseDecoder(4096, headerLimit, 8192));
            }
        }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private static ByteBuf bytes(String text) {
        return ByteBuf.wrap(text.getBytes(StandardCharsets.ISO_8859_1));
    }

    private static String content(List<HttpObject> objects) {
        StringBuilder body = new StringBuilder();
        for (HttpObject object : objects) {
            if (object instanceof HttpContent part) {
                body.append(part.content().getString(0, part.content().readableBytes(), StandardCharsets.ISO_8859_1));
            }
        }

        return body.toString();
    }
}
