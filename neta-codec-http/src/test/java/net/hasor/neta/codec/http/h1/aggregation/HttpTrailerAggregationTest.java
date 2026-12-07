/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.aggregation;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpTrailerAggregationTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean request;

    public HttpTrailerAggregationTest(boolean request) {
        this.request = request;
    }

    @Test
    public void aggregationKeepsInitialAndTrailingFieldsSeparate() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("decoder", this.request ? new HttpRequestDecoder() : new HttpResponseDecoder());
                ctx.addLastDecoder("aggregator", this.request ? new HttpRequestAggregator() : new HttpResponseAggregator());
            }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());

            List<HttpObject> out = receiveAndIntBound(pipe, ascii(initialLine(HttpVersion.HTTP_1_1) + "Host: example.test\r\nTransfer-Encoding: chunked\r\nX-Shared: initial\r\n\r\n3\r\nabc\r\n0\r\nX-Shared: trailing\r\nX-End: yes\r\n\r\n"));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertEquals(1, out.size());
                HttpHeaders initial = (HttpHeaders) out.get(0);
                assertEquals(List.of("initial"), initial.getValues("X-Shared"));
                assertFalse(initial.containsHeader("X-End"));
                assertEquals(List.of("trailing"), trailers(out.get(0)).getValues("X-Shared"));
                assertEquals("yes", trailers(out.get(0)).getString("X-End"));
                assertEquals("abc", contentText((HttpContent) out.get(0)));
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void receivedTrailerCannotReplaceAnInitialContentType() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("decoder", this.request ? new HttpRequestDecoder() : new HttpResponseDecoder());
                ctx.addLastDecoder("aggregator", this.request ? new HttpRequestAggregator() : new HttpResponseAggregator());
            }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());

            List<HttpObject> out = receiveAndIntBound(pipe, ascii(initialLine(HttpVersion.HTTP_1_1) + "Host: example.test\r\nTransfer-Encoding: chunked\r\nContent-Type: text/plain\r\n\r\n3\r\nabc\r\n0\r\nContent-Type: application/invalid\r\n\r\n"));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertEquals(1, out.size());
                assertEquals("text/plain", ((HttpHeaders) out.get(0)).getString("content-type"));
                assertEquals("application/invalid", trailers(out.get(0)).getString("content-type"));
                assertEquals("abc", contentText((HttpContent) out.get(0)));
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void fullMessageConstructorsSeparateAndOwnCopiedTrailerFields() {
        DefaultHttpHeaders initial = new DefaultLastHttpHeaders().addHeader("X-Shared", "initial");
        DefaultHttpHeaders trailing = new DefaultTrailerHttpHeaders().addHeader("X-Shared", "trailing");
        HttpObject full = this.request ? new DefaultFullHttpRequest(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/"), new HttpHeaders[] { initial, trailing }, ByteBuf.EMPTY) : new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), ByteBuf.EMPTY, initial, trailing);
        initial.release();
        trailing.release();
        try {
            assertEquals(List.of("initial"), ((HttpHeaders) full).getValues("X-Shared"));
            assertEquals(List.of("trailing"), trailers(full).getValues("X-Shared"));
            full.streamId(17);
            assertEquals(17, trailers(full).streamId());
        } finally {
            full.release();
        }
    }

    @Test
    public void encodingFullTrailersWritesASeparateSectionAfterTheBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encoder", this.request ? new HttpRequestEncoder() : new HttpResponseEncoder()), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            HttpObject full = fullMessage(HttpVersion.HTTP_1_1);
            ((HttpHeaders) full).setHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
            ((HttpHeaders) full).setHeader("X-Initial", "first");
            trailers(full).addHeader("X-End", "yes");
            List<ByteBuf> out = sendAndOutBound(pipe, full);
            try {
                assertTrue(pipe.channelOutboundErrors().isEmpty());

                StringBuilder wire = new StringBuilder();
                for (ByteBuf part : out) {
                    wire.append(part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));
                }
                String value = wire.toString();
                int separator = value.indexOf("\r\n\r\n");
                assertTrue(separator >= 0);
                String head = value.substring(0, separator);
                assertTrue(StringUtils.lowerCase(head, Locale.ROOT).contains("transfer-encoding: chunked"));
                assertFalse(StringUtils.lowerCase(head, Locale.ROOT).contains("content-length:"));
                assertFalse(head.contains("X-End: yes"));
                assertTrue(value.endsWith("\r\n\r\n3\r\nabc\r\n0\r\nX-End: yes\r\n\r\n"));
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void http10CannotSilentlyLoseTrailingFields() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encoder", this.request ? new HttpRequestEncoder() : new HttpResponseEncoder()), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            HttpObject full = fullMessage(HttpVersion.HTTP_1_0);
            trailers(full).addHeader("X-End", "yes");
            try {
                ExecutionException failure = assertThrows(ExecutionException.class, () -> pipe.channel().sendData(full).get());
                assertInstanceOf(HttpProtocolStateException.class, failure.getCause());

                List<ByteBuf> out = drainQueue(pipe.channelOutbound());
                try {
                    assertFalse(pipe.channelOutboundErrors().isEmpty());
                    assertTrue(out.isEmpty());
                } finally {
                    free(out);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void emptyTrailerAccessDoesNotRequireWireTrailers() {
        HttpObject full = fullMessage(HttpVersion.HTTP_1_1);
        try {
            assertFalse(hasTrailers(full));
            TrailerHttpHeaders fields = trailers(full);
            assertSame(fields, trailers(full));
            assertFalse(hasTrailers(full));
            fields.addHeader("X-End", "yes");
            assertTrue(hasTrailers(full));
            fields.removeHeader("X-End");
            assertFalse(hasTrailers(full));
        } finally {
            full.release();
        }
    }

    @Test
    public void forbiddenFramingFieldsFailBeforeSendingAndReleaseContent() throws Throwable {
        for (String name : new String[] { HttpHeaderNames.CONTENT_LENGTH, HttpHeaderNames.TRANSFER_ENCODING }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encoder", this.request ? new HttpRequestEncoder() : new HttpResponseEncoder()), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
                HttpObject full = fullMessage(HttpVersion.HTTP_1_1);
                ByteBuf body = ((HttpContent) full).content();
                trailers(full).addHeader(name, "invalid");
                ExecutionException failure = assertThrows(ExecutionException.class, () -> pipe.channel().sendData(full).get());
                assertInstanceOf(HttpBadRequestException.class, failure.getCause());

                List<ByteBuf> out = drainQueue(pipe.channelOutbound());
                try {
                    assertTrue(out.isEmpty());
                    assertFalse(pipe.channelOutboundErrors().isEmpty());
                    assertEquals(0, body.refCnt());
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    private boolean hasTrailers(HttpObject full) {
        return this.request ? ((FullHttpRequest) full).hasTrailingHeaders() : ((FullHttpResponse) full).hasTrailingHeaders();
    }

    private HttpObject fullMessage(HttpVersion version) {
        if (this.request) {
            DefaultFullHttpRequest full = new DefaultFullHttpRequest(version, HttpMethod.POST, "/", ascii("abc"));
            full.addHeader(HttpHeaderNames.HOST, "example.com");
            return full;
        }
        return new DefaultFullHttpResponse(version, HttpStatus.OK, ascii("abc"));
    }

    private String initialLine(HttpVersion version) {
        return this.request ? "POST / " + version.text() + "\r\n" : version.text() + " 200 OK\r\n";
    }

    private TrailerHttpHeaders trailers(HttpObject full) {
        return this.request ? ((FullHttpRequest) full).trailingHeaders() : ((FullHttpResponse) full).trailingHeaders();
    }

    private static String contentText(HttpContent part) {
        return part.content().getString(0, part.content().readableBytes(), StandardCharsets.US_ASCII);
    }
}
