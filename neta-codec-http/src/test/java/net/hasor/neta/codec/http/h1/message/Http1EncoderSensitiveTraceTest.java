/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1EncoderSensitiveTraceTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void traceRejectsFieldsMarkedSensitiveBeforeWritingThem() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpRequestEncoder()), VrtSoConfig.asClient());
                    try {
                        HttpHeaders fields;
                        if (staged) {
                            free(sendAndOutBound(pipe, new DefaultHttpRequest(version, HttpMethod.TRACE, "/trace")));
                            fields = new DefaultLastHttpHeaders();
                        } else {
                            fields = new DefaultFullHttpRequest(version, HttpMethod.TRACE, "/trace");
                        }
                        fields.addHeader(HttpHeaderNames.HOST, "example.test");
                        fields.addHeader("X-Private-Key", "private-test-value", true);
                        expectRejection(pipe, fields);
                    } finally {
                        pipe.channel().closeNow();
                    }
                });
            }

            DefaultFullHttpRequest trace = new DefaultFullHttpRequest(version, HttpMethod.TRACE, "/trace");
            trace.addHeader(HttpHeaderNames.HOST, "example.test");
            trace.addHeader("X-Diagnostic", "public-value");
            assertTrue(encoded(true, trace).contains("X-Diagnostic: public-value\r\n"));
        }
    }

    @Test
    public void traceRejectsSensitiveTrailersAndOtherMethodsKeepTheirHeaders() throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpRequestEncoder()), VrtSoConfig.asClient());
                try {
                    if (staged) {
                        DefaultLastHttpHeaders initial = new DefaultLastHttpHeaders();
                        initial.addHeader(HttpHeaderNames.HOST, "example.test");
                        initial.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                        free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.TRACE, "/trace"), initial));
                        DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
                        trailers.addHeader("X-Private-Key", "private-test-value", true);
                        expectRejection(pipe, trailers);
                    } else {
                        DefaultFullHttpRequest trace = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.TRACE, "/trace");
                        trace.addHeader(HttpHeaderNames.HOST, "example.test");
                        trace.trailingHeaders().addHeader("X-Private-Key", "private-test-value", true);
                        expectRejection(pipe, trace);
                    }
                } finally {
                    pipe.channel().closeNow();
                }
            });
        }

        DefaultFullHttpRequest get = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
        get.addHeader(HttpHeaderNames.HOST, "example.test");
        get.addHeader("X-Private-Key", "private-test-value", true);
        assertTrue(encoded(true, get).contains("X-Private-Key: private-test-value\r\n"));
    }
}
