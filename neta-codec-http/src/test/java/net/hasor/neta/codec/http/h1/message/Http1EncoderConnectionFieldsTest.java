/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1EncoderConnectionFieldsTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void requestTeRequiresItsOwnConnectionOption() throws Throwable {
        HttpHeaders valid = message(true);
        valid.addHeader("tE", "gzip;q=0.5, custom;tag=\"a,b\", trailers");
        valid.addHeader("Connection", "keep-alive");
        valid.addHeader("connection", "other, Te");
        String wire = encoded(true, valid);
        assertTrue(wire.contains("tE: gzip;q=0.5, custom;tag=\"a,b\", trailers\r\n"), wire);
        assertTrue(wire.contains("Connection: keep-alive\r\nconnection: other, Te\r\n"), wire);

        for (String option : new String[] { "keep-alive", "x-te", "\"TE\"" }) {
            HttpHeaders invalid = message(true);
            invalid.addHeader("TE", "trailers");
            invalid.addHeader("Connection", option);
            rejected(true, invalid);
        }
    }

    @Test
    public void connectionOptionsCannotNominateEndToEndFields() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (boolean request : new boolean[] { true, false }) {
                for (String option : new String[] { "Cache-Control", "close, cAcHe-CoNtRoL", "x-hop,\tAuthorization ", "eTaG", "content-TYPE" }) {
                    HttpHeaders invalid = message(request, version);
                    invalid.addHeader("Connection", option);
                    rejected(request, invalid);
                }

                HttpHeaders valid = message(request, version);
                valid.addHeader("Connection", "x-hop, keep-alive");
                valid.addHeader("X-Hop", "link-local");
                valid.addHeader("Cache-Control", "no-transform");
                String wire = encoded(request, valid);
                assertTrue(wire.contains("X-Hop: link-local\r\n"), wire);
                assertTrue(wire.contains("Cache-Control: no-transform\r\n"), wire);
            }
        }
    }

    @Test
    public void stagedConnectionOptionIsRejectedBeforeItsFieldBlockIsPublished() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", request ? new HttpRequestEncoder() : new HttpResponseEncoder()), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
                HttpObject line = request ? new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/") : new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
                free(sendAndOutBound(pipe, line));
                expectRejection(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Connection", "close, Cache-Control"));
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
            });
        }
    }

    @Test
    public void requestTeCannotAdvertiseChunkedOrEmitMalformedListMembers() throws Throwable {
        for (String value : new String[] { "ChUnKeD", "trailers, chunked;q=0", "gzip,, trailers", "trailers,", "trailers;q=1", "gzip;q=", "gzip;q=0.1234", "gzip;q=1.001", "gzip;q=0.5;q=0.2", "gzip;q=0.5;tag=x" }) {
            HttpHeaders invalid = message(true);
            invalid.addHeader("TE", value);
            invalid.addHeader("Connection", "TE");
            rejected(true, invalid);
        }
    }

    @Test
    public void transferCodingParametersOnlyPermitWhitespaceOutsideEqualsOrInsideQuotedValues() throws Throwable {
        for (String parameter : new String[] { "example; level =1", "example; level=\t1", "example; level = 1" }) {
            HttpHeaders offer = message(true);
            offer.addHeader("TE", parameter);
            offer.addHeader("Connection", "TE");
            rejected(true, offer);

            for (boolean request : new boolean[] { true, false }) {
                HttpHeaders coded = message(request);
                coded.removeHeader("Content-Length");
                coded.addHeader("Transfer-Encoding", parameter + ", chunked");
                rejected(request, coded);
            }
        }

        HttpHeaders valid = message(true);
        valid.addHeader("TE", "example ; level=\"a = b\"");
        valid.addHeader("Connection", "TE");
        assertTrue(encoded(true, valid).contains("TE: example ; level=\"a = b\"\r\n"));
    }

    @Test
    public void stagedRequestChecksTeAfterAllHeadersAndResetsItForTheNextRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpRequestEncoder()), VrtSoConfig.asClient());
            String wire = text(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"), new DefaultHttpHeaders().addHeader("TE", "trailers"), new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Connection", "TE"), new DefaultLastHttpContent(ByteBuf.EMPTY)));
            assertTrue(wire.endsWith("TE: trailers\r\nHost: example.test\r\nConnection: TE\r\n\r\n"), wire);

            free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"), new DefaultHttpHeaders().addHeader("TE", "trailers")));
            expectRejection(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test"));
            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
        });
    }
}
