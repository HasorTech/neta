/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http1EncoderFieldSyntaxTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void invalidFieldNamesNeverReachTheWire() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            for (String name : new String[] { "Bad Name", "Bad:Name", "Bad\tName", "Bad\r\nInjected", "Bad\0Name", "Bad\u007fName", "Bad\u0080Name", "Bad\u010aName" }) {
                HttpHeaders message = message(request);
                message.addHeader(name, "value");
                rejected(request, message);
            }
        }
    }

    @Test
    public void invalidFieldValuesCannotInjectLinesOrTruncateUnicode() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            for (int padding : new int[] { 0, 2500 }) {
                for (String value : new String[] { "a\r\nInjected: yes", "a\nb", "a\rb", "a\0b", "a\u000bb", "a\u001fb", "a\u007fb", "a\u010ab", "a\ud800b" }) {
                    HttpHeaders message = message(request);
                    message.addHeader("X-Value", "x".repeat(padding) + value);
                    rejected(request, message);
                }
            }
        }
    }

    @Test
    public void opaqueFieldValuesAreIdenticalAcrossScratchBufferBoundaries() throws Throwable {
        StringBuilder opaque = new StringBuilder();
        for (char ch = 128; ch < 256; ch++) {
            opaque.append(ch);
        }
        for (boolean request : new boolean[] { true, false }) {
            for (int padding : new int[] { 0, 1900, 2048, 4096 }) {
                String value = "x".repeat(padding) + opaque + "\tend";
                HttpHeaders message = message(request);
                message.addHeader("X-Opaque", value);
                String wire = encoded(request, message);
                assertTrue(wire.contains("\r\nX-Opaque: " + value + "\r\n"), "padding=" + padding + " wire=" + wire);
            }
        }
    }

    @Test
    public void longFieldNamesUseTheSameTokenGrammar() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            String name = "X".repeat(2500);
            HttpHeaders valid = message(request);
            valid.addHeader(name, "value");
            String wire = encoded(request, valid);
            assertTrue(wire.contains("\r\n" + name + ": value\r\n"), wire);
            HttpHeaders invalid = message(request);
            invalid.addHeader(name + ":injected", "value");
            rejected(request, invalid);
        }
    }

    @Test
    public void fullTrailerSyntaxIsValidatedBeforeAnyOutput() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            for (boolean badName : new boolean[] { true, false }) {
                HttpHeaders message = message(request);
                HttpHeaders trailers = request ? ((FullHttpRequest) message).trailingHeaders() : ((FullHttpResponse) message).trailingHeaders();
                trailers.addHeader(badName ? "Bad:Name" : "X-End", badName ? "value" : "value\r\nInjected: yes");
                rejected(request, message);
            }
        }
    }

    @Test
    public void markedBadMessagesAreNotSerialized() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            HttpHeaders message = message(request);
            message.markBad("incomplete source message");
            rejected(request, message);
        }
    }

    @Test
    public void maxForwardsContainsOnlyAsciiDigits() throws Throwable {
        String field = "mAx-FoRwArDs";
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (String value : List.of("", "+1", "-1", "1,2", "1 2", "9a")) {
                HttpHeaders request = message(true, version);
                request.addHeader(field, value);
                rejected(true, request);
            }
            for (String value : List.of("000", "18446744073709551616")) {
                HttpHeaders request = message(true, version);
                request.addHeader(field, value);
                assertTrue(encoded(true, request).contains(field + ": " + value + "\r\n"));
            }

            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpRequestEncoder()), VrtSoConfig.asClient());
                free(sendAndOutBound(pipe, new DefaultHttpRequest(version, HttpMethod.OPTIONS, "/")));
                expectRejection(pipe, new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.HOST, "example.test").addHeader(field, "1,2"));
            });
        }
    }

    @Test
    public void negotiationWeightsCannotExceedThreeFractionalDigits() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (String[] field : new String[][] { { "Accept", "text/plain" }, { "Accept-Charset", "utf-8" }, { "Accept-Encoding", "gzip" }, { "Accept-Language", "en" } }) {
                for (String invalid : List.of("0.1234", "1.001", ".3", "\"0.5\"", "0.2;q=0.3")) {
                    HttpHeaders request = message(true, version);
                    request.addHeader(field[0], field[1] + ";Q=" + invalid);
                    rejected(true, request);
                }
                HttpHeaders request = message(true, version);
                request.addHeader(field[0], field[1] + ";q=0.125, *;q=1.000");
                assertTrue(encoded(true, request).contains(field[0] + ": " + field[1] + ";q=0.125, *;q=1.000\r\n"));
            }
        }
        HttpHeaders request = message(true);
        request.addHeader("Accept", "text/plain;note=\"a,b;q=0.1234\";q=0.25, */*;q=0");
        assertTrue(encoded(true, request).contains("note=\"a,b;q=0.1234\";q=0.25"));
    }

    @Test
    public void syntaxFailureClosesAndReleasesTheQueuedFollowingMessage() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", request ? new HttpRequestEncoder() : new HttpResponseEncoder()), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
                HttpObject line = request ? new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/first") : new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
                free(sendAndOutBound(pipe, line));
                HttpHeaders bad = new DefaultLastHttpHeaders().addHeader("X-Bad", "a\r\nInjected: yes");
                HttpHeaders next = message(request);
                ByteBuf body = ((HttpContent) next).content();

                try {
                    pipe.channel().sendData(new Object[] { bad, next }).get(3, TimeUnit.SECONDS);
                } catch (ExecutionException expected) {
                    assertInstanceOf(HttpProtocolException.class, expected.getCause(), expected.toString());
                }

                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000), "encoder failure left the connection reusable");

                pipe.channel().closeNow();
                List<ByteBuf> output = drainQueue(pipe.channelOutbound());
                try {
                    assertTrue(output.isEmpty(), "following message reached a partial HTTP message");
                    assertEquals(0, body.refCnt());
                } finally {
                    free(output);
                }
            });
        }
    }
}
