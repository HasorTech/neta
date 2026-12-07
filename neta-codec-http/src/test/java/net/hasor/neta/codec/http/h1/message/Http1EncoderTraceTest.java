/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "version={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderTraceTest extends Http1RequestSemanticsTestSupport {
    public Http1EncoderTraceTest(HttpVersion version, boolean oneSlot) {
        super(version, oneSlot);
    }

    @Test
    public void traceCannotSendAFullRequestBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            ByteBuf body = ascii("x");
            DefaultFullHttpRequest request = request(HttpMethod.TRACE, body);
            request.addHeader("Content-Length", "1");
            rejected(pipe, request);
            assertEquals(0, body.refCnt());
        });
    }

    @Test
    public void traceCredentialsAreRejectedInFullAndStagedHeaders() throws Throwable {
        for (String name : new String[] { "Authorization", "pRoXy-AuThOrIzAtIoN", "cOoKiE" }) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    HttpHeaders fields;
                    if (staged) {
                        accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.TRACE, "/"));
                        accepted(pipe, new DefaultHttpHeaders().addHeader("Host", "example.test"));
                        fields = new DefaultLastHttpHeaders();
                    } else {
                        fields = request(HttpMethod.TRACE, ByteBuf.EMPTY);
                    }
                    fields.addHeader(name, "private-test-value");
                    rejected(pipe, (HttpObject) fields);
                });
            }
        }
    }

    @Test
    public void traceCredentialsAreRejectedInTrailers() throws Throwable {
        for (String name : new String[] { "Authorization", "Proxy-Authorization", "Cookie" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                DefaultFullHttpRequest full = request(HttpMethod.TRACE, ByteBuf.EMPTY);
                full.trailingHeaders().addHeader(name, "private-test-value");
                rejected(pipe, full);
            });
            if (HttpVersion.HTTP_1_1.equals(this.version)) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.TRACE, "/"));
                    accepted(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Transfer-Encoding", "chunked"));
                    TrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
                    trailers.addHeader(name, "private-test-value");
                    rejected(pipe, (HttpObject) trailers);
                });
            }
        }
    }

    @Test
    public void traceCredentialPolicyDoesNotLeakIntoOtherMethods() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            accepted(pipe, request(HttpMethod.TRACE, ByteBuf.EMPTY));
            for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.valueOf("trace") }) {
                DefaultFullHttpRequest next = request(method, ByteBuf.EMPTY);
                next.addHeader("Authorization", "private-test-value");
                next.addHeader("Cookie", "test=value");
                String wire = accepted(pipe, next);
                assertTrue(wire.contains("Authorization: private-test-value\r\n"), wire);
                assertTrue(wire.contains("Cookie: test=value\r\n"), wire);
            }
        });
    }

    @Test
    public void traceCannotDeclareNonemptyStagedContent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.TRACE, "/"));
            rejected(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Content-Length", "1"));
        });
    }

    @Test
    public void emptyTraceDoesNotForbidTheFollowingPostBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            accepted(pipe, request(HttpMethod.TRACE, ByteBuf.EMPTY));
            DefaultFullHttpRequest next = request(HttpMethod.POST, ascii("x"));
            next.addHeader("Content-Length", "1");
            assertTrue(accepted(pipe, next).endsWith("\r\n\r\nx"));
        });
    }

    @Test
    public void chunkedTraceCannotSendContentAfterValidHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.TRACE, "/"));
            if (this.version == HttpVersion.HTTP_1_0) {
                rejected(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Transfer-Encoding", "chunked"));
                return;
            }

            accepted(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Transfer-Encoding", "chunked"));
            ByteBuf body = ascii("x");
            rejected(pipe, new DefaultLastHttpContent(body));
            assertEquals(0, body.refCnt());
        });
    }
}
