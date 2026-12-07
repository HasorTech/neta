/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "version={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderOptionsTest extends Http1RequestSemanticsTestSupport {
    public Http1EncoderOptionsTest(HttpVersion version, boolean oneSlot) {
        super(version, oneSlot);
    }

    @Test
    public void optionsContentRequiresAValidMediaType() throws Throwable {
        for (String type : new String[] { null, "", "text", "text/", "/plain", "text/plain, text/html", "text/plain; charset", "text/plain; charset =utf-8", "text/plain; charset=", "text/plain; a=\"unfinished", "multipart/mixed", "Multipart/Mixed; BoUnDaRy=\"\"", "multipart/form-data; boundary=\"bad \"", "multipart/mixed; boundary=bad*", "multipart/mixed; boundary=part; BOUNDARY=part", "multipart/mixed; boundary=" + "a".repeat(71) }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                ByteBuf body = ascii("x");
                DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, body);
                request.addHeader("Content-Length", "1");
                if (type != null) {
                    request.addHeader("Content-Type", type);
                }
                rejected(pipe, request);
                assertEquals(0, body.refCnt());
            });
        }
    }

    @Test
    public void optionsDeclaredContentRequiresATypeBeforeHeadersComplete() throws Throwable {
        for (String type : new String[] { null, "multipart/mixed" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.OPTIONS, "/"));
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.addHeader("Host", "example.test").addHeader("Content-Length", "1");
                if (type != null) {
                    fields.addHeader("Content-Type", type);
                }
                rejected(pipe, fields);
            });
        }
    }

    @Test
    public void optionsChunkedContentChecksTheInitialType() throws Throwable {
        if (this.version == HttpVersion.HTTP_1_0) {
            return;
        }
        for (String type : new String[] { null, "multipart/mixed", "text/plain" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.OPTIONS, "/"));
                DefaultHttpHeaders initial = new DefaultHttpHeaders();
                if (type != null) {
                    initial.addHeader("cOnTeNt-TyPe", type);
                }
                accepted(pipe, initial);
                accepted(pipe, new DefaultLastHttpHeaders().addHeader("Host", "example.test").addHeader("Transfer-Encoding", "chunked"));
                accepted(pipe, new DefaultHttpContent(ByteBuf.EMPTY));
                ByteBuf body = ascii("x");
                if (StringUtils.equalsIgnoreCase("text/plain", type)) {
                    assertEquals("1\r\nx\r\n0\r\n\r\n", accepted(pipe, new DefaultLastHttpContent(body)));
                } else {
                    rejected(pipe, new DefaultLastHttpContent(body));
                }
                assertEquals(0, body.refCnt());
            });
        }
    }

    @Test
    public void optionsMultipartContentPreservesValidBoundariesAndAllowsEmptyRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            for (boolean quoted : new boolean[] { false, true }) {
                String boundary = quoted ? "part:two" : "part";
                String type = quoted ? "Multipart/Mixed; BoUnDaRy=\"" + boundary + "\"" : "multipart/mixed; boundary=" + boundary;
                String body = "--" + boundary + "\r\n\r\npayload\r\n--" + boundary + "--\r\n";
                DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, ascii(body));
                request.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length())).addHeader(HttpHeaderNames.CONTENT_TYPE, type);

                String wire = accepted(pipe, request);
                assertTrue(wire.contains("\r\ncontent-type: " + type + "\r\n"), wire);
                assertTrue(wire.endsWith("\r\n\r\n" + body), wire);
            }

            DefaultFullHttpRequest empty = request(HttpMethod.OPTIONS, ByteBuf.EMPTY);
            empty.addHeader("Content-Type", "multipart/mixed");
            assertTrue(accepted(pipe, empty).endsWith("\r\n\r\n"));
        });
    }

    @Test
    public void optionsContentTypeDoesNotLeakIntoFollowingMessages() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            for (String type : new String[] { "text/plain", "Application/Json; charset=utf-8", "text/plain; a=\"x;\\\"y\"", "text/plain; ; a=b;" }) {
                DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, ascii("x"));
                request.addHeader("Content-Length", "1").addHeader("Content-Type", type);
                assertTrue(accepted(pipe, request).endsWith("\r\n\r\nx"));
            }
            accepted(pipe, request(HttpMethod.OPTIONS, ByteBuf.EMPTY));
            for (HttpMethod method : new HttpMethod[] { HttpMethod.POST, HttpMethod.valueOf("options") }) {
                DefaultFullHttpRequest request = request(method, ascii("x"));
                request.addHeader("Content-Length", "1");
                assertTrue(accepted(pipe, request).endsWith("\r\n\r\nx"));
            }
            DefaultFullHttpRequest missing = request(HttpMethod.OPTIONS, ascii("x"));
            missing.addHeader("Content-Length", "1");
            rejected(pipe, missing);
        });
    }
}
