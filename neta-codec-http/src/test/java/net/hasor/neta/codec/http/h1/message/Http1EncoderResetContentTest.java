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

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http1EncoderResetContentTest extends Http1EncoderStateTestSupport {
    public Http1EncoderResetContentTest(boolean request) {
        super(request);
    }

    @Test
    public void resetContentCannotSendANonemptyFullBody() throws Throwable {
        if (request) {
            return;
        }
        autoCloseNeta(neta -> {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                for (String framing : new String[] { "length", "close", "chunked" }) {
                    if (version == HttpVersion.HTTP_1_0 && StringUtils.equals(framing, "chunked")) {
                        continue;
                    }
                    try (Harness h = new Harness(neta)) {
                        FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.RESET_CONTENT, ascii("x"));
                        if (StringUtils.equals(framing, "length")) {
                            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "1");
                        }
                        if (StringUtils.equals(framing, "chunked")) {
                            response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                        }
                        h.reject(response);
                    }
                }
            }
        });
    }

    @Test
    public void resetContentRejectsNonzeroDeclaredLengthBeforeFinishingHeaders() throws Throwable {
        if (request) {
            return;
        }
        autoCloseNeta(neta -> {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                try (Harness h = new Harness(neta)) {
                    h.send(new DefaultHttpResponse(version, HttpStatus.RESET_CONTENT));
                    h.reject(fields(HttpHeaderNames.CONTENT_LENGTH, "1"));
                }
            }
        });
    }

    @Test
    public void resetContentRejectsStagedContentWithoutLosingItsOwnership() throws Throwable {
        if (request) {
            return;
        }
        autoCloseNeta(neta -> {
            for (boolean chunked : new boolean[] { false, true }) {
                for (boolean last : new boolean[] { false, true }) {
                    try (Harness h = new Harness(neta)) {
                        h.send(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.RESET_CONTENT));
                        h.send(chunked ? fields(HttpHeaderNames.TRANSFER_ENCODING, "chunked") : new DefaultLastHttpHeaders());
                        h.reject(last ? new DefaultLastHttpContent(ascii("x")) : new DefaultHttpContent(ascii("x")));
                    }
                }
            }
        });
    }

    @Test
    public void resetContentKeepsEmptyChunkFramingAndResetsForFollowingMessages() throws Throwable {
        if (request) {
            return;
        }
        autoCloseNeta(neta -> {
            for (boolean chunked : new boolean[] { false, true }) {
                try (Harness h = new Harness(neta)) {
                    h.send(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.RESET_CONTENT));
                    h.send(fields(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : "0"));

                    assertEquals("", h.send(new DefaultHttpContent(ByteBuf.EMPTY)));
                    assertEquals(chunked ? "0\r\n\r\n" : "", h.send(new DefaultLastHttpContent(ByteBuf.EMPTY)));
                    assertTrue(h.send(full("next", "4")).endsWith("\r\n\r\nnext"));
                }
            }
        });
    }
}
