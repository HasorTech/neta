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

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http1EncoderContentLengthTest extends Http1EncoderStateTestSupport {
    public Http1EncoderContentLengthTest(boolean request) {
        super(request);
    }

    @Test
    public void fullLengthMismatchIsRejectedBeforeItsStartLine() throws Throwable {
        autoCloseNeta(neta -> {
            for (String length : new String[] { "0", "2", "4" }) {
                try (Harness h = new Harness(neta)) {
                    h.reject(full("abc", length));
                }
            }
        });
    }

    @Test
    public void stagedLengthIsCountedAcrossObjectsBeforeTransferringBodyOwnership() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean last : new boolean[] { false, true }) {
                try (Harness h = new Harness(neta)) {
                    h.send(start());
                    h.send(fields("content-length", "3"));
                    assertEquals("ab", h.send(new DefaultHttpContent(ascii("ab"))));

                    h.reject(last ? new DefaultLastHttpContent(ascii("cd")) : new DefaultHttpContent(ascii("cd")));
                }
            }
            try (Harness h = new Harness(neta)) {
                h.send(start());
                h.send(fields("content-length", "3"));
                h.send(new DefaultHttpContent(ascii("a")));
                h.reject(new DefaultLastHttpContent(ascii("b")));
            }
        });
    }

    @Test
    public void invalidLengthsAreNotSerialized() throws Throwable {
        autoCloseNeta(neta -> {
            for (String length : new String[] { "", "-1", "+3", "3x", "3, 3", "9223372036854775808" }) {
                try (Harness h = new Harness(neta)) {
                    h.reject(full("abc", length));
                }
            }
        });
    }

    @Test
    public void duplicateLengthAndTransferEncodingConflictsSpanHeaderObjects() throws Throwable {
        autoCloseNeta(neta -> {
            String[][] fields = { { "content-length", "3", "Content-Length", "3" }, { "content-length", "3", "Transfer-Encoding", "chunked" }, { "transfer-encoding", "chunked", "Content-Length", "3" }, { "transfer-encoding", "chunked", "Transfer-Encoding", "chunked" } };
            for (String[] pair : fields) {
                try (Harness h = new Harness(neta)) {
                    h.send(start());
                    h.send(new DefaultHttpHeaders().addHeader(pair[0], pair[1]));
                    h.reject(fields(pair[2], pair[3]));
                }
            }
        });
    }

    @Test
    public void exactStagedLengthsAndFollowingMessagesKeepIndependentCounters() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                    h.send(start(version));
                    if (version == HttpVersion.HTTP_1_0) {
                        h.send(new DefaultHttpHeaders().addHeader(HttpHeaderNames.CONNECTION, "keep-alive"));
                    }
                    h.send(fields("content-length", " \t003\t "));

                    assertEquals("a", h.send(new DefaultHttpContent(ascii("a"))));
                    assertEquals("", h.send(new DefaultHttpContent(ByteBuf.EMPTY)));
                    assertEquals("bc", h.send(new DefaultLastHttpContent(ascii("bc"))));
                    assertTrue(h.send(full("next", "4")).endsWith("\r\n\r\nnext"));
                }
            }
        });
    }

    @Test
    public void contentLengthRemainsLongSizedWithoutBufferingThePromisedBody() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.send(start());
                h.send(fields("content-length", Long.toString(Long.MAX_VALUE)));
                assertEquals("a", h.send(new DefaultHttpContent(ascii("a"))));

                h.reject(new DefaultLastHttpContent(ByteBuf.EMPTY));
            }
        });
    }
}
