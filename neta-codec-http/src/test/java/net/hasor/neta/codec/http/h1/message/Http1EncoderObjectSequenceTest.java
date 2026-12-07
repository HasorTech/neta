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

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http1EncoderObjectSequenceTest extends Http1EncoderStateTestSupport {
    public Http1EncoderObjectSequenceTest(boolean request) {
        super(request);
    }

    @Test
    public void bodyCannotPrecedeInitialHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean started : new boolean[] { false, true }) {
                try (Harness h = new Harness(neta)) {
                    if (started) {
                        h.send(start());
                    }
                    h.reject(new DefaultHttpContent(ascii("body")));
                }
            }
        });
    }

    @Test
    public void initialFieldsNeedAnOpenHeaderSection() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean started : new boolean[] { false, true }) {
                try (Harness h = new Harness(neta)) {
                    if (started) {
                        h.send(start());
                        h.send(fields("content-length", "0"));
                    }
                    h.reject(new DefaultHttpHeaders().addHeader("X-Late", "yes"));
                }
            }
        });
    }

    @Test
    public void anotherStartCannotDiscardAnUnfinishedMessage() throws Throwable {
        autoCloseNeta(neta -> {
            for (int phase = 0; phase < 3; phase++) {
                try (Harness h = new Harness(neta)) {
                    h.send(start());
                    if (phase > 0) {
                        h.send(fields("transfer-encoding", "chunked"));
                    }
                    if (phase > 1) {
                        h.send(new DefaultTrailerHttpHeaders().addHeader("X-End", "yes"));
                    }
                    h.reject(full("next", "4"));
                }
            }
        });
    }

    @Test
    public void trailersRequireCompletedChunkedInitialHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            for (int phase = 0; phase < 3; phase++) {
                try (Harness h = new Harness(neta)) {
                    if (phase > 0) {
                        h.send(start());
                    }
                    if (phase > 1) {
                        h.send(fields("content-length", "0"));
                    }
                    h.reject(new DefaultTrailerHttpHeaders().addHeader("X-End", "yes"));
                }
            }
        });
    }

    @Test
    public void neitherNormalNorLastBodyMayFollowATrailer() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean last : new boolean[] { false, true }) {
                try (Harness h = new Harness(neta)) {
                    h.send(start());
                    h.send(fields("transfer-encoding", "chunked"));
                    h.send(new DefaultTrailerHttpHeaders().addHeader("X-End", "yes"));
                    h.reject(last ? new DefaultLastHttpContent(ascii("bad")) : new DefaultHttpContent(ascii("bad")));
                }
            }
        });
    }

    @Test
    public void repeatedTerminalIsNotASecondEmptyMessage() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.send(full("", "0"));
                h.reject(new DefaultLastHttpContent(ByteBuf.EMPTY));
            }
        });
    }

    @Test
    public void anOppositeRoleStartIsNeverSilentlyDroppedOrTreatedAsHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.reject(request ? new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK) : new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"));
            }
            try (Harness h = new Harness(neta)) {
                h.send(start());
                h.reject(request ? new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("bad")) : new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", ascii("bad")));
            }
        });
    }
}
