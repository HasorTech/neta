/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http1EncoderTransferFramingTest extends Http1EncoderStateTestSupport {
    public Http1EncoderTransferFramingTest(boolean request) {
        super(request);
    }

    @Test
    public void http10CannotAdvertiseChunkedEncoding() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                HttpHeaders message = full("abc", null);
                if (request) {
                    ((FullHttpRequest) message).protocolVersion(HttpVersion.HTTP_1_0);
                } else {
                    ((FullHttpResponse) message).protocolVersion(HttpVersion.HTTP_1_0);
                }
                message.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                h.reject(message);
            }
        });
    }

    @Test
    public void trailerCannotChangeLengthOrTransferCoding() throws Throwable {
        autoCloseNeta(neta -> {
            for (String name : new String[] { "Content-Length", "Transfer-Encoding" }) {
                try (Harness h = new Harness(neta)) {
                    h.send(start());
                    h.send(fields("transfer-encoding", "chunked"));
                    h.reject(new DefaultTrailerHttpHeaders().addHeader(name, "0"));
                }
            }
        });
    }

    @Test
    public void chunkedFramingCanBeDeclaredAcrossHeaderObjects() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.send(start());
                h.send(new DefaultHttpHeaders().addHeader("Transfer-Encoding", "gzip"));
                h.send(fields("Transfer-Encoding", "chunked"));

                assertEquals("3\r\nabc\r\n", h.send(new DefaultHttpContent(ascii("abc"))));
                assertEquals("0\r\nX-End: yes\r\n", h.send(new DefaultTrailerHttpHeaders().addHeader("X-End", "yes")));
                assertEquals("X-Other: yes\r\n", h.send(new DefaultTrailerHttpHeaders().addHeader("X-Other", "yes")));
                assertEquals("\r\n", h.send(new DefaultLastHttpContent(ByteBuf.EMPTY)));
                assertTrue(h.send(full("next", "4")).endsWith("\r\n\r\nnext"));
            }
        });
    }

    @Test
    public void unframedRequestsHaveNoBodyAndCloseDelimitedResponsesCannotBeReused() throws Throwable {
        autoCloseNeta(neta -> {
            if (request) {
                try (Harness h = new Harness(neta)) {
                    h.reject(full("abc", null));
                }
                return;
            }
            for (int attempt = 0; attempt < 16; attempt++) {
                try (Harness h = new Harness(neta)) {
                    assertTrue(text(sendAndOutBound(h.pipe, full("abc", null))).endsWith("\r\n\r\nabc"));
                    assertTrue(waitUntil(() -> h.pipe.channel().isClose(), 3000));

                    h.pipe.channel().close().get(3, TimeUnit.SECONDS);
                    HttpHeaders next = full("next", "4");
                    ByteBuf body = ((HttpContent) next).content();

                    try {
                        ExecutionException failure = assertThrows(ExecutionException.class, () -> h.pipe.channel().sendData(next).get(3, TimeUnit.SECONDS));
                        assertInstanceOf(SoCloseException.class, failure.getCause(), failure.toString());
                        assertEquals(1, body.refCnt(), "input rejected before admission remains caller-owned");

                        List<ByteBuf> output = drainQueue(h.pipe.channelOutbound());
                        try {
                            assertTrue(output.isEmpty(), "a response followed the terminal response");
                        } finally {
                            free(output);
                        }
                    } finally {
                        next.release();
                    }

                    assertEquals(0, body.refCnt());
                }
            }
        });
    }

    @Test
    public void senderDoesNotGenerateEmptyOrInvalidTransferCodingElements() throws Throwable {
        autoCloseNeta(neta -> {
            for (String encoding : new String[] { "", " ", ",", "chunked,", ",chunked", "gzip,,chunked", "gzip, ,chunked", "chunked;foo=bar", "chunked, chunked", "chunked, gzip", "gzip;foo,chunked", "gzip;foo=\"bad, chunked" }) {
                try (Harness h = new Harness(neta)) {
                    h.reject(full("abc", null).addHeader(HttpHeaderNames.TRANSFER_ENCODING, encoding));
                }
            }
            if (request) {
                try (Harness h = new Harness(neta)) {
                    h.reject(full("abc", null).addHeader(HttpHeaderNames.TRANSFER_ENCODING, "gzip"));
                }
            }
        });
    }

    @Test
    public void senderRejectsParametersOnRegisteredCompressionCodings() throws Throwable {
        autoCloseNeta(neta -> {
            for (String coding : new String[] { "gzip", "x-gzip", "deflate", "compress", "x-compress", "GzIp" }) {
                try (Harness h = new Harness(neta)) {
                    h.reject(full("abc", null).addHeader(HttpHeaderNames.TRANSFER_ENCODING, coding + "; level=1, chunked"));
                }
            }
        });
    }
}
