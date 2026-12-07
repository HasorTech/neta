/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

@ParameterizedClass(name = "error={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpFullMessageReleaseFailureTest extends HttpHeaderReleaseFailureTestSupport {
    public HttpFullMessageReleaseFailureTest(boolean error) {
        super(error);
    }

    @Test
    public void fullRequestHeaderFailureReleasesBodyAndTrailers() {
        verifyFullMessage(false, false);
    }

    @Test
    public void fullResponseHeaderFailureReleasesBodyAndTrailers() {
        verifyFullMessage(true, false);
    }

    @Test
    public void fullRequestLineFailureReleasesHeadersBodyAndTrailers() {
        verifyFullMessage(false, true);
    }

    @Test
    public void fullResponseLineFailureReleasesHeadersBodyAndTrailers() {
        verifyFullMessage(true, true);
    }

    private void verifyFullMessage(boolean response, boolean lineFailure) {
        OwnedText field = new OwnedText("value", lineFailure ? null : this::failRelease);
        OwnedText tail = new OwnedText("tail", null);
        ByteBuf body = ascii("body");
        DefaultHttpHeaders headers = new DefaultHttpHeaders().addHeader("Field", field);
        DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
        trailers.addHeader("Tail", tail);
        HttpObject message;
        if (response) {
            DefaultHttpResponse line = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK) {
                @Override
                public void release() {
                    super.release();
                    if (lineFailure) {
                        failRelease();
                    }
                }
            };
            message = new DefaultFullHttpResponse(line, headers, trailers, body.retain());
        } else {
            DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/") {
                @Override
                public void release() {
                    super.release();
                    if (lineFailure) {
                        failRelease();
                    }
                }
            };
            message = new DefaultFullHttpRequest(line, headers, trailers, body.retain());
        }
        try {
            assertSame(this.failure, caught(message::release));
            assertEquals(1, field.releases);
            assertEquals(1, tail.releases);
            assertEquals(1, body.refCnt());
        } finally {
            field.clean();
            tail.clean();
            body.release(body.refCnt());
        }
    }

    @Test
    public void fullMessageCleanupReentryDoesNotReleaseTheBodyTwice() {
        for (boolean response : new boolean[] { false, true }) {
            HttpObject[] owner = new HttpObject[1];
            OwnedText value = new OwnedText("value", () -> {
                owner[0].release();
                failRelease();
            });
            ByteBuf body = ascii("body");
            DefaultHttpHeaders headers = new DefaultHttpHeaders().addHeader("Name", value);
            owner[0] = response ? new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), headers, null, body.retain()) : new DefaultFullHttpRequest(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/"), headers, null, body.retain());
            try {
                assertSame(this.failure, caught(owner[0]::release));
                assertEquals(1, value.releases);
                assertEquals(1, body.refCnt());
            } finally {
                value.clean();
                body.release(body.refCnt());
            }
        }
    }
}
