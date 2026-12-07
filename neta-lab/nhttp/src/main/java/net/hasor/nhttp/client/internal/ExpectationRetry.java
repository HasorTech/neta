/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaderValues;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.PreparedBody;
import net.hasor.nhttp.request.Request;

/** Preserves original request bytes for one idempotent retry after a complete 417. */
public final class ExpectationRetry implements AutoCloseable {
    private static final Set<HttpMethod> METHODS          = Set.of(HttpMethod.GET, HttpMethod.HEAD, HttpMethod.PUT, HttpMethod.DELETE, HttpMethod.OPTIONS);
    // Keep the extra body storage per eligible call bounded while its first response is pending.
    private static final int             MAX_REPLAY_BYTES = 256 * 1024;

    private final Request     initial;
    private final CaptureBody capture;

    private ExpectationRetry(Request request) {
        this.capture = new CaptureBody(request.body());
        this.initial = copyRequest(request, this.capture, true);
    }

    /** Creates retry state for an idempotent request with a single bare 100-continue expectation. */
    public static ExpectationRetry forRequest(Request request) {
        if (!METHODS.contains(request.method())) {
            return null;
        }

        List<String> expectations = request.headers(HttpHeaderNames.EXPECT);
        if (expectations.size() != 1 || !StringUtils.equalsIgnoreCase(HttpHeaderValues.CONTINUE, StringUtils.strip(expectations.get(0), " \t"))) {
            return null;
        }
        return new ExpectationRetry(request);
    }

    public Request initialRequest() {
        return this.initial;
    }

    /** Consumes the captured body after a 417 and builds a request with a fresh send cursor. */
    public Request retryRequest(int statusCode) {
        if (statusCode != HttpStatus.EXPECTATION_FAILED.code()) {
            return null;
        }
        ReplayBody body = this.capture.takeSnapshot();
        return body == null ? null : copyRequest(this.initial, body, false);
    }

    @Override
    public void close() {
        this.capture.close();
    }

    private static Request copyRequest(Request source, ContentBody body, boolean keepExpectation) {
        Request.Builder builder = new Request.Builder().url(source.getUri()).method(source.method(), body);
        source.allHeaders().forEach((name, values) -> {
            if (keepExpectation || !StringUtils.equalsIgnoreCase(HttpHeaderNames.EXPECT, name)) {
                for (String value : values) {
                    builder.addHeader(name, value);
                }
            }
        });
        return builder.build();
    }

    private static final class CaptureBody extends ContentBody {
        private final    ContentBody source;
        private          ReplayBody  snapshot;
        private volatile boolean     closed;

        private CaptureBody(ContentBody source) {
            this.source = source;
        }

        @Override
        protected PreparedBody doPrepare() throws IOException {
            PreparedBody prepared = this.source.prepare();
            try {
                this.capture(prepared);
                return prepared;
            } catch (RuntimeException | Error failure) {
                prepared.parts().forEach(ByteBuf::release);
                throw failure;
            }
        }

        private void capture(PreparedBody prepared) {
            if (this.closed) {
                return;
            }

            int remaining = MAX_REPLAY_BYTES;
            for (ByteBuf part : prepared.parts()) {
                int length = part.readableBytes();
                if (length > remaining) {
                    return;
                }
                remaining -= length;
            }
            if (remaining == MAX_REPLAY_BYTES) {
                return;
            }

            byte[] bytes = new byte[MAX_REPLAY_BYTES - remaining];
            int offset = 0;
            for (ByteBuf part : prepared.parts()) {
                int length = part.readableBytes();
                part.getBytes(0, bytes, offset, length);
                offset += length;
            }
            synchronized (this) {
                if (!this.closed) {
                    this.snapshot = new ReplayBody(bytes, prepared.defaultContentType(), prepared.contentLength());
                }
            }
        }

        private synchronized ReplayBody takeSnapshot() {
            ReplayBody body = this.snapshot;
            this.snapshot = null;
            return body;
        }

        private synchronized void close() {
            this.closed = true;
            this.snapshot = null;
        }
    }

    private static final class ReplayBody extends ContentBody {
        private final byte[] bytes;
        private final String contentType;
        private final Long   contentLength;

        private ReplayBody(byte[] bytes, String contentType, Long contentLength) {
            this.bytes = bytes;
            this.contentType = contentType;
            this.contentLength = contentLength;
        }

        @Override
        protected PreparedBody doPrepare() {
            return PreparedBody.ofStreamParts(List.of(ByteBuf.wrap(this.bytes)), this.contentType, this.contentLength);
        }
    }
}
