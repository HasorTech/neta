/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpContentTooLargeException;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaderUtils;
import net.hasor.neta.codec.http.HttpProtocolStateException;
import net.hasor.neta.codec.http.headers.HttpContentRange;
import net.hasor.neta.codec.http.multipart.MultipartDecoder;

/** Checks a visible multipart/byteranges response incrementally before it is sent. */
final class MultipartRangeValidator {
    private enum State {
        PREAMBLE,
        HEADERS,
        BODY,
        DELIMITER,
        CLOSE_DASH,
        PADDING,
        DELIMITER_LF,
        EPILOGUE,
        FINISHED
    }

    private final byte[] delimiter;
    private final int[]  failure;
    private final int    maxHeaderBytes;
    private       byte[] headers;
    private       State  state = State.PREAMBLE;

    // A delimiter may occur at offset zero or after CRLF. Start with the virtual initial CRLF matched.
    private int     matched = 2;
    private int     virtualPrefix;
    private boolean closing;
    private boolean containsPart;
    private int     headerLength;
    private int     lineLength;
    private boolean headerCr;
    private long    partLength;
    private long    expectedLength;
    private String  completeLength;
    private String  contentRange;

    /**
     * @param boundary validated MIME boundary from the response Content-Type
     * @param maxHeaderBytes positive wire byte budget for each part's header section
     */
    MultipartRangeValidator(String boundary, int maxHeaderBytes) {
        if (!HttpHeaderUtils.isValidMultipartBoundary(boundary)) {
            throw new IllegalArgumentException("invalid multipart boundary");
        }
        if (maxHeaderBytes <= 0) {
            throw new IllegalArgumentException("multipart header budget must be positive");
        }
        this.delimiter = ("\r\n--" + boundary).getBytes(StandardCharsets.US_ASCII);
        this.failure = failureTable(this.delimiter);
        this.maxHeaderBytes = maxHeaderBytes;
        this.headers = new byte[Math.min(256, maxHeaderBytes)];
    }

    /** Validates readable octets without consuming the buffer or retaining a reference. */
    void accept(ByteBuf body) {
        if (body == null || body.readableBytes() == 0) {
            return;
        }
        if (this.state == State.FINISHED) {
            throw new HttpProtocolStateException("content after the end of a multipart 206 response");
        }
        int end = body.readableBytes();
        for (int i = 0; i < end && this.state != State.EPILOGUE; i++) {
            byte value = body.getByte(i);
            switch (this.state) {
                case PREAMBLE -> this.scanDelimiter(value, false);
                case BODY -> this.scanDelimiter(value, true);
                case HEADERS -> this.readHeader(value);
                case DELIMITER -> this.startDelimiterSuffix(value);
                case CLOSE_DASH -> this.readCloseDash(value);
                case PADDING -> this.readDelimiterPadding(value);
                case DELIMITER_LF -> this.endDelimiterLine(value);
                default -> throw new IllegalStateException("unexpected multipart state: " + this.state);
            }
        }
    }

    /** Verifies the closing delimiter before the HTTP message can be completed. */
    void finish() {
        if (this.state == State.FINISHED) {
            return;
        }
        // RFC 2046 allows the final delimiter to end the content without a trailing CRLF.
        if (this.state != State.EPILOGUE && !(this.state == State.PADDING && this.closing)) {
            throw new HttpProtocolStateException("missing closing boundary in multipart 206");
        }
        this.state = State.FINISHED;
    }

    private void scanDelimiter(byte value, boolean countPayload) {
        int previous = this.matched;
        this.matched = match(this.delimiter, this.failure, previous, value);

        if (countPayload) {
            // Any displaced prefix bytes are payload. A matched delimiter includes its preceding CRLF.
            int settled = previous + 1 - this.matched;
            if (this.virtualPrefix > 0) {
                int syntax = Math.min(this.virtualPrefix, settled);
                this.virtualPrefix -= syntax;
                settled -= syntax;
            }
            if (settled > Long.MAX_VALUE - this.partLength) {
                throw new HttpProtocolStateException("content length overflow in multipart 206 part");
            }
            this.partLength += settled;
            if (!HttpContentRange.matchesLength(this.expectedLength, this.partLength, this.matched == this.delimiter.length)) {
                throw new HttpProtocolStateException("multipart 206 part content does not match Content-Range");
            }
        }

        if (this.matched == this.delimiter.length) {
            this.matched = 0;
            this.closing = false;
            this.state = State.DELIMITER;
        }
    }

    private void startDelimiterSuffix(byte value) {
        if (value == '-') {
            this.state = State.CLOSE_DASH;
        } else {
            this.readDelimiterPadding(value);
        }
    }

    private void readCloseDash(byte value) {
        if (value != '-') {
            throw new HttpProtocolStateException("invalid closing boundary in multipart 206");
        }
        if (!this.containsPart) {
            throw new HttpProtocolStateException("multipart 206 must contain at least one range");
        }
        this.closing = true;
        this.state = State.PADDING;
    }

    private void readDelimiterPadding(byte value) {
        switch (value) {
            case ' ', '\t' -> this.state = State.PADDING;
            case '\r' -> this.state = State.DELIMITER_LF;
            default -> throw new HttpProtocolStateException("invalid boundary line in multipart 206");
        }
    }

    private void endDelimiterLine(byte value) {
        if (value != '\n') {
            throw new HttpProtocolStateException("multipart 206 boundary line must end with CRLF");
        }
        this.state = this.closing ? State.EPILOGUE : State.HEADERS;
    }

    private void readHeader(byte value) {
        if (this.headerLength == this.maxHeaderBytes) {
            throw new HttpContentTooLargeException("multipart 206 part headers too large", this.maxHeaderBytes, (long) this.headerLength + 1);
        }
        if (this.headerLength == this.headers.length) {
            int extra = Math.min(this.headers.length, this.maxHeaderBytes - this.headers.length);
            this.headers = Arrays.copyOf(this.headers, this.headers.length + extra);
        }
        this.headers[this.headerLength++] = value;

        if (this.headerCr) {
            if (value != '\n') {
                throw new HttpProtocolStateException("multipart 206 part header lines must end with CRLF");
            }
            this.headerCr = false;
            if (this.lineLength == 0) {
                this.endHeaders();
            }
            this.lineLength = 0;
        } else if (value == '\r') {
            this.headerCr = true;
        } else if (value == '\n') {
            throw new HttpProtocolStateException("multipart 206 part header lines must end with CRLF");
        } else {
            this.lineLength++;
        }
    }

    private void endHeaders() {
        ByteBuf buffer = ByteBuf.wrap(this.headers);
        HttpContentRange range;
        try {
            MultipartDecoder.visitPartHeaders(buffer, 0, Math.max(0, this.headerLength - 4), this::captureRange);
            range = HttpContentRange.parse(this.contentRange);
        } finally {
            this.contentRange = null;
            buffer.release();
        }
        if (range.complete() != null) {
            if (this.completeLength != null && HttpContentRange.compareOffsets(this.completeLength, range.complete()) != 0) {
                throw new HttpProtocolStateException("inconsistent complete length in multipart 206 ranges");
            }
            this.completeLength = range.complete();
        }

        this.headerLength = 0;
        this.partLength = 0;
        this.expectedLength = range.length();
        // An immediate delimiter can own the preceding CRLF for a MIME part with headers alone.
        this.matched = 2;
        this.virtualPrefix = 2;
        this.containsPart = true;
        this.state = State.BODY;
    }

    private void captureRange(String name, String value) {
        if (StringUtils.equals(HttpHeaderNames.CONTENT_RANGE, name)) {
            if (this.contentRange != null) {
                throw new HttpProtocolStateException("duplicate Content-Range in multipart 206 part");
            }
            this.contentRange = value;
        }
    }

    private static int[] failureTable(byte[] delimiter) {
        int[] failure = new int[delimiter.length];
        for (int i = 1; i < delimiter.length; i++) {
            failure[i] = match(delimiter, failure, failure[i - 1], delimiter[i]);
        }
        return failure;
    }

    private static int match(byte[] delimiter, int[] failure, int length, byte value) {
        while (length > 0 && value != delimiter[length]) {
            length = failure[length - 1];
        }
        return value == delimiter[length] ? length + 1 : length;
    }
}
