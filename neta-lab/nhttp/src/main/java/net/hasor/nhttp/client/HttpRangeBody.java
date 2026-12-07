/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.HttpBodyCodingDecoder.DecodingStream;
import net.hasor.neta.codec.http.headers.HttpContentRange;
import net.hasor.neta.codec.http.multipart.MultipartDecoder;
import net.hasor.neta.codec.http.multipart.MultipartLimits;

/** The ranges actually present in an aggregated 206 response, in received order. */
public final class HttpRangeBody {
    private final boolean    multipart;
    private final List<Part> parts;

    private HttpRangeBody(boolean multipart, List<Part> parts) {
        this.multipart = multipart;
        this.parts = List.copyOf(parts);
    }

    /**
     * Inspects an aggregated 206 response using its initial headers and body snapshot. The snapshot
     * is shared with the result where decoding is unnecessary. Keep it unchanged to read parts later.
     * @param method request method, or {@code null} if unknown
     * @param headers initial response fields after HTTP framing has been removed
     * @param body aggregated response body
     * @param maxDecodedBytes positive maximum size after each decoding step
     * @return the inspected ranges, or {@code null} if the response establishes a CONNECT tunnel
     */
    public static HttpRangeBody inspect(HttpMethod method, HttpHeaders headers, byte[] body, int maxDecodedBytes) {
        if (maxDecodedBytes <= 0) {
            throw new IllegalArgumentException("maxDecodedBytes must be positive");
        }
        if (HttpMethod.CONNECT.equals(method)) {
            return null;
        }

        String contentType = singleValue(headers.getValues(HttpHeaderNames.CONTENT_TYPE), "Content-Type");
        String contentRange = singleValue(headers.getValues(HttpHeaderNames.CONTENT_RANGE), "Content-Range");
        String boundary = HttpHeaderUtils.partialContentBoundary(contentType, contentRange);
        boolean head = HttpMethod.HEAD.equals(method);
        if (boundary == null) {
            HttpContentRange range = HttpContentRange.parse(contentRange);
            byte[] content = head ? body : decodeCodings(body, headers.getValues(HttpHeaderNames.TRANSFER_ENCODING), List.of(), maxDecodedBytes);
            if (!head) {
                checkLength(range, content.length);
            }
            return new HttpRangeBody(false, List.of(new Part(content, 0, content.length, contentType, contentRange, range)));
        }

        if (head) {
            return new HttpRangeBody(true, List.of());
        }

        // Transfer codings wrap the message. A content coding on a multipart envelope wraps the MIME parts.
        byte[] mime = decodeCodings(body, headers.getValues(HttpHeaderNames.TRANSFER_ENCODING), headers.getValues(HttpHeaderNames.CONTENT_ENCODING), maxDecodedBytes);
        List<Part> parts = new ArrayList<>();
        ByteBuf buffer = ByteBuf.wrap(ByteBuffer.wrap(mime).asReadOnlyBuffer());
        try {
            MultipartDecoder.visitParts(buffer, boundary, MultipartLimits.DEFAULT, (fields, offset, length) -> {
                String partType = singleValue(fields.get(HttpHeaderNames.CONTENT_TYPE), "part Content-Type");
                String partRange = singleValue(fields.get(HttpHeaderNames.CONTENT_RANGE), "part Content-Range");
                HttpContentRange range = HttpContentRange.parse(partRange);
                checkLength(range, length);
                parts.add(new Part(mime, offset, length, partType, partRange, range));
            });
        } finally {
            buffer.release();
        }
        if (parts.isEmpty()) {
            throw new HttpProtocolException("multipart 206 must contain at least one range");
        }

        String completeLength = null;
        for (Part part : parts) {
            String length = part.completeLength();
            if (length != null) {
                if (completeLength != null && HttpContentRange.compareOffsets(completeLength, length) != 0) {
                    throw new HttpProtocolException("inconsistent complete length in multipart 206 ranges");
                }
                completeLength = length;
            }
        }
        return new HttpRangeBody(true, parts);
    }

    private static String singleValue(List<String> values, String name) {
        if (values == null || values.isEmpty()) {
            return null;
        }
        if (values.size() != 1) {
            throw new HttpProtocolException("duplicate " + name + " in a 206 response");
        }
        return values.get(0);
    }

    private static void checkLength(HttpContentRange range, int length) {
        if (!HttpContentRange.matchesLength(range.length(), length, true)) {
            throw new HttpProtocolException("206 content does not match its byte range");
        }
    }

    private static byte[] decodeCodings(byte[] body, List<String> transfer, List<String> content, int limit) {
        if (transfer.isEmpty() && content.isEmpty()) {
            return body;
        }
        List<HttpBodyCoding> order = new ArrayList<>();
        appendDecodingOrder(order, transfer);
        appendDecodingOrder(order, content);
        if (order.isEmpty()) {
            return body;
        }

        ByteArrayOutputStream output = new ByteArrayOutputStream(Math.min(limit, body.length));
        byte[] scratch = new byte[Math.min(limit, 8192)];
        ByteBuf source = ByteBuf.wrap(ByteBuffer.wrap(body).asReadOnlyBuffer());
        try (DecodingStream decoder = HttpBodyCodingDecoder.openStream(order, limit, chunk -> {
            int end = chunk.readableBytes();
            for (int offset = 0; offset < end; ) {
                int count = Math.min(scratch.length, end - offset);
                chunk.getBytes(offset, scratch, 0, count);
                output.write(scratch, 0, count);
                offset += count;
            }
        })) {
            decoder.accept(source);
            decoder.finish();
            return output.toByteArray();
        } finally {
            source.release();
        }
    }

    private static void appendDecodingOrder(List<HttpBodyCoding> order, List<String> fields) {
        for (int field = fields.size() - 1; field >= 0; field--) {
            String[] codings = StringUtils.split(fields.get(field), ',');
            for (int i = codings.length - 1; i >= 0; i--) {
                String coding = StringUtils.strip(codings[i], " \t");
                if (StringUtils.isEmpty(coding) || StringUtils.equalsIgnoreCase(HttpHeaderValues.IDENTITY, coding)) {
                    continue;
                }
                HttpBodyCoding supported = HttpBodyCoding.fromToken(coding);
                if (supported == null) {
                    throw new HttpProtocolException("unsupported " + coding + " coding in a 206 response");
                }
                order.add(supported);
            }
        }
    }

    /** Returns whether the response carries a multipart envelope. */
    public boolean multipart() {
        return this.multipart;
    }

    /** Returns the received ranges in their wire order. */
    public List<Part> parts() {
        return this.parts;
    }

    /** Metadata and content of one received range. */
    public static final class Part {
        private final byte[]           content;
        private final int              bodyOffset;
        private final int              length;
        private final String           contentType;
        private final String           contentRange;
        private final HttpContentRange range;

        private Part(byte[] content, int bodyOffset, int length, String contentType, String contentRange, HttpContentRange range) {
            this.content = content;
            this.bodyOffset = bodyOffset;
            this.length = length;
            this.contentType = contentType;
            this.contentRange = contentRange;
            this.range = range;
        }

        /** Returns the received Content-Range field value. */
        public String contentRange() {
            return this.contentRange;
        }

        /** Returns the optional Content-Type of this range. */
        public String contentType() {
            return this.contentType;
        }

        /** Returns the range-unit token as received. */
        public String rangeUnit() {
            return this.range.unit();
        }

        /** Returns the inclusive first byte offset as decimal text, or {@code null} for an extension unit. */
        public String firstByte() {
            return this.range.first();
        }

        /** Returns the inclusive last byte offset as decimal text, or {@code null} for an extension unit. */
        public String lastByte() {
            return this.range.last();
        }

        /** Returns the complete byte length as decimal text, or {@code null} if unavailable. */
        public String completeLength() {
            return this.range.complete();
        }

        /** Returns the offset within the inspected content after removal of any envelope codings. */
        public int bodyOffset() {
            return this.bodyOffset;
        }

        /** Returns the number of content octets available for this part. */
        public int length() {
            return this.length;
        }

        /** Returns a copy of the selected representation octets, including any representation coding. */
        public byte[] bodyBytes() {
            return Arrays.copyOfRange(this.content, this.bodyOffset, this.bodyOffset + this.length);
        }
    }
}
