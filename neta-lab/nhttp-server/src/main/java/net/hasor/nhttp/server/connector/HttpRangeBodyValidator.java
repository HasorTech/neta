/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.HttpBodyCodingDecoder.DecodingStream;
import net.hasor.neta.codec.http.headers.HttpContentRange;
import net.hasor.neta.codec.http.multipart.MultipartLimits;

/** Checks the representation of a 206 response as the servlet writes it. */
final class HttpRangeBodyValidator implements AutoCloseable {
    private final MultipartRangeValidator multipart;
    private final long                    rangeLength;
    private final DecodingStream          decoder;
    private       long                    decodedLength;
    private       long                    remainingContentLength;

    static HttpRangeBodyValidator create(HttpHeaders headers) {
        String contentRange = headers.getString(HttpHeaderNames.CONTENT_RANGE);
        String boundary = HttpHeaderUtils.partialContentBoundary(headers.getString(HttpHeaderNames.CONTENT_TYPE), contentRange);
        long rangeLength = boundary == null ? HttpContentRange.parse(contentRange).length() : -1;
        if (boundary == null && rangeLength < 0) {
            return null; // An extension unit can define its own length semantics.
        }

        List<HttpBodyCoding> order = new ArrayList<>();
        if (boundary != null && !appendCodings(order, headers.getValues(HttpHeaderNames.CONTENT_ENCODING), HttpHeaderValues.IDENTITY)) {
            return null;
        }
        if (!appendCodings(order, headers.getValues(HttpHeaderNames.TRANSFER_ENCODING), HttpHeaderValues.CHUNKED)) {
            return null;
        }
        // Remove transfer codings first, then the outer MIME envelope's content codings.
        Collections.reverse(order);

        MultipartRangeValidator multipart = boundary == null ? null : new MultipartRangeValidator(boundary, MultipartLimits.DEFAULT.maxHeaderBytes());
        return new HttpRangeBodyValidator(multipart, rangeLength, headers.getLong(HttpHeaderNames.CONTENT_LENGTH, -1), order);
    }

    private static boolean appendCodings(List<HttpBodyCoding> order, List<String> fields, String ignoredCoding) {
        for (String field : fields) {
            for (String item : StringUtils.split(field, ',')) {
                String token = StringUtils.strip(item, " \t");
                if (StringUtils.isEmpty(token) || StringUtils.equalsIgnoreCase(ignoredCoding, token)) {
                    continue;
                }

                HttpBodyCoding coding = HttpBodyCoding.fromToken(token);
                if (coding == null) {
                    return false;
                }
                order.add(coding);
            }
        }
        return true;
    }

    private HttpRangeBodyValidator(MultipartRangeValidator multipart, long rangeLength, long contentLength, List<HttpBodyCoding> order) {
        this.multipart = multipart;
        this.rangeLength = rangeLength;
        this.remainingContentLength = contentLength;
        this.decoder = order.isEmpty() ? null : HttpBodyCodingDecoder.openStream(order, 0, this::checkDecoded);
    }

    boolean accept(ByteBuf body, boolean last) {
        if (this.decoder == null) {
            this.checkDecoded(body);
        } else {
            this.decoder.accept(body);
        }

        if (this.remainingContentLength >= 0) {
            this.remainingContentLength -= body.readableBytes();
        }
        // HTTP/1 fixed-length readers complete as soon as the advertised byte count is sent.
        if (!last && this.remainingContentLength != 0) {
            return false;
        }

        this.finish();
        return true;
    }

    private void finish() {
        if (this.decoder != null) {
            this.decoder.finish();
        }
        if (this.multipart != null) {
            this.multipart.finish();
        } else if (!HttpContentRange.matchesLength(this.rangeLength, this.decodedLength, true)) {
            throw new HttpProtocolStateException("HTTP content does not match the 206 byte range");
        }
    }

    @Override
    public void close() {
        if (this.decoder != null) {
            this.decoder.close();
        }
    }

    private void checkDecoded(ByteBuf data) {
        if (this.multipart != null) {
            this.multipart.accept(data);
            return;
        }
        int size = data.readableBytes();
        if (size > Long.MAX_VALUE - this.decodedLength || !HttpContentRange.matchesLength(this.rangeLength, this.decodedLength + size, false)) {
            throw new HttpProtocolStateException("HTTP content does not match the 206 byte range");
        }
        this.decodedLength += size;
    }
}
