/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.IOException;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpContentRange;
import net.hasor.neta.codec.http.headers.HttpMediaType;
import net.hasor.neta.codec.http.headers.HttpRange;

/** Request fields relevant to range response admission at the servlet origin. */
final class HttpRangeRequest {
    private static final HttpRangeRequest WITHOUT_RANGE = new HttpRangeRequest(null, List.of());

    private final String       range;
    private final List<String> validators;

    private HttpRangeRequest(String range, List<String> validators) {
        this.range = range;
        this.validators = validators;
    }

    public static HttpRangeRequest capture(HttpRequest request, HttpHeaders headers) {
        HttpVersion version = request.protocolVersion();
        if (!HttpVersion.HTTP_1_0.equals(version) && !HttpVersion.HTTP_1_1.equals(version) && !HttpVersion.HTTP_2_0.equals(version)) {
            return null;
        }

        if (!HttpMethod.GET.equals(request.method()) || !headers.containsHeader(HttpHeaderNames.RANGE)) {
            return WITHOUT_RANGE;
        }
        List<String> ranges = headers.getValues(HttpHeaderNames.RANGE);
        if (ranges.size() != 1) {
            return WITHOUT_RANGE;
        }
        return new HttpRangeRequest(ranges.get(0), headers.getValues(HttpHeaderNames.IF_RANGE));
    }

    public void validateResponse(HttpHeaders headers) throws IOException {
        HttpRange requested = HttpRange.parse(this.range);
        if (requested == null) {
            throw new IOException("A 206 response requires a valid Range on GET");
        }
        if (!requested.potentiallySatisfiable()) {
            throw new IOException("A 206 response requires a satisfiable Range on GET");
        }

        String type = HttpMediaType.baseType(headers.getString(HttpHeaderNames.CONTENT_TYPE));
        if (requested.count() == 1 && StringUtils.equalsIgnoreCase("multipart/byteranges", type)) {
            throw new IOException("A multipart 206 response requires more than one requested range");
        }

        this.validateIfRange(headers);
    }

    static void validateUnsatisfiedResponse(HttpHeaders headers) throws IOException {
        try {
            HttpContentRange.validateForUnsatisfiedResponse(headers.getString(HttpHeaderNames.CONTENT_RANGE));
        } catch (HttpProtocolStateException invalid) {
            throw new IOException(invalid.getMessage(), invalid);
        }
    }

    private void validateIfRange(HttpHeaders headers) throws IOException {
        if (this.validators.isEmpty()) {
            return;
        }
        if (this.validators.size() != 1) {
            throw new IOException("A 206 response cannot satisfy multiple If-Range validators");
        }

        if (!HttpHeaderUtils.matchesIfRange(this.validators.get(0), headers)) {
            throw new IOException("A 206 response requires a valid If-Range validator matching the selected representation");
        }
    }

}
