/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.*;

/** Checks a request's origin, expectations, and body framing before application dispatch. */
final class HttpRequestAdmission {
    private HttpRequestAdmission() {
    }

    public static HttpStatus check(ProtoContext context, boolean secure, HttpRequest request, HttpHeaders headers, int maxContentLength) {
        if (!HttpsOriginAuthorization.accepts(context, secure, request, headers)) {
            return HttpStatus.MISDIRECTED_REQUEST;
        }

        long contentLength = headers != null ? headers.getLong(HttpHeaderNames.CONTENT_LENGTH, -1) : -1;
        HttpStatus expectation = HttpHeaderUtils.evaluateRequestExpectation(headers);
        if (expectation == HttpStatus.EXPECTATION_FAILED) {
            return expectation;
        }
        if (HttpHeaderUtils.hasUnsupportedTransferCoding(headers)) {
            return HttpStatus.NOT_IMPLEMENTED;
        }
        if (maxContentLength > 0 && contentLength > maxContentLength) {
            return HttpStatus.REQUEST_ENTITY_TOO_LARGE;
        }

        return HttpVersion.HTTP_1_0.equals(request.protocolVersion()) ? null : expectation;
    }
}
