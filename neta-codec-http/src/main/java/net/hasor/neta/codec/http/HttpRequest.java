/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
/**
 * Represents the request control data, separate from header fields and content.
 * <p>
 * In the current object model, the request start line is separated from the header section and body section. As a result, a decoded request emits
 * {@link HttpRequest} first, followed by zero or more {@link HttpHeaders} objects, one {@link LastHttpHeaders}, zero or more {@link HttpContent} objects,
 * optional {@link TrailerHttpHeaders}, and one {@link LastHttpContent}.
 * <pre>
 *   request-line = method SP request-target SP HTTP-version CRLF
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public interface HttpRequest extends HttpObject {
    /**
     * Returns the protocol version from the request line.
     * @return protocol version
     */
    HttpVersion protocolVersion();

    /**
     * Sets the protocol version in the request line.
     * @param version protocol version
     * @return this request object
     */
    HttpRequest protocolVersion(HttpVersion version);

    /**
     * Returns the request method from the request line.
     * @return request method
     */
    HttpMethod method();

    /**
     * Sets the request method in the request line, preserving its sensitivity.
     * @param method request method
     * @return this request object
     */
    HttpRequest method(HttpMethod method);

    /** Returns whether the method must be excluded from shared compression indexing. */
    boolean isMethodSensitive();

    /** Sets the method and its confidentiality attribute; this does not encrypt or redact it. */
    HttpRequest method(HttpMethod method, boolean sensitive);

    /**
     * Returns the request target from the request line.
     * @return request target
     */
    String uri();

    /**
     * Sets the request target in the request line, preserving its sensitivity.
     * @param uri request target
     * @return this request object
     */
    HttpRequest uri(String uri);

    /** Returns whether the request target must be excluded from shared compression indexing. */
    boolean isUriSensitive();

    /** Sets the target and its confidentiality attribute; this does not encrypt or redact it. */
    HttpRequest uri(String uri, boolean sensitive);

    /**
     * Returns the target URI scheme, or null when it has not been established or is absent (CONNECT).
     * HTTP/2 sending requires an established scheme except for classic CONNECT. An HTTP/1 absolute
     * request target supplies its own scheme during translation; transport security is not a default.
     */
    String scheme();

    /** Sets the target URI scheme, preserving its sensitivity; null clears the value. */
    HttpRequest scheme(String scheme);

    /** Returns whether the scheme must be excluded from shared compression indexing. */
    boolean isSchemeSensitive();

    /** Sets the scheme and its confidentiality attribute; this does not encrypt or redact it. */
    HttpRequest scheme(String scheme, boolean sensitive);
}
