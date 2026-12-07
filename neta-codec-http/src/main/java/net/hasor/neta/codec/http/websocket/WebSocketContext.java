/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.List;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;

/**
 * Context object representing the parsed websocket handshake result.
 * <p>
 * Exposes handshake results, negotiated sub-protocol, version, request path,
 * and extension information to later pipeline stages and routing logic.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
public interface WebSocketContext {
    /**
     * Return {@code true} after the websocket opening handshake completes.
     */
    boolean isReady();

    /**
     * Return {@code true} when the current endpoint is the server side.
     */
    boolean server();

    /**
     * Return {@code true} when the current endpoint is the client side.
     */
    boolean isClient();

    /**
     * Return the sub-protocol negotiated from the {@code Sec-WebSocket-Protocol} header.
     * Returns {@code null} if no sub-protocol was negotiated.
     */
    String subProtocol();

    /**
     * Return the websocket version number.
     * For example, RFC 6455 corresponds to version 13.
     */
    int version();

    /** Returns the actual opening HTTP request method, or null if unavailable. */
    HttpMethod requestMethod();

    /** Returns the opening HTTP version, distinct from the WebSocket version, or null if unavailable. */
    HttpVersion requestProtocolVersion();

    /** Returns the opening request's target scheme, or null when not supplied by the request. */
    String requestScheme();

    /**
     * Return the original target from the handshake request, such as {@code "/chat?room=1"}.
     * Query strings and absolute-form targets are preserved without decoding.
     * This value becomes available after the handshake completes.
     * @return request target, or {@code null} if unavailable
     */
    String requestPath();

    /**
     * Return the request Host header captured from the opening handshake.
     * @return request Host header, or {@code null} if unavailable
     */
    String requestHost();

    /**
     * Return the request Origin header captured from the opening handshake.
     * @return request Origin header, or {@code null} if unavailable
     */
    String requestOrigin();

    /**
     * Return the negotiated extension string in comma-separated form,
     * for example {@code "permessage-deflate"}; returns {@code null} if no
     * extensions were negotiated.
     */
    String extensions();

    /**
     * Return structured extension negotiation results; returns an empty list if no extensions were negotiated.
     */
    List<WebSocketExtensionResult> extensionList();

    /**
     * Return {@code true} when an extension with the specified name was negotiated successfully.
     * @param name extension name
     * @return {@code true} if the extension was negotiated successfully
     */
    boolean hasExtension(String name);
}
