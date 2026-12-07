/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;

/**
 * Read-only HTTP/1 connection context with message counters, codec progress, and transparent mode.
 * Look up this interface at the protocol root for the active HTTP/1 codec, or in its own protocol scope.
 */
public interface HttpContext {
    long sentRequests();

    long receivedResponses();

    long receivedRequests();

    long publishedResponses();

    boolean decodingRequest();

    boolean decodingResponse();

    boolean encodingRequest();

    boolean encodingResponse();

    /** Whether a received response requires the connection to close after the response. */
    boolean isClosingAfterResponse();

    /** Whether the response direction can carry opaque bytes, including an early 101. */
    boolean isTransparentMode();
}
