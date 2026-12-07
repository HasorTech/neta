/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import net.hasor.neta.codec.http.HttpContext;
import net.hasor.neta.codec.http.h2.Http2FrameStatus;

/** Server-side interpretation of codec progress for connection lifecycle decisions. */
public final class HttpCodecActivity {
    private HttpCodecActivity() {
    }

    public static boolean hasHttp1Exchange(HttpContext state) {
        boolean awaitingResponse = state.sentRequests() != state.receivedResponses() || state.receivedRequests() != state.publishedResponses();
        return awaitingResponse || state.decodingRequest() || state.decodingResponse() || state.encodingRequest() || state.encodingResponse();
    }

    public static boolean hasPendingFrames(Http2FrameStatus frames) {
        return frames.getInboundHeaderBlockStreamId() >= 0 || frames.getOutboundHeaderBlockStreamId() >= 0 || frames.getPendingControls() != 0 || frames.getPendingPrefaceFrames() != 0;
    }
}
