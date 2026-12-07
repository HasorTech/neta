/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
/**
 * HTTP/2 stream state machine defined by RFC 9113 Section 5.1.
 * <p>
 * Legend:
 * <pre>
 *   H  = HEADERS frame that opens the stream
 *   PP = PUSH_PROMISE that reserves the stream
 * </pre>
 * The main legal transitions are shown below:
 * <pre>
 *   idle -- send H / recv H --> open
 *   idle -- send PP --> reserved (local)  -- send H --> half-closed (remote)
 *   idle -- recv PP --> reserved (remote) -- recv H --> half-closed (local)
 *   open -- send END_STREAM --> half-closed (local)  -- recv END_STREAM --> closed
 *   open -- recv END_STREAM --> half-closed (remote) -- send END_STREAM --> closed
 *   Any reserved or active stream -- send / recv RST_STREAM --> closed
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
public enum Http2StreamState {
    /** The stream has not been opened yet. */
    IDLE,
    /** The local endpoint reserved the stream through PUSH_PROMISE. */
    RESERVED_LOCAL,
    /** The remote endpoint reserved the stream through PUSH_PROMISE. */
    RESERVED_REMOTE,
    /** The stream is open and can send or receive frames. */
    OPEN,
    /** The local endpoint has sent END_STREAM and may only continue receiving. */
    HALF_CLOSED_LOCAL,
    /** The remote endpoint has sent END_STREAM and may only continue sending. */
    HALF_CLOSED_REMOTE,
    /** The stream is closed. */
    CLOSED
}
