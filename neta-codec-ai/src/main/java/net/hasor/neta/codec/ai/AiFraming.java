/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
/** Byte stream framing. For an existing HTTP SSE pipeline use AiDecoder.sse() or AiEncoder.sse(). */
public enum AiFraming {
    /** UTF-8 JSON objects. Mark the final HTTP body chunk with ByteBuf.last(). */
    JSON,
    /** One compact JSON object per LF, as used by MCP and ACP over stdio. */
    JSON_LINES
}
