/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.io.IOException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpVersion;

/**
 * Protocol-aware response writer, abstracting the difference between HTTP/1.1 and HTTP/2.
 *
 * <p>Created by the connector for each request and injected into
 * each request's {@code RequestContext}. {@code InternalServletResponse} writes through this
 * interface without needing to know the underlying protocol.</p>
 *
 * <p><b>HTTP/1.1 behaviour</b></p>
 * <ul>
 *   <li>{@code sendHeaders(streaming=true)} adds {@code Transfer-Encoding: chunked}</li>
 *   <li>{@code sendContent(buf, last=true)} sends the terminating zero-length chunk</li>
 * </ul>
 *
 * <p><b>HTTP/2 behaviour</b></p>
 * <ul>
 *   <li>{@code sendHeaders()} sends a HEADERS frame</li>
 *   <li>{@code sendContent(buf, last=true)} sends a DATA frame with END_STREAM flag</li>
 *   <li>No {@code Transfer-Encoding: chunked} is ever added</li>
 * </ul>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public interface ResponseSink {

    /**
     * Sends the response headers.
     * Informational responses other than 101 are complete, bodyless messages and do not
     * commit the final response; no {@link #sendContent} call is needed for them.
     * The streaming flag only applies to the final response.
     * Capacity is checked before encoding, including for bodyless and informational responses.
     * Business-thread waits are bounded; protocol callbacks and Neta I/O threads never wait.
     *
     * @param statusCode HTTP status code
     * @param headers    response headers (may be modified by this method for protocol framing)
     * @param streaming  if {@code true}, prepare for follow-up {@link #sendContent} calls;
     *                   HTTP/1.1 impl adds {@code Transfer-Encoding: chunked},
     *                   HTTP/2 impl leaves headers as-is
     * @throws IOException if output capacity cannot be obtained or the active send is cancelled;
     *                     the failed response cannot be retried
     */
    void sendHeaders(int statusCode, HttpHeaders headers, boolean streaming) throws IOException;

    /**
     * Sends a body data chunk.
     * <p>Transfers ownership of {@code content}, including failure paths. The server may split
     * it into bounded chunks. Capacity waits are bounded on business threads and are never
     * performed inside a protocol callback or on a Neta I/O executor thread.</p>
     *
     * @param content response body bytes; may be {@code null} or empty when {@code last=true}
     *                to signal end-of-stream without data
     * @param last    if {@code true} this is the final chunk:
     *                HTTP/1.1 sends a zero-length terminating chunk;
     *                HTTP/2 sets the END_STREAM flag on the DATA frame
     * @throws IOException if output capacity cannot be obtained or the active send is cancelled;
     *                     a partially sent response cannot be retried
     */
    void sendContent(ByteBuf content, boolean last) throws IOException;

    /** Flushes pending data to the network layer. */
    void flush();

    /** Returns whether HEAD content is suppressed by this sink. */
    default boolean suppressesHeadBody() {
        return false;
    }

    /** Returns the HTTP protocol version for this response stream. */
    HttpVersion protocolVersion();
}
