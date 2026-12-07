/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.cookie.Cookie;
import net.hasor.neta.codec.http.cookie.DefaultCookie;
import net.hasor.neta.codec.http.cookie.ServerCookieEncoder;
import net.hasor.nhttp.server.HttpSession;
import net.hasor.nhttp.server.ResponseOutputLimits;
import net.hasor.nhttp.server.ServletResponse;
import net.hasor.nhttp.server.connector.ResponseSink;

/**
 * {@link ServletResponse} implementation that writes through a {@link ResponseSink},
 * supporting both buffered (full) and streaming response modes.
 *
 * <h3>Buffered mode (default)</h3>
 * <p>All body writes accumulate in an in-memory buffer. When {@link #commit()} is called
 * (typically by the container after the servlet returns), the complete body is sent as a
 * single non-chunked response with a {@code Content-Length} header. The server's
 * {@code responseBufferLimit} bounds this local buffer (default 1 MiB); overflow
 * throws IOException without committing headers or accepting a partial write.</p>
 *
 * <h3>Streaming mode</h3>
 * <p>Streaming mode is entered when:
 * <ul>
 *   <li>{@link #startStreaming()} is called explicitly, or</li>
 *   <li>{@link OutputStream#flush()} is called on the stream returned by {@link #getOutputStream()}.</li>
 * </ul>
 * On transition, headers are sent immediately via
 * {@link ResponseSink#sendHeaders(int, net.hasor.neta.codec.http.HttpHeaders, boolean) sendHeaders(status, headers, true)}.
 * Any bytes that have already accumulated in the buffer are flushed as the first chunk.
 * Subsequent writes automatically drain full bounded chunks; {@link #flushBuffer()} also sends
 * a partial chunk. String writes encode incrementally rather than allocating the whole UTF-8 body.
 * {@link #commit()} sends the terminal chunk (possibly empty) with {@code last=true}.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class InternalServletResponse implements ServletResponse {

    private final ResponseSink          responseSink;
    private final String                serverName;
    private final Consumer<HttpHeaders> responseHeaderPolicy;
    private final DefaultHttpHeaders    headers    = new DefaultHttpHeaders();
    private final int                   responseBufferLimit;
    private final int                   streamingChunkBytes;
    private final long                  writeTimeoutMillis;
    private final ReentrantLock         outputLock = new ReentrantLock();
    private       ResponseBuffer        bodyBuffer;

    private          int         statusCode = 200;
    private volatile boolean     committed  = false;
    private volatile boolean     streaming  = false;
    private volatile boolean     terminated = false;
    private          HttpSession session;
    private          boolean     headRepresentationRendered;

    /**
     * Output stream returned to callers. Delegates to {@link #bodyBuffer}; its
     * {@link OutputStream#flush()} triggers {@link #flushBuffer()} (auto-start streaming).
     */
    private final OutputStream outputStream = new OutputStream() {
        @Override
        public void write(int b) throws IOException {
            writeByte(b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            InternalServletResponse.this.write(Objects.requireNonNull(b), off, len);
        }

        @Override
        public void flush() throws IOException {
            flushBuffer();
        }
    };

    /**
     * @param responseSink protocol-aware response writer (HTTP/1.1 or HTTP/2)
     * @param serverName   value for the {@code Server} response header; {@code null} to omit
     */
    public InternalServletResponse(ResponseSink responseSink, String serverName) {
        this(responseSink, serverName, 1024 * 1024);
    }

    /** Creates a response with a positive local body buffer limit, independent of total streamed size. */
    public InternalServletResponse(ResponseSink responseSink, String serverName, int responseBufferLimit) {
        this(responseSink, serverName, responseBufferLimit, ResponseOutputLimits.DEFAULT);
    }

    /** Uses the same chunk and wait policy as the connector's output admission. */
    public InternalServletResponse(ResponseSink responseSink, String serverName, int responseBufferLimit, ResponseOutputLimits outputLimits) {
        this(responseSink, serverName, responseBufferLimit, outputLimits, null);
    }

    /** Supplies a container-owned policy for the final response headers. */
    public InternalServletResponse(ResponseSink responseSink, String serverName, int responseBufferLimit, ResponseOutputLimits outputLimits, Consumer<HttpHeaders> responseHeaderPolicy) {
        if (responseBufferLimit <= 0) {
            throw new IllegalArgumentException("response buffer limit must be > 0");
        }

        this.responseSink = Objects.requireNonNull(responseSink);
        this.serverName = serverName;
        this.responseHeaderPolicy = responseHeaderPolicy;
        this.responseBufferLimit = responseBufferLimit;

        this.streamingChunkBytes = Math.min(responseBufferLimit, outputLimits.getChunkBytes());
        this.writeTimeoutMillis = outputLimits.getWriteTimeoutMillis();
        this.bodyBuffer = new ResponseBuffer(responseBufferLimit);
    }

    // =========================================================================
    // Status
    // =========================================================================

    @Override
    public int getStatus() {
        return this.statusCode;
    }

    @Override
    public void setStatus(int statusCode) {
        checkNotCommitted();
        this.statusCode = statusCode;
    }

    // =========================================================================
    // Headers
    // =========================================================================

    @Override
    public void setHeader(String name, String value) {
        checkNotCommitted();
        this.headers.setHeader(name, prepareHeaderValue(name, value));
    }

    @Override
    public void addHeader(String name, String value) {
        checkNotCommitted();
        this.headers.addHeader(name, prepareHeaderValue(name, value));
    }

    private String prepareHeaderValue(String name, String value) {
        HttpVersion version = this.responseSink.protocolVersion();
        if (!HttpVersion.HTTP_1_0.equals(version) && !HttpVersion.HTTP_1_1.equals(version) && !HttpVersion.HTTP_2_0.equals(version)) {
            return value;
        }
        return HttpHeaderUtils.normalizeResponseFieldValue(name, value);
    }

    @Override
    public String getHeader(String name) {
        return this.headers.getString(name);
    }

    @Override
    public Collection<String> getHeaders(String name) {
        return this.headers.getValues(name);
    }

    @Override
    public Collection<String> getHeaderNames() {
        return this.headers.headerNames();
    }

    @Override
    public boolean containsHeader(String name) {
        return this.headers.containsHeader(name);
    }

    @Override
    public String getContentType() {
        return this.headers.getString(HttpHeaderNames.CONTENT_TYPE);
    }

    @Override
    public void setContentType(String type) {
        checkNotCommitted();
        this.headers.setHeader(HttpHeaderNames.CONTENT_TYPE, type);
    }

    @Override
    public void setContentLength(long length) {
        checkNotCommitted();
        if (length < 0) {
            this.headers.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
        } else {
            this.headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Long.toString(length));
        }
    }

    // =========================================================================
    // Cookies
    // =========================================================================

    @Override
    public void addCookie(Cookie cookie) {
        checkNotCommitted();
        this.headers.addHeader(HttpHeaderNames.SET_COOKIE, ServerCookieEncoder.encode(cookie));
    }

    // =========================================================================
    // Body writes
    // =========================================================================

    @Override
    public OutputStream getOutputStream() {
        return this.outputStream;
    }

    @Override
    public void write(String content) throws IOException {
        if (content == null) {
            return;
        }

        lockOutput();
        try {
            synchronized (this) {
                checkBodyOpen();
                if (!this.streaming) {
                    byte[] bytes = encodeBody(content, this.responseBufferLimit - this.bodyBuffer.size());
                    this.bodyBuffer.append(bytes, 0, bytes.length);
                    return;
                }
            }

            CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPLACE).onUnmappableCharacter(CodingErrorAction.REPLACE);
            CharBuffer input = CharBuffer.wrap(content);
            ByteBuffer encoded = ByteBuffer.allocate(Math.max(4, this.streamingChunkBytes));
            CoderResult result;
            do {
                result = encoder.encode(input, encoded, true);
                if (result.isError()) {
                    result.throwException();
                }
                writeStreamingBytes(encoded.array(), 0, encoded.position());
                encoded.clear();
            } while (result.isOverflow());
            do {
                result = encoder.flush(encoded);
                if (result.isError()) {
                    result.throwException();
                }
                writeStreamingBytes(encoded.array(), 0, encoded.position());
                encoded.clear();
            } while (result.isOverflow());
        } catch (IOException failure) {
            if (this.streaming) {
                release();
            }
            throw failure;
        } finally {
            this.outputLock.unlock();
        }
    }

    @Override
    public void write(byte[] content) throws IOException {
        if (content != null) {
            write(content, 0, content.length);
        }
    }

    @Override
    public void write(byte[] content, int offset, int length) throws IOException {
        if (content == null) {
            return;
        }

        Objects.checkFromIndexSize(offset, length, content.length);
        lockOutput();
        try {
            synchronized (this) {
                checkBodyOpen();
                if (!this.streaming) {
                    this.bodyBuffer.append(content, offset, length);
                    return;
                }
            }
            writeStreamingBytes(content, offset, length);
        } catch (IOException failure) {
            if (this.streaming) {
                release();
            }
            throw failure;
        } finally {
            this.outputLock.unlock();
        }
    }

    private void writeStreamingBytes(byte[] content, int offset, int length) throws IOException {
        while (length > 0) {
            boolean flush;
            synchronized (this) {
                checkBodyOpen();
                int count = Math.min(length, this.streamingChunkBytes - this.bodyBuffer.size());
                this.bodyBuffer.append(content, offset, count);
                offset += count;
                length -= count;
                flush = this.bodyBuffer.size() == this.streamingChunkBytes;
            }
            if (flush) {
                flushBodyBuffer();
            }
        }
    }

    private void writeByte(int value) throws IOException {
        lockOutput();
        try {
            boolean flush;
            synchronized (this) {
                checkBodyOpen();
                this.bodyBuffer.append(value);
                flush = this.streaming && this.bodyBuffer.size() == this.streamingChunkBytes;
            }
            if (flush) {
                flushBodyBuffer();
            }
        } catch (IOException failure) {
            if (this.streaming) {
                release();
            }
            throw failure;
        } finally {
            this.outputLock.unlock();
        }
    }

    private void lockOutput() throws IOException {
        if (this.outputLock.isHeldByCurrentThread()) {
            throw new IOException("Reentrant response output cannot overtake the active writer");
        }
        if (this.outputLock.tryLock()) {
            return;
        }

        if (NetChannel.isCurrentThreadInIoThread() || NetChannel.isCurrentThreadInPipeline() || Thread.holdsLock(this)) {
            throw new IOException("Concurrent response output cannot wait in this callback");
        }

        try {
            if (!this.outputLock.tryLock(this.writeTimeoutMillis, TimeUnit.MILLISECONDS)) {
                throw new IOException("Concurrent response output did not become available");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted waiting for the response writer");
            interrupted.initCause(failure);
            throw interrupted;
        }
    }

    // =========================================================================
    // Redirect & Error
    // =========================================================================

    @Override
    public void sendRedirect(String location) throws IOException {
        checkNotCommitted();
        String value = prepareHeaderValue(HttpHeaderNames.LOCATION, location);
        this.statusCode = 302;
        this.headers.setHeader(HttpHeaderNames.LOCATION, value);
        commit();
    }

    @Override
    public void sendError(int statusCode) throws IOException {
        sendError(statusCode, HttpStatus.valueOf(statusCode).reasonPhrase());
    }

    @Override
    public void sendError(int statusCode, String message) throws IOException {
        synchronized (this) {
            checkNotCommitted();
            // Reject before replacing a recoverable, uncommitted response.
            if (message != null && message.length() > this.responseBufferLimit) {
                throw new IOException("Response body buffer limit exceeded: " + this.responseBufferLimit);
            }

            String errorBody = "<html><body><h1>" + statusCode + " " + htmlEscape(message) + "</h1></body></html>";
            byte[] bytes = encodeBody(errorBody, this.responseBufferLimit);
            this.statusCode = statusCode;
            this.bodyBuffer.reset();
            this.headers.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
            this.bodyBuffer.append(bytes, 0, bytes.length);
            setContentType(HttpHeaderValues.TEXT_HTML + "; charset=UTF-8");
        }
        commit();
    }

    // =========================================================================
    // State
    // =========================================================================

    @Override
    public boolean isCommitted() {
        return this.committed;
    }

    @Override
    public boolean isStreaming() {
        return this.streaming;
    }

    // =========================================================================
    // Streaming
    // =========================================================================

    /**
     * Switches this response to streaming mode and sends the HTTP response headers
     * immediately. Any bytes already in the body buffer are sent as the first data chunk.
     *
     * @throws IllegalStateException if the response has already been committed
     * @throws IOException           if the response body has been terminated
     */
    @Override
    public void startStreaming() throws IOException {
        lockOutput();
        try {
            startStreamingLocked();
        } catch (IOException failure) {
            if (this.streaming) {
                release();
            }
            throw failure;
        } finally {
            this.outputLock.unlock();
        }
    }

    private void startStreamingLocked() throws IOException {
        synchronized (this) {
            checkBodyOpen();
            if (this.streaming) {
                return;
            }

            checkNotCommitted();
            this.streaming = true;
            this.committed = true;
        }

        injectServerHeaders();
        this.responseSink.sendHeaders(this.statusCode, this.headers, true);

        // flush any bytes already in the buffer as the first chunk
        flushBodyBuffer();
    }

    /**
     * Flushes the current body buffer to the client.
     * If not yet streaming, implicitly enters streaming mode first.
     *
     * @throws IOException if the response body has been terminated
     */
    @Override
    public void flushBuffer() throws IOException {
        lockOutput();
        try {
            checkBodyOpen();
            if (!this.streaming) {
                startStreamingLocked();
                return;
            }

            flushBodyBuffer();
            this.responseSink.flush();
        } catch (IOException failure) {
            if (this.streaming) {
                release();
            }
            throw failure;
        } finally {
            this.outputLock.unlock();
        }
    }

    // =========================================================================
    // Commit (called by container after dispatch)
    // =========================================================================

    /**
     * Finalises the response.
     *
     * <ul>
     *   <li>If in streaming mode: flushes any remaining buffered bytes and sends the
     *       terminal (last) chunk, marking the end of the response body.</li>
     *   <li>If in buffered mode: injects standard headers, computes Content-Length,
     *       sends headers, and sends the entire body as a single chunk.</li>
     * </ul>
     *
     * <p>Idempotent: calling this method more than once is safe.</p>
     */
    public void commit() throws IOException {
        if (this.terminated) {
            return;
        }

        lockOutput();
        try {
            commitLocked();
        } finally {
            this.outputLock.unlock();
        }
    }

    private void commitLocked() throws IOException {
        byte[] body;
        boolean wasStreaming;
        boolean renderedHead;
        synchronized (this) {
            if (this.terminated) {
                return; // idempotent
            }

            this.committed = true;
            this.terminated = true;
            wasStreaming = this.streaming;
            renderedHead = this.headRepresentationRendered;
            try {
                body = this.bodyBuffer.toByteArray();
            } finally {
                this.bodyBuffer = null;
            }
        }

        if (wasStreaming) {
            this.responseSink.sendContent(body.length > 0 ? ByteBuf.wrap(body) : null, true);
            return;
        }

        // --- Buffered mode ---
        injectServerHeaders();

        if (this.statusCode < 200 || this.statusCode == 204) {
            this.headers.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
        } else if (this.statusCode != 304 && !this.headers.containsHeader(HttpHeaderNames.CONTENT_LENGTH) && (body.length > 0 || renderedHead || !this.responseSink.suppressesHeadBody())) {
            // Default HEAD rendering can establish an empty representation; a metadata-only handler cannot.
            this.headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
        }

        this.responseSink.sendHeaders(this.statusCode, this.headers, false);

        ByteBuf content = (body.length > 0) ? ByteBuf.wrap(body) : null;
        this.responseSink.sendContent(content, true);
    }

    // =========================================================================
    // Container accessors
    // =========================================================================

    /**
     * Ends container ownership of the response body after its callbacks return.
     * Discards unsent bytes without producing output; readable response metadata is preserved.
     */
    public synchronized void release() {
        this.terminated = true;
        this.bodyBuffer = null;
    }

    /** Clears an uncommitted response before the container dispatches an error handler. */
    public synchronized void reset() {
        checkNotCommitted();
        this.bodyBuffer.reset();
        this.headers.clearHeader();
        this.statusCode = 200;
        this.session = null;
        this.headRepresentationRendered = false;
    }

    /** Tracks whether the current dispatch has rendered the GET representation for HEAD. */
    public synchronized void setHeadRepresentationRendered(boolean rendered) {
        if (!this.committed && !this.terminated && this.responseSink.suppressesHeadBody()) {
            this.headRepresentationRendered = rendered;
        }
    }

    /** Associates the resolved session with this response (used for session cookie injection). */
    public void setSession(HttpSession session) {
        this.session = session;
    }

    /**
     * Returns the mutable response-header map.
     *
     * <p>Intended for use by the container layer only (e.g. to pass to
     * {@link net.hasor.nhttp.server.cors.CorsUtil} overloads that accept
     * {@link net.hasor.neta.codec.http.HttpHeaders} directly). Must not be called
     * after the response has been committed.</p>
     */
    public DefaultHttpHeaders getResponseHeaders() {
        return this.headers;
    }

    // =========================================================================
    // Internal helpers
    // =========================================================================

    /** Sends accumulated body buffer bytes as a content chunk. */
    private void flushBodyBuffer() throws IOException {
        int offset = 0;
        while (true) {
            byte[] bytes;
            boolean drained;
            synchronized (this) {
                checkBodyOpen();
                int size = Math.min(this.streamingChunkBytes, this.bodyBuffer.size() - offset);
                bytes = this.bodyBuffer.copyRange(offset, size);
                offset += size;
                drained = offset == this.bodyBuffer.size();
                if (drained) {
                    this.bodyBuffer.resetForStreaming(this.streamingChunkBytes);
                }
            }
            // The output lock preserves the prefix; cancellation may discard it during this wait.
            ByteBuf content = bytes.length > 0 ? ByteBuf.wrap(bytes) : null;
            this.responseSink.sendContent(content, false);
            if (drained) {
                return;
            }
        }
    }

    private void checkBodyOpen() throws IOException {
        if (this.terminated) {
            throw new IOException("Response body has been terminated");
        }
    }

    private byte[] encodeBody(String content, int remaining) throws IOException {
        // UTF-8 uses at least one byte per UTF-16 code unit, including replacement of malformed input.
        if (content.length() > remaining) {
            throw new IOException("Response body buffer limit exceeded: " + this.responseBufferLimit);
        }

        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > remaining) {
            throw new IOException("Response body buffer limit exceeded: " + this.responseBufferLimit);
        }

        return bytes;
    }

    private static final class ResponseBuffer extends ByteArrayOutputStream {
        private int limit;

        private ResponseBuffer(int limit) {
            super(Math.min(256, limit));
            this.limit = limit;
        }

        private byte[] copyRange(int offset, int length) {
            return Arrays.copyOfRange(this.buf, offset, offset + length);
        }

        private void resetForStreaming(int chunkLimit) {
            this.reset();
            this.limit = Math.min(this.limit, chunkLimit);
            if (this.buf.length > this.limit) {
                this.buf = new byte[Math.min(256, this.limit)];
            }
        }

        private void append(int value) throws IOException {
            reserve(1);
            super.write(value);
        }

        private void append(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            reserve(length);
            super.write(bytes, offset, length);
        }

        private void reserve(int length) throws IOException {
            if (length > this.limit - this.count) {
                throw new IOException("Response body buffer limit exceeded: " + this.limit);
            }

            int required = this.count + length;
            if (required > this.buf.length) {
                int capacity = (int) Math.min(this.limit, Math.max(required, (long) this.buf.length * 2));
                this.buf = Arrays.copyOf(this.buf, capacity);
            }
        }
    }

    /** Injects {@code Server} header and session cookie if not already present. */
    private void injectServerHeaders() {
        if (this.responseHeaderPolicy != null) {
            this.responseHeaderPolicy.accept(this.headers);
        }

        if (this.serverName != null && !this.headers.containsHeader(HttpHeaderNames.SERVER)) {
            this.headers.setHeader(HttpHeaderNames.SERVER, this.serverName);
        }

        if (this.session != null && this.session.isNew()) {
            DefaultCookie sessionCookie = new DefaultCookie("NSESSIONID", this.session.getId());
            sessionCookie.setPath("/");
            sessionCookie.setHttpOnly(true);
            this.headers.addHeader(HttpHeaderNames.SET_COOKIE, ServerCookieEncoder.encode(sessionCookie));
        }
    }

    private void checkNotCommitted() {
        if (this.committed || this.terminated) {
            throw new IllegalStateException("Response has already been committed");
        }
    }

    private static String htmlEscape(String text) {
        if (text == null) {
            return "";
        }
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }
}
