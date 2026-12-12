/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.h3.Http3ResetEvent;
import net.hasor.nhttp.server.ResponseOutputLimits;

/** One response owner shared by the request producer and its servlet writer. */
final class HttpResponseSink implements ResponseSink {
    private static final Logger                 logger = Logger.getLogger(HttpResponseSink.class);
    private final        ProtoContext           context;
    private final        HttpVersion            version;
    private final        long                   streamId;
    private final        NetChannel             channel;
    private final        ResponseOutputLimits   limits;
    private final        OutputBudget           budget;
    private final        HttpRangeRequest       rangeRequest;
    private final        HttpMethod             requestMethod;
    private final        ReentrantLock          writer = new ReentrantLock();
    private              int                    pendingBytes;
    // The channel monitor also serializes codec execution and connector rejection.
    private              boolean                headersSent;
    private              boolean                complete;
    private              boolean                rejected;
    private              boolean                cancelled;
    private              boolean                outputFailed;
    private              boolean                continueSent;
    private              HttpRangeBodyValidator partialBody;

    HttpResponseSink(ProtoContext context, HttpVersion version, long streamId, ResponseOutputLimits limits) {
        this(context, version, streamId, limits, null, null);
    }

    HttpResponseSink(ProtoContext context, HttpRequest request, HttpHeaders headers, ResponseOutputLimits limits) {
        this(context, request.protocolVersion(), request.streamId(), limits, HttpRangeRequest.capture(request, headers), request.method());
    }

    private HttpResponseSink(ProtoContext context, HttpVersion version, long streamId, ResponseOutputLimits limits, HttpRangeRequest rangeRequest, HttpMethod requestMethod) {
        this.context = context;
        this.version = version != null ? version : HttpVersion.HTTP_1_1;
        this.streamId = streamId;
        this.channel = (NetChannel) context.getChannel();
        this.limits = limits;
        this.rangeRequest = rangeRequest;
        this.requestMethod = requestMethod;

        synchronized (this.channel) {
            String key = OutputBudget.class.getName();
            OutputBudget existing = (OutputBudget) this.channel.getAttribute(key);
            if (existing == null) {
                existing = new OutputBudget(limits.getConnectionPendingBytes());
                this.channel.setAttribute(key, existing);
                this.channel.setSendBufferWatermarks(limits.getEncodedHighWatermark() / 2, limits.getEncodedHighWatermark());
                OutputBudget installed = existing;
                this.channel.onClose(ignored -> installed.signal());
            }
            this.budget = existing;
        }
    }

    void sendContinue() {
        try {
            synchronized (this.context.getChannel()) {
                boolean responseTerminal = this.rejected || this.outputFailed || this.complete;
                if (responseTerminal || this.headersSent || this.continueSent || HttpVersion.HTTP_1_0.equals(this.version)) {
                    return;
                }
                // Automatic Continue runs on the receive path and cannot wait for the peer.
                if (!this.channel.isWritable()) {
                    failOutput();
                    return;
                }

                this.continueSent = true;
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(this.version, HttpStatus.CONTINUE, ByteBuf.EMPTY);
                response.streamId(this.streamId);
                this.sendResponse(response).onFinal(sent -> {
                    if (sent.getCause() != null || sent.isCancelled()) {
                        failOutput();
                    }
                });
            }
        } catch (Throwable failure) {
            logger.warn("Failed to send 100-continue response", failure);
            this.context.getChannel().closeNow();
        } finally {
            this.context.flush();
        }
    }

    @Override
    public void sendHeaders(int statusCode, HttpHeaders headers, boolean streaming) throws IOException {
        long started = System.nanoTime();
        long timeout = TimeUnit.MILLISECONDS.toNanos(this.limits.getWriteTimeoutMillis());
        boolean mayWait = mayWaitForOutput();

        try {
            synchronized (this.channel) {
                if (this.rejected || this.outputFailed || this.complete) {
                    return;
                }
            }

            while (true) {
                long observed = this.budget.generation();
                Future<NetChannel> writable = null;
                synchronized (this.channel) {
                    boolean responseTerminal = this.rejected || this.outputFailed || this.complete;
                    if (responseTerminal || this.channel.isClose()) {
                        throw new IOException("Response output is closed");
                    }
                    if (this.headersSent) {
                        throw new IllegalStateException("Response headers have already been sent");
                    }
                    if (this.channel.isWritable()) {
                        Future<?> sent = encodeHeaders(statusCode, headers, streaming);
                        if (sent.getCause() != null || sent.isCancelled()) {
                            throw new IOException("Response encoding failed", sent.getCause());
                        }

                        return;
                    }

                    if (mayWait) {
                        writable = this.channel.whenWritable();
                        writable.onFinal(done -> {
                            if (!done.isCancelled()) {
                                this.budget.signal();
                            }
                        });
                    }
                }

                awaitCapacity(observed, writable, mayWait, started, timeout);
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            failOutput();
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted waiting for response output capacity");
            interrupted.initCause(failure);
            throw interrupted;
        } catch (IOException failure) {
            failOutput();
            throw failure;
        } finally {
            // Nested sends only enqueue while the channel monitor is held.
            this.context.flush();
        }
    }

    private Future<?> encodeHeaders(int statusCode, HttpHeaders headers, boolean streaming) throws IOException {
        if (statusCode >= 100 && statusCode < 200 && statusCode != 101) {
            DefaultFullHttpResponse information = new DefaultFullHttpResponse(this.version, HttpStatus.valueOf(statusCode), ByteBuf.EMPTY);
            information.streamId(this.streamId);
            try {
                information.appendHeaders(headers);
            } catch (RuntimeException | Error failure) {
                information.release();
                throw failure;
            }
            // An informational message does not commit the request's final response.
            return this.sendResponse(information);
        }

        this.validateOriginStatus(statusCode, headers);
        DefaultHttpResponse response = new DefaultHttpResponse(this.version, HttpStatus.valueOf(statusCode));
        response.streamId(this.streamId);
        DefaultLastHttpHeaders block = new DefaultLastHttpHeaders();
        block.streamId(this.streamId);
        try {
            block.appendHeaders(headers);
            boolean omitLastModified = statusCode >= 200 && (this.version == HttpVersion.HTTP_1_0 || this.version == HttpVersion.HTTP_1_1 || this.version == HttpVersion.HTTP_2_0) && HttpHeaderUtils.normalizeLastModified(block, ResponseDateEncoder::currentDate);
            if (statusCode == HttpStatus.PARTIAL_CONTENT.code() && this.rangeRequest != null) {
                this.rangeRequest.validateResponse(block);
            } else if (statusCode == HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE.code() && this.rangeRequest != null) {
                HttpRangeRequest.validateUnsatisfiedResponse(block);
            }
            // A malformed validator must still fail a date-based If-Range.
            if (omitLastModified) {
                block.removeHeader(HttpHeaderNames.LAST_MODIFIED);
            }

            if (this.version.majorVersion() >= 2) {
                block.removeHeader(HttpHeaderNames.TRANSFER_ENCODING);
            } else if (streaming && this.version == HttpVersion.HTTP_1_1) {
                block.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
                block.setHeader(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
            } else if (streaming) {
                block.removeHeader(HttpHeaderNames.TRANSFER_ENCODING);
                // HTTP/1.0 has no chunked alternative when the application supplies a known length.
                if (this.version != HttpVersion.HTTP_1_0) {
                    block.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
                }
            }

            boolean partialResponse = statusCode == HttpStatus.PARTIAL_CONTENT.code() && this.version != HttpVersion.HTTP_0_9;
            boolean representationBody = !this.suppressesHeadBody() && !HttpMethod.CONNECT.equals(this.requestMethod);
            if (partialResponse && representationBody) {
                try {
                    this.partialBody = HttpRangeBodyValidator.create(block);
                } catch (HttpProtocolException failure) {
                    throw new IOException(failure.getMessage(), failure);
                }
            }
        } catch (IOException | RuntimeException | Error failure) {
            response.release();
            block.release();
            throw failure;
        }
        this.headersSent = true;
        return this.sendResponse(response, block);
    }

    private Future<?> sendResponse(Object... messages) {
        if (this.version == HttpVersion.HTTP_3_0) {
            // The servlet writes asynchronously. Start at the QUIC stream's application pipeline.
            return this.channel.sendData(messages);
        }
        return this.context.sendEncoded(messages);
    }

    private void validateOriginStatus(int statusCode, HttpHeaders headers) throws IOException {
        if (!HttpVersion.HTTP_1_0.equals(this.version) && !HttpVersion.HTTP_1_1.equals(this.version) && !HttpVersion.HTTP_2_0.equals(this.version)) {
            return;
        }

        try {
            HttpHeaderUtils.validateAllowHeader(headers, statusCode);
        } catch (IllegalArgumentException failure) {
            throw new IOException(failure.getMessage(), failure);
        }

        boolean notModifiedForKnownMethod = statusCode == HttpStatus.NOT_MODIFIED.code() && this.requestMethod != null;
        if (notModifiedForKnownMethod && !HttpMethod.GET.equals(this.requestMethod) && !HttpMethod.HEAD.equals(this.requestMethod)) {
            throw new IOException("A 304 response requires GET or HEAD");
        }

        if (statusCode == HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE.code() && HttpMethod.POST.equals(this.requestMethod)) {
            throw new IOException("A POST response cannot have status 416");
        }
    }

    @Override
    public boolean suppressesHeadBody() {
        return HttpMethod.HEAD.equals(this.requestMethod) && (this.version == HttpVersion.HTTP_1_0 || this.version == HttpVersion.HTTP_1_1 || this.version == HttpVersion.HTTP_2_0);
    }

    @Override
    public void sendContent(ByteBuf content, boolean last) throws IOException {
        if (content != null && this.suppressesHeadBody()) {
            // Servlets may generate the representation to determine metadata for HEAD.
            content.release();
            content = null;
        }

        long started = System.nanoTime();
        long timeout = TimeUnit.MILLISECONDS.toNanos(this.limits.getWriteTimeoutMillis());
        boolean mayWait = mayWaitForOutput();
        boolean acquired = false;

        try {
            synchronized (this.channel) {
                boolean responseTerminal = this.rejected || this.outputFailed || this.complete;
                if (responseTerminal || (!last && (content == null || content.readableBytes() == 0))) {
                    return;
                }
                if (!this.headersSent) {
                    throw new IllegalStateException("Response headers have not been sent");
                }
            }

            acquired = this.writer.tryLock();
            if (!acquired && mayWait) {
                acquired = this.writer.tryLock(timeout, TimeUnit.NANOSECONDS);
            }
            if (!acquired) {
                throw new IOException("Concurrent response writer did not become available");
            }

            do {
                int size = content == null ? 0 : Math.min(content.readableBytes(), this.limits.getChunkBytes());
                boolean terminal = last && (content == null || size == content.readableBytes());
                sendChunk(content, size, terminal, mayWait, started, timeout);
            } while (content != null && content.readableBytes() > 0);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            failOutput();
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted waiting for response output capacity");
            interrupted.initCause(failure);
            throw interrupted;
        } catch (IOException failure) {
            failOutput();
            throw failure;
        } finally {
            if (acquired) {
                this.writer.unlock();
            }
            if (content != null) {
                content.release();
            }
            this.context.flush();
        }
    }

    private void sendChunk(ByteBuf source, int size, boolean last, boolean mayWait, long started, long timeout) throws IOException, InterruptedException {
        while (true) {
            long observed = this.budget.generation();
            Future<NetChannel> writable = null;
            synchronized (this.channel) {
                if (this.rejected || this.outputFailed || this.complete || this.channel.isClose()) {
                    throw new IOException("Response output is closed");
                }
                boolean emptyWrite = size == 0;
                if (emptyWrite || (this.pendingBytes <= this.limits.getResponsePendingBytes() - size && this.budget.pendingBytes <= this.budget.limit - size && this.channel.isWritable())) {
                    this.pendingBytes += size;
                    this.budget.pendingBytes += size;
                    BudgetedContent object;
                    ByteBuf payload = null;

                    try {
                        // Independent chunks avoid retaining a large parent allocation for a small reservation.
                        byte[] bytes = new byte[size];
                        if (size > 0 && source.readBytes(bytes) != size) {
                            throw new IOException("Incomplete response source buffer");
                        }

                        payload = size == 0 ? ByteBuf.EMPTY : ByteBuf.wrap(bytes);
                        if (this.partialBody != null) {
                            try {
                                if (this.partialBody.accept(payload, last)) {
                                    this.releasePartialBody();
                                }
                            } catch (HttpProtocolException failure) {
                                throw new IOException(failure.getMessage(), failure);
                            }
                        }
                        object = last ? new BudgetedLastContent(payload, size) : new BudgetedContent(payload, size);
                    } catch (IOException | RuntimeException | Error failure) {
                        if (payload != null) {
                            payload.release();
                        }
                        releaseBudget(size);
                        throw failure;
                    }

                    object.streamId(this.streamId);
                    Future<?> sent = this.sendResponse(object);
                    if (sent.getCause() != null || sent.isCancelled()) {
                        throw new IOException("Response encoding failed", sent.getCause());
                    }

                    this.complete = last;
                    break;
                }

                if (mayWait && !this.channel.isWritable()) {
                    writable = this.channel.whenWritable();
                    writable.onFinal(done -> {
                        if (!done.isCancelled()) {
                            this.budget.signal();
                        }
                    });
                }
            }

            awaitCapacity(observed, writable, mayWait, started, timeout);
        }
        this.context.flush();
    }

    private boolean mayWaitForOutput() {
        return !NetChannel.isCurrentThreadInPipeline() && !NetChannel.isCurrentThreadInIoThread() && !Thread.holdsLock(this.channel);
    }

    private void awaitCapacity(long observed, Future<NetChannel> writable, boolean mayWait, long started, long timeout) throws IOException, InterruptedException {
        try {
            this.context.flush();
            long remaining = timeout - (System.nanoTime() - started);
            if (!mayWait || remaining <= 0) {
                throw new IOException("Response output capacity exhausted");
            }

            this.budget.awaitChange(observed, remaining);
        } finally {
            // Detach this wait without reporting a capacity change to unrelated writers.
            if (writable != null && !writable.isDone()) {
                writable.cancel(false);
            }
        }
    }

    private void failOutput() {
        synchronized (this.channel) {
            if (this.rejected || this.outputFailed) {
                return;
            }

            // Stop admission without claiming the later lifecycle cancellation notification.
            this.outputFailed = true;
            this.releasePartialBody();
            this.budget.signal();
        }
        if (this.version.majorVersion() < 2) {
            this.channel.closeNow();
        } else {
            abort();
        }
    }

    private void releasePartialBody() {
        if (this.partialBody != null) {
            this.partialBody.close();
            this.partialBody = null;
        }
    }

    private void releaseBudget(int size) {
        synchronized (this.channel) {
            this.pendingBytes -= size;
            this.budget.pendingBytes -= size;
            this.budget.signal();
        }
    }

    private class BudgetedContent extends DefaultHttpContent {
        private final int     weight;
        private       boolean released;

        private BudgetedContent(ByteBuf payload, int weight) {
            super(payload);
            this.weight = weight;
        }

        @Override
        public void release() {
            synchronized (channel) {
                if (this.released) {
                    return;
                }

                this.released = true;
                try {
                    super.release();
                } finally {
                    releaseBudget(this.weight);
                }
            }
        }
    }

    private final class BudgetedLastContent extends BudgetedContent implements LastHttpContent {
        private BudgetedLastContent(ByteBuf payload, int weight) {
            super(payload, weight);
        }
    }

    private final class BudgetedFullResponse extends DefaultFullHttpResponse {
        private final int     weight;
        private       boolean released;

        private BudgetedFullResponse(int status, ByteBuf payload, int weight) {
            super(version, HttpStatus.valueOf(status), payload);
            this.weight = weight;
        }

        @Override
        public void release() {
            synchronized (channel) {
                if (this.released) {
                    return;
                }

                this.released = true;
                try {
                    super.release();
                } finally {
                    releaseBudget(this.weight);
                }
            }
        }
    }

    private static final class OutputBudget {
        private final int  limit;
        private       int  pendingBytes;
        private       long generation;

        private OutputBudget(int limit) {
            this.limit = limit;
        }

        private synchronized long generation() {
            return this.generation;
        }

        private synchronized void signal() {
            this.generation++;
            notifyAll();
        }

        private synchronized void awaitChange(long observed, long nanos) throws InterruptedException {
            if (observed == this.generation) {
                TimeUnit.NANOSECONDS.timedWait(this, nanos);
            }
        }
    }

    /** Claims rejection before waking the reader; only the returned action may finish it. */
    Runnable reject(int status, String reason) {
        synchronized (this.context.getChannel()) {
            if (this.rejected || this.outputFailed) {
                return null;
            }

            this.rejected = true;
            this.releasePartialBody();
            this.budget.signal();
            if (this.headersSent) {
                return this::abort;
            }

            return () -> sendRejection(status, reason);
        }
    }

    boolean cancel() {
        synchronized (this.context.getChannel()) {
            boolean unfinished = !this.rejected && !this.complete;
            this.cancelled = true;
            this.rejected = true;
            this.releasePartialBody();
            this.budget.signal();
            return unfinished;
        }
    }

    private void sendRejection(int status, String reason) {
        try {
            synchronized (this.channel) {
                if (this.cancelled || this.complete || this.channel.isClose()) {
                    return;
                }

                this.complete = true;
                String escaped = reason == null ? "" : reason.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
                byte[] bytes = ("<html><body><h1>" + status + " " + escaped + "</h1></body></html>").getBytes(StandardCharsets.UTF_8);
                int size = bytes.length;
                // Rejections execute on the receive path and must never wait for output credit.
                if (this.pendingBytes > this.limits.getResponsePendingBytes() - size || this.budget.pendingBytes > this.budget.limit - size || !this.channel.isWritable()) {
                    if (this.version.majorVersion() < 2) {
                        this.channel.closeNow();
                    } else {
                        abort();
                    }
                    return;
                }

                this.pendingBytes += size;
                this.budget.pendingBytes += size;
                ByteBuf content = null;
                BudgetedFullResponse response = null;

                try {
                    content = ByteBuf.wrap(bytes);
                    response = new BudgetedFullResponse(status, content, size);
                    response.streamId(this.streamId);
                    response.setHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_HTML + "; charset=UTF-8");
                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(size));
                    if (this.version.majorVersion() < 2) {
                        response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                    }
                } catch (RuntimeException | Error failure) {
                    if (response != null) {
                        response.release();
                    } else {
                        if (content != null) {
                            content.release();
                        }
                        releaseBudget(size);
                    }
                    throw failure;
                }

                Future<?> sent = this.sendResponse(response);
                if (this.version.majorVersion() < 2) {
                    sent.onFinal(f -> {
                        if (f.getCause() == null && !f.isCancelled()) {
                            this.channel.close();
                        } else {
                            this.channel.closeNow();
                        }
                    });
                }
            }
        } finally {
            this.context.flush();
        }
    }

    private void abort() {
        if (this.version.majorVersion() < 2) {
            this.context.getChannel().close();
        } else {
            try {
                if (this.version == HttpVersion.HTTP_3_0) {
                    this.context.fireEventSnd(Http3ResetEvent.class, new Http3ResetEvent(this.streamId, Http3ResetEvent.CANCEL));
                } else {
                    this.context.fireEventSnd(Http2ResetEvent.class, new Http2ResetEvent(this.streamId, Http2ResetEvent.CANCEL));
                }
            } catch (Throwable failure) {
                logger.warn("Failed to abort multiplexed HTTP response", failure);
                this.context.getChannel().closeNow();
            }
        }
    }

    @Override
    public void flush() {
        this.context.flush();
    }

    @Override
    public HttpVersion protocolVersion() {
        return this.version;
    }
}
