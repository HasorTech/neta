/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.zip.DeflaterOutputStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.SoInputCloseEvent;
import net.hasor.neta.channel.data.ProtoRcvData;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.HttpBodyCodingDecoder.DecodingStream;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.headers.HttpNegotiation;

/** A connection's independently backpressured content-coding directions. */
final class HttpBodyCodingContext {
    final Exchange  exchange;
    final Direction inbound;
    final Direction outbound;

    HttpBodyCodingContext(Exchange exchange, long maxDecodedBytes, int decodedChunkBytes) {
        this.exchange = exchange;
        this.inbound = new Direction(true, exchange, maxDecodedBytes, decodedChunkBytes);
        this.outbound = new Direction(false, exchange, 0, 0);
    }

    static final class Exchange {
        private final ArrayDeque<Request> ordered = new ArrayDeque<>();
        private final Map<Long, Request>  streams = new HashMap<>();

        private final Set<HttpBodyCoding> enabled;
        private final String              acceptEncoding;

        Exchange(Set<HttpBodyCoding> enabled, String acceptEncoding) {
            this.enabled = enabled;
            this.acceptEncoding = acceptEncoding;
        }

        private void remember(Message message, HttpHeaders headers) {
            var fields = headers.getValues(HttpHeaderNames.ACCEPT_ENCODING);
            HttpBodyCoding coding = fields.isEmpty() ? null : HttpNegotiation.selectEncoding(fields, this.enabled);
            Request entry = new Request(message.method, message.version, coding);
            if (message.exchangeId() > 0) {
                this.streams.put(message.exchangeId(), entry);
            } else {
                this.ordered.addLast(entry);
            }
        }

        private Request finish(long streamId) {
            return streamId > 0 ? this.streams.remove(streamId) : this.ordered.pollFirst();
        }

        void reset(long streamId) {
            this.streams.remove(streamId);
        }

        void close() {
            this.ordered.clear();
            this.streams.clear();
        }
    }

    static final class Direction {
        private final long                    maxDecodedBytes;
        private final int                     decodedChunkBytes;
        private final boolean                 inbound;
        private final Exchange                exchange;
        private final Map<Long, Message>      messages = new HashMap<>();
        private final Map<Long, Input>        ready    = new LinkedHashMap<>();
        private final ArrayDeque<HttpObject>  output   = new ArrayDeque<>();
        private       Input                   fifo;
        private       long                    currentId;
        private       CompletableFuture<Void> eof;

        Direction(boolean inbound, Exchange exchange, long maxDecodedBytes, int decodedChunkBytes) {
            this.maxDecodedBytes = maxDecodedBytes;
            this.decodedChunkBytes = decodedChunkBytes;
            this.inbound = inbound;
            this.exchange = exchange;
        }

        ProtoStatus process(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst, HttpBodyCoding coding) throws Throwable {
            if (this.fifo == null) {
                this.fifo = new Input(0, src);
            }
            while (dst.hasSlot()) {
                if (!this.output.isEmpty()) {
                    if (!dst.offerMessage(this.output.peekFirst())) {
                        break;
                    }
                    this.output.removeFirst();
                    continue;
                }

                Input input = this.nextInput(src);
                try {
                    if (input == null) {
                        this.finishInput();
                        if (this.output.isEmpty()) {
                            break;
                        }
                    } else {
                        HttpObject item = input.queue.peekMessage();
                        if (input.content) {
                            this.processContent(input, (HttpContent) item);
                        } else {
                            this.processObject(context, input, item, coding);
                        }
                        this.reschedule(input);
                    }
                } catch (IOException | RuntimeException failure) {
                    long streamId = input == null ? 0 : input.id;
                    Message interrupted = this.messages.get(streamId);
                    boolean multiplexed = streamId > 0 && interrupted != null && interrupted.version.majorVersion() == 2;
                    this.discardOutput();
                    this.reset(streamId);
                    if (!multiplexed) {
                        context.getChannel().closeNow();
                        throw failure;
                    }

                    this.discardStreamInput(streamId, this.inbound);
                    if (this.exchange != null) {
                        this.exchange.reset(streamId);
                    }
                    context.fireEventSnd(Http2ResetEvent.class, new Http2ResetEvent(streamId, Http2ErrorCode.PROTOCOL_ERROR));
                }
            }

            return ProtoStatus.Next;
        }

        private Input nextInput(ProtoRcvQueue<HttpObject> src) {
            if (this.fifo.content) {
                return this.fifo;
            }

            while (src.hasMore()) {
                HttpObject next = src.peekMessage();
                if (next == null) {
                    src.skipMessage(1);
                    continue;
                }
                if (next instanceof HttpRequest || next instanceof HttpResponse) {
                    this.currentId = next.streamId();
                }
                long streamId = next.streamId() > 0 ? next.streamId() : this.currentId;
                if (streamId == 0) {
                    break;
                }
                String key = streamKey(streamId);
                src.drainToQueue(key, 1);
                this.ready.computeIfAbsent(streamId, id -> new Input(id, src.queueView(key)));
            }

            if (!this.ready.isEmpty()) {
                return this.ready.values().iterator().next();
            }
            return src.hasMore() ? this.fifo : null;
        }

        private void reschedule(Input input) {
            if (input.id > 0 && this.ready.remove(input.id, input) && input.queue.hasMore()) {
                this.ready.put(input.id, input);
            }
        }

        private void processObject(ProtoContext context, Input input, HttpObject item, HttpBodyCoding coding) throws IOException {
            if (item instanceof HttpRequest || item instanceof HttpResponse) {
                Message message = new Message(item);
                Message previous = this.messages.put(input.id, message);
                if (previous != null) {
                    previous.close();
                }
                if (item instanceof FullHttpRequest || item instanceof FullHttpResponse) {
                    this.configure(context, message, (HttpHeaders) item, (HttpContent) item, coding);
                    if (message.stream == null) {
                        this.reset(input.id);
                        this.output.add(input.queue.takeMessage());
                        return;
                    }

                    HttpObject start = item instanceof HttpRequest request ? HttpObjectUtils.copyRequestLine(request) : HttpObjectUtils.copyResponseLine((HttpResponse) item);
                    this.output.add(start);
                    DefaultLastHttpHeaders initial = HttpObjectUtils.newLastHeaders();
                    initial.streamId(input.id);
                    this.output.add(initial);
                    initial.appendHeaders((HttpHeaders) item);
                    TrailerHttpHeaders trailers = trailers(item);
                    if (trailers != null) {
                        message.trailers = HttpObjectUtils.newTrailers();
                        message.trailers.streamId(input.id);
                        message.trailers.appendHeaders(trailers);
                    }
                    input.content = true;
                } else {
                    this.output.add(input.queue.takeMessage());
                }
                return;
            }

            Message message = this.messages.get(input.id);
            if (message != null && item.isBad()) {
                this.reset(input.id);
            } else if (message != null && item instanceof TrailerHttpHeaders trailer && message.stream != null) {
                this.finishCoding(message);
                HttpHeaderUtils.removeContentCodingIntegrityFields(trailer);
            } else if (message != null && item instanceof HttpHeaders headers //
                    && !(item instanceof TrailerHttpHeaders) && message.mode == BodyMode.HEADERS) {
                if (message.initial == null) {
                    message.initial = HttpObjectUtils.newLastHeaders();
                    message.initial.streamId(input.id);
                }

                message.initial.appendHeaders(headers);
                if (item instanceof LastHttpHeaders) {
                    this.configure(context, message, message.initial, null, coding);
                    this.output.add(message.initial);
                    message.initial = null;
                    this.publishCompressionPrefix(message);
                    if (message.isInformational()) {
                        this.reset(input.id);
                    }
                }
                input.queue.skipMessage(1);
                return;
            } else if (message != null && item instanceof HttpContent && message.mode == BodyMode.TRANSFORM) {
                input.content = true;
                return;
            } else if (item instanceof LastHttpContent) {
                this.reset(input.id);
            }

            this.output.add(input.queue.takeMessage());
        }

        private void configure(ProtoContext context, Message message, HttpHeaders headers, HttpContent full, HttpBodyCoding configured) throws IOException {
            message.mode = BodyMode.PASS_THROUGH;
            if (this.exchange != null && this.inbound && message.method != null && !message.bad) {
                this.exchange.remember(message, headers);
            }

            Request request = null;
            if (this.exchange != null && !this.inbound && message.method == null && !message.isInformational()) {
                request = this.exchange.finish(message.exchangeId());
            }
            boolean advertiseDecoding = this.exchange != null && !this.inbound && message.method != null;
            if (advertiseDecoding && !headers.containsHeader(HttpHeaderNames.ACCEPT_ENCODING)) {
                headers.addHeader(HttpHeaderNames.ACCEPT_ENCODING, this.exchange.acceptEncoding);
            }
            boolean outboundHttp1Response = !this.inbound && message.method == null && message.version.majorVersion() == 1;
            HttpContextImpl http1 = outboundHttp1Response ? context.context(HttpContextImpl.class) : null;
            HttpMethod responseMethod = request != null ? request.method : http1 != null ? http1.responseMethod(false) : null;
            boolean supportedVersion = message.version.majorVersion() == 1 || message.version.majorVersion() == 2 || message.version.majorVersion() == 3;
            if (!supportedVersion || message.hasNoBody(responseMethod) || message.bad || HttpHeaderUtils.isContentCodingTransformForbidden(headers)) {
                return;
            }

            if (full != null && (full.content() == null || full.content().readableBytes() == 0)) {
                return;
            }

            if (this.inbound) {
                List<HttpBodyCoding> order = HttpHeaderUtils.contentDecodingOrder(headers);
                if (order.isEmpty() || (this.exchange != null && !this.exchange.enabled.containsAll(order)) || HttpHeaderUtils.hasAppliedTransferCoding(headers)) {
                    return;
                }

                message.closeDelimited = message.method == null && message.version.majorVersion() == 1 && !headers.containsHeader(HttpHeaderNames.CONTENT_LENGTH) && !HttpHeaderUtils.hasFinalChunkedCoding(headers);
                message.stream = new CodingStream(order, this.maxDecodedBytes, context.byteBufAllocator());
                HttpHeaderUtils.rewriteDecodedContentHeaders(headers);
            } else {
                if (headers.containsHeader(HttpHeaderNames.CONTENT_ENCODING) || HttpHeaderUtils.hasAppliedTransferCoding(headers)) {
                    return;
                }
                HttpVersion version = message.version;
                HttpVersion requestVersion = request != null ? request.version : http1 != null ? http1.responseRequestVersion() : null;
                if (HttpVersion.HTTP_1_0.equals(requestVersion)) {
                    version = requestVersion;
                }
                if (message.method != null && HttpVersion.HTTP_1_0.equals(version)) {
                    return;
                }
                if (message.method != null && version.majorVersion() == 1 && full == null && headers.getLong(HttpHeaderNames.CONTENT_LENGTH, -1) <= 0 && !HttpHeaderUtils.hasFinalChunkedCoding(headers)) {
                    return;
                }

                HttpBodyCoding selected = configured;
                if (request != null) {
                    HttpHeaderUtils.addVaryToken(headers, HttpHeaderNames.ACCEPT_ENCODING);
                    selected = request.coding;
                }
                if (selected == null) {
                    return;
                }

                if (headers.containsHeader(HttpHeaderNames.CONTENT_LENGTH)) {
                    if (headers.containsHeader(HttpHeaderNames.TRANSFER_ENCODING) || headers.getValues(HttpHeaderNames.CONTENT_LENGTH).size() != 1) {
                        return;
                    }
                    message.remaining = HttpHeaderUtils.contentCodingInputLength(headers);
                    if (message.remaining < 0) {
                        return;
                    }
                }

                // gzip writes its prefix during construction. Keep it behind the rewritten headers.
                message.stream = new CodingStream(selected, message.compressed::addLast);
                HttpHeaderUtils.rewriteEncodedContentHeaders(headers, selected, version);
            }
            message.mode = BodyMode.TRANSFORM;
        }

        private void publishCompressionPrefix(Message message) {
            while (!message.compressed.isEmpty()) {
                this.emitContent(message.id, message.compressed.removeFirst());
            }
        }

        private void processContent(Input input, HttpContent content) throws IOException {
            Message message = this.messages.get(input.id);
            ByteBuf body = content.content();
            int length = body == null ? 0 : body.readableBytes();
            boolean last = content instanceof LastHttpContent;
            if (this.inbound && message.stream != null) {
                input.offset = message.stream.decode(body, input.offset, length, this.decodedChunkBytes);
                ByteBuf decoded = message.stream.takeDecoded();
                if (decoded != null) {
                    this.emitContent(message.id, decoded);
                    return;
                }
            } else {
                if (input.offset == 0 && message.remaining >= 0) {
                    if (length > message.remaining || last && length != message.remaining) {
                        throw new HttpProtocolStateException("HTTP content does not match Content-Length before compression");
                    }
                    message.remaining -= length;
                }
                if (input.offset < length) {
                    if (message.stream == null) {
                        throw new HttpProtocolStateException("HTTP content after coding ended at trailers");
                    }
                    int count = Math.min(length - input.offset, CodingStream.INPUT_BLOCK_BYTES);
                    input.offset += count;
                    message.stream.encode(body, input.offset - count, count, input.offset == length);
                }
                this.publishCompressionPrefix(message);
                if (input.offset < length) {
                    return;
                }
            }

            input.content = false;
            input.offset = 0;
            if (last) {
                this.finishCoding(message);
                if (message.trailers != null) {
                    HttpHeaderUtils.removeContentCodingIntegrityFields(message.trailers);
                    this.output.add(message.trailers);
                    message.trailers = null;
                }

                DefaultLastHttpContent terminal = HttpObjectUtils.newLastContent();
                terminal.streamId(message.id);
                this.output.add(terminal);
                this.reset(message.id);
            }
            input.queue.skipMessage(1);
        }

        private void finishCoding(Message message) throws IOException {
            if (message.stream != null) {
                message.stream.finish();
                this.publishCompressionPrefix(message);
                message.stream.close();
                message.stream = null;
            }
        }

        private void emitContent(long streamId, ByteBuf data) {
            DefaultHttpContent output = HttpObjectUtils.newContent(data);
            output.streamId(streamId);
            this.output.add(output);
        }

        private void finishInput() {
            if (this.eof != null && this.output.isEmpty()) {
                Message closeDelimited = this.messages.get(0L);
                if (closeDelimited != null && closeDelimited.stream != null && closeDelimited.closeDelimited) {
                    try {
                        this.finishCoding(closeDelimited);
                    } catch (IOException failure) {
                        throw new HttpProtocolException("invalid close-delimited HTTP coding", failure);
                    }
                    DefaultLastHttpContent last = HttpObjectUtils.newLastContent();
                    this.output.add(last);
                    this.reset(0);
                    return;
                }
                if (this.messages.values().stream().anyMatch(msg -> msg.stream != null)) {
                    throw new HttpProtocolStateException("incomplete HTTP content coding at end of input");
                }
                CompletableFuture<Void> complete = this.eof;
                this.eof = null;
                complete.complete(null);
            }
        }

        boolean event(SoEvent event) {
            if (event.getData() instanceof Http2ResetEvent reset) {
                if (!this.inbound || !reset.isResponseComplete()) {
                    this.reset(reset.streamId());
                    this.discardStreamInput(reset.streamId(), this.inbound);
                    this.output.removeIf(item -> {
                        if (item.streamId() == reset.streamId() && !this.isResetTerminal(item)) {
                            item.release();
                            return true;
                        }
                        return false;
                    });
                }
                if (this.exchange != null) {
                    this.exchange.reset(reset.streamId());
                }
            }
            if (this.inbound && event.getData() instanceof SoInputCloseEvent close) {
                if (close.isLocal()) {
                    this.close();
                    return true;
                }
                this.eof = close.defer();
                return false;
            }
            return true;
        }

        private void reset(long streamId) {
            Message message = this.messages.remove(streamId);
            if (message != null) {
                message.close();
            }
        }

        private void discardStreamInput(long streamId, boolean preserveTerminal) {
            if (streamId <= 0) {
                return;
            }

            Input queued = this.ready.remove(streamId);
            if (queued != null) {
                ProtoRcvQueueView<HttpObject> view = (ProtoRcvQueueView<HttpObject>) queued.queue;
                if (preserveTerminal) {
                    // The wire decoder can enqueue the bad terminal before publishing the reset event.
                    view.returnToHead();
                } else {
                    view.discard();
                }
            }
            if (this.fifo != null && this.fifo.queue.hasMore()) {
                ProtoRcvQueue<HttpObject> upstream = (ProtoRcvQueue<HttpObject>) this.fifo.queue;
                String key = streamKey(streamId);
                upstream.drainToQueue(key, item -> item.streamId() == streamId //
                        && (!preserveTerminal || !this.isResetTerminal(item)));
                upstream.discard(key);
            }
        }

        private boolean isResetTerminal(HttpObject item) {
            return this.inbound && item instanceof LastHttpContent && item.isBad();
        }

        private static String streamKey(long streamId) {
            return "content-coding-" + streamId;
        }

        private void discardOutput() {
            while (!this.output.isEmpty()) {
                this.output.removeFirst().release();
            }
        }

        void close() {
            this.discardOutput();
            while (!this.ready.isEmpty()) {
                this.discardStreamInput(this.ready.keySet().iterator().next(), false);
            }
            if (this.fifo != null) {
                this.fifo.content = false;
                this.fifo.offset = 0;
            }
            while (!this.messages.isEmpty()) {
                this.reset(this.messages.keySet().iterator().next());
            }
            if (this.eof != null) {
                this.eof.cancel(false);
                this.eof = null;
            }
        }
    }

    //

    private static final class Input {
        private final long                     id;
        private final ProtoRcvData<HttpObject> queue;
        private       boolean                  content;
        private       int                      offset;

        private Input(long id, ProtoRcvData<HttpObject> queue) {
            this.id = id;
            this.queue = queue;
        }
    }

    private record Request(HttpMethod method, HttpVersion version, HttpBodyCoding coding) {
    }

    private static TrailerHttpHeaders trailers(HttpObject item) {
        if (item instanceof FullHttpRequest request && request.hasTrailingHeaders()) {
            return request.trailingHeaders();
        }
        if (item instanceof FullHttpResponse response && response.hasTrailingHeaders()) {
            return response.trailingHeaders();
        }
        return null;
    }

    private enum BodyMode {
        HEADERS,
        PASS_THROUGH,
        TRANSFORM
    }

    private static final class Message {
        private final HttpMethod             method;
        private final HttpVersion            version;
        private final int                    status;
        private final boolean                bodyForbidden;
        private final boolean                bad;
        private final long                   id;
        private final ArrayDeque<ByteBuf>    compressed = new ArrayDeque<>();
        private       DefaultLastHttpHeaders initial;
        private       TrailerHttpHeaders     trailers;
        private       CodingStream           stream;
        // The coding stream can finish at trailers before the terminal content arrives.
        private       BodyMode               mode       = BodyMode.HEADERS;
        private       boolean                closeDelimited;
        private       long                   remaining  = -1;

        private long exchangeId() {
            // HTTP/3 has a separate pipeline per QUIC stream. Replies need no explicit stream ID.
            return this.version.majorVersion() == 3 ? 0 : this.id;
        }

        private Message(HttpObject start) {
            this.id = start.streamId();
            this.bad = start.isBad();
            if (start instanceof HttpRequest request) {
                this.method = request.method();
                this.version = request.protocolVersion();
                this.status = 0;
            } else {
                HttpResponse response = (HttpResponse) start;
                this.method = null;
                this.version = response.protocolVersion();
                this.status = response.status().code();
            }
            this.bodyForbidden = start instanceof DefaultHttpResponse response && !response.permitsContentCoding();
        }

        private boolean isInformational() {
            return this.method == null && this.status < 200 && this.status != 101;
        }

        private boolean hasNoBody(HttpMethod responseMethod) {
            if (this.method != null) {
                return HttpMethod.CONNECT.equals(this.method) || HttpMethod.TRACE.equals(this.method);
            }

            boolean noBody = this.status < 200 || this.status == 204 || this.status == 205 || this.status == 304 || this.status == 206;
            if (noBody || this.bodyForbidden) {
                return true;
            }
            return HttpMethod.HEAD.equals(responseMethod) || HttpMethod.CONNECT.equals(responseMethod) && this.status < 300;
        }

        private void close() {
            if (this.initial != null) {
                this.initial.release();
            }
            if (this.trailers != null) {
                this.trailers.release();
            }
            if (this.stream != null) {
                this.stream.close();
            }
            while (!this.compressed.isEmpty()) {
                this.compressed.removeFirst().release();
            }
        }
    }

    /** One content coding operation, with output owned by its caller. */
    private static final class CodingStream implements AutoCloseable {
        private static final int                  INPUT_BLOCK_BYTES = 512;
        private final        DecodingStream       decoder;
        private final        DeflaterOutputStream encoder;
        private final        byte[]               scratch;
        private final        ByteBufAllocator     allocator;
        private              Consumer<ByteBuf>    output;
        private              ByteBuf              decoded;
        private              int                  decodedLimit;

        private CodingStream(List<HttpBodyCoding> decodingOrder, long maxDecodedBytes, ByteBufAllocator allocator) {
            this.encoder = null;
            this.scratch = null;
            this.allocator = allocator;
            this.decoder = HttpBodyCodingDecoder.openStream(decodingOrder, maxDecodedBytes, this::appendDecoded);
        }

        private CodingStream(HttpBodyCoding coding, Consumer<ByteBuf> output) throws IOException {
            this.output = output;
            this.decoder = null;
            this.allocator = null;
            this.scratch = new byte[INPUT_BLOCK_BYTES];
            this.encoder = HttpBodyCodingEncoder.wrap(new OutputStream() {
                @Override
                public void write(int data) {
                    if (CodingStream.this.output != null) {
                        CodingStream.this.output.accept(ByteBuf.wrap(new byte[] { (byte) data }));
                    }
                }

                @Override
                public void write(byte[] data, int offset, int length) {
                    if (CodingStream.this.output != null && length > 0) {
                        CodingStream.this.output.accept(ByteBuf.wrap(Arrays.copyOfRange(data, offset, offset + length)));
                    }
                }
            }, coding, true);
        }

        private void encode(ByteBuf data, int offset, int length, boolean endOfChunk) throws IOException {
            data.getBytes(offset, this.scratch, 0, length);
            this.encoder.write(this.scratch, 0, length);
            if (endOfChunk) {
                this.encoder.flush();
            }
        }

        /** Fills up to one downstream slot, consuming only the currently available source object. */
        private int decode(ByteBuf data, int offset, int length, int outputLimit) {
            this.decodedLimit = outputLimit;
            try {
                int written = 0;
                while (written < outputLimit) {
                    if (!this.decoder.hasInput()) {
                        if (offset == length) {
                            break;
                        }
                        int count = Math.min(length - offset, DecodingStream.CHUNK_BYTES);
                        this.decoder.start(data, offset, count);
                        offset += count;
                    }
                    this.decoder.drainOne(outputLimit - written);
                    written = this.decoded == null ? 0 : this.decoded.writtenBytes();
                }
                return offset;
            } catch (RuntimeException | Error failure) {
                this.releaseDecoded();
                throw failure;
            }
        }

        private void appendDecoded(ByteBuf data) {
            int count = data.readableBytes();
            if (this.decoded == null) {
                this.decoded = this.allocator.buffer(count, this.decodedLimit);
            }
            if (this.decoded.writeBuffer(data, count) != count) {
                throw new IllegalStateException("incomplete HTTP decompression buffer write");
            }
        }

        private ByteBuf takeDecoded() {
            ByteBuf result = this.decoded;
            this.decoded = null;
            return result == null ? null : result.markWriter();
        }

        private void releaseDecoded() {
            if (this.decoded != null) {
                this.decoded.release();
                this.decoded = null;
            }
        }

        private void finish() throws IOException {
            if (this.decoder != null) {
                this.decoder.finish();
            } else {
                this.encoder.finish();
            }
        }

        @Override
        public void close() {
            // Abort releases the compressor without publishing generated trailing bytes.
            this.output = null;
            this.releaseDecoded();
            if (this.decoder != null) {
                this.decoder.close();
            } else {
                try {
                    this.encoder.close();
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        }
    }
}
