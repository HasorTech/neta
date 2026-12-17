/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Optional inbound decompression, installed after the HTTP wire codec and before aggregation. */
public final class HttpBodyCodingDecoder implements ProtoHandler<HttpObject, HttpObject> {
    public static final long DEFAULT_MAX_DECODED_BYTES   = 0L;
    public static final int  DEFAULT_DECODED_CHUNK_BYTES = 16 * 1024;
    private final       long maxDecodedBytes;
    private final       int  decodedChunkBytes;

    public HttpBodyCodingDecoder() {
        this(DEFAULT_MAX_DECODED_BYTES);
    }

    /** Limits each decoding stage of one HTTP message. Zero disables the cumulative limit. */
    public HttpBodyCodingDecoder(long maxDecodedBytes) {
        this(maxDecodedBytes, DEFAULT_DECODED_CHUNK_BYTES);
    }

    public HttpBodyCodingDecoder(long maxDecodedBytes, int decodedChunkBytes) {
        this.maxDecodedBytes = checkMaxDecodedBytes(maxDecodedBytes);
        this.decodedChunkBytes = checkDecodedChunkBytes(decodedChunkBytes);
    }

    static long checkMaxDecodedBytes(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("maxDecodedBytes must be nonnegative");
        }
        return bytes;
    }

    static int checkDecodedChunkBytes(int bytes) {
        if (bytes <= 0) {
            throw new IllegalArgumentException("decodedChunkBytes must be positive");
        }
        return bytes;
    }

    @Override
    public void onInit(String name, int size, ProtoContext context) {
        context.context(HttpBodyCodingContext.class, new HttpBodyCodingContext(null, this.maxDecodedBytes, this.decodedChunkBytes));
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        return context.context(HttpBodyCodingContext.class).inbound.process(context, src, dst, null);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        return context.context(HttpBodyCodingContext.class).inbound.event(event);
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpBodyCodingContext codingContext = context.context(HttpBodyCodingContext.class);
        if (codingContext != null) {
            codingContext.inbound.close();
        }
    }

    /**
     * Opens an independent decoder for a single HTTP body.
     * @param decodingOrder the order in which the applied codings must be removed
     * @param maxStageBytes maximum output bytes per stage, or zero for no limit
     * @param output synchronous consumer of read-only chunks borrowed during the callback
     */
    public static DecodingStream openStream(List<HttpBodyCoding> decodingOrder, long maxStageBytes, Consumer<ByteBuf> output) {
        return new DecodingStream(decodingOrder, maxStageBytes, output);
    }

    /** Incrementally removes already-applied HTTP compression codings for semantic inspection. */
    public static final class DecodingStream implements AutoCloseable {
        static final  int               CHUNK_BYTES = 8192;
        private final Stage[]           stages;
        private final Consumer<ByteBuf> output;
        private final long              maxStageBytes;
        private       byte[]            input;
        private       int               activeStage = -1;
        private       Lifecycle         lifecycle   = Lifecycle.OPEN;

        private enum Lifecycle {
            OPEN,
            FINISHED,
            CLOSED
        }

        private DecodingStream(List<HttpBodyCoding> decodingOrder, long maxStageBytes, Consumer<ByteBuf> output) {
            if (decodingOrder.isEmpty()) {
                throw new IllegalArgumentException("HTTP body decoder requires at least one coding");
            }
            this.maxStageBytes = checkMaxDecodedBytes(maxStageBytes);
            this.output = Objects.requireNonNull(output, "output");
            this.stages = new Stage[decodingOrder.size()];
            int index = 0;
            for (HttpBodyCoding coding : decodingOrder) {
                this.stages[index++] = new Stage(Objects.requireNonNull(coding, "coding"));
            }
        }

        /** Supplies the readable bytes without consuming or retaining the source buffer. */
        public void accept(ByteBuf body) {
            this.ensureOpen();
            if (body == null || body.readableBytes() == 0) {
                return;
            }
            this.accept(body, 0, body.readableBytes());
        }

        private void accept(ByteBuf body, int offset, int length) {
            int end = offset + length;
            while (offset < end) {
                int count = Math.min(end - offset, CHUNK_BYTES);
                this.start(body, offset, count);
                while (this.drainOne(CHUNK_BYTES)) {
                    // Direct callers consume all output synchronously.
                }
                offset += count;
            }
        }

        boolean hasInput() {
            return this.activeStage >= 0;
        }

        void start(ByteBuf body, int offset, int length) {
            this.ensureOpen();
            if (this.hasInput() || length <= 0 || length > CHUNK_BYTES) {
                throw new IllegalStateException("invalid input block for HTTP body decoding");
            }
            try {
                if (this.input == null) {
                    this.input = new byte[CHUNK_BYTES];
                }
                body.getBytes(offset, this.input, 0, length);
                this.stages[0].start(this.input, length);
                this.activeStage = 0;
            } catch (RuntimeException | Error failure) {
                this.close();
                throw failure;
            }
        }

        /** Asserts that all codings completed and releases their native inflater state. */
        public void finish() {
            if (this.lifecycle == Lifecycle.FINISHED) {
                return;
            }
            this.ensureOpen();
            Lifecycle outcome = Lifecycle.CLOSED;
            try {
                if (this.hasInput()) {
                    throw new IllegalStateException("HTTP body decoder still has pending input");
                }
                for (Stage stage : this.stages) {
                    stage.finish();
                }
                outcome = Lifecycle.FINISHED;
            } finally {
                this.release(outcome);
            }
        }

        @Override
        public void close() {
            if (this.lifecycle == Lifecycle.OPEN) {
                this.release(Lifecycle.CLOSED);
            }
        }

        private void release(Lifecycle outcome) {
            this.lifecycle = outcome;
            this.activeStage = -1;
            this.input = null;
            for (Stage stage : this.stages) {
                stage.close();
            }
        }

        private void ensureOpen() {
            if (this.lifecycle != Lifecycle.OPEN) {
                throw new IllegalStateException("HTTP body decoder is closed");
            }
        }

        /** Produces at most one output chunk, preserving every stage's cursor between calls. */
        boolean drainOne(int outputLimit) {
            this.ensureOpen();
            try {
                while (this.hasInput()) {
                    Stage stage = this.stages[this.activeStage];
                    boolean lastStage = this.activeStage == this.stages.length - 1;
                    int count = stage.read(lastStage ? Math.min(outputLimit, CHUNK_BYTES) : CHUNK_BYTES);
                    if (count == 0) {
                        stage.input = null;
                        this.activeStage--;
                        continue;
                    }

                    if (this.maxStageBytes > 0) {
                        stage.decodedBytes += count;
                        if (stage.decodedBytes > this.maxStageBytes) {
                            throw new HttpContentTooLargeException("decoded HTTP body exceeds maximum", this.maxStageBytes, stage.decodedBytes);
                        }
                    }
                    if (this.activeStage + 1 < this.stages.length) {
                        // The upstream scratch array stays pinned until this downstream stage drains it.
                        this.stages[++this.activeStage].start(stage.output, count);
                        continue;
                    }

                    ByteBuf decoded = stage.borrowOutput(count);
                    try {
                        this.output.accept(decoded);
                    } finally {
                        decoded.release();
                    }
                    return true;
                }
                return false;
            } catch (RuntimeException | Error failure) {
                this.close();
                throw failure;
            }
        }

        private enum State {
            HEADER,
            EXTRA_LENGTH,
            EXTRA,
            NAME,
            COMMENT,
            HEADER_CRC,
            COMPRESSED,
            TRAILER,
            DONE
        }

        private static final class Stage {
            private static final int GZIP_HEADER_LENGTH = 10;
            private static final int GZIP_HEADER_CRC    = 0x02;
            private static final int GZIP_EXTRA         = 0x04;
            private static final int GZIP_NAME          = 0x08;
            private static final int GZIP_COMMENT       = 0x10;
            private static final int GZIP_RESERVED      = 0xe0;

            private final HttpBodyCoding coding;
            private final CRC32          checksum;
            private       State          state;
            private       Inflater       inflater;
            private       byte[]         input;
            private       byte[]         output;
            private       ByteBuffer     outputView;
            private       int            offset;
            private       int            end;
            private       long           decodedBytes;

            // The gzip header and trailer can span input buffers. Optional strings are scanned in place.
            private int  headerBytes;
            private int  headerFlags;
            private int  extraRemaining;
            private int  fieldBytes;
            private long fieldValue;

            private Stage(HttpBodyCoding coding) {
                this.coding = coding;
                this.checksum = coding == HttpBodyCoding.GZIP ? new CRC32() : null;
                this.state = coding == HttpBodyCoding.GZIP ? State.HEADER : State.COMPRESSED;
            }

            private void start(byte[] bytes, int length) {
                this.input = bytes;
                this.offset = 0;
                this.end = length;
            }

            private int read(int outputLimit) {
                while (true) {
                    if (this.state == State.COMPRESSED) {
                        int count = this.inflate(outputLimit);
                        if (count > 0 || this.state == State.COMPRESSED) {
                            return count;
                        }
                    }
                    if (this.offset == this.end) {
                        return 0;
                    }

                    switch (this.state) {
                        case HEADER -> this.readHeader();
                        case EXTRA_LENGTH -> this.readExtraLength();
                        case EXTRA -> this.readExtra();
                        case NAME, COMMENT -> this.skipTerminatedHeaderField();
                        case HEADER_CRC -> this.readHeaderChecksum();
                        case TRAILER -> this.readTrailer();
                        case DONE -> {
                            if (this.coding != HttpBodyCoding.GZIP) {
                                throw this.invalid("unexpected bytes after the zlib stream");
                            }
                            // Only incoming bytes start the next concatenated gzip member.
                            this.state = State.HEADER;
                        }
                        default -> throw new IllegalStateException("unexpected HTTP coding decoder state");
                    }
                }
            }

            private int inflate(int outputLimit) {
                if (this.inflater == null) {
                    if (this.offset == this.end) {
                        return 0;
                    }
                    this.output = new byte[CHUNK_BYTES];
                    this.inflater = new Inflater(this.coding == HttpBodyCoding.GZIP);
                }

                if (this.inflater.needsInput() && this.offset < this.end) {
                    this.inflater.setInput(this.input, this.offset, this.end - this.offset);
                }
                int count;
                try {
                    count = this.inflater.inflate(this.output, 0, outputLimit);
                } catch (DataFormatException failure) {
                    throw new HttpProtocolException("invalid " + this.coding + " body coding", failure);
                }
                this.offset = this.end - this.inflater.getRemaining();
                if (this.checksum != null) {
                    this.checksum.update(this.output, 0, count);
                }

                if (this.inflater.finished()) {
                    this.state = this.coding == HttpBodyCoding.GZIP ? State.TRAILER : State.DONE;
                } else if (this.inflater.needsDictionary()) {
                    throw this.invalid("preset dictionary is unsupported");
                } else if (count == 0 && !this.inflater.needsInput()) {
                    throw this.invalid("compressed stream made no progress");
                }
                return count;
            }

            private ByteBuf borrowOutput(int count) {
                // Releasing this read-only wrapper must leave the scratch array owned by the stage.
                if (this.outputView == null) {
                    this.outputView = ByteBuffer.wrap(this.output).asReadOnlyBuffer();
                }
                this.outputView.clear().limit(count);
                return ByteBuf.wrap(this.outputView);
            }

            private void readHeader() {
                while (this.offset < this.end && this.headerBytes < GZIP_HEADER_LENGTH) {
                    int value = this.readHeaderByte();
                    switch (this.headerBytes++) {
                        case 0 -> this.requireHeaderValue(value, 0x1f);
                        case 1 -> this.requireHeaderValue(value, 0x8b);
                        case 2 -> this.requireHeaderValue(value, 8);
                        case 3 -> {
                            if ((value & GZIP_RESERVED) != 0) {
                                throw this.invalid("reserved gzip header flag");
                            }
                            this.headerFlags = value;
                        }
                        default -> {
                            // The remaining fixed header fields carry file metadata.
                        }
                    }
                }
                if (this.headerBytes == GZIP_HEADER_LENGTH) {
                    this.nextHeaderField();
                }
            }

            private void requireHeaderValue(int actual, int expected) {
                if (actual != expected) {
                    throw this.invalid("invalid gzip member header");
                }
            }

            private void nextHeaderField() {
                if ((this.headerFlags & GZIP_EXTRA) != 0) {
                    this.headerFlags &= ~GZIP_EXTRA;
                    this.state = State.EXTRA_LENGTH;
                } else if ((this.headerFlags & GZIP_NAME) != 0) {
                    this.headerFlags &= ~GZIP_NAME;
                    this.state = State.NAME;
                } else if ((this.headerFlags & GZIP_COMMENT) != 0) {
                    this.headerFlags &= ~GZIP_COMMENT;
                    this.state = State.COMMENT;
                } else if ((this.headerFlags & GZIP_HEADER_CRC) != 0) {
                    this.state = State.HEADER_CRC;
                } else {
                    this.checksum.reset();
                    this.state = State.COMPRESSED;
                }
            }

            private int readHeaderByte() {
                int value = this.input[this.offset++] & 0xff;
                this.checksum.update(value);
                return value;
            }

            private boolean readField(int length, boolean header) {
                while (this.offset < this.end && this.fieldBytes < length) {
                    int value = header ? this.readHeaderByte() : this.input[this.offset++] & 0xff;
                    this.fieldValue |= (long) value << (8 * this.fieldBytes++);
                }
                return this.fieldBytes == length;
            }

            private long consumeField() {
                long value = this.fieldValue;
                this.fieldValue = 0;
                this.fieldBytes = 0;
                return value;
            }

            private void readExtraLength() {
                if (this.readField(2, true)) {
                    this.extraRemaining = (int) this.consumeField();
                    this.readExtra();
                }
            }

            private void readExtra() {
                int count = Math.min(this.extraRemaining, this.end - this.offset);
                this.checksum.update(this.input, this.offset, count);
                this.offset += count;
                this.extraRemaining -= count;
                if (this.extraRemaining == 0) {
                    this.nextHeaderField();
                } else {
                    this.state = State.EXTRA;
                }
            }

            private void skipTerminatedHeaderField() {
                while (this.offset < this.end) {
                    if (this.readHeaderByte() == 0) {
                        this.nextHeaderField();
                        return;
                    }
                }
            }

            private void readHeaderChecksum() {
                if (this.readField(2, false)) {
                    if (this.consumeField() != (this.checksum.getValue() & 0xffff)) {
                        throw this.invalid("invalid gzip header checksum");
                    }
                    this.checksum.reset();
                    this.state = State.COMPRESSED;
                }
            }

            private void readTrailer() {
                if (this.readField(8, false)) {
                    long trailer = this.consumeField();
                    if ((int) trailer != (int) this.checksum.getValue() || (int) (trailer >>> 32) != (int) this.inflater.getBytesWritten()) {
                        throw this.invalid("invalid gzip member checksum or size");
                    }

                    this.inflater.reset();
                    this.checksum.reset();
                    this.headerBytes = 0;
                    this.state = State.DONE;
                }
            }

            private void finish() {
                if (this.state != State.DONE) {
                    throw this.invalid("truncated compressed stream");
                }
            }

            private void close() {
                if (this.inflater != null) {
                    this.inflater.end();
                    this.inflater = null;
                }
                this.input = null;
                this.output = null;
                this.outputView = null;
            }

            private HttpProtocolException invalid(String detail) {
                return new HttpProtocolStateException("invalid " + this.coding + " body coding: " + detail);
            }
        }
    }
}
