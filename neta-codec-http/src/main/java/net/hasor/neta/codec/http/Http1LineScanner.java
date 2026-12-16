/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.ByteSet;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;

/** Incremental byte scanning for HTTP/1 start lines, chunk-size lines, and header sections. */
final class Http1LineScanner {
    private static final ByteSet FIELD_NAME  = new ByteSet(Http1LineScanner::isToken);
    private static final ByteSet FIELD_VALUE = new ByteSet(value -> value == '\t' || value >= 32 && value != 127);
    private              ByteBuf lineBuffer;
    private              byte[]  shortLineBytes;
    private              int     lineFeedIndex;
    private              ByteBuf headerLineScratch;
    private              int     headerLineStart;
    private              int     headerLineLength;
    private              int     headerBytes;
    private              boolean headerLineComplete;
    private              boolean headerFoldWhitespace;

    interface HeaderLineConsumer<S> {
        // The view is borrowed for this call. Retain it to keep any unresolved fields.
        void onHeaderLine(S state, ByteBuf line, int nameStart, int nameLength, int valueStart, int valueLength);
    }

    // Start lines and chunk-size lines

    ByteBuf readRequestLine(ProtoRcvQueue<ByteBuf> src, int maxLength) {
        return this.readFramingLine(src, maxLength, true, true);
    }

    ByteBuf readResponseLine(ProtoRcvQueue<ByteBuf> src, int maxLength) {
        return this.readFramingLine(src, maxLength, true, false);
    }

    ByteBuf readChunkSizeLine(ProtoRcvQueue<ByteBuf> src, int maxLength) {
        return this.readFramingLine(src, maxLength, false, false);
    }

    // Complete lines borrow the input. Only fragments need bounded, private storage.
    private ByteBuf readFramingLine(ProtoRcvQueue<ByteBuf> src, int maxLength, boolean initial, boolean request) {
        int maxCapacity = (int) Math.min((long) maxLength + 2, Integer.MAX_VALUE);
        while (src.hasMore()) {
            ByteBuf input = src.peekMessage();
            if (input == null || input.readableBytes() == 0) {
                src.skipMessage(1);
                continue;
            }

            ByteBuf partial = this.lineBuffer;
            int pending = partial == null ? 0 : partial.readableBytes();
            int lineFeed = input.expect((byte) '\n', maxCapacity - pending);
            if (partial == null && lineFeed >= 0) {
                int length = lineFeed > 0 && input.getUInt8(lineFeed - 1) == '\r' ? lineFeed - 1 : lineFeed;
                if (length > maxLength) {
                    throw tooLong(initial, request, maxLength, length, null, input);
                }

                this.lineFeedIndex = lineFeed;
                return input;
            }

            int length = lineFeed >= 0 ? lineFeed + 1 : input.readableBytes();
            long required = (long) pending + length;
            if (lineFeed < 0) {
                long contentLength = required - (input.getByte(length - 1) == '\r' ? 1 : 0);
                if (contentLength > maxLength) {
                    throw tooLong(initial, request, maxLength, contentLength, partial, input);
                }
            }
            if (required > maxCapacity) {
                throw tooLong(initial, request, maxLength, required, partial, input);
            }

            if (partial == null || partial.writableBytes() < length) {
                long grown = partial == null ? 64 : (long) partial.capacity() * 2;
                int capacity = (int) Math.min(maxCapacity, Math.max(required, grown));
                ByteBuf replacement = this.allocateLineBuffer(capacity);

                try {
                    if (partial != null) {
                        replacement.writeBuffer(partial, pending);
                    }
                } catch (RuntimeException | Error e) {
                    replacement.release();
                    throw e;
                }
                if (partial != null) {
                    partial.release();
                }
                this.lineBuffer = partial = replacement;
            }

            partial.writeBuffer(input, length);
            partial.markWriter();
            if (lineFeed >= 0) {
                int contentLength = (int) required - (partial.getUInt8((int) required - 2) == '\r' ? 2 : 1);
                if (contentLength > maxLength) {
                    throw tooLong(initial, request, maxLength, contentLength, partial, null);
                }

                this.lineFeedIndex = (int) required - 1;
                return partial;
            }

            src.skipMessage(1);
        }

        return null;
    }

    int lineFeedIndex() {
        return this.lineFeedIndex;
    }

    boolean hasPendingFramingLine() {
        return this.lineBuffer != null;
    }

    // An HTTP/1.0 response probe hands off its prefix once it recognizes a status line.
    void adoptFramingPrefix(ByteBuf prefix) {
        if (this.lineBuffer != null) {
            throw new IllegalStateException("HTTP line scanner already has a prefix");
        }
        this.lineBuffer = prefix;
    }

    void consumeFramingLine(ByteBuf line, int consumedBytes) {
        if (line == this.lineBuffer) {
            this.releaseFramingLine();
        } else {
            line.skipReadableBytes(consumedBytes);
            if (line instanceof QueueByteBuf queue) {
                queue.markReaderDeferred();
            }
        }
    }

    private ByteBuf allocateLineBuffer(int capacity) {
        if (capacity > 64) {
            return ByteBuf.wrap(new byte[capacity], true);
        }

        if (this.shortLineBytes == null || this.shortLineBytes.length != capacity) {
            this.shortLineBytes = new byte[capacity];
        }
        return ByteBuf.wrap(this.shortLineBytes, true);
    }

    private void releaseFramingLine() {
        ByteBuf line = this.lineBuffer;
        this.lineBuffer = null;
        this.lineFeedIndex = 0;
        if (line != null) {
            line.release();
        }
    }

    private static HttpSizeLimitException tooLong(boolean initial, boolean request, int limit, long length, ByteBuf prefix, ByteBuf input) {
        if (!initial) {
            return new HttpHeaderTooLargeException("chunk size line exceeds limit", limit, length);
        }

        HttpInitialLineTooLongException overflow = new HttpInitialLineTooLongException("HTTP initial line too long: " + length + " > " + limit, limit, length);
        return request ? overflow.classifyRequestLine(prefix, input) : overflow;
    }

    // Header and trailer sections

    <S> boolean scanHeaderLines(ProtoRcvQueue<ByteBuf> src, S attachment, int maxHeaderSize, boolean unfold, boolean requireCrLf, HeaderLineConsumer<S> consumer) {
        try {
            while (src.hasMore()) {
                ByteBuf buffer = src.peekMessage();
                if (buffer == null) {
                    src.skipMessage(1);
                    continue;
                }

                ByteBuf chunkView = null;
                int chunkReaderIndex = 0;

                try {
                    while (buffer.readableBytes() > 0) {
                        if (this.headerLineComplete) {
                            this.headerLineComplete = false;
                            if (isHorizontalWhitespace(buffer.getByte(0))) {
                                // obs-fold includes whitespace before CRLF as well as after it.
                                while (this.headerLineLength > 0 && isHorizontalWhitespace(this.headerLineScratch.getByte(this.headerLineStart + this.headerLineLength - 1))) {
                                    this.headerLineLength--;
                                }
                                ByteBuf scratch = this.ensureScratchCapacity(1, maxHeaderSize);
                                scratch.writeByte((byte) ' ');
                                scratch.markWriter();
                                this.headerLineLength++;
                                this.headerFoldWhitespace = true;
                            } else {
                                int start = this.headerLineStart;
                                int length = this.headerLineLength;
                                consumeLine(attachment, this.finishScratchLine(length), start, length, consumer);
                            }
                        }

                        if (this.headerFoldWhitespace) {
                            int prefix = 0;
                            while (prefix < buffer.readableBytes() && isHorizontalWhitespace(buffer.getByte(prefix))) {
                                prefix++;
                            }
                            this.countWireBytes(prefix, maxHeaderSize);
                            buffer.skipReadableBytes(prefix);
                            if (buffer.readableBytes() == 0) {
                                break;
                            }

                            this.headerFoldWhitespace = false;
                        }

                        // A complete field can be published with the name length validated here.
                        int available = buffer.readableBytes();
                        boolean partialLine = this.headerLineLength > 0;
                        int relativeEnd = -1;
                        int nameLength = 0;
                        if (!partialLine) {
                            int colon = FIELD_NAME.matchingPrefix(buffer, 0, available);
                            if (colon == available) {
                                relativeEnd = available;
                            } else if (colon > 0 && buffer.getByte(colon) == ':') {
                                relativeEnd = lineFeedAfterValue(buffer, colon + 1, available);
                                nameLength = colon;
                            } else if (buffer.getByte(colon) == '\n') {
                                relativeEnd = colon;
                            } else if (buffer.getByte(colon) == '\r' && colon + 1 < available && buffer.getByte(colon + 1) == '\n') {
                                relativeEnd = colon + 1;
                            }
                        }
                        if (relativeEnd < 0) {
                            // Locate the physical line before reporting size or syntax errors.
                            nameLength = 0;
                            relativeEnd = buffer.expect((byte) '\n', available);
                        }

                        // An accepted prefix that reaches the end contains no LF to search for again.
                        if (relativeEnd < 0 || relativeEnd == available) {
                            int remaining = buffer.readableBytes();
                            this.countWireBytes(remaining, maxHeaderSize);
                            this.appendScratch(buffer, 0, remaining, maxHeaderSize);
                            buffer.skipReadableBytes(remaining);
                            break;
                        }

                        this.countWireBytes(relativeEnd + 1, maxHeaderSize);
                        ByteBuf line = buffer;
                        int lineStart = 0;
                        int lineLength = relativeEnd;
                        boolean endsWithCr;
                        if (partialLine) {
                            this.appendScratch(buffer, 0, relativeEnd, maxHeaderSize);
                            endsWithCr = this.scratchEndsWithCarriageReturn();
                            if (endsWithCr) {
                                this.headerLineLength--;
                            }
                            lineStart = this.headerLineStart;
                            lineLength = this.headerLineLength;
                        } else {
                            endsWithCr = relativeEnd > 0 && buffer.getByte(relativeEnd - 1) == '\r';
                            if (endsWithCr) {
                                lineLength--;
                            }
                        }
                        if (requireCrLf && !endsWithCr) {
                            throw new HttpBadRequestException("chunk trailer line must end with CRLF");
                        }

                        if (lineLength == 0) {
                            buffer.skipReadableBytes(relativeEnd + 1);
                            if (buffer.readableBytes() == 0) {
                                src.skipMessage(1);
                            }
                            this.releaseHeaderScratch();
                            return true;
                        }

                        // A response field is not final until the next line is known not to fold.
                        if (unfold && (relativeEnd + 1 == buffer.readableBytes() || isHorizontalWhitespace(buffer.getByte(relativeEnd + 1)))) {
                            if (!partialLine) {
                                this.appendScratch(buffer, 0, lineLength, maxHeaderSize);
                            }
                            this.headerLineComplete = true;
                            buffer.skipReadableBytes(relativeEnd + 1);
                            continue;
                        }

                        if (partialLine) {
                            line = this.finishScratchLine(lineLength);
                        } else {
                            // The scanner holds the view while consumers acquire their own ownership.
                            if (chunkView == null) {
                                chunkView = buffer.slice(0, buffer.readableBytes());
                                chunkReaderIndex = buffer.readerIndex();
                            }
                            int offset = buffer.readerIndex() - chunkReaderIndex;
                            lineStart = offset;
                            line = chunkView;
                        }

                        if (nameLength > 0) {
                            publishField(attachment, line, lineStart, nameLength, lineStart + lineLength, consumer);
                        } else {
                            consumeLine(attachment, line, lineStart, lineLength, consumer);
                        }
                        buffer.skipReadableBytes(relativeEnd + 1);
                    }
                } finally {
                    if (chunkView != null) {
                        chunkView.free();
                    }
                }
                src.skipMessage(1);
            }
            return false;
        } catch (RuntimeException | Error e) {
            this.releaseHeaderScratch();
            throw e;
        }
    }

    private static int lineFeedAfterValue(ByteBuf source, int start, int available) {
        int stop = start + FIELD_VALUE.matchingPrefix(source, start, available - start);
        if (stop < available && source.getByte(stop) == '\r') {
            stop++;
        }
        return stop == available || source.getByte(stop) == '\n' ? stop : -1;
    }

    private static <S> void consumeLine(S state, ByteBuf line, int start, int length, HeaderLineConsumer<S> consumer) {
        int end = start + length;
        int colon = start + FIELD_NAME.matchingPrefix(line, start, length);
        if (colon < end && line.getByte(colon) != ':') {
            throw new HttpBadRequestException("invalid header name");
        }
        if (colon == start || colon == end) {
            throw new HttpBadRequestException("invalid header line (empty name or no colon)");
        }

        int valueStart = colon + 1;
        int valueLength = end - valueStart;
        if (FIELD_VALUE.matchingPrefix(line, valueStart, valueLength) != valueLength) {
            throw new HttpBadRequestException("invalid control octet in header value");
        }

        publishField(state, line, start, colon - start, end, consumer);
    }

    private static <S> void publishField(S state, ByteBuf line, int start, int nameLength, int end, HeaderLineConsumer<S> consumer) {
        int valueStart = start + nameLength + 1;
        while (valueStart < end && isHorizontalWhitespace(line.getByte(valueStart))) {
            valueStart++;
        }
        while (end > valueStart && isHorizontalWhitespace(line.getByte(end - 1))) {
            end--;
        }
        consumer.onHeaderLine(state, line, start, nameLength, valueStart, end - valueStart);
    }

    private static boolean isToken(int value) {
        // ASCII letters and digits.
        return value >= '0' && value <= '9' || value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' ||
                // Additional token characters.
                value == '!' || value == '#' || value == '$' || value == '%' || value == '&' || value == '\'' || value == '*' || value == '+' || value == '-' || value == '.' || value == '^' || value == '_' || value == '`' || value == '|' || value == '~';
    }

    private void countWireBytes(int bytes, int limit) {
        long total = (long) this.headerBytes + bytes;
        this.headerBytes = (int) Math.min(Integer.MAX_VALUE, total);
        if (total > limit) {
            throw new HttpHeaderTooLargeException("HTTP headers too large: " + total + " > " + limit, limit, total);
        }
    }

    private void appendScratch(ByteBuf source, int offset, int length, int maxHeaderSize) {
        if (length <= 0) {
            return;
        }

        ByteBuf scratch = this.ensureScratchCapacity(length, maxHeaderSize);
        source.getBuffer(offset, scratch, length);
        scratch.markWriter();
        this.headerLineLength += length;
    }

    private ByteBuf ensureScratchCapacity(int length, int maxHeaderSize) {
        int currentLength = this.headerLineLength;
        long nextLength = (long) currentLength + length;
        int maxCapacity = (int) Math.min((long) maxHeaderSize + 2, Integer.MAX_VALUE);
        if (nextLength > maxCapacity) {
            throw new HttpHeaderTooLargeException("HTTP headers too large: " + nextLength + " > " + maxHeaderSize, maxHeaderSize, nextLength);
        }

        ByteBuf scratch = this.headerLineScratch;
        if (scratch == null) {
            int capacity = Math.min(Math.max(128, length), maxCapacity);
            scratch = ByteBufUtils.POOLED_HEAP_ALLOCATOR.buffer(capacity, capacity);
            this.headerLineScratch = scratch;
        } else if (scratch.writerIndex() != this.headerLineStart + currentLength || length > scratch.writableBytes()) {
            boolean needsGrowth = length > scratch.writableBytes();
            long capacityHint = needsGrowth ? (long) scratch.capacity() * 2 : scratch.capacity();
            int capacity = (int) Math.min(Math.max(nextLength, capacityHint), maxCapacity);
            ByteBuf next = ByteBufUtils.POOLED_HEAP_ALLOCATOR.buffer(capacity, capacity);
            try {
                // Published prefixes retain the old buffer. Copy only the unfinished field.
                scratch.getBuffer(this.headerLineStart, next, currentLength);
                next.markWriter();
            } catch (RuntimeException | Error e) {
                next.release();
                throw e;
            }
            this.headerLineScratch = next;
            this.headerLineStart = 0;
            scratch.release();
            scratch = next;
        }
        return scratch;
    }

    private ByteBuf finishScratchLine(int length) {
        if (length == 0) {
            return ByteBuf.EMPTY;
        }

        ByteBuf scratch = this.headerLineScratch;
        // A stripped CR may remain between fields. Published ranges exclude it.
        this.headerLineStart = scratch.writerIndex();
        this.headerLineLength = 0;
        return scratch;
    }

    private boolean scratchEndsWithCarriageReturn() {
        int length = this.headerLineLength;
        return length > 0 && this.headerLineScratch.getByte(this.headerLineStart + length - 1) == '\r';
    }

    private void releaseHeaderScratch() {
        ByteBuf scratch = this.headerLineScratch;
        this.headerLineScratch = null;
        this.headerLineStart = 0;
        this.headerLineLength = 0;
        this.headerLineComplete = false;
        this.headerFoldWhitespace = false;
        if (scratch != null) {
            scratch.release();
        }
    }

    void reset() {
        this.headerBytes = 0;
        this.releaseFramingLine();
        this.releaseHeaderScratch();
    }

    private static boolean isHorizontalWhitespace(int value) {
        return value == ' ' || value == '\t';
    }
}
