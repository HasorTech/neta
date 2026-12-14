/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import java.io.IOException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Splits an inbound {@link ByteBuf} byte stream into frames based on one or more
 * fixed byte-sequence delimiters.
 * <p>
 * Unlike {@link LineBasedFrameHandler} which only recognises {@code '\n'}/{@code '\r\n'},
 * this handler accepts arbitrary byte sequences as delimiters — for example
 * {@code 0x00}, {@code 0xFF 0xFE}, or the HTTP header separator {@code "\r\n\r\n"}.
 * <p>
 * An exception is thrown when the frame length exceeds the configured
 * {@code maxLength} before a delimiter is found.
 * <p>
 * <b>Typical use cases:</b>
 * <ul>
 *   <li>Custom binary protocols with fixed end-of-frame markers</li>
 *   <li>Text protocols with non-newline terminators (e.g. null-terminated strings)</li>
 *   <li>HTTP/1.x header block detection ({@code \r\n\r\n})</li>
 * </ul>
 * <p>
 * The first delimiter to finish wins. Ties favor the longest delimiter.
 * Frames exclude the delimiter and retain their payload until released by downstream.
 */
public class DelimiterBasedFrameHandler implements ProtoHandler<ByteBuf, ByteBuf> {
    private final int      maxLength;
    private final byte[][] delimiters;

    /** Decode NUL-terminated frames with up to 8192 payload bytes. */
    public DelimiterBasedFrameHandler() {
        this(8192, new byte[] { 0 });
    }

    public DelimiterBasedFrameHandler(int maxLength, byte[]... delimiters) {
        if (maxLength < 1 || delimiters.length == 0) {
            throw new IllegalArgumentException("A positive frame limit and at least one delimiter are required.");
        }

        this.maxLength = maxLength;
        this.delimiters = new byte[delimiters.length][];
        for (int i = 0; i < delimiters.length; i++) {
            if (delimiters[i] == null || delimiters[i].length == 0) {
                throw new IllegalArgumentException("Empty delimiter.");
            }
            this.delimiters[i] = delimiters[i].clone();
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws IOException {
        boolean progress = false;
        try (QueueByteBuf input = ByteBufUtils.queueBuffer(src)) {
            while (input.readableBytes() > 0 && dst.hasSlot()) {
                int length = -1;
                int end = -1;
                boolean incomplete = input.readableBytes() <= this.maxLength;
                for (byte[] delimiter : this.delimiters) {
                    int limit = (int) Math.min(input.readableBytes(), (long) this.maxLength + delimiter.length);
                    int offset = input.expect(delimiter, limit);
                    if (offset < 0) {
                        if (!incomplete && end < 0) {
                            incomplete = hasPartialDelimiter(input, delimiter);
                        }
                        continue;
                    }

                    int next = offset + delimiter.length;
                    if (end < 0 || next < end || (next == end && offset < length)) {
                        end = next;
                        length = offset;
                    }
                }

                if (end < 0) {
                    if (!incomplete) {
                        throw new TooLongFrameException("frame exceeds " + this.maxLength + " bytes");
                    }
                    break;
                }

                // Only advance the receive queue once the output owns the slice.
                if (!CodecHandlerUtils.offerOwnedBuffer(dst, input.slice(0, length))) {
                    break;
                }
                input.skipReadableBytes(end);
                input.markReader();
                progress = true;
            }
        }
        return progress ? ProtoStatus.Next : ProtoStatus.Stop;
    }

    // Bytes beyond the payload limit are legal only as part of a delimiter split across reads.
    private boolean hasPartialDelimiter(ByteBuf input, byte[] delimiter) {
        int size = input.readableBytes();
        for (int start = Math.max(0, size - delimiter.length + 1); start <= this.maxLength; start++) {
            int offset = start;
            while (offset < size && input.getByte(offset) == delimiter[offset - start]) {
                offset++;
            }
            if (offset == size) {
                return true;
            }
        }
        return false;
    }
}
