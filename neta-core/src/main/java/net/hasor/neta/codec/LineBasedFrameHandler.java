/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Splits queued {@link ByteBuf} data into frames terminated by {@code '\n'} or {@code "\r\n"}.
 * <p>
 * The handler scans raw bytes, can join delimiters that span multiple queued buffers,
 * and optionally keeps or strips the line delimiter from the emitted frame.
 * <pre>
 * input queue:   ["abc\r"] ["\n123\n"]
 * strip=true  -> ["abc"] ["123"]
 * strip=false -> ["abc\r\n"] ["123\n"]
 * </pre>
 * <p>
 * {@code maxLength} limits the content length before the delimiter. If no delimiter
 * is found before that limit is exceeded, a {@link TooLongFrameException} is thrown.
 * <p><b>Ownership:</b> emitted frames are newly allocated buffers owned by downstream.
 * Source buffers remain managed by the pipeline queue; this handler only advances their
 * read state while assembling the replacement frame.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2024-01-20
 */
public class LineBasedFrameHandler implements ProtoHandler<ByteBuf, ByteBuf> {
    /** Maximum length of a frame we're willing to decode, Throws an exception when maxLength is exceeded */
    private final int     maxLength;
    private final boolean stripDelimiter;

    /**
     * Creates a new decoder/encoder.
     * the maximum length is Integer.MAX_VALUE
     */
    public LineBasedFrameHandler() {
        this(Integer.MAX_VALUE, true);
    }

    /**
     * Creates a new decoder/encoder.
     * @param maxLength the maximum length of the decoded frame.
     * A {@link TooLongFrameException} is thrown if the length of the frame exceeds this value.
     */
    public LineBasedFrameHandler(final int maxLength) {
        this(maxLength, true);
    }

    /**
     * Creates a new decoder/encoder.
     * @param maxLength the maximum length of the decoded frame.
     * A {@link TooLongFrameException} is thrown if the length of the frame exceeds this value.
     * @param stripDelimiter whether the decoded frame should strip out the delimiter or not
     */
    public LineBasedFrameHandler(int maxLength, boolean stripDelimiter) {
        this.maxLength = maxLength;
        this.stripDelimiter = stripDelimiter;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
        if (!CodecHandlerUtils.hasFrameInput(src)) {
            return ProtoStatus.Next;
        }
        if (!dst.hasSlot()) {
            return ProtoStatus.Stop;
        }

        QueueByteBuf input = ByteBufUtils.queueBuffer(src);
        try {
            while (input.readableBytes() > 0 && dst.hasSlot()) {
                int end = input.expectLine();
                int length = end < 0 ? input.readableBytes() : end;
                // A trailing CR may still become the first byte of a split CRLF.
                if (end < 0 && input.getUInt8(length - 1) == '\r') {
                    length--;
                }
                if (this.maxLength > 0 && length > this.maxLength) {
                    throw new TooLongFrameException("frame length " + length + " exceeds " + this.maxLength);
                }
                if (end < 0) {
                    break;
                }

                int consumed = end + (input.getUInt8(end) == '\r' ? 2 : 1);
                int outputLength = this.stripDelimiter ? end : consumed;
                ByteBuf line = context.byteBufAllocator().buffer(Math.max(outputLength, 1));
                if (!CodecHandlerUtils.offerFrame(input, outputLength, line, dst)) {
                    return input.readerIndex() == 0 ? ProtoStatus.Stop : ProtoStatus.Next;
                }
                input.skipReadableBytes(consumed);
            }
            return ProtoStatus.Next;
        } finally {
            CodecHandlerUtils.commitFrames(input);
        }
    }
}