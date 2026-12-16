/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import net.hasor.cobble.ObjectUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Re-chunks {@link ByteBuf} messages into frames whose size stays within a configured range.
 * <p>
 * The handler reads bytes across one or more queued buffers, emits full frames of
 * {@code maxLength}, and optionally emits one final shorter frame when its size is
 * at least {@code minLength}. If the currently accumulated bytes do not reach
 * {@code minLength}, the data stays in the source queue and waits for more input.
 * <pre>
 * min=5, max=10
 * input queue:   [4 bytes] [10 bytes] [2 bytes]
 * output frames: [10 bytes] [6 bytes]
 * </pre>
 * <p>
 * The same logic is used on whichever side of the pipeline the handler is added,
 * so it can be used as either a decoder or an encoder.
 * <p><b>Ownership:</b> emitted frames are newly allocated buffers owned by downstream.
 * Source buffers remain managed by the pipeline queue; this handler only advances their
 * read state while copying bytes into replacement frames.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2024-01-20
 */
public class LimitFrameHandler implements ProtoHandler<ByteBuf, ByteBuf> {
    private final int minLength;
    private final int maxLength;

    /**
     * Creates a new decoder/encoder.
     * @param maxLength the maximum length of the decoded frame.
     */
    public LimitFrameHandler(int maxLength) {
        this(1, maxLength);
    }

    /**
     * Creates a new decoder/encoder.
     * @param minLength the minimum length of the decoded frame.
     * @param maxLength the maximum length of the decoded frame.
     */
    public LimitFrameHandler(int minLength, int maxLength) {
        this.minLength = ObjectUtils.checkPositive(minLength, "minLength");
        this.maxLength = maxLength;

        if (this.minLength > this.maxLength) {
            throw new IllegalArgumentException("maxLength: " + maxLength + " (expected: >= " + this.minLength + ")");
        }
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
            while (input.readableBytes() >= this.minLength && dst.hasSlot()) {
                int length = Math.min(input.readableBytes(), this.maxLength);
                ByteBuf frame = context.byteBufAllocator().buffer(length, this.maxLength);
                if (!CodecHandlerUtils.offerFrame(input, length, frame, dst)) {
                    break;
                }
                input.skipReadableBytes(length);
            }
            return ProtoStatus.Next;
        } finally {
            CodecHandlerUtils.commitFrames(input);
        }
    }
}
