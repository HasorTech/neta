/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

final class CodecHandlerUtils {
    private CodecHandlerUtils() {
    }

    // Empty source messages occupy slots but carry no bytes of a stream frame.
    static boolean hasFrameInput(ProtoRcvQueue<ByteBuf> src) {
        while (src.hasMore()) {
            ByteBuf head = src.peekMessage();
            if (head != null && head.readableBytes() > 0) {
                return true;
            }
            src.skipMessage(1);
        }
        return false;
    }

    static void commitFrames(QueueByteBuf input) {
        try {
            if (input.readerIndex() == 0) {
                return;
            }

            input.markReader();
            if (input.readableBytes() > 0) {
                // Marking can compact storage. Only do this for copied frames with an unshared tail.
                ByteBuf tail = input.queue().peekMessage();
                if (tail.refCnt() == 1 && tail.readBytes() > 0) {
                    tail.markReader();
                }
            }
        } finally {
            input.release();
        }
    }

    // Copy without moving the reader. The caller commits the frame only after a successful offer.
    static boolean offerFrame(ByteBuf input, int length, ByteBuf frame, ProtoSndQueue<ByteBuf> dst) {
        boolean accepted = false;
        try {
            input.getBuffer(0, frame, length);
            frame.markWriter();
            accepted = dst.offerMessage(frame);
            return accepted;
        } finally {
            if (!accepted) {
                frame.release();
            }
        }
    }

    static boolean offerOwnedBuffer(ProtoSndQueue<ByteBuf> dst, ByteBuf buffer) {
        if (buffer == null) {
            return true;
        }

        boolean accepted = false;
        try {
            accepted = dst.offerMessage(buffer);
            return accepted;
        } finally {
            if (!accepted) {
                buffer.release();
            }
        }
    }
}
