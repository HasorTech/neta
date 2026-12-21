/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
import java.util.concurrent.CompletableFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.CodecException;

/** A transform consumes at most one block per available output slot. */
abstract class Base64Handler implements ProtoHandler<ByteBuf, ByteBuf> {
    private static final int                     BLOCK = 6144;
    private              CompletableFuture<Void> eof;
    private              boolean                 closing;

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent end) {
            this.eof = end.defer();
        } else if (event.getData() == SoCloseEvent.INSTANCE) {
            this.closing = true;
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf input = src.peekMessage();
            int size = Math.min(BLOCK, input.readableBytes());
            boolean last = input.isLast() && size == input.readableBytes();
            ByteBuf output;
            try {
                output = this.transform(input, size, last);
            } catch (RuntimeException failure) {
                src.skipMessage(1);
                throw failure;
            }
            if (input.readableBytes() == 0) {
                src.skipMessage(1);
            }
            if (last || output.readableBytes() > 0) {
                offer(dst, last ? ByteBuf.last(output) : output);
            }
        }

        // Transport EOF follows every queued chunk. An ordinary empty flush preserves the tail.
        if (!src.hasMore() && dst.hasSlot() && (this.closing || this.eof != null)) {
            ByteBuf tail = this.transform(ByteBuf.EMPTY, 0, true);
            if (tail.readableBytes() > 0) {
                offer(dst, tail);
            }
            this.closing = false;
            if (this.eof != null) {
                this.eof.complete(null);
                this.eof = null;
            }
        }
        return ProtoStatus.Next;
    }

    private static void offer(ProtoSndQueue<ByteBuf> dst, ByteBuf output) {
        if (!dst.offerMessage(output)) {
            output.release();
            throw new CodecException("Base64 output slot lost");
        }
    }

    protected abstract ByteBuf transform(ByteBuf input, int size, boolean last);
}
