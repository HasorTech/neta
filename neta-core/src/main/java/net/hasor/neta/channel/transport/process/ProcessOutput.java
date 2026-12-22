/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.SwapFileByteBuf;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.NativeDescriptor;

/** Per-pipe bounded storage. An unread pipe is left to the OS once its own spool fills. */
final class ProcessOutput implements Closeable {
    private final NativeDescriptor<?> pipe;
    private final ProcessMessageType  type;
    private final byte[]              bytes;
    private final int                 limit;
    private final ByteBuf             spool;
    private       boolean             eof;
    private       boolean             closed;

    ProcessOutput(SoContextService context, ProcessSoConfig config, NativeDescriptor<?> pipe, ProcessMessageType type) {
        this.pipe = pipe;
        this.type = type;
        Integer chunk = config.getSoRcvBuf();
        this.bytes = new byte[chunk == null || chunk < 1 ? 16384 : chunk];
        this.limit = config.getSwapMaxBytes();
        this.spool = config.isSwapEnabled() ? context.getByteBufAllocator().swapFile(config.getSwapMemoryThreshold(), Math.min(SwapFileByteBuf.DEFAULT_SEGMENT_SIZE, this.limit)) : null;
    }

    synchronized ProcessDataMessage next(boolean paused, Runnable resume, boolean expired) throws IOException {
        if (this.closed || paused && this.spool == null) {
            return null;
        }
        int room = this.spool == null ? this.bytes.length : this.limit - this.spool.readableBytes();
        if (!this.eof && room > 0) {
            int count = this.pipe.read(this.bytes, Math.min(room, this.bytes.length), null, resume);
            if (count == -1 || expired && count == NativeDescriptor.AGAIN) {
                this.eof = true;
                this.pipe.close();
            } else if (count != NativeDescriptor.AGAIN) {
                if (this.spool == null) {
                    return new ProcessDataMessage(this.type, ByteBuf.wrap(Arrays.copyOf(this.bytes, count)));
                }
                this.spool.writeBytes(this.bytes, 0, count);
                this.spool.markWriter();
                if (paused) {
                    resume.run();
                }
            }
        }
        if (!paused && this.spool != null && this.spool.readableBytes() > 0) {
            byte[] chunk = new byte[Math.min(this.bytes.length, this.spool.readableBytes())];
            this.spool.readBytes(chunk);
            this.spool.discardReadBytes();
            return new ProcessDataMessage(this.type, ByteBuf.wrap(chunk));
        }
        return null;
    }

    synchronized boolean finished() {
        return this.closed || this.eof && (this.spool == null || this.spool.readableBytes() == 0);
    }

    @Override
    public synchronized void close() {
        if (!this.closed) {
            this.closed = true;
            IOUtils.closeQuietly(this.pipe);
            if (this.spool != null) {
                this.spool.release();
            }
        }
    }
}
