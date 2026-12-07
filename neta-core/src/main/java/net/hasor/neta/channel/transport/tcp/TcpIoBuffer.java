/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.nio.ByteBuffer;
import net.hasor.neta.bytebuf.ByteBufUtils;

/** Owns a direction's swap buffer until native operations and their callbacks have left it. */
final class TcpIoBuffer {
    ByteBuffer buffer;
    private          int      users;
    private          long     sequence;
    private          long     pendingIo;
    private volatile boolean  closed;
    private final    Runnable onReleased;

    TcpIoBuffer(ByteBuffer buffer, Runnable onReleased) {
        this.buffer = buffer;
        this.onReleased = onReleased;
    }

    synchronized boolean acquire() {
        if (this.closed) {
            return false;
        }

        this.users++;
        return true;
    }

    synchronized long beginIo() {
        if (this.closed) {
            return 0;
        }
        if (this.pendingIo != 0) {
            throw new IllegalStateException("TCP buffer already has pending I/O");
        }

        this.users++;
        this.pendingIo = ++this.sequence;
        return this.pendingIo;
    }

    synchronized boolean completeIo() {
        if (this.pendingIo == 0) {
            return false;
        }

        // Transfer the operation's hold to its callback, which releases it on exit.
        this.pendingIo = 0;
        return true;
    }

    synchronized boolean abortIo(long operation) {
        if (operation == 0 || this.pendingIo != operation) {
            return false;
        }

        this.pendingIo = 0;
        this.release();
        return true;
    }

    boolean isClosed() {
        return this.closed;
    }

    synchronized void release() {
        if (this.users == 0) {
            throw new IllegalStateException("TCP buffer hold already released");
        }

        this.users--;
        if (this.closed && this.users == 0) {
            this.free();
        }
    }

    synchronized void close() {
        if (!this.closed) {
            this.closed = true;
            if (this.users == 0) {
                this.free();
            }
        }
    }

    private void free() {
        ByteBuffer released = this.buffer;
        this.buffer = null;
        if (ByteBufUtils.CLEANER != null) {
            ByteBufUtils.CLEANER.freeDirectBuffer(released);
        }
        this.onReleased.run();
    }
}
