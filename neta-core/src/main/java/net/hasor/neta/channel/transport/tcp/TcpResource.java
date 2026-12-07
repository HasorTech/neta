/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;

/** Keeps the channel group alive until a closed socket's native callbacks release their resources. */
final class TcpResource implements Closeable {
    private final TcpProvider       owner;
    private final Closeable         socket;
    private       List<TcpIoBuffer> buffers;
    private       int               users = 1;
    private       boolean           closed;

    TcpResource(TcpProvider owner, Closeable socket) {
        this.owner = owner;
        this.socket = socket;
    }

    synchronized void retain() throws ClosedChannelException {
        if (this.closed) {
            throw new ClosedChannelException();
        }
        this.users++;
    }

    synchronized TcpIoBuffer newIoBuffer(ByteBuffer storage) throws ClosedChannelException {
        if (this.closed) {
            throw new ClosedChannelException();
        }

        TcpIoBuffer buffer = new TcpIoBuffer(storage, this::release);
        if (this.buffers == null) {
            this.buffers = new ArrayList<>(2);
        }
        this.buffers.add(buffer);
        this.users++;
        return buffer;
    }

    void release() {
        boolean drained;
        synchronized (this) {
            if (this.users == 0) {
                throw new IllegalStateException("TCP resource already released");
            }
            drained = --this.users == 0;
        }
        if (drained) {
            this.owner.released(this);
        }
    }

    @Override
    public void close() throws IOException {
        List<TcpIoBuffer> closingBuffers;
        synchronized (this) {
            if (this.closed) {
                return;
            }

            this.closed = true;
            closingBuffers = this.buffers;
            this.buffers = null;
        }
        try {
            // Stop new I/O before closing the socket; active copies/callbacks keep their holds.
            // Closing outside this monitor avoids inversion with buffer release -> resource release.
            if (closingBuffers != null) {
                for (TcpIoBuffer buffer : closingBuffers) {
                    buffer.close();
                }
            }
        } finally {
            try {
                this.socket.close();
            } finally {
                this.release();
            }
        }
    }
}
