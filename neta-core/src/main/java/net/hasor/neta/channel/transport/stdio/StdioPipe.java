/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.internal.natives.stdio.NativeStdio;

/** Each pipe has a single direction and a single consumer, including the exit watcher. */
final class StdioPipe implements Closeable {
    private final SoContextService  context;
    private final NativeStdio.Pipe  pipe;
    private final SelectableChannel channel;
    private       Runnable          waiting;
    private       boolean           closed;

    StdioPipe(SoContextService context, NativeStdio.Pipe pipe) throws IOException {
        this.context = context;
        this.pipe = pipe;
        try {
            this.channel = pipe.selectableChannel();
        } catch (Throwable failure) {
            pipe.close();
            throw failure;
        }
    }

    synchronized int read(byte[] bytes, int limit, Runnable resume) throws IOException {
        this.checkOpen();
        int count = this.pipe.read(bytes, limit);
        if (count == NativeStdio.AGAIN) {
            this.watch(SelectionKey.OP_READ, resume);
        }
        return count;
    }

    synchronized int write(ByteBuffer bytes, Runnable resume) throws IOException {
        this.checkOpen();
        int count = this.pipe.write(bytes.array(), bytes.position(), bytes.remaining());
        if (count == NativeStdio.AGAIN) {
            this.watch(SelectionKey.OP_WRITE, resume);
        }
        return count;
    }

    synchronized void watchExit(Runnable resume) throws IOException {
        this.checkOpen();
        this.watch(SelectionKey.OP_READ, resume);
    }

    private void checkOpen() throws ClosedChannelException {
        if (this.closed) {
            throw new ClosedChannelException();
        }
    }

    private void watch(int operation, Runnable resume) throws IOException {
        if (this.waiting != null) {
            return;
        }
        this.waiting = resume;
        if (this.channel != null) {
            this.context.watchIo(this.channel, operation, this::ready);
            return;
        }
        // Windows overlapped pipes cannot be registered with a socket selector.
        this.context.submitSoTask(new DefaultSoTask() {
            @Override
            protected void doWork(int retry) {
                if (retry == 0) {
                    this.delayTask(10, TimeUnit.MILLISECONDS);
                } else {
                    ready(null);
                    this.finishTask();
                }
            }
        }, null);
    }

    private void ready(SelectionKey key) {
        Runnable resume;
        synchronized (this) {
            if (this.closed) {
                return;
            }
            if (key != null) {
                key.interestOps(0);
            }
            resume = this.waiting;
            this.waiting = null;
        }
        if (resume != null) {
            resume.run();
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (this) {
            if (this.closed) {
                return;
            }
            this.closed = true;
            this.waiting = null;
        }
        this.pipe.close();
        if (this.channel != null) {
            this.context.wakeupIo();
        }
    }
}
