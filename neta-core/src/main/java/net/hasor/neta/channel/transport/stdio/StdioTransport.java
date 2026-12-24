/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.AbstractTransferChannel;
import net.hasor.neta.internal.natives.stdio.NativeStdio;

final class StdioTransport extends AbstractTransferChannel<StdioSoConfig> {
    private final    AtomicBoolean      polling    = new AtomicBoolean();
    private final    Runnable           onWritable = this::resume;
    private final    StdioSocketAddress remote;
    private          ChildProcess       child;
    private          StdioOutput        stdout;
    private          StdioOutput        stderr;
    private          int                inputChunk;
    private          ByteBuffer         pendingInput;
    private volatile StdioErrorChannel  errorChannel;
    private          boolean            errorFirst;
    private          boolean            stderrEnded;
    private          boolean            stdoutEnded;
    private          boolean            exitSent;
    private volatile boolean            expired;
    private          Future<?>          exitTimer;
    private volatile boolean            inputClosed;
    private volatile boolean            outputClosed;

    StdioTransport(long id, SoContext context, StdioSocketAddress address, StdioSoConfig soConfig) {
        super(id, context, soConfig);
        this.remote = address;
    }

    StdioErrorChannel stderrChannel() {
        return this.errorChannel;
    }

    ChildProcess child() {
        return this.child;
    }

    @Override
    public StdioSocketAddress getRemoteAddress() {
        return this.remote;
    }

    @Override
    public StdioSocketAddress getLocalAddress() {
        return this.remote;
    }

    @Override
    public boolean isInputShutdown() {
        return this.inputClosed;
    }

    @Override
    public boolean isOutputShutdown() {
        return this.outputClosed;
    }

    @Override
    public boolean supportsInputShutdown() {
        return false;
    }

    @Override
    public boolean supportsOutputShutdown() {
        return true;
    }

    @Override
    public Future<Void> shutdownInput() {
        this.inputClosed = true;
        return Futures.buildCompleted(null);
    }

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        int timeout = this.soConfig.getConnectTimeoutMs();
        StartDeadline deadline = timeout > 0 ? new StartDeadline(timeout, future) : null;
        if (deadline != null) {
            Future<?> timer = this.context.submitSoTask(deadline, this);
            timer.onFailed(f -> deadline.fail(f.getCause()));
            future.onFinal(f -> timer.cancel(false));
        }
        this.context.getIoExecutor().execute(() -> {
            StdioChannel parent = null;
            try {
                if (!this.launch(deadline)) {
                    return;
                }
                parent = new StdioChannel(this, initializer, this.context);
                if (this.stderr != null && this.isOpen()) {
                    var error = new StdioErrorChannel(parent, this, this.context, this.soConfig.getStderrInitializer());
                    this.context.initChannel(error, true);
                    this.errorChannel = error;
                    if (!this.isOpen()) {
                        error.closeNow();
                    }
                }
                this.activate(parent, future);
            } catch (Throwable error) {
                if (parent != null) {
                    parent.closeNow();
                }
                future.failed(error);
            }
        });
    }

    // The worker and the native launcher race only until the child and its pipes are available.
    private final class StartDeadline extends DefaultSoTask {
        private final long               expires;
        private final Future<NetChannel> connection;
        private final AtomicBoolean      pending = new AtomicBoolean(true);

        StartDeadline(int timeout, Future<NetChannel> connection) {
            this.expires = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
            this.connection = connection;
            this.delayTask(timeout, TimeUnit.MILLISECONDS);
        }

        boolean expired() {
            if (System.nanoTime() - this.expires >= 0) {
                this.runTimeout();
            }
            return !this.pending.get();
        }

        boolean completeLaunch() {
            return !this.expired() && this.pending.compareAndSet(true, false);
        }

        void fail(Throwable cause) {
            if (this.pending.compareAndSet(true, false)) {
                this.connection.failed(cause);
            }
        }

        void runTimeout() {
            this.fail(new SoConnectTimeoutException("STDIO process startup timed out: " + remote));
        }

        @Override
        protected void doWork(int retry) {
            this.runTimeout();
            this.finishTask();
        }
    }

    private boolean launch(StartDeadline deadline) throws IOException {
        if (!this.isOpen() || (deadline != null && deadline.expired())) {
            return false;
        }
        ChildProcess started;
        try {
            started = new ChildProcess(this.context, this.remote, this.soConfig);
        } catch (Throwable error) {
            if (deadline != null && !deadline.completeLaunch()) {
                return false;
            }
            throw error;
        }
        if (deadline != null && !deadline.completeLaunch()) {
            IOUtils.closeQuietly(started);
            return false;
        }
        synchronized (this) {
            if (!this.isOpen()) {
                started.close();
                return false;
            }
            this.child = started;
            this.stdout = new StdioOutput(this.context, this.soConfig, started.output);
            if (started.error != null) {
                this.stderr = new StdioOutput(this.context, this.soConfig, started.error);
            }
            Integer chunk = this.soConfig.getSoSndBuf();
            this.inputChunk = chunk == null || chunk < 1 ? 16384 : chunk;
            started.watch(this::resume);
            return true;
        }
    }

    private void writeStdin() throws IOException {
        SoSndData head = this.queue.peekData();
        if (head == null) {
            return;
        }
        if (this.pendingInput == null) {
            ByteBuffer bytes = ByteBuffer.allocate((int) Math.min(this.inputChunk, head.getDataSize()));
            head.transferTo(bytes);
            this.pendingInput = bytes.flip();
        }
        ByteBuffer bytes = this.pendingInput;
        int count;
        synchronized (this.child.input) {
            // Copying the message may have closed or purged the channel.
            if (this.channel.isOutputClosed() || this.queue.peekData() != head) {
                this.pendingInput = null;
                return;
            }
            count = this.child.input.write(bytes, this.onWritable);
        }
        if (count == NativeStdio.AGAIN) {
            return;
        }
        bytes.position(bytes.position() + count);
        if (!bytes.hasRemaining()) {
            this.pendingInput = null;
        }
        this.writeProgress(head, count, !bytes.hasRemaining());
    }

    @Override
    protected void transfer() throws Throwable {
        if (this.inputClosed || this.exitSent) {
            return;
        }
        StdioExitEvent exit = this.child.poll();
        if (exit != null && !this.outputClosed) {
            // The output pipes may still have data. Reject new writes before delivering it or EXIT.
            this.shutdownOutput();
        }
        if (this.queue != null && !this.queue.isEmpty()) {
            try {
                if (this.outputClosed) {
                    throw new SoCloseException("Child process stdin is closed");
                }
                this.writeStdin();
            } catch (Throwable failure) {
                // EPIPE does not imply that stdout and stderr have been drained.
                this.shutdownOutput();
                this.queue.purge(failure);
                this.context.notifySndChannelException(this.channelId, false, new SoSndException("Process stdin failed", failure));
            }
        }
        this.deliver(this.errorFirst ? this.stderr : this.stdout);
        this.deliver(this.errorFirst ? this.stdout : this.stderr);
        this.errorFirst = !this.errorFirst;
        if (!this.isOpen()) {
            return;
        }
        if (this.stderr != null && this.stderr.finished() && !this.stderrEnded && !this.errorChannel.isClose() && !this.errorChannel.isReadBackpressured()) {
            this.stderrEnded = true;
            this.errorChannel.notifyInputClosed();
        }
        if (!this.stdout.finished() || this.stderr != null && !this.stderr.finished()) {
            return;
        }
        if (exit == null) {
            this.pollExit();
            return;
        }
        if (!this.stdoutEnded && !this.channel.isReadBackpressured()) {
            this.stdoutEnded = true;
            this.channel.notifyInputClosed();
        }
        // EOF can flush a final frame or be deferred by either pipeline.
        if (!this.channel.isInputClosed() || this.errorChannel != null && !this.errorChannel.isClose() && !this.errorChannel.isInputClosed()) {
            return;
        }
        this.exitSent = true;
        this.inputClosed = true;
        var delivered = this.channel.whenEventsDelivered();
        if (this.errorChannel != null) {
            delivered = CompletableFuture.allOf(delivered, this.errorChannel.whenEventsDelivered());
        }
        delivered.thenRun(() -> {
            if (this.isOpen()) {
                this.channel.fireEvent(StdioExitEvent.class, exit);
                this.channel.whenEventsDelivered().thenRun(((StdioChannel) this.channel)::finishExit);
            }
        });
    }

    private void deliver(StdioOutput output) throws Throwable {
        if (output == null || !this.isOpen() || output.finished()) {
            return;
        }
        NetChannel target = output == this.stdout ? this.channel : this.errorChannel;
        ByteBuf bytes = output.next(target.isReadBackpressured(), this::resume, this.expired);
        if (bytes == null) {
            return;
        }
        if (target.isClose()) {
            // Keep draining after a local stderr close so the child process can still write.
            bytes.release();
            this.resume();
        } else {
            target.getMonitor().updateRcvCounter(bytes.readableBytes());
            target.notifyRcvSingle(bytes);
        }
    }

    private void pollExit() {
        if (this.child.hasWatcher() || !this.polling.compareAndSet(false, true)) {
            return;
        }
        // Only needed when both pipes have reached EOF before exit and no pidfd is available.
        this.context.submitSoTask(new DefaultSoTask() {
            @Override
            protected void doWork(int retry) {
                if (retry == 0) {
                    this.delayTask(20, TimeUnit.MILLISECONDS);
                } else {
                    polling.set(false);
                    resume();
                    this.finishTask();
                }
            }
        }, this);
    }

    synchronized void awaitExit() {
        if (!this.isOpen()) {
            return;
        }
        this.exitTimer = this.context.submitSoTask(new DefaultSoTask() {
            @Override
            protected void doWork(int retry) {
                if (retry == 0 && soConfig.getProcessExitTimeoutMs() > 0) {
                    this.delayTask(soConfig.getProcessExitTimeoutMs(), TimeUnit.MILLISECONDS);
                    return;
                }
                if (isOpen()) {
                    try {
                        if (child.force()) {
                            expired = true;
                            resume();
                        } else {
                            channel.closeNow();
                        }
                    } catch (Exception error) {
                        this.failedTask(error);
                        return;
                    }
                }
                this.finishTask();
            }
        }, this);
        this.exitTimer.onFailed(f -> this.channel.closeNow());
    }

    @Override
    public void shutdownOutput() throws IOException {
        this.outputClosed = true;
        this.child.input.close();
    }

    @Override
    protected synchronized void release() throws IOException {
        if (this.exitTimer != null) {
            this.exitTimer.cancel(false);
        }
        if (this.errorChannel != null) {
            this.errorChannel.closeNow();
        }
        IOUtils.closeQuietly(this.stdout);
        IOUtils.closeQuietly(this.stderr);
        if (this.child != null) {
            this.child.close();
        }
    }
}
