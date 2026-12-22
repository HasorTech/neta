/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.LocalTransport;
import net.hasor.neta.channel.transport.NativeWriter;

final class ProcessTransport extends LocalTransport<ProcessSoConfig> {
    private final    AtomicBoolean polling = new AtomicBoolean();
    private          ChildProcess  child;
    private          ProcessOutput stdout;
    private          ProcessOutput stderr;
    private          NativeWriter  writer;
    private          boolean       errorFirst;
    private          boolean       exitSent;
    private volatile boolean       expired;
    private          Future<?>     exitTimer;

    ProcessTransport(long id, SoContext context, ProcessSocketAddress address, ProcessSoConfig config) {
        super(id, context, address, config);
    }

    ChildProcess child() {
        return this.child;
    }

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        this.context.getIoExecutor().execute(() -> {
            try {
                this.launch();
                this.activate(new ProcessChannel(this, initializer, this.context), future);
            } catch (Throwable error) {
                future.failed(error);
            }
        });
    }

    private void launch() throws IOException {
        if (!this.isOpen()) {
            throw new SoCloseException("Process connect cancelled");
        }
        ChildProcess started = new ChildProcess(this.context, (ProcessSocketAddress) this.remote, this.config);
        synchronized (this) {
            if (!this.isOpen()) {
                started.close();
                throw new SoCloseException("Process connect cancelled");
            }
            this.child = started;
            this.stdout = new ProcessOutput(this.context, this.config, started.output, ProcessMessageType.STDOUT);
            if (started.error != null) {
                this.stderr = new ProcessOutput(this.context, this.config, started.error, ProcessMessageType.STDERR);
            }
            Integer chunk = this.config.getSoSndBuf();
            this.writer = new NativeWriter(started.input, null, chunk == null || chunk < 1 ? 16384 : chunk, false, this::stdin, this::resume);
            started.watch(this::resume);
        }
    }

    private ByteBuf stdin(Object value) {
        if (value instanceof ProcessDataMessage data && data.getType() == ProcessMessageType.STDIN) {
            return data.content();
        }
        throw new IllegalArgumentException("Only STDIN data may be written to a process");
    }

    @Override
    protected void transfer() throws Throwable {
        if (this.inputClosed || this.exitSent) {
            return;
        }
        ProcessExitMessage exit = this.child.poll();
        if (exit != null && !this.outputClosed) {
            // The output pipes may still have data. Reject new writes before delivering it or EXIT.
            this.shutdownOutput();
        }
        if (this.queue != null && !this.queue.isEmpty()) {
            try {
                if (this.outputClosed) {
                    throw new SoCloseException("Child process stdin is closed");
                }
                this.writer.send(this.channel, this.queue);
            } catch (Throwable failure) {
                // EPIPE does not imply that stdout and stderr have been drained.
                this.shutdownOutput();
                this.queue.purge(failure);
                this.context.notifySndChannelException(this.id, false, new SoSndException("Process stdin failed", failure));
            }
        }
        this.deliver(this.errorFirst ? this.stderr : this.stdout);
        this.deliver(this.errorFirst ? this.stdout : this.stderr);
        this.errorFirst = !this.errorFirst;
        if (!this.isOpen() || !this.stdout.finished() || this.stderr != null && !this.stderr.finished()) {
            return;
        }
        if (exit == null) {
            this.pollExit();
        } else if (!this.exitSent && !this.channel.isReadBackpressured()) {
            this.exitSent = true;
            this.channel.notifyRcvSingle(exit);
            this.channel.whenEventsDelivered().thenRun(() -> {
                if (this.isOpen()) {
                    try {
                        this.inputClosed = true;
                        this.channel.notifyInputClosed();
                        this.channel.close();
                    } catch (Throwable failure) {
                        this.context.notifyRcvChannelException(this.id, true, new SoInputCloseException("Process exit", failure));
                    }
                }
            });
        }
    }

    private void deliver(ProcessOutput output) throws Throwable {
        if (output != null && this.isOpen() && !output.finished()) {
            ProcessDataMessage message = output.next(this.channel.isReadBackpressured(), this::resume, this.expired);
            if (message != null) {
                this.channel.getMonitor().updateRcvCounter(message.content().readableBytes());
                this.channel.notifyRcvSingle(message);
            }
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
                if (retry == 0 && config.getProcessExitTimeoutMs() > 0) {
                    this.delayTask(config.getProcessExitTimeoutMs(), TimeUnit.MILLISECONDS);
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
    public boolean supportsInputShutdown() {
        // The receive side also carries EXIT.
        return false;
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
        IOUtils.closeQuietly(this.stdout);
        IOUtils.closeQuietly(this.stderr);
        if (this.child != null) {
            this.child.close();
        }
    }
}
