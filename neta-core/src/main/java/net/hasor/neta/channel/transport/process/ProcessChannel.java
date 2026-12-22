/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.io.IOException;
import java.util.List;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetMonitor;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoContextService;

/** One owned process. Write bytes to stdin and receive typed output and exit messages. */
public final class ProcessChannel extends NetChannel {
    private boolean closing;

    ProcessChannel(ProcessTransport transport, ProtoInitializer initializer, SoContextService context) {
        super(transport.getChannelId(), new NetMonitor(), null, initializer, transport, context);
    }

    private ProcessTransport transport() {
        return (ProcessTransport) this.asyncChannel;
    }

    public long getPid() {
        return this.transport().child().pid;
    }

    public ProcessInfo getProcessInfo() {
        return this.transport().child().info();
    }

    /** An explicit snapshot. Ordinary I/O never walks the process tree. */
    public List<ProcessInfo> getProcessTree() {
        return this.transport().child().members();
    }

    /** Bypasses the pipeline and stdin queue. False means unsupported or no live target. */
    public boolean signal(ProcessSignal signal) throws IOException {
        return this.transport().child().signal(signal);
    }

    @Override
    protected void checkPendingRead() {
        this.transport().resume();
    }

    @Override
    public synchronized Future<NetChannel> close() {
        if (this.isInputClosed()) {
            return super.close();
        }
        if (!this.closing) {
            this.closing = true;
            // Use the standard close task for admitted writes, keeping the receive path open until EXIT.
            this.shutdownOutput().onCompleted(f -> this.transport().awaitExit());
        }
        return this.closeFuture;
    }
}
