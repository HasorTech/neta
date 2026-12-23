/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.net.SocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtProvider;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import static org.junit.jupiter.api.Assertions.*;

/** Captures the task submitted by a real channel close so tests can step each retry. */
final class CloseTaskProbe implements AutoCloseable {
    private final ThreadLocal<Attempt> capture = new ThreadLocal<>();
    private final NetManager           manager;
    private final SoContextService     context;
    private       TcpProvider          tcp;

    CloseTaskProbe() {
        NetConfig config = new NetConfig();
        config.setIoThreads(1);
        config.setTaskThreads(1);
        this.manager = new NetManager(config);
        this.context = new SoContextService(config, this.manager) {
            @Override
            public <T> Future<T> submitSoTask(DefaultSoTask task, T result) {
                Attempt attempt = capture.get();
                if (attempt != null && result == attempt.channel) {
                    assertNull(attempt.task, "close submitted more than one task");
                    BasicFuture<T> completion = new BasicFuture<>();
                    attempt.task = task;
                    attempt.onSuccess = () -> completion.completed(result);
                    attempt.onFailure = () -> completion.failed(task.getCause());
                    return completion;
                }
                return super.submitSoTask(task, result);
            }
        };
    }

    VrtChannel connect(ProtoInitializer initializer, VrtSoConfig config) throws Throwable {
        return (VrtChannel) this.connect(new VrtProvider(this.manager), new VrtSocketAddress(1), initializer, config);
    }

    NetChannel connectTcp(SocketAddress address, ProtoInitializer initializer) throws Throwable {
        this.tcp = new TcpProvider(this.manager);
        return this.connect(this.tcp, address, initializer, TcpProvider.newConfig());
    }

    private NetChannel connect(AsyncChannelProvider provider, SocketAddress address, ProtoInitializer initializer, SoConfig config) throws Throwable {
        AsyncChannel transport = provider.createClientChannel(this.context.nextID(), this.context, address, config);
        Future<NetChannel> connected = new BasicFuture<>();
        try {
            transport.connectTo(initializer, connected);
            return connected.get(3, TimeUnit.SECONDS);
        } catch (Throwable failure) {
            IOUtils.closeQuietly(transport);
            throw failure;
        }
    }

    Attempt start(NetChannel channel) {
        Attempt attempt = new Attempt(channel);
        this.capture.set(attempt);
        try {
            attempt.closed = channel.close();
        } finally {
            this.capture.remove();
        }
        assertNotNull(attempt.task, "close did not submit a task");
        return attempt;
    }

    @Override
    public void close() throws IOException {
        try {
            this.context.closeAll(true);
        } finally {
            try {
                this.context.shutdown();
            } finally {
                try {
                    if (this.tcp != null) {
                        this.tcp.shutdown();
                    }
                } finally {
                    this.manager.shutdown();
                }
            }
        }
    }

    static final class Attempt {
        private final NetChannel         channel;
        private       Future<NetChannel> closed;
        private       DefaultSoTask      task;
        private       Runnable           onSuccess;
        private       Runnable           onFailure;

        private Attempt(NetChannel channel) {
            this.channel = channel;
        }

        DefaultSoTask.SoTaskStatus step() throws InterruptedException {
            // Respect the close task's retry delay while the transport finishes an in-flight write.
            if (this.task.getDelayTime() > 0) {
                this.task.getDelayUnit().sleep(this.task.getDelayTime());
            }
            this.task.run();
            DefaultSoTask.SoTaskStatus status = this.task.getStatus();
            if (status == DefaultSoTask.SoTaskStatus.Finish) {
                this.onSuccess.run();
            } else if (status == DefaultSoTask.SoTaskStatus.Failed) {
                this.onFailure.run();
            }
            return status;
        }

        boolean isClosed() {
            assertFalse(this.closed.isCancelled());
            assertNull(this.closed.getCause(), "channel close failed");
            return this.closed.isDone();
        }
    }
}
