/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.IOException;
import java.net.SocketAddress;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.SelectionKey;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.LocalTransport;
import net.hasor.neta.channel.transport.NativeWriter;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.unix.NativeUnix;

final class UnixTransport extends LocalTransport<UnixSoConfig> {
    private final    UnixSocket     socket;
    private final    UnixServer     owner;
    private final    UnixSocketType type;
    private final    NativeWriter   writer;
    private final    byte[]         peer;
    private          byte[]         buffer;
    private volatile byte[]         received;

    UnixTransport(long id, SoContextService context, UnixDomainSocketAddress remote, UnixSoConfig config) throws IOException {
        this(id, context, remote, config, new UnixSocket(context, config.getType()), null);
        try {
            if (config.getLocalAddress() != null || this.type == UnixSocketType.DATAGRAM) {
                this.socket.bind(config.getLocalAddress());
            }
        } catch (Throwable failure) {
            IOUtils.closeQuietly(this.socket);
            throw failure;
        }
    }

    UnixTransport(long id, SoContextService context, UnixDomainSocketAddress remote, UnixSoConfig config, UnixSocket socket, UnixServer owner) {
        super(id, context, remote, config);
        this.socket = socket;
        this.owner = owner;
        this.type = config.getType();
        this.peer = NativeLibraryResources.unix().encode(remote);
        boolean packet = this.type != UnixSocketType.STREAM;
        this.writer = new NativeWriter(socket.descriptor, owner == null ? null : this.peer, packet ? config.getMaxPacketBytes() : 16384, packet, null, this::resume);
    }

    @Override
    public SocketAddress getLocalAddress() {
        return this.socket.local();
    }

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        long start = System.nanoTime();
        this.context.submitSoTask(new DefaultSoTask() {
            private          boolean connecting;
            private volatile boolean ready;

            @Override
            protected void doWork(int retry) {
                try {
                    if (future.isDone()) {
                        this.finishTask();
                        return;
                    }
                    if (config.getConnectTimeoutMs() > 0 && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) >= config.getConnectTimeoutMs()) {
                        throw new SoConnectTimeoutException("Unix connect to " + remote);
                    }
                    if (this.connecting && !this.ready) {
                        this.delayTask(10, TimeUnit.MILLISECONDS);
                        return;
                    }
                    int result;
                    synchronized (socket.descriptor) {
                        result = socket.descriptor.handle().connect(this.connecting ? null : peer);
                    }
                    if (result == 0) {
                        activate(new UnixChannel(UnixTransport.this, null, initializer, context), future);
                        this.finishTask();
                    } else {
                        if (result != NativeUnix.AGAIN) {
                            this.connecting = true;
                            socket.descriptor.watch(SelectionKey.OP_WRITE, () -> this.ready = true);
                        }
                        this.delayTask(5, TimeUnit.MILLISECONDS);
                    }
                } catch (Throwable error) {
                    future.failed(error);
                    this.finishTask();
                }
            }
        }, this).onFailed(f -> future.failed(f.getCause()));
    }

    void accept(NetListen listen) throws Throwable {
        this.activate(new UnixChannel(this, listen, listen.getInitializer(), this.context), null);
    }

    void receive(byte[] packet) {
        this.received = packet;
        this.resume();
    }

    @Override
    protected void transfer() throws Throwable {
        if (this.queue != null && !this.outputClosed) {
            try {
                this.writer.send(this.channel, this.queue);
            } catch (Throwable error) {
                this.context.notifySndChannelException(this.id, true, new SoSndException("Unix send to " + this.remote, error));
                return;
            }
        }
        if (this.inputClosed || this.channel.isReadBackpressured()) {
            return;
        }
        if (this.owner != null) {
            byte[] data = this.received;
            if (data != null) {
                this.received = null;
                this.deliver(data);
                this.owner.consumed(this);
            }
            return;
        }

        if (this.buffer == null) {
            this.buffer = new byte[this.type == UnixSocketType.STREAM ? 16384 : this.config.getMaxPacketBytes() + 1];
        }
        int count = this.socket.descriptor.read(this.buffer, this.buffer.length, null, this::resume);
        if (count == NativeUnix.AGAIN) {
            return;
        }
        if (count == 0 && this.type != UnixSocketType.DATAGRAM) {
            this.inputClosed = true;
            this.channel.notifyInputClosed();
        } else if (this.type != UnixSocketType.STREAM && count > this.config.getMaxPacketBytes()) {
            throw new IOException("Unix packet exceeds configured maximum");
        } else {
            this.deliver(Arrays.copyOf(this.buffer, count));
        }
    }

    private void deliver(byte[] bytes) throws Throwable {
        this.channel.getMonitor().updateRcvCounter(bytes.length);
        this.channel.notifyRcvSingle(ByteBuf.wrap(bytes));
    }

    @Override
    public boolean supportsInputShutdown() {
        return this.type != UnixSocketType.DATAGRAM;
    }

    @Override
    public boolean supportsOutputShutdown() {
        return this.type != UnixSocketType.DATAGRAM;
    }

    @Override
    public Future<Void> shutdownInput() throws IOException {
        synchronized (this.socket.descriptor) {
            this.socket.descriptor.handle().shutdownInput();
        }
        return super.shutdownInput();
    }

    @Override
    public void shutdownOutput() throws IOException {
        synchronized (this.socket.descriptor) {
            this.socket.descriptor.handle().shutdownOutput();
            this.outputClosed = true;
        }
    }

    void disconnect() {
        if (this.channel != null) {
            this.channel.closeNow();
        }
    }

    @Override
    protected void release() throws IOException {
        if (this.owner == null) {
            this.socket.close();
        } else {
            this.writer.detach();
            this.owner.remove(this);
        }
    }
}
