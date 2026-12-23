/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.IOException;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.AbstractTransferChannel;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.unix.NativeUnix;

final class UnixTransport extends AbstractTransferChannel<UnixSoConfig> {
    private final    UnixDomainSocketAddress remote;
    private final    UnixSocket              socket;
    private final    UnixServer              owner;
    private final    UnixSocketType          type;
    private final    Runnable                onWritable = this::resume;
    private final    int                     writeLimit;
    private final    byte[]                  peer;
    private          ByteBuffer              pendingWrite;
    private          byte[]                  buffer;
    private volatile byte[]                  received;
    private volatile boolean                 inputClosed;
    private volatile boolean                 outputClosed;

    UnixTransport(long id, SoContextService context, UnixDomainSocketAddress remote, UnixSoConfig soConfig) throws IOException {
        this(id, context, remote, soConfig, new UnixSocket(context, soConfig.getType()), null);
        try {
            if (soConfig.getLocalAddress() != null || this.type == UnixSocketType.DATAGRAM) {
                this.socket.bind(soConfig.getLocalAddress());
            }
        } catch (Throwable failure) {
            IOUtils.closeQuietly(this.socket);
            throw failure;
        }
    }

    UnixTransport(long id, SoContextService context, UnixDomainSocketAddress remote, UnixSoConfig soConfig, UnixSocket socket, UnixServer owner) {
        super(id, context, soConfig);
        this.remote = remote;
        this.socket = socket;
        this.owner = owner;
        this.type = soConfig.getType();
        this.peer = NativeLibraryResources.unix().encode(remote);
        this.writeLimit = this.type == UnixSocketType.STREAM ? 16384 : soConfig.getMaxPacketBytes();
    }

    @Override
    public UnixDomainSocketAddress getRemoteAddress() {
        return this.remote;
    }

    @Override
    public UnixDomainSocketAddress getLocalAddress() {
        return this.socket.local();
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
                    if (soConfig.getConnectTimeoutMs() > 0 && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) >= soConfig.getConnectTimeoutMs()) {
                        throw new SoConnectTimeoutException("Unix connect to " + remote);
                    }
                    if (this.connecting && !this.ready) {
                        this.delayTask(10, TimeUnit.MILLISECONDS);
                        return;
                    }
                    int result = socket.connect(this.connecting ? null : peer, () -> this.ready = true);
                    if (result == 0) {
                        activate(new UnixChannel(UnixTransport.this, null, initializer, context), future);
                        this.finishTask();
                    } else {
                        if (result != NativeUnix.AGAIN) {
                            this.connecting = true;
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
                this.writeNext();
            } catch (Throwable error) {
                this.context.notifySndChannelException(this.channelId, true, new SoSndException("Unix send to " + this.remote, error));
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
            this.buffer = new byte[this.type == UnixSocketType.STREAM ? 16384 : this.soConfig.getMaxPacketBytes() + 1];
        }
        int count = this.socket.read(this.buffer, null, this::resume);
        if (count == NativeUnix.AGAIN) {
            return;
        }
        if (count == 0 && this.type != UnixSocketType.DATAGRAM) {
            this.inputClosed = true;
            this.channel.notifyInputClosed();
        } else if (this.type != UnixSocketType.STREAM && count > this.soConfig.getMaxPacketBytes()) {
            throw new IOException("Unix packet exceeds configured maximum");
        } else {
            this.deliver(Arrays.copyOf(this.buffer, count));
        }
    }

    private void writeNext() throws IOException {
        SoSndData head = this.queue.peekData();
        if (head == null) {
            return;
        }
        boolean packet = this.type != UnixSocketType.STREAM;
        if (this.pendingWrite == null) {
            if (packet && head.getDataSize() > this.writeLimit) {
                if (this.queue.popData() == head) {
                    head.failed(new SoSndException("Unix packet exceeds " + this.writeLimit + " bytes"));
                }
                this.resume();
                return;
            }
            ByteBuffer bytes = ByteBuffer.allocate((int) Math.min(this.writeLimit, head.getDataSize()));
            head.transferTo(bytes);
            this.pendingWrite = bytes.flip();
        }
        ByteBuffer bytes = this.pendingWrite;
        int count;
        synchronized (this.socket) {
            // A closed datagram peer may still have an open listener socket.
            if (this.channel.isOutputClosed() || this.queue.peekData() != head) {
                this.pendingWrite = null;
                return;
            }
            count = this.socket.write(bytes, this.owner == null ? null : this.peer, this.onWritable);
        }
        if (count == NativeUnix.AGAIN) {
            return;
        }
        if (packet && count != bytes.remaining()) {
            throw new IOException("Incomplete packet write");
        }
        bytes.position(bytes.position() + count);
        if (!bytes.hasRemaining()) {
            this.pendingWrite = null;
        }
        this.writeProgress(head, count, !bytes.hasRemaining());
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
        this.socket.shutdownInput();
        this.inputClosed = true;
        return Futures.buildCompleted(null);
    }

    @Override
    public void shutdownOutput() throws IOException {
        synchronized (this.socket) {
            this.socket.shutdownOutput();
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
            this.socket.removeWriter(this.onWritable);
            this.owner.remove(this);
        }
    }
}
