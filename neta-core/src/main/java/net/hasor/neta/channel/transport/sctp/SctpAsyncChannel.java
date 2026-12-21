/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.SelectionKey;
import java.util.concurrent.atomic.AtomicBoolean;
import com.sun.nio.sctp.MessageInfo;
import com.sun.nio.sctp.SctpChannel;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;

/**
 * Asynchronous channel adapter built on top of JDK {@link com.sun.nio.sctp.SctpChannel}.
 * The manager's selector handles connection readiness and reads for outgoing sockets.
 * Accepted sockets share the listener's reader.
 * <p>The implementation preserves SCTP message semantics: every receive operation carries
 * {@link MessageInfo} metadata together with the payload, and all sends are performed through
 * {@link SctpWriteTask} instead of exposing a stream-style API.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SctpAsyncServerChannel
 * @see SctpWriteTask
 * @see SctpSoConfig
 */
class SctpAsyncChannel implements AsyncChannel {
    private final long             channelId;
    private final SctpChannel      channel;
    private final SocketAddress    localAddress;
    private final SocketAddress    remoteAddress;
    private final SoContextService context;
    private final SctpSoConfig     soConfig;
    //
    private final AtomicBoolean    writing;
    private final SctpReader       reader;

    SctpAsyncChannel(long channelId, SctpChannel channel, SocketAddress localAddr, SocketAddress remoteAddr, SoContextService context, SctpSoConfig soConfig) throws IOException {
        this.channelId = channelId;
        this.channel = channel;
        this.localAddress = localAddr;
        this.remoteAddress = remoteAddr;
        this.context = context;
        this.soConfig = soConfig;
        this.writing = new AtomicBoolean(false);

        SctpSoConfigUtils.configSocket(this.soConfig, this.channel);

        this.reader = localAddr == null ? new SctpReader(context, channel, soConfig) : null;
    }

    /**
     * Return the SCTP configuration used by the current channel.
     * @return the SCTP configuration object
     */
    @Override
    public SctpSoConfig getSoConfig() {
        return this.soConfig;
    }

    /**
     * Return the internal channel identifier assigned by the framework.
     * @return the channel ID
     */
    @Override
    public long getChannelId() {
        return this.channelId;
    }

    /**
     * Return the local bound address.
     * <p>In client mode this value is usually null until the underlying connection has been
     * established and the actual local address is managed by the JDK.
     * @return the local address
     */
    @Override
    public SocketAddress getLocalAddress() {
        return this.localAddress;
    }

    /**
     * Return the remote address.
     * @return the remote address
     */
    @Override
    public SocketAddress getRemoteAddress() {
        return this.remoteAddress;
    }

    /**
     * Determine whether the underlying SCTP channel is still open.
     * @return true if the channel is open
     */
    @Override
    public boolean isOpen() {
        return this.channel.isOpen();
    }

    @Override
    public boolean isInputShutdown() {
        return false;
    }

    @Override
    public boolean isOutputShutdown() {
        return false;
    }

    @Override
    public boolean supportsInputShutdown() {
        return false;
    }

    @Override
    public Future<Void> shutdownInput() throws IOException {
        throw new UnsupportedOperationException("Input shutdown is not supported");
    }

    @Override
    public boolean supportsOutputShutdown() {
        return false;
    }

    @Override
    public void shutdownOutput() throws IOException {
        throw new UnsupportedOperationException("Output shutdown is not supported");
    }

    /**
     * Close the underlying channel together with its receive buffer.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        try {
            this.channel.close();
        } finally {
            if (this.reader != null) {
                this.reader.close();
            }
        }
    }

    /**
     * Initiate a connection to the remote endpoint and create the framework-level {@link NetChannel}
     * after the connection succeeds.
     * <p>This method is only valid in client mode. It throws an exception if the current instance
     * wraps a server-accepted channel.
     * @param initializer the protocol initializer
     * @param future the future that receives the connection result
     */
    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        if (this.reader == null) {
            throw new IllegalStateException("Not a client channel");
        }
        try {
            this.channel.configureBlocking(false);
            if (this.channel.connect(this.remoteAddress)) {
                this.completeConnect(initializer, future);
            } else {
                this.context.watchIo(this.channel, SelectionKey.OP_CONNECT, key -> {
                    try {
                        if (this.channel.finishConnect()) {
                            this.completeConnect(initializer, future);
                        }
                    } catch (Throwable failure) {
                        key.cancel();
                        future.failed(failure);
                    }
                });
            }
        } catch (Throwable e) {
            future.failed(e);
        }
    }

    private void completeConnect(ProtoInitializer initializer, Future<NetChannel> future) throws Throwable {
        net.hasor.neta.channel.transport.sctp.SctpChannel netChannel =//
                new net.hasor.neta.channel.transport.sctp.SctpChannel(null, initializer, this, this.context);
        this.context.initChannel(netChannel, true);
        this.context.watchIo(this.channel, SelectionKey.OP_READ, key -> this.reader.read(key, netChannel));
        future.completed(netChannel);
    }

    /**
     * Trigger an asynchronous send cycle.
     * <p>When the send context is not empty and no write task is currently running, a new
     * {@link SctpWriteTask} is submitted.
     * @param channel the associated framework channel
     * @param wContext the send context
     */
    @Override
    public void write(NetChannel channel, SoSndContext wContext) {
        if (wContext.isEmpty()) {
            return;
        }

        if (this.writing.compareAndSet(false, true)) {
            this.asyncWrite(channel, wContext);
        }
    }

    private void asyncWrite(NetChannel channel, SoSndContext wContext) {
        SctpWriteTask task = new SctpWriteTask(channel, this.channel, wContext, this.context);
        this.context.submitWrite(task, this).onFinal(f -> {
            if (f.getCause() != null) {
                wContext.purge(f.getCause());
            }
            this.writing.set(false);
            this.write(channel, wContext);
        });
    }
}
