/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.udp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.AbstractAsyncChannel;

/**
 * Base asynchronous channel wrapper for the view of a single UDP peer.
 * <p>This type acts as the lightweight transport adapter behind {@link UdpChannel}. It stores the
 * local and remote address views and delegates actual send-queue flushing to {@link UdpWriteTask}.
 * <p>The receive loop is not implemented here. It is driven by {@link UdpTransport} together with
 * either {@link UdpAsyncClientChannel} or {@link UdpAsyncServerChannel}. Both modes acquire the writer through
 * {@link SoSndContext#tryStartWrite()}.
 * <p><b>Send flow:</b>
 * <pre>
 *   NetChannel.sendData(...) / flush()
 *                  ▼
 *        write(channel, wContext)
 *       ┌──────────┴────────────────┐
 *       ▼                           ▼
 *   queue empty, return   wContext.tryStartWrite()
 *                                   ▼
 *                        asyncWrite(channel, wContext)
 *                                   ▼
 *                              UdpWriteTask
 *                                   ▼
 *                         onFinal(...) -> finishWrite()
 * </pre>
 * <p><b>Responsibility boundary:</b> this class owns the peer address view and its closure state;
 * the actual receive loop is driven by higher-level client or server channel types.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-06
 * @see java.nio.channels.DatagramChannel
 */
public class UdpAsyncChannel extends AbstractAsyncChannel<UdpSoConfig> {
    protected final  DatagramChannel   channel;
    protected final  InetSocketAddress localAddress;
    protected final  InetSocketAddress remoteAddress;
    //
    private volatile boolean           closed;

    /**
     * Create a UDP asynchronous channel wrapper.
     * @param channelId the channel ID
     * @param channel the underlying DatagramChannel
     * @param context the runtime context
     * @param remoteAddress the remote address
     * @param soConfig the channel configuration
     * @throws IOException if an I/O error occurs while initializing the local address
     */
    protected UdpAsyncChannel(long channelId, DatagramChannel channel, SoContext context, SocketAddress remoteAddress, SoConfig soConfig) throws IOException {
        this(channelId, channel, context, channel.getLocalAddress(), remoteAddress, soConfig);
    }

    protected UdpAsyncChannel(long channelId, DatagramChannel channel, SoContext context, SocketAddress localAddress, SocketAddress remoteAddress, SoConfig soConfig) {
        super(channelId, context, (UdpSoConfig) soConfig);
        this.channel = channel;
        this.localAddress = (InetSocketAddress) localAddress;
        this.remoteAddress = (InetSocketAddress) remoteAddress;

    }

    /**
     * Return the local address of the current channel.
     * @return the local address
     */
    @Override
    public SocketAddress getLocalAddress() {
        return this.localAddress;
    }

    /**
     * Return the remote address of the current channel.
     * @return the remote address
     */
    @Override
    public SocketAddress getRemoteAddress() {
        return this.remoteAddress;
    }

    /**
     * Return whether this peer view and its shared DatagramChannel are both open.
     * @return true if this peer can still use the socket
     */
    @Override
    public boolean isOpen() {
        return !this.closed && this.channel.isOpen();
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
     * Close the current UDP asynchronous channel.
     * <p>Closing this peer view leaves the shared socket available to other peers.
     * Concrete subclasses own any socket-level cleanup.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        this.closed = true;
    }

    /**
     * Start the connection flow.
     * <p>The base UDP asynchronous channel does not support this directly. Concrete subclasses
     * decide the actual connection strategy.
     * @param initializer the protocol initializer
     * @param future the connection-result future
     */
    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        throw new UnsupportedOperationException();
    }

    /**
     * Trigger one write flow.
     * <p>This method guarantees through a single-writer gate that at most one send task flushes
     * the underlying channel at any given time.
     * @param channel the framework-level channel
     * @param wContext the send context
     */
    @Override
    public void write(NetChannel channel, SoSndContext wContext) {
        if (wContext.tryStartWrite()) {
            this.asyncWrite(channel, wContext);
        }
    }

    /**
     * Submit a UDP write task asynchronously.
     * @param channel the framework-level channel
     * @param wContext the send context
     */
    protected void asyncWrite(NetChannel channel, SoSndContext wContext) {
        UdpWriteTask task = new UdpWriteTask(channel, this.channel, wContext, this.context);
        this.context.submitWrite(task, this).onFinal(f -> {
            Throwable failure = f.getCause();
            if (failure == null && f.isCancelled()) {
                failure = new SoCloseException("UDP write task cancelled");
            }
            if (failure != null) {
                // A failed task must not leave send futures and owned buffers stranded in the queue.
                wContext.purge(failure);
            }
            if (wContext.finishWrite()) {
                this.write(channel, wContext);
            }
        });
    }
}
