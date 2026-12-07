/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousSocketChannel;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.*;

/**
 * Asynchronous channel adapter around a single {@link AsynchronousSocketChannel}.
 * <p>This type is used for both outbound client connections and connections accepted by
 * {@link TcpAsyncServerChannel}. It wraps the raw AIO socket and exposes transport operations to
 * higher-level components such as {@link TcpChannel} and the related completion handlers.
 * <p><b>Runtime structure:</b>
 * <pre>
 *   AsynchronousSocketChannel
 *      +--> TcpAsyncChannel
 *          +--> TcpConnectCompletionHandler   (connect completion)
 *          +--> TcpRcvCompletionHandler       (read loop)
 *          +--> TcpSndCompletionHandler       (single-writer send loop)
 *          +--> TcpChannel                    (application-facing NetChannel)
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-06
 */
class TcpAsyncChannel implements AsyncChannel {
    private static final Logger                    logger = Logger.getLogger(TcpAsyncChannel.class);
    private final        long                      channelId;
    private final        AsynchronousSocketChannel channel;
    private volatile     SocketAddress             localAddress;
    private final        SocketAddress             remoteAddress;
    private final        AtomicBoolean             shutdownInputSignal;
    private final        SoContextService          context;
    private final        TcpSoConfig               soConfig;
    private final        TcpResource               resource;
    private volatile     TcpRcvCompletionHandler   readHandler;
    private volatile     TcpSndCompletionHandler   writeHandler;
    private volatile     boolean                   outputShutdown;

    /**
     * Create a TCP asynchronous channel adapter.
     * @param channelId the channel ID
     * @param channel the underlying asynchronous socket channel
     * @param context the runtime context
     * @param remoteAddress the remote address
     * @param soConfig the channel configuration
     * @param resource the provider-owned socket and buffer lifetime
     * @throws IOException if an I/O error occurs while initializing address information
     */
    TcpAsyncChannel(long channelId, AsynchronousSocketChannel channel, SoContext context, SocketAddress remoteAddress, SoConfig soConfig, TcpResource resource) throws IOException {
        this.channelId = channelId;
        this.channel = channel;
        this.localAddress = channel.getLocalAddress();
        this.remoteAddress = remoteAddress;
        this.shutdownInputSignal = new AtomicBoolean(false);
        this.context = (SoContextService) context;
        this.soConfig = (TcpSoConfig) soConfig;
        this.resource = resource;
    }

    /**
     * Return the TCP configuration used by the current channel.
     * @return the TCP configuration object
     */
    @Override
    public TcpSoConfig getSoConfig() {
        return this.soConfig;
    }

    /**
     * Return the channel ID assigned by the framework.
     * @return the channel ID
     */
    @Override
    public long getChannelId() {
        return this.channelId;
    }

    /**
     * Return the local address.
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
     * Determine whether the underlying channel is still open.
     * @return true if the channel is open
     */
    @Override
    public boolean isOpen() {
        return this.channel.isOpen();
    }

    /**
     * Return whether the read side has been shut down.
     * @return true if the read side is shut down
     */
    boolean isReadShutdownRequested() {
        return this.shutdownInputSignal.get();
    }

    @Override
    public boolean isInputShutdown() {
        return this.readHandler != null && this.readHandler.isInputShutdown();
    }

    @Override
    public boolean isOutputShutdown() {
        return this.outputShutdown;
    }

    @Override
    public boolean supportsInputShutdown() {
        return true;
    }

    /**
     * Shut down the input side of the current channel.
     * @throws IOException if an I/O error occurs during shutdown
     */
    @Override
    public Future<Void> shutdownInput() throws IOException {
        return this.readHandler.shutdownInput();
    }

    void shutdownNativeInput() throws IOException {
        if (this.shutdownInputSignal.compareAndSet(false, true)) {
            if (this.context.getConfig().isPrintLog()) {
                logger.info("channel(" + this.getChannelId() + ") shutdownInput.");
            }
            try {
                this.channel.shutdownInput();
            } catch (IOException | RuntimeException e) {
                this.shutdownInputSignal.set(false);
                throw e;
            }
        }
    }

    @Override
    public boolean supportsOutputShutdown() {
        return true;
    }

    @Override
    public synchronized void shutdownOutput() throws IOException {
        if (!this.outputShutdown) {
            this.channel.shutdownOutput();
            this.outputShutdown = true;
        }
    }

    /**
     * Close the underlying channel.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        try {
            this.resource.close();
        } finally {
            IOUtils.closeQuietly(this.readHandler);
        }
    }

    /**
     * Initiate a connection and create the framework-level channel after success.
     * @param initializer the protocol initializer
     * @param future the future used to receive the connection result
     * @throws Throwable if an exception occurs during connection setup or initiation
     */
    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) throws Throwable {
        TcpSoConfigUtils.configSocket(this.soConfig, this.channel);
        this.resource.retain();
        TcpConnectCompletionHandler handler = new TcpConnectCompletionHandler(this, initializer, future);
        try {
            this.channel.connect(this.remoteAddress, this.context, handler);
        } catch (Throwable e) {
            handler.failed(e, this.context);
        }
    }

    void connectFinished() {
        this.resource.release();
    }

    TcpIoBuffer newIoBuffer(ByteBuffer buffer) {
        try {
            return this.resource.newIoBuffer(buffer);
        } catch (IOException e) {
            if (ByteBufUtils.CLEANER != null) {
                ByteBufUtils.CLEANER.freeDirectBuffer(buffer);
            }
            throw new IllegalStateException("TCP channel closed before buffer allocation", e);
        }
    }

    /**
     * Create a framework-level TCP channel for the underlying asynchronous channel.
     * @param forListen the listener for an accepted socket, or null for an outgoing connection
     * @param initializer the protocol initializer
     * @return the newly created TCP channel
     * @throws IOException if an I/O error occurs during creation
     */
    TcpChannel newChannel(NetListen forListen, ProtoInitializer initializer) throws IOException {
        if (forListen == null) {
            // A client socket acquires its local address when the connect operation completes.
            this.localAddress = this.channel.getLocalAddress();
        }

        NetMonitor monitor = new NetMonitor();
        TcpRcvCompletionHandler readHandler = new TcpRcvCompletionHandler(this, this.context, monitor);
        TcpSndCompletionHandler writeHandler = null;
        try {
            writeHandler = new TcpSndCompletionHandler(this, this.context, monitor);
            this.readHandler = readHandler;
            this.writeHandler = writeHandler;
            TcpChannel netChannel = new TcpChannel(monitor, forListen, initializer, this, this.context);
            readHandler.setNetChannel(netChannel);
            return netChannel;
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(readHandler);
            IOUtils.closeQuietly(writeHandler);
            throw e;
        }
    }

    void startReading() {
        this.readHandler.read();
    }

    void resumeReading() {
        TcpRcvCompletionHandler handler = this.readHandler;
        if (handler != null) {
            handler.readIfReady();
        }
    }

    /**
     * Trigger one write flow.
     * @param channel the framework-level channel
     * @param wContext the send context
     */
    @Override
    public void write(NetChannel channel, SoSndContext wContext) {
        this.writeHandler.doWrite(wContext);
    }

    /**
     * Asynchronously read a sequence of bytes from the current channel into the given buffer.
     * @param dst the target buffer
     * @param context the runtime context
     * @param handler the read completion handler
     * @param rTimeoutMs the read timeout
     * @param timeUnit the timeout unit
     */
    public void read(ByteBuffer dst, SoContextService context, TcpRcvCompletionHandler handler, long rTimeoutMs, TimeUnit timeUnit) {
        this.channel.read(dst, rTimeoutMs, timeUnit, context, handler);
    }

    /**
     * Asynchronously write a sequence of bytes from the given buffer to the current channel.
     * @param src the source buffer
     * @param context the send context
     * @param handler the write completion handler
     * @param wTimeoutMs the write timeout
     * @param timeUnit the timeout unit
     */
    public void write(ByteBuffer src, SoSndContext context, TcpSndCompletionHandler handler, long wTimeoutMs, TimeUnit timeUnit) {
        this.channel.write(src, wTimeoutMs, timeUnit, context, handler);
    }
}
