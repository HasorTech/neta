/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.channels.SelectionKey;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import com.sun.nio.sctp.SctpServerChannel;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;

/**
 * Selector-driven server-side transport implementation built on the JDK SCTP API.
 * The manager accepts associations and reads their fragments on its shared selector.
 * Each association resumes reading after worker dispatch.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-06
 * @see SctpAsyncChannel
 * @see SctpSoConfig
 */
class SctpAsyncServerChannel implements AsyncServerChannel {
    private static final Logger                            logger  = Logger.getLogger(SctpAsyncServerChannel.class);
    private final        long                              channelId;
    private final        SctpServerChannel                 channel;
    private final        SoContextService                  context;
    private final        InetSocketAddress                 listenAddr;
    private final        SctpSoConfig                      soConfig;
    private final        SctpReader                        reader;
    private final        Set<com.sun.nio.sctp.SctpChannel> pending = ConcurrentHashMap.newKeySet();

    SctpAsyncServerChannel(long channelId, SctpServerChannel channel, SoContext context, SocketAddress listenAddr, SoConfig soConfig) throws IOException {
        this.channelId = channelId;
        this.channel = channel;
        this.context = (SoContextService) context;
        this.listenAddr = (InetSocketAddress) listenAddr;
        this.soConfig = (SctpSoConfig) soConfig;
        this.reader = new SctpReader(this.context, channel, this.soConfig);
    }

    /**
     * Return the internal identifier of the listening channel.
     * @return the channel ID
     */
    @Override
    public long getChannelId() {
        return this.channelId;
    }

    /**
     * Return the SCTP configuration used by the current listener.
     * @return the SCTP configuration object
     */
    @Override
    public SoConfig getSoConfig() {
        return this.soConfig;
    }

    /**
     * Determine whether the listening channel is still open.
     * @return true if the channel is open
     */
    @Override
    public boolean isOpen() {
        return this.channel.isOpen();
    }

    /**
     * Close the listening channel and the reused receive buffer.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        if (this.context.getConfig().isPrintLog()) {
            logger.info("sctpListen(" + this.getChannelId() + ") close.");
        }
        try {
            this.channel.close();
        } finally {
            this.pending.forEach(IOUtils::closeQuietly);
            this.pending.clear();
            this.reader.close();
        }
    }

    /**
     * Bind the listening address and start the receive loop.
     * <p>This method first applies the listen-side configuration, then creates the framework-level
     * {@link NetListen} descriptor, and finally starts the accept and read loop.
     * @param initializer the protocol initializer for newly accepted connections
     * @return the corresponding listen handle
     * @throws IOException if an I/O error occurs during bind or initialization
     */
    @Override
    public NetListen bind(ProtoInitializer initializer) throws IOException {
        SctpSoConfigUtils.configListen(this.soConfig, this.channel);
        SctpNetListen listen = new SctpNetListen(this.listenAddr, this, initializer, this.context);

        Set<SocketAddress> localAddr;
        try {
            this.context.initChannel(listen, false);
            this.channel.bind(this.listenAddr);
            this.channel.configureBlocking(false);

            localAddr = this.channel.getAllLocalAddresses();
            if (this.listenAddr.getPort() == 0) {
                // All addresses of the SCTP endpoint share the assigned port. Keep the requested interface.
                InetSocketAddress bound = (InetSocketAddress) localAddr.iterator().next();
                listen.boundTo(bound.getPort());
            }
            this.context.watchIo(this.channel, SelectionKey.OP_ACCEPT, key -> this.accept(listen, localAddr));
        } catch (Throwable e) {
            SoBindException ee = e instanceof SoBindException ? (SoBindException) e : new SoBindException(e.getMessage(), e);
            this.context.notifyBindChannelException(this.channelId, ee);
            throw ee;
        }

        return listen;
    }

    private void accept(NetListen listen, Set<SocketAddress> addresses) {
        try {
            com.sun.nio.sctp.SctpChannel socket = this.channel.accept();
            if (socket == null) {
                return;
            }
            this.pending.add(socket);
            try {
                socket.configureBlocking(false);
                if (this.isOpen()) {
                    this.context.watchIo(socket, SelectionKey.OP_READ, key -> this.attach(listen, addresses, socket, key));
                }
            } finally {
                if (!socket.isRegistered() || !this.isOpen()) {
                    this.pending.remove(socket);
                    IOUtils.closeQuietly(socket);
                }
            }
        } catch (IOException failure) {
            this.context.notifyRcvChannelException(this.channelId, false, new SoRcvException(failure.getMessage(), failure));
        }
    }

    private void attach(NetListen listen, Set<SocketAddress> addresses, com.sun.nio.sctp.SctpChannel socket, SelectionKey key) {
        try {
            SctpChannel channel = this.isOpen() ? this.createChannel(listen, addresses, socket) : null;
            if (channel == null) {
                IOUtils.closeQuietly(socket);
                return;
            }
            this.context.watchIo(socket, SelectionKey.OP_READ, next -> this.reader.read(next, channel));
            this.reader.read(key, channel);
        } catch (IOException failure) {
            IOUtils.closeQuietly(socket);
            logger.error("SCTP accept failed", failure);
        } finally {
            this.pending.remove(socket);
        }
    }

    private SctpChannel createChannel(NetListen listen, Set<SocketAddress> localAddresses, com.sun.nio.sctp.SctpChannel sctpChannel) throws IOException {
        if (listen.isSuspend()) {
            this.printLog("ERROR: AcceptFailed, listen is suspend.");
            return null;
        }

        SctpSocketAddress localAddr = new SctpSocketAddress(sctpChannel.association(), localAddresses);
        SctpSocketAddress remoteAddr = new SctpSocketAddress(sctpChannel.association(), sctpChannel.getRemoteAddresses());
        if (!this.acceptChannel(listen, localAddr, remoteAddr)) {
            return null;
        }

        long newChannelId = this.context.nextID();
        try {
            SctpAsyncChannel accepted = new SctpAsyncChannel(newChannelId, sctpChannel, localAddr, remoteAddr, this.context, this.soConfig);
            SctpChannel channel = new SctpChannel(listen, listen.getInitializer(), accepted, this.context);
            this.context.initChannel(channel, true);
            return channel;
        } catch (Throwable e) {
            logger.error("ERROR: AcceptFailed, " + e.getMessage(), e);
            SoConnectException ee = e instanceof SoConnectException ? (SoConnectException) e : new SoConnectException(e.getMessage(), e);
            this.context.notifyConnectChannelException(newChannelId, true, ee);
            return null;
        }
    }

    private boolean acceptChannel(NetListen listen, SocketAddress localAddr, SctpSocketAddress remoteAddr) {
        try {
            if (!this.context.acceptChannel(remoteAddr)) {
                printLog("reject(" + listen.getChannelId() + ") R:" + remoteAddr + " -> L:" + localAddr);
                return false;
            } else {
                printLog("accept(" + listen.getChannelId() + ") R:" + remoteAddr + " -> L:" + localAddr);
                return true;
            }
        } catch (Throwable e) {
            logger.error("ERROR: AcceptFailed, " + e.getMessage(), e);
            return false;
        }
    }

    private void printLog(String msg) {
        if (this.context.getConfig().isPrintLog()) {
            try {
                logger.warn(msg);
            } catch (Exception ignored) {
            }
        }
    }
}
