/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.Closeable;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.AsynchronousChannelGroup;
import java.nio.channels.AsynchronousServerSocketChannel;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;

/**
 * TCP transport provider for Neta.
 * <p>This provider owns one shared {@link AsynchronousChannelGroup} driven by the framework I/O
 * executor and uses it to create both client {@link AsynchronousSocketChannel} instances and
 * server {@link AsynchronousServerSocketChannel} instances.
 * <p>It owns transport bootstrap and callback-draining shutdown. The actual connect, accept, read, and write
 * logic lives in {@link TcpAsyncChannel}, {@link TcpAsyncServerChannel}, and the related TCP
 * completion handlers.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-07
 */
public class TcpProvider implements AsyncChannelProvider {
    public static final  String                   NAME      = "TCP";
    private static final Logger                   logger    = Logger.getLogger(TcpProvider.class);
    private final        AsynchronousChannelGroup channelGroup;
    private final        Set<TcpResource>         resources = new HashSet<>();
    private              boolean                  closing;

    /** Create a TCP channel configuration with the transport defaults. */
    public static TcpSoConfig newConfig() {
        return new TcpSoConfig();
    }

    /**
     * Create the TCP provider.
     * @param neta the current NetManager
     * @throws IOException if an I/O error occurs while initializing the underlying channel group
     */
    public TcpProvider(NetManager neta) throws IOException {
        this.channelGroup = AsynchronousChannelGroup.withThreadPool(((SoContextService) neta.getContext()).getIoExecutor());
    }

    /**
     * Create a TCP server channel.
     * @param channelId the channel ID
     * @param context the runtime context
     * @param listenAddr the listen address
     * @param soConfig the channel configuration
     * @return the asynchronous server channel
     * @throws IOException if an I/O error occurs during creation
     */
    @Override
    public AsyncServerChannel createServerChannel(long channelId, SoContext context, SocketAddress listenAddr, SoConfig soConfig) throws IOException {
        AsynchronousServerSocketChannel channel = AsynchronousServerSocketChannel.open(this.channelGroup);
        TcpResource resource = this.register(channel);

        try {
            return new TcpAsyncServerChannel(channelId, channel, context, listenAddr, soConfig, this, resource);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(resource);
            throw e;
        }
    }

    /**
     * Create a TCP client channel.
     * @param channelId the channel ID
     * @param context the runtime context
     * @param remoteAddr the remote address
     * @param soConfig the channel configuration
     * @return the asynchronous client channel
     * @throws IOException if an I/O error occurs during creation
     */
    @Override
    public AsyncChannel createClientChannel(long channelId, SoContext context, SocketAddress remoteAddr, SoConfig soConfig) throws IOException {
        AsynchronousSocketChannel channel = AsynchronousSocketChannel.open(this.channelGroup);
        TcpResource resource = this.register(channel);

        try {
            return new TcpAsyncChannel(channelId, channel, context, remoteAddr, soConfig, resource);
        } catch (IOException | RuntimeException | Error e) {
            IOUtils.closeQuietly(resource);
            throw e;
        }
    }

    TcpResource register(Closeable socket) throws IOException {
        synchronized (this) {
            if (!this.closing) {
                TcpResource resource = new TcpResource(this, socket);
                this.resources.add(resource);
                return resource;
            }
        }
        IOUtils.closeQuietly(socket);
        throw new ClosedChannelException();
    }

    synchronized void released(TcpResource resource) {
        this.resources.remove(resource);
        if (this.closing && this.resources.isEmpty()) {
            this.channelGroup.shutdown();
        }
    }

    /**
     * Shut down the provider and the shared channel group.
     */
    @Override
    public void shutdown() {
        List<TcpResource> remaining;
        synchronized (this) {
            this.closing = true;
            remaining = new ArrayList<>(this.resources);
            if (remaining.isEmpty()) {
                this.channelGroup.shutdown();
            }
        }
        for (TcpResource resource : remaining) {
            IOUtils.closeQuietly(resource);
        }
        if (this.channelGroup != null) {
            try {
                if (!this.channelGroup.awaitTermination(3, java.util.concurrent.TimeUnit.SECONDS)) {
                    logger.info("close channelGroup waiting...");
                    if (!this.channelGroup.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)) {
                        logger.warn("TCP channel group is still draining completion callbacks.");
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        if (this.channelGroup == null || this.channelGroup.isTerminated()) {
            logger.info("close tcpChannelGroup done.");
        }
    }
}
