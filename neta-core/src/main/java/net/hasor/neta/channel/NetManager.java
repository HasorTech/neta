/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.net.SocketAddress;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.transport.process.ProcessProvider;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.sctp.SctpProvider;
import net.hasor.neta.channel.transport.stream.StreamProvider;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.unix.UnixProvider;
import net.hasor.neta.channel.transport.virtual.VrtProvider;

/**
 * Entry point to the Neta AIO networking layer.
 * Manages server listeners and client connections for TCP, UDP, QUIC, SCTP, and virtual transports.
 * <pre>
 *  ┌─────────────────────────────────────────────────────────┐
 *  │                      NetManager                         │
 *  │ bind(addr, initializer)          connect(addr, init)    │
 *  │        │                                 │              │
 *  │  ┌─────▼──────┐                  ┌───────▼───────┐      │
 *  │  │  NetListen │  ──onAccept──►   │   NetChannel  │      │
 *  │  └────────────┘                  └───────┬───────┘      │
 *  │                                          │              │
 *  │                            ┌─────────────▼────────────┐ │
 *  │                            │      Protocol Stack      │ │
 *  │                            │  [codec] → [handler] → … │ │
 *  │                            └──────────────────────────┘ │
 *  └─────────────────────────────────────────────────────────┘
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class NetManager extends AbstractNetManager {
    private static final Logger                            logger          = Logger.getLogger(NetManager.class);
    protected final      Map<String, AsyncChannelProvider> providerMap;
    private final        Set<Future<NetChannel>>           pendingConnects = ConcurrentHashMap.newKeySet();

    /** Create a network manager with the default configuration. */
    public NetManager() {
        this(new NetConfig());
    }

    /**
     * Create a network manager with the specified configuration.
     * @param config global network configuration
     */
    public NetManager(NetConfig config) {
        super(config);
        this.providerMap = new ConcurrentHashMap<>();
    }

    /**
     * Locate or lazily create the transport provider for the given protocol name.
     * @param protocol protocol name, such as {@code tcp}, {@code udp}, or {@code quic}
     * @return transport provider for that protocol
     * @throws IOException thrown when an I/O error occurs while creating the provider
     */
    protected synchronized AsyncChannelProvider findProvider(String protocol) throws IOException {
        if (this.shutdown.get()) {
            throw new SoCloseException("network manager is shutdown");
        }

        protocol = StringUtils.upperCase(protocol, Locale.ROOT);
        AsyncChannelProvider existing = this.providerMap.get(protocol);
        if (existing != null) {
            return existing;
        }

        AsyncChannelProvider provider;
        if (StringUtils.equalsIgnoreCase(TcpProvider.NAME, protocol)) {
            provider = new TcpProvider(this);
        } else if (StringUtils.equalsIgnoreCase(StreamProvider.NAME, protocol)) {
            provider = new StreamProvider();
        } else if (StringUtils.equalsIgnoreCase(UnixProvider.NAME, protocol)) {
            provider = new UnixProvider();
        } else if (StringUtils.equalsIgnoreCase(ProcessProvider.NAME, protocol)) {
            provider = new ProcessProvider();
        } else if (StringUtils.equalsIgnoreCase(UdpProvider.NAME, protocol)) {
            provider = new UdpProvider(this);
        } else if (StringUtils.equalsIgnoreCase(UdtProvider.NAME, protocol)) {
            provider = new UdtProvider();
        } else if (StringUtils.equalsIgnoreCase(VrtProvider.NAME, protocol)) {
            provider = new VrtProvider(this);
        } else if (StringUtils.equalsIgnoreCase(SctpProvider.NAME, protocol)) {
            provider = new SctpProvider(this);
        } else if (StringUtils.equalsIgnoreCase(QuicProvider.NAME, protocol)) {
            provider = new QuicProvider(this);
        } else {
            throw new UnsupportedOperationException("not support protocol : " + protocol);
        }

        this.providerMap.put(protocol, provider);
        return provider;
    }

    /**
     * Start listening on the specified address and bind the application protocol to channels
     * accepted afterward.
     * @param listenAddr local address and port to listen on
     * @param initializer application-layer protocol initializer
     * @param soConfig low-level socket and protocol configuration
     * @return listening channel that accepts inbound sockets
     * @throws IOException thrown when listener creation or bind fails
     */
    public synchronized NetListen bind(SocketAddress listenAddr, ProtoInitializer initializer, SoConfig soConfig) throws IOException {
        long channelID = this.context.nextID();
        AsyncChannelProvider provider = this.findProvider(soConfig.getProtocol());
        AsyncServerChannel socket = provider.createServerChannel(channelID, this.context, listenAddr, soConfig);

        try {
            NetListen listen = socket.bind(initializer);
            logger.info("listen at " + listen.getLocalAddr());
            return listen;
        } catch (IOException | RuntimeException | Error e) {
            IOUtils.closeQuietly(socket);
            throw e;
        }
    }

    /**
     * Connect to the remote endpoint synchronously and bind the application protocol to the channel.
     * @param remoteAddr remote address
     * @param initializer application-layer protocol initializer
     * @param soConfig low-level socket and protocol configuration
     * @return established and initialized channel
     * @throws IOException thrown when connect or initialization fails
     */
    public NetChannel connectSync(SocketAddress remoteAddr, ProtoInitializer initializer, SoConfig soConfig) throws IOException {
        try {
            Future<NetChannel> future = this.connectAsync(remoteAddr, initializer, soConfig);
            return future.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException) {
                throw (IOException) cause;
            } else {
                throw new IOException(cause);
            }
        } catch (InterruptedException e) {
            throw new IOException(e);
        }
    }

    /**
     * Connect to the remote endpoint asynchronously and bind the application protocol to the channel.
     * @param remoteAddr remote address
     * @param initializer application-layer protocol initializer
     * @param soConfig low-level socket and protocol configuration
     * @return Future representing the connect and initialization result
     */
    public Future<NetChannel> connectAsync(SocketAddress remoteAddr, ProtoInitializer initializer, SoConfig soConfig) {
        Future<NetChannel> future = new BasicFuture<>();
        AsyncChannel asyncChannel = null;

        try {
            synchronized (this) {
                long channelID = this.context.nextID();
                AsyncChannelProvider provider = this.findProvider(soConfig.getProtocol());
                asyncChannel = provider.createClientChannel(channelID, this.context, remoteAddr, soConfig);
                AsyncChannel pending = asyncChannel;
                future.onFinal(result -> {
                    try {
                        if (result.isCancelled() || result.getCause() != null) {
                            IOUtils.closeQuietly(pending);
                        }
                    } finally {
                        this.pendingConnects.remove(result);
                    }
                });
                this.pendingConnects.add(future);
            }

            if (!future.isDone()) {
                asyncChannel.connectTo(initializer, future);
            }
            return future;
        } catch (Throwable e) {
            IOUtils.closeQuietly(asyncChannel);
            future.failed(e);
            return future;
        }
    }

    /** Return the channel identified by {@code channelId}, or {@code null} if none exists. */
    public SoChannel<?> findChannel(long channelId) {
        return this.context.findChannel(channelId);
    }

    /** Find a listener by its full address, including Unix-domain paths without a port. */
    public NetListen findListen(SocketAddress address) {
        AtomicReference<NetListen> found = new AtomicReference<>();
        this.context.foreachListen(listener -> {
            if (listener.getLocalAddr().equals(address)) {
                found.compareAndSet(null, listener);
            }
        });
        return found.get();
    }

    /** Return the first active {@link NetListen} bound to {@code port}, or {@code null} if none exists. */
    public NetListen findListen(int port) {
        AtomicReference<NetListen> found = new AtomicReference<>();
        this.context.foreachListen(netListen -> {
            if (netListen.getListenPort() == port) {
                found.set(netListen);
            }
        });

        return found.get();
    }

    /**
     * Close all channels, transport providers, and the shared context.
     * @param now when {@code true}, use immediate-close semantics
     */
    @Override
    protected void shutdown0(boolean now) {
        List<Future<NetChannel>> connecting;
        synchronized (this) {
            connecting = new ArrayList<>(this.pendingConnects);
        }
        for (Future<NetChannel> future : connecting) {
            future.failed(new SoConnectException("network manager closed during connection"));
        }

        // Close all channels.
        if (this.config.isPrintLog()) {
            if (now) {
                logger.info("close all channel for now.");
            } else {
                logger.info("close all channel.");
            }
        }
        this.context.closeAll(now);

        // Shut down providers and shared resources.
        boolean tcpOwnsIoExecutor = false;
        for (AsyncChannelProvider provider : this.providerMap.values()) {
            tcpOwnsIoExecutor |= provider instanceof TcpProvider;
            provider.shutdown();
        }

        this.context.shutdown(!tcpOwnsIoExecutor);
    }
}
