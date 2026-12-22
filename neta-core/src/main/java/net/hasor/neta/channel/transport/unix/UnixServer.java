/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.IOException;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.SelectionKey;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.unix.NativeUnix;

final class UnixServer implements AsyncServerChannel {
    private static final Logger                                      logger     = Logger.getLogger(UnixServer.class);
    private final        NativeUnix                                  io         = NativeLibraryResources.unix();
    private final        long                                        id;
    private final        SoContextService                            context;
    private final        UnixSocket                                  socket;
    private final        UnixDomainSocketAddress                     address;
    private final        UnixSoConfig                                config;
    private final        AtomicBoolean                               closed     = new AtomicBoolean();
    private final        Map<UnixDomainSocketAddress, UnixTransport> peers      = new ConcurrentHashMap<>();
    private final        AtomicReference<UnixTransport>              delivering = new AtomicReference<>();
    private final        byte[]                                      datagram;
    private              NetListen                                   listener;

    UnixServer(long id, SoContextService context, UnixDomainSocketAddress address, UnixSoConfig config) throws IOException {
        this.id = id;
        this.context = context;
        this.address = address;
        this.config = config;
        this.datagram = config.getType() == UnixSocketType.DATAGRAM ? new byte[config.getMaxPacketBytes() + 1] : null;
        this.socket = new UnixSocket(context, config.getType());
    }

    @Override
    public long getChannelId() {
        return this.id;
    }

    @Override
    public SoConfig getSoConfig() {
        return this.config;
    }

    @Override
    public boolean isOpen() {
        return !this.closed.get();
    }

    @Override
    public NetListen bind(ProtoInitializer initializer) throws IOException {
        this.socket.bind(this.address);
        if (this.datagram == null) {
            synchronized (this.socket.descriptor) {
                this.socket.descriptor.handle().listen(this.config.getBacklog());
            }
        }
        this.listener = new UnixListen(initializer);
        try {
            this.context.initChannel(this.listener, false);
            this.schedule();
            return this.listener;
        } catch (Throwable failure) {
            throw new IOException("Cannot initialize Unix listener " + this.address, failure);
        }
    }

    private void schedule() {
        if (this.isOpen() && !this.context.dispatchReceive(this::receive)) {
            this.listener.closeNow();
        }
    }

    private void receive() {
        if (!this.isOpen()) {
            return;
        }
        try {
            byte[] name = new byte[NativeUnix.ADDRESS_BYTES];
            if (this.datagram != null) {
                int count = this.socket.descriptor.read(this.datagram, this.datagram.length, name, this::schedule);
                if (count == NativeUnix.AGAIN) {
                    return;
                }
                if (count > this.config.getMaxPacketBytes() || name[0] == 0) {
                    logger.warn("Rejected oversized or unnamed Unix datagram at " + this.address);
                } else {
                    UnixDomainSocketAddress peer = this.io.decode(name);
                    UnixTransport channel = this.peers.get(peer);
                    if (channel == null) {
                        channel = this.accept(peer, this.socket, this);
                    }
                    if (channel != null) {
                        this.delivering.set(channel);
                        if (channel.isOpen()) {
                            channel.receive(Arrays.copyOf(this.datagram, count));
                        } else {
                            this.consumed(channel);
                        }
                        // Keep one packet in flight. Backpressure reaches the shared kernel queue.
                        return;
                    }
                }
            } else {
                NativeUnix.Socket accepted;
                synchronized (this.socket.descriptor) {
                    accepted = this.socket.descriptor.handle().accept(name);
                }
                if (accepted == null) {
                    this.socket.descriptor.watch(SelectionKey.OP_READ, this::schedule);
                    return;
                }
                this.accept(this.io.decode(name), new UnixSocket(this.context, accepted, this.address), null);
            }
        } catch (Throwable failure) {
            if (this.isOpen()) {
                logger.error("Unix listener failed " + this.address, failure);
                this.listener.closeNow();
            }
            return;
        }
        this.schedule();
    }

    private UnixTransport accept(UnixDomainSocketAddress peer, UnixSocket connection, UnixServer owner) {
        UnixTransport transport = new UnixTransport(this.context.nextID(), this.context, peer, this.config, connection, owner);
        try {
            if (this.isOpen() && !this.listener.isSuspend() && this.context.acceptChannel(peer)) {
                if (owner != null) {
                    this.peers.put(peer, transport);
                }
                transport.accept(this.listener);
                if (this.isOpen() && transport.isOpen()) {
                    return transport;
                }
                transport.disconnect();
            }
        } catch (Throwable error) {
            logger.warn("Unix accept failed at " + this.address, error);
        }
        IOUtils.closeQuietly(transport);
        return null;
    }

    void consumed(UnixTransport transport) {
        if (this.delivering.compareAndSet(transport, null)) {
            this.schedule();
        }
    }

    void remove(UnixTransport transport) {
        this.peers.remove(transport.getRemoteAddress(), transport);
        this.consumed(transport);
    }

    @Override
    public void close() throws IOException {
        if (this.closed.compareAndSet(false, true)) {
            this.peers.values().forEach(UnixTransport::disconnect);
            this.socket.close();
        }
    }

    private final class UnixListen extends NetListen {
        UnixListen(ProtoInitializer initializer) {
            super(UnixServer.this.id, UnixServer.this.address, -1, UnixServer.this, initializer, UnixServer.this.context, UnixServer.this.config);
        }
    }
}
