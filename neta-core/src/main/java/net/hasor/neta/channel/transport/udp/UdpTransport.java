/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.udp;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.udp.NativeUdpPacketInfo;

/**
 * Shared datagram I/O engine for UDP and UDP-based protocols.
 * The selector fills a bounded ring. One worker at a time delivers each socket's
 * datagrams in receive order, retaining the slots until their callbacks return.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2026-02-21
 */
public class UdpTransport implements Closeable {
    private static final ConcurrentMap<DatagramChannel, NativeUdpPacketInfo> packetInfoChannels = new ConcurrentHashMap<>();
    private static final int                                                 BATCH_SIZE         = 16;
    private static final int                                                 RECEIVE_BUDGET     = 256 * 1024;
    private final        DatagramChannel                                     channel;
    private volatile     ReceiveLoop                                         loop;
    private final        SoContextService                                    context;
    private final        int                                                 packetSize;
    private final        Packet[]                                            packets;
    private final        Object                                              taskOwner;
    private volatile     boolean                                             closed;
    private volatile     SocketAddress                                       localAddress;
    private volatile     NativeUdpPacketInfo                                 packetInfo;
    private volatile     int                                                 selectorPollMs     = 100;

    /**
     * Create a UDP transport.
     * @param channel the underlying DatagramChannel
     * @param context the runtime context service
     * @param receiveBufferSize the receive buffer size
     * @param taskOwner the task owner
     * @throws IOException if an I/O error occurs during initialization
     */
    UdpTransport(DatagramChannel channel, SoContextService context, int receiveBufferSize, Object taskOwner) throws IOException {
        if (receiveBufferSize <= 0) {
            throw new IllegalArgumentException("Receive packet size must be positive");
        }

        this.channel = channel;
        this.localAddress = channel.getLocalAddress();
        this.context = context;
        this.packetSize = receiveBufferSize;
        this.packets = new Packet[Math.max(1, Math.min(2 * BATCH_SIZE, RECEIVE_BUDGET / receiveBufferSize))];
        this.taskOwner = taskOwner;
    }

    // Factory methods

    /**
     * Open a new transport backed by a DatagramChannel.
     * @param context the SoContextService used for task scheduling
     * @param receiveBufferSize the internal receive buffer size in bytes
     * @param taskOwner the task owner passed to SoTask submission
     * @return the newly created UdpTransport
     * @throws IOException if an I/O error occurs during creation
     */
    public static UdpTransport open(SoContextService context, int receiveBufferSize, Object taskOwner) throws IOException {
        DatagramChannel channel = DatagramChannel.open();
        try {
            return new UdpTransport(channel, context, receiveBufferSize, taskOwner);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                channel.close();
            } catch (IOException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }

    /**
     * Wrap an existing DatagramChannel as a transport.
     * @param ownerChannelId the ID of the owning server or client channel
     * @param channel the already opened DatagramChannel
     * @param context the SoContextService used for task scheduling
     * @param receiveBufferSize the internal receive buffer size in bytes
     * @param taskOwner the task owner passed to SoTask submission
     * @return the newly created UdpTransport
     * @throws IOException if an I/O error occurs during creation
     */
    public static UdpTransport wrap(long ownerChannelId, DatagramChannel channel, SoContextService context, int receiveBufferSize, Object taskOwner) throws IOException {
        return new UdpTransport(channel, context, receiveBufferSize, taskOwner);
    }

    /**
     * Bind the underlying DatagramChannel to the given address, switch it to non-blocking mode,
     * ready for asynchronous reads.
     * @param addr the bind address
     * @throws IOException if an I/O error occurs during bind
     */
    public void bind(SocketAddress addr) throws IOException {
        this.channel.bind(addr);
        this.localAddress = this.channel.getLocalAddress();
        this.channel.configureBlocking(false);
    }

    InetSocketAddress boundAddress() {
        return (InetSocketAddress) this.localAddress;
    }

    /** Whether this socket records the destination of incoming datagrams. */
    public boolean isPacketInfoEnabled() {
        return this.packetInfo != null;
    }

    /** Enable per-packet addresses before starting the receive loop. */
    public void enablePacketInfo() throws IOException {
        synchronized (this.channel) {
            if (!this.isOpen()) {
                throw new ClosedChannelException();
            }

            if (this.localAddress == null) {
                throw new NotYetBoundException();
            }
            if (this.packetInfo != null) {
                return;
            }
            NativeUdpPacketInfo backend;
            try {
                backend = NativeLibraryResources.udpPacketInfo(this.channel);
            } catch (IOException | LinkageError failure) {
                throw new IOException("Bind an explicit local IP address or install the native UDP packet-info backend", failure);
            }

            packetInfoChannels.put(this.channel, backend);
            this.packetInfo = backend;
        }
    }

    /** Send a datagram, preserving the local source on sockets with packet metadata enabled. */
    public static int send(DatagramChannel channel, ByteBuffer data, SocketAddress local, SocketAddress remote) throws IOException {
        return send(channel, data, local, remote, packetInfoChannels.get(channel));
    }

    /** Send through this listener without looking up the backend by socket. */
    public int send(ByteBuffer data, SocketAddress local, SocketAddress remote) throws IOException {
        return send(this.channel, data, local, remote, this.packetInfo);
    }

    private static int send(DatagramChannel channel, ByteBuffer data, SocketAddress local, SocketAddress remote, NativeUdpPacketInfo backend) throws IOException {
        if (backend == null) {
            return remote == null ? channel.write(data) : channel.send(data, remote);
        }
        if (!(local instanceof InetSocketAddress source) || source.isUnresolved() || source.getAddress().isAnyLocalAddress() || !(remote instanceof InetSocketAddress target) || target.isUnresolved()) {
            throw new IOException("Native UDP send requires concrete local and remote addresses");
        }
        return backend.send(channel, data, source, target);
    }

    // Setup

    /**
     * Connect the underlying DatagramChannel to the given remote address, switch it to
     * non-blocking mode, ready for asynchronous reads.
     * @param addr the remote address
     * @throws IOException if an I/O error occurs during connect
     */
    public void connect(SocketAddress addr) throws IOException {
        this.channel.connect(addr);
        this.localAddress = this.channel.getLocalAddress();
        this.channel.configureBlocking(false);
    }

    /**
     * Set the idle exit-signal check interval in milliseconds. The default is 100.
     * This method must be called before {@link #startReceiveLoop}.
     * @param ms the polling interval
     */
    public void setSelectorPollMs(int ms) {
        this.selectorPollMs = Math.max(1, ms);
    }

    // Receive loop

    /**
     * Start a task-driven receive loop.
     * <p>Every received datagram is delivered to the given {@link DatagramReceiver} until the
     * transport is closed.
     * @param receiver the callback invoked for each received datagram
     * @param exitSignal the exit signal
     * @param onClose the callback invoked when the transport closes
     * @param onError the callback invoked when a receive error occurs
     */
    public void startReceiveLoop(DatagramReceiver receiver, BooleanSupplier exitSignal, Runnable onClose, Consumer<IOException> onError) {
        this.startAddressedReceiveLoop((local, remote, data) -> receiver.onDatagram(remote, data), exitSignal, onClose, onError);
    }

    /** Start the receive loop with both endpoints of every datagram. */
    public void startAddressedReceiveLoop(AddressedDatagramReceiver receiver, BooleanSupplier exitSignal, Runnable onClose, Consumer<IOException> onError) {
        ReceiveLoop receive = new ReceiveLoop(receiver, exitSignal, onClose, onError);
        synchronized (this.packets) {
            if (this.loop != null) {
                throw new IllegalStateException("UDP receive loop already started");
            }
            if (this.closed) {
                this.context.dispatchReceive(onClose);
                return;
            }
            this.loop = receive;
        }
        try {
            this.context.watchIo(this.channel, SelectionKey.OP_READ, receive);
            // An external exit signal can change while the socket is idle.
            this.context.submitSoTask(receive, this.taskOwner).onFailed(f -> IOUtils.closeQuietly(this));
        } catch (IOException | RuntimeException failure) {
            IOUtils.closeQuietly(this);
            onError.accept(new IOException("Cannot start UDP receive", failure));
        }
    }

    /** Read one datagram into a borrowed slot before the receive loop publishes it. */
    boolean receivePacket(Packet packet) throws IOException {
        packet.data.clear();
        NativeUdpPacketInfo backend = packetInfo;
        if (backend != null) {
            packet.remote = null;
            backend.receive(channel, packet.data, packet::onDatagram);
        } else {
            packet.local = localAddress;
            packet.remote = channel.receive(packet.data);
            packet.data.flip();
        }
        return packet.remote != null;
    }

    static final class Packet {
        final   ByteBuffer    data;
        private SocketAddress local;
        private SocketAddress remote;

        Packet(int size) {
            this.data = ByteBuffer.allocateDirect(size);
        }

        private void onDatagram(SocketAddress local, SocketAddress remote, ByteBuffer data) {
            this.local = local;
            this.remote = remote;
        }
    }

    private final class ReceiveLoop extends DefaultSoTask implements Consumer<SelectionKey> {
        private final AddressedDatagramReceiver receiver;
        private final BooleanSupplier           exitSignal;
        private final Runnable                  onClose;
        private final Consumer<IOException>     onError;
        // Guarded by packets. The count includes slots currently borrowed by the worker.
        private       SelectionKey              paused;
        private       int                       head;
        private       int                       count;
        private       boolean                   draining;
        private       boolean                   releaseOnReturn;

        ReceiveLoop(AddressedDatagramReceiver receiver, BooleanSupplier exitSignal, Runnable onClose, Consumer<IOException> onError) {
            this.receiver = receiver;
            this.exitSignal = exitSignal;
            this.onClose = onClose;
            this.onError = onError;
        }

        @Override
        protected void doWork(int retryCnt) {
            if (isOpen() && !this.exitSignal.getAsBoolean()) {
                this.delayTask(selectorPollMs, TimeUnit.MILLISECONDS);
            } else {
                IOUtils.closeQuietly(UdpTransport.this);
                this.finishTask();
            }
        }

        @Override
        public void accept(SelectionKey ready) {
            IOException error = null;
            boolean submit;
            synchronized (packets) {
                if (closed || this.paused != null) {
                    return;
                }
                try {
                    // Limit each selector turn so a busy socket cannot monopolize I/O.
                    int limit = Math.min(BATCH_SIZE, packets.length - this.count);
                    for (int i = 0; i < limit; i++) {
                        if (!this.readPacket((this.head + this.count) % packets.length)) {
                            break;
                        }
                        this.count++;
                    }
                    if (this.count == packets.length) {
                        ready.interestOps(0);
                        this.paused = ready;
                    }
                } catch (IOException failure) {
                    error = failure;
                } catch (CancelledKeyException ignored) {
                    // The underlying channel was closed externally.
                }
                submit = this.count > 0 && !this.draining;
                if (submit) {
                    this.draining = true;
                }
            }
            if (submit) {
                this.dispatch();
            }
            if (error != null && isOpen()) {
                this.onError.accept(error);
            }
        }

        private boolean readPacket(int index) throws IOException {
            Packet packet = packets[index];
            if (packet == null) {
                packet = new Packet(packetSize);
                packets[index] = packet;
            }
            return receivePacket(packet);
        }

        private void dispatch() {
            if (!context.dispatchReceive(this::deliver)) {
                IOUtils.closeQuietly(UdpTransport.this);
                this.finishBatch(0);
            }
        }

        private void deliver() {
            int size;
            synchronized (packets) {
                size = Math.min(BATCH_SIZE, this.count);
            }
            int consumed = 0;
            try {
                while (consumed < size && isOpen() && !this.exitSignal.getAsBoolean()) {
                    Packet packet = packets[(this.head + consumed++) % packets.length];
                    try {
                        this.receiver.onDatagram(packet.local, packet.remote, packet.data);
                    } catch (Exception failure) {
                        this.onError.accept(failure instanceof IOException io ? io : new IOException("receive loop error", failure));
                    }
                }
            } finally {
                if (consumed < size) {
                    IOUtils.closeQuietly(UdpTransport.this);
                }
                this.finishBatch(consumed);
            }
        }

        private void finishBatch(int consumed) {
            boolean submit;
            boolean release;
            synchronized (packets) {
                this.count -= consumed;
                // Sparse traffic keeps reusing the first slots without growing the ring.
                this.head = this.count == 0 ? 0 : (this.head + consumed) % packets.length;
                if (this.paused != null && !closed) {
                    try {
                        this.paused.interestOps(SelectionKey.OP_READ);
                        this.paused.selector().wakeup();
                    } catch (CancelledKeyException ignored) {
                        // Closed while returning the slots.
                    }
                    this.paused = null;
                }
                submit = !closed && this.count > 0;
                this.draining = submit;
                release = this.releaseOnReturn;
            }
            if (submit) {
                this.dispatch();
            } else if (release) {
                releaseReceiveBuffers();
            }
        }
    }

    /**
     * Return the underlying DatagramChannel.
     * <p>This channel can be used by write operations and socket configuration logic.
     * @return the underlying DatagramChannel
     */
    public DatagramChannel getChannel() {
        return this.channel;
    }

    /**
     * Return the local address of the current DatagramChannel.
     * @return the local address
     * @throws IOException if an I/O error occurs while reading the address
     */
    public SocketAddress getLocalAddress() throws IOException {
        return this.channel.getLocalAddress();
    }

    /**
     * Determine whether the transport is still open.
     * @return true if it is open
     */
    public boolean isOpen() {
        return !this.closed && this.channel.isOpen();
    }

    /**
     * Close the transport and release the related resources.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        synchronized (this.packets) {
            if (this.closed) {
                return;
            }
            this.closed = true;
        }

        synchronized (this.channel) {
            // Native sends lock the channel, receives lock the backend. Wait for both before closing.
            NativeUdpPacketInfo backend = this.packetInfo;
            synchronized (backend == null ? this.channel : backend) {
                try {
                    this.channel.close();
                } catch (Exception ignored) {
                } finally {
                    if (backend != null) {
                        packetInfoChannels.remove(this.channel, backend);
                    }
                }
            }
        }

        synchronized (this.packets) {
            if (this.loop != null && this.loop.draining) {
                this.loop.releaseOnReturn = true;
                return;
            }
        }
        this.releaseReceiveBuffers();
    }

    private void releaseReceiveBuffers() {
        if (ByteBufUtils.CLEANER != null) {
            for (Packet packet : this.packets) {
                if (packet != null) {
                    try {
                        ByteBufUtils.CLEANER.freeDirectBuffer(packet.data);
                    } catch (Exception ignored) {
                    }
                }
            }
        }
        ReceiveLoop receive = this.loop;
        if (receive != null && !this.context.dispatchReceive(receive.onClose)) {
            receive.onClose.run();
        }
    }

    /**
     * Callback interface used for received datagrams.
     * <p>The incoming {@code data} ByteBuffer has position 0 and limit equal to the number of
     * bytes received this time. Because the buffer is reused by the next read, implementations
     * must consume or copy the data before returning.
     */
    public interface DatagramReceiver {
        /**
         * Handle one received datagram.
         * @param remoteAddr the source address of the datagram
         * @param data the payload buffer
         * @throws IOException if an I/O error occurs during processing
         */
        void onDatagram(SocketAddress remoteAddr, ByteBuffer data) throws IOException;
    }

    /** Receive callback with the local destination and remote source. */
    @FunctionalInterface
    public interface AddressedDatagramReceiver {
        void onDatagram(SocketAddress local, SocketAddress remote, ByteBuffer data) throws IOException;
    }
}
