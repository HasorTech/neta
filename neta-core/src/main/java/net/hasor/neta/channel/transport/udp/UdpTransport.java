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
import java.util.concurrent.atomic.AtomicInteger;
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
 * The manager's selector reads into one direct buffer per socket. The worker borrows
 * that buffer until the protocol callback returns, then restores read interest.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2026-02-21
 */
public class UdpTransport implements Closeable {
    private static final ConcurrentMap<DatagramChannel, NativeUdpPacketInfo> packetInfoChannels = new ConcurrentHashMap<>();
    private static final int                                                 RECEIVE_IDLE       = 0;
    private static final int                                                 RECEIVE_ACTIVE     = 1;
    private static final int                                                 RECEIVE_CLOSED     = 2;
    private final        DatagramChannel                                     channel;
    private volatile     ReceiveLoop                                         loop;
    private final        SoContextService                                    context;
    private final        ByteBuffer                                          receiveBuffer;
    private final        Object                                              taskOwner;
    private final        AtomicInteger                                       receiveState       = new AtomicInteger(RECEIVE_IDLE);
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
    private UdpTransport(DatagramChannel channel, SoContextService context, int receiveBufferSize, Object taskOwner) throws IOException {
        if (receiveBufferSize <= 0) {
            throw new IllegalArgumentException("Receive packet size must be positive");
        }

        this.channel = channel;
        this.localAddress = channel.getLocalAddress();
        this.context = context;
        this.receiveBuffer = ByteBuffer.allocateDirect(receiveBufferSize);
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
        synchronized (this.receiveState) {
            if (this.loop != null) {
                throw new IllegalStateException("UDP receive loop already started");
            }
            if (this.receiveState.get() == RECEIVE_CLOSED) {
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

    private final class ReceiveLoop extends DefaultSoTask implements Consumer<SelectionKey> {
        private final AddressedDatagramReceiver receiver;
        private final BooleanSupplier           exitSignal;
        private final Runnable                  onClose;
        private final Consumer<IOException>     onError;
        private       SelectionKey              key;
        private       SocketAddress             local;
        private       SocketAddress             remote;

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
            if (!receiveState.compareAndSet(RECEIVE_IDLE, RECEIVE_ACTIVE)) {
                return;
            }
            boolean handedOff = false;
            try {
                this.key = ready;
                ready.interestOps(0);
                receiveBuffer.clear();
                this.remote = null;
                NativeUdpPacketInfo backend = packetInfo;
                if (backend != null) {
                    backend.receive(channel, receiveBuffer, this::onDatagram);
                } else {
                    this.local = localAddress;
                    this.remote = channel.receive(receiveBuffer);
                    receiveBuffer.flip();
                }
                if (this.remote != null) {
                    handedOff = context.dispatchReceive(this::deliver);
                    if (!handedOff) {
                        IOUtils.closeQuietly(UdpTransport.this);
                    }
                }
            } catch (IOException failure) {
                if (isOpen()) {
                    this.onError.accept(failure);
                }
            } finally {
                if (!handedOff) {
                    this.finishReceive();
                }
            }
        }

        private void onDatagram(SocketAddress local, SocketAddress remote, ByteBuffer data) {
            this.local = local;
            this.remote = remote;
        }

        private void deliver() {
            try {
                if (isOpen() && !this.exitSignal.getAsBoolean()) {
                    this.receiver.onDatagram(this.local, this.remote, receiveBuffer);
                }
            } catch (Exception failure) {
                this.onError.accept(failure instanceof IOException io ? io : new IOException("receive loop error", failure));
            } finally {
                this.finishReceive();
            }
        }

        private void finishReceive() {
            if (receiveState.compareAndSet(RECEIVE_ACTIVE, RECEIVE_IDLE)) {
                try {
                    this.key.interestOps(SelectionKey.OP_READ);
                    this.key.selector().wakeup();
                } catch (CancelledKeyException ignored) {
                    // Closed while returning the buffer.
                }
            } else {
                releaseReceiveBuffer();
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
        return this.receiveState.get() != RECEIVE_CLOSED && this.channel.isOpen();
    }

    /**
     * Close the transport and release the related resources.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        // Once closed, no new receive can borrow the buffer. An active callback releases it on return.
        int previous;
        synchronized (this.receiveState) {
            previous = this.receiveState.getAndSet(RECEIVE_CLOSED);
        }
        if (previous == RECEIVE_CLOSED) {
            return;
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

        if (previous == RECEIVE_IDLE) {
            this.releaseReceiveBuffer();
        }
    }

    private void releaseReceiveBuffer() {
        if (ByteBufUtils.CLEANER != null) {
            try {
                ByteBufUtils.CLEANER.freeDirectBuffer(this.receiveBuffer);
            } catch (Exception ignored) {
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
