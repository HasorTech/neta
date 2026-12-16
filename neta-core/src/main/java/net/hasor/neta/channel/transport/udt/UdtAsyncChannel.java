package net.hasor.neta.channel.transport.udt;
import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udp.UdpAsyncChannel;
import net.hasor.neta.channel.transport.udp.UdpSoConfigUtils;
import net.hasor.neta.channel.transport.udp.UdpTransport;

final class UdtAsyncChannel extends UdpAsyncChannel {
    private static final int                    MSS          = 1400;
    private static final int                    WINDOW       = UdtReceiveWindow.CAPACITY;
    final                int                    id           = ThreadLocalRandom.current().nextInt(1, Integer.MAX_VALUE);
    private final        long                   start        = System.nanoTime();
    private final        UdpTransport           transport;
    private final        boolean                client;
    private              UdtHandshake           handshake;
    private final        InetSocketAddress      rendezvousAddress;
    private final        int                    socketType;
    private              UdtMessageReceiver     messageReceiver;
    private              int                    nextMessage  = 1;
    private              UdtRendezvousHandshake rendezvous;
    private              UdtChannel             stream;
    private              Future<NetChannel>     connecting;
    private              ProtoInitializer       initializer;
    private              SocketAddress          bound;
    private              int                    peer;
    private              UdtReceiveWindow       receiveWindow;
    private              Future<?>              receiveFeedback;
    private volatile     boolean                readDeferred;
    private final        AtomicBoolean          resumingRead = new AtomicBoolean();
    private              UdtSendWindow          sendWindow;
    private              int                    packetSize;
    private              UdtExpiration          expiration;
    private              Future<?>              expirationTask;
    private              long                   expirationCheckAt;
    private              int                    packetsSinceAck;
    private              boolean                peerShutdown;

    UdtAsyncChannel(long channelId, DatagramChannel socket, SoContext context, SocketAddress address, SoConfig config, UdpTransport listener) throws IOException {
        super(channelId, socket, context, address, config);
        this.rendezvousAddress = ((UdtSoConfig) config).getRendezvousAddress();
        this.socketType = ((UdtSoConfig) config).isMessageMode() ? UdtHandshake.MESSAGE : UdtHandshake.STREAM;
        this.client = listener == null;
        this.transport = this.client ? UdpTransport.wrap(channelId, socket, this.context, 65535, this) : listener;
        this.bound = this.localAddress;
    }

    @Override
    public SocketAddress getLocalAddress() {
        return this.bound;
    }

    @Override
    public synchronized void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        this.connecting = future;
        this.initializer = initializer;
        try {
            UdpSoConfigUtils.configSocket(this.soConfig, this.channel);
            if (this.rendezvousAddress != null) {
                this.channel.bind(this.rendezvousAddress);
            }

            this.transport.connect(this.remoteAddress);
            this.bound = this.transport.getLocalAddress();
            int initialSequence = ThreadLocalRandom.current().nextInt(1, 1 << 30);
            if (this.rendezvousAddress == null) {
                this.handshake = new UdtHandshake(this.socketType, 0, this.id, initialSequence, MSS, WINDOW, UdtHandshake.REQUEST, 0);
            } else {
                this.rendezvous = new UdtRendezvousHandshake(this.socketType, this.id, initialSequence, MSS, WINDOW);
                this.handshake = this.rendezvous.request();
            }

            this.transport.startReceiveLoop((address, packet) -> {
                receive(packet);
            }, () -> {
                return !isOpen();
            }, () -> {
                this.context.notifyChannelClose(this.channelId, false);
            }, this::receiveFailed);
            request();
        } catch (Exception failure) {
            fail(failure);
        }
    }

    private synchronized void request() {
        if (this.connecting == null || !isOpen()) {
            return;
        }
        try {
            if (this.connecting.isCancelled() || (this.soConfig.getConnectTimeoutMs() > 0 && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - this.start) >= this.soConfig.getConnectTimeoutMs())) {
                throw new SocketTimeoutException("UDT handshake timed out");
            }

            try {
                reply();
            } catch (PortUnreachableException failure) {
                if (!waitingForRendezvousPeer()) {
                    throw failure;
                }
            }

            this.context.submitSoTask(new SoDelayTask(250), this).onFinal(f -> {
                if (f.getCause() == null && !f.isCancelled()) {
                    request();
                }
            });
        } catch (Exception failure) {
            fail(failure);
        }
    }

    // Simultaneous open can start before the other UDP port is bound. The socket may
    // report that initial refusal on either read or write. Keep the normal retry deadline.
    private boolean waitingForRendezvousPeer() {
        return this.connecting != null && this.rendezvous != null && this.rendezvous.peer() == null;
    }

    private synchronized void receiveFailed(IOException failure) {
        if (failure instanceof PortUnreachableException && waitingForRendezvousPeer()) {
            return;
        }
        fail(failure);
    }

    private synchronized void fail(Exception failure) {
        if (this.connecting != null) {
            this.connecting.failed(failure);
            this.connecting = null;
        } else if (isOpen()) {
            this.context.notifyRcvChannelException(this.channelId, true, new SoRcvException(failure.getMessage(), failure));
        }

        try {
            close();
        } catch (IOException suppressed) {
            failure.addSuppressed(suppressed);
        }
    }

    private int timestamp() {
        return (int) TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - this.start);
    }

    synchronized void reply() throws IOException {
        this.transport.send(this.handshake.encode(timestamp(), this.remoteAddress.getAddress()), this.bound, this.remoteAddress);
    }

    private void establish(UdtHandshake hs, int localSequence) {
        this.peer = hs.socketId();
        this.packetSize = Math.min(MSS, hs.packetSize());

        if (isMessageMode()) {
            this.messageReceiver = new UdtMessageReceiver(this.packetSize - 28);
            this.receiveWindow = new UdtReceiveWindow(hs.initialSequence(), this.messageReceiver::credit);
        } else {
            this.receiveWindow = new UdtReceiveWindow(hs.initialSequence());
        }

        var factory = ((UdtSoConfig) this.soConfig).getCongestionControllerFactory();
        var controller = factory == null ? null : Objects.requireNonNull(factory.get(), "UDT congestion controller");
        this.sendWindow = new UdtSendWindow(localSequence, hs.window(), this.packetSize, System.nanoTime(), controller);
        this.sendWindow.connected();
    }

    synchronized void accept(UdtHandshake request, NetListen listen, SocketAddress local, Runnable cleanup) throws IOException {
        this.bound = local;
        establish(request, request.initialSequence());
        this.handshake = new UdtHandshake(this.socketType, this.peer, this.id, this.receiveWindow.expected(), this.packetSize, WINDOW, UdtHandshake.RESPONSE, request.cookie());

        reply();

        this.stream = new UdtChannel(this, listen, listen.getInitializer(), this.context);
        this.stream.onClose(f -> cleanup.run());
        initStream();
        startExpiration();
    }

    private void initStream() throws IOException {
        try {
            this.context.initChannel(this.stream, true);
        } catch (Throwable failure) {
            throw new IOException("UDT stream initialization failed", failure);
        }
    }

    private void startExpiration() {
        this.expiration = new UdtExpiration(System.nanoTime());
        scheduleExpiration();
    }

    private void scheduleExpiration() {
        if (!isOpen()) {
            return;
        }

        long scheduledAt = System.nanoTime();
        int delay = this.expiration.nextDelayMillis(scheduledAt, this.sendWindow);
        this.expirationCheckAt = scheduledAt + TimeUnit.MILLISECONDS.toNanos(delay);
        this.expirationTask = this.context.submitSoTask(new SoDelayTask(delay), this);
        this.expirationTask.onFinal(f -> {
            synchronized (this) {
                if (this.expirationTask != f) {
                    return;
                }

                this.expirationTask = null;
                if (f.getCause() != null || f.isCancelled() || !isOpen()) {
                    return;
                }

                try {
                    long now = System.nanoTime();
                    if (this.expiration.expired(now)) {
                        this.peerShutdown = true;
                        throw new SocketTimeoutException("UDT peer expired");
                    }

                    if (this.expiration.probeDue(now, this.sendWindow) && !this.sendWindow.onExpiration(now)) {
                        sendLifecycleControl(1);
                    }
                    scheduleExpiration();
                } catch (IOException | RuntimeException failure) {
                    fail(failure);
                }
            }
        });
    }

    private void peerActivity(long now) {
        if (this.expiration != null) {
            this.expiration.received(now);
            rearmEarlierExpiration(now);
        }
    }

    private void rearmEarlierExpiration(long now) {
        Future<?> scheduled = this.expirationTask;
        if (scheduled == null || !isOpen()) {
            return;
        }

        long delay = TimeUnit.MILLISECONDS.toNanos(this.expiration.nextDelayMillis(now, this.sendWindow));
        if (this.expirationCheckAt - now <= delay) {
            return;
        }

        // A packet can reset a backed-off timer to an earlier deadline.
        this.expirationTask = null;
        scheduled.cancel(false);
        scheduleExpiration();
    }

    synchronized void receive(ByteBuffer packet) {
        try {
            receivePacket(packet);
        } catch (IOException | RuntimeException failure) {
            fail(failure);
        }
    }

    private void receivePacket(ByteBuffer packet) throws IOException {
        if (!isOpen() || packet.remaining() < 16) {
            return;
        }

        int destination = packet.getInt(12);
        if (destination != this.id && (this.rendezvous == null || destination != 0 || packet.getInt(0) != Integer.MIN_VALUE)) {
            return;
        }

        if (this.rendezvous != null && packet.getInt(0) == Integer.MIN_VALUE) {
            var incoming = UdtHandshake.decode(packet);
            if (incoming != null && (destination != 0 || incoming.type() == UdtHandshake.RENDEZVOUS)) {
                receiveRendezvous(incoming);
            }
            return;
        }
        if (this.stream == null) {
            if (this.rendezvous != null) {
                UdtHandshake known = this.rendezvous.peer();
                if (known == null || !this.rendezvous.canCompleteWith(packet.getInt(0), packet.remaining() - 16)) {
                    return;
                }

                finishClientConnect(known, this.rendezvous.localSequence());
                if (this.stream == null) {
                    return;
                }
            } else {
                receiveRegularHandshake(packet);
                return;
            }
        }

        int word = packet.getInt();
        int additionalInfo = packet.getInt();
        packet.position(16);
        long now = System.nanoTime();
        if (word >= 0) {
            int headers = 44; // The reference subtracts 28 IP/UDP bytes for both address families.
            if (packet.remaining() == 0 || packet.remaining() > this.packetSize - headers || !this.receiveWindow.recognizes(word)) {
                return;
            }

            peerActivity(now);
            this.sendWindow.received(word, packet.remaining());
            this.packetsSinceAck++;
            boolean newGap;
            if (isMessageMode()) {
                try {
                    newGap = receiveMessage(word, additionalInfo, packet, now);
                } catch (IOException failure) {
                    fail(failure);
                    return;
                }
            } else {
                newGap = this.receiveWindow.accept(word, packet, now, this::canDeliver, this::deliver);
            }

            if (!isOpen()) {
                return;
            }

            this.readDeferred = hasPendingInput();
            if (this.readDeferred && canDeliver()) {
                resumeReading();
            }

            if (newGap) {
                sendLossReport(now);
            }

            int interval = this.sendWindow.ackPacketInterval();
            if (interval > 0 && this.packetsSinceAck >= interval && this.receiveWindow.ackDue(now)) {
                sendAck(now);
            }
            scheduleFeedback();
        } else if (word == 0x80020000 && (packet.remaining() == 4 || packet.remaining() == 16 || packet.remaining() == 24)) {
            int nextExpected = packet.getInt();
            if (!this.sendWindow.acceptsAck(nextExpected)) {
                return;
            }

            peerActivity(now);
            boolean full = packet.remaining() >= 12;
            boolean feedback = packet.remaining() == 20;
            this.sendWindow.acknowledge(nextExpected, full ? Math.max(0, packet.getInt(28)) : -1, additionalInfo, feedback ? packet.getInt(32) : 0, feedback ? packet.getInt(36) : 0, now);
            rearmEarlierExpiration(now);

            if (full) {
                control(6, additionalInfo, 0);
            }
        } else if (word == 0x80030000) {
            if (this.sendWindow.reportLoss(packet)) {
                peerActivity(now);
            }
        } else if (word == 0x80060000 && hasLifecycleLength(packet)) {
            if (this.receiveWindow.acknowledgeAck(additionalInfo, now)) {
                peerActivity(now);
            }
        } else if (word == 0x80070000 && isMessageMode() && packet.remaining() == 8) {
            receiveMessageDrop(additionalInfo, packet);
        } else if (word == 0x80010000 && hasLifecycleLength(packet)) {
            peerActivity(now);
        } else if (word == 0x80050000 && hasLifecycleLength(packet)) {
            this.peerShutdown = true;
            this.context.notifyChannelClose(this.channelId, true);
        }
    }

    private void receiveRegularHandshake(ByteBuffer packet) throws IOException {
        UdtHandshake hs = UdtHandshake.decode(packet);
        if (this.connecting == null || hs == null || hs.socketType() != this.socketType || hs.initialSequence() != this.handshake.initialSequence()) {
            return;
        }
        if (hs.type() == UdtHandshake.REQUEST && hs.socketId() == this.id) {
            this.handshake = new UdtHandshake(this.socketType, 0, this.id, this.handshake.initialSequence(), this.handshake.packetSize(), this.handshake.window(), UdtHandshake.RESPONSE, hs.cookie());
            reply();
        } else if (this.handshake.type() == UdtHandshake.RESPONSE) {
            if (hs.type() == UdtHandshake.REJECTED) {
                throw new SoConnectException("UDT peer rejected the connection");
            }
            if (hs.type() == UdtHandshake.RESPONSE) {
                finishClientConnect(hs, hs.initialSequence());
            }
        }
    }

    private void receiveRendezvous(UdtHandshake incoming) throws IOException {
        UdtHandshake outgoing = this.rendezvous.receive(incoming, this.stream != null);
        if (outgoing != null) {
            this.handshake = outgoing;
            reply();
        }

        if (this.stream == null && this.rendezvous.isComplete()) {
            finishClientConnect(this.rendezvous.peer(), this.rendezvous.localSequence());
        }
    }

    private void finishClientConnect(UdtHandshake remote, int localSequence) throws IOException {
        if (this.connecting == null || this.connecting.isCancelled()) {
            close();
            return;
        }

        establish(remote, localSequence);
        this.stream = new UdtChannel(this, null, this.initializer, this.context);
        initStream();
        this.connecting.completed(this.stream);
        this.connecting = null;
        startExpiration();
    }

    void resumeReading() {
        if (!this.readDeferred || !this.resumingRead.compareAndSet(false, true)) {
            return;
        }

        this.context.submitSoTask(new DefaultSoTask() {
            @Override
            protected void doWork(int retryCount) {
                synchronized (UdtAsyncChannel.this) {
                    try {
                        if (isOpen())
                            resumeInput();
                    } finally {
                        resumingRead.set(false);
                    }
                    if (readDeferred && canDeliver())
                        resumeReading();
                }
            }
        }, this).onFinal(f -> {
            if (f.getCause() != null || f.isCancelled())
                this.resumingRead.set(false);
        });
    }

    private void resumeInput() {
        try {
            if (isMessageMode()) {
                this.messageReceiver.drain(this.receiveWindow.expected(), this::canDeliver, this::deliverMessage);
            } else {
                this.receiveWindow.drain(this::canDeliver, this::deliver);
            }

            this.readDeferred = hasPendingInput();
            scheduleFeedback();
        } catch (IOException failure) {
            fail(failure);
        }
    }

    private boolean receiveMessage(int sequence, int flags, ByteBuffer packet, long now) throws IOException {
        if (!this.receiveWindow.canAccept(sequence) || !this.messageReceiver.canReceive(flags)) {
            return false;
        }

        // The receive window holds only a marker in message mode. The assembler owns the bytes.
        boolean newGap = this.receiveWindow.accept(sequence, ByteBuffer.allocate(0), now, () -> true, ignored -> {
        });

        this.messageReceiver.receive(sequence, flags, packet);
        this.messageReceiver.drain(this.receiveWindow.expected(), this::canDeliver, this::deliverMessage);
        return newGap;
    }

    private void receiveMessageDrop(int messageNumber, ByteBuffer packet) {
        int first = packet.getInt();
        int last = packet.getInt();
        if (messageNumber < 0 || messageNumber > UdtMessage.MESSAGE_MASK || !this.receiveWindow.skipMessagePackets(first, last)) {
            return;
        }

        this.messageReceiver.drop(messageNumber, last);
        peerActivity(System.nanoTime());
        resumeInput();
    }

    private boolean hasPendingInput() {
        return isMessageMode() ? this.messageReceiver.hasPendingDelivery(this.receiveWindow.expected()) : this.receiveWindow.hasPendingDelivery();
    }

    private void deliverMessage(ByteBuffer payload, boolean ordered) {
        var buf = this.context.getByteBufAllocator().buffer(payload.remaining());
        buf.writeBuffer(payload);
        buf.markWriter();
        this.stream.getMonitor().updateRcvCounter(buf.readableBytes());
        this.context.notifyRcvChannelData(this.channelId, UdtMessage.of(buf, ordered));
    }

    private boolean canDeliver() {
        return isOpen() && !this.stream.isReadBackpressured();
    }

    private void deliver(ByteBuffer payload) {
        if (!payload.hasRemaining()) {
            return;
        }

        var buf = this.context.getByteBufAllocator().buffer(payload.remaining());
        buf.writeBuffer(payload);
        buf.markWriter();
        this.stream.getMonitor().updateRcvCounter(buf.readableBytes());
        this.context.notifyRcvChannelData(this.channelId, buf);
    }

    private void sendLossReport(long now) throws IOException {
        int[] loss = this.receiveWindow.lossReport(now);
        if (loss.length > 0) {
            control(3, 0, loss);
        }
    }

    private void scheduleFeedback() {
        if (this.receiveFeedback != null || !isOpen() || !this.receiveWindow.needsFeedback()) {
            return;
        }

        this.receiveFeedback = this.context.submitSoTask(new SoDelayTask(this.sendWindow.ackDelayMillis()), this);
        this.receiveFeedback.onFinal(f -> {
            synchronized (this) {
                this.receiveFeedback = null;
                if (f.getCause() != null || f.isCancelled() || !isOpen()) {
                    return;
                }

                try {
                    long now = System.nanoTime();
                    if (this.receiveWindow.ackDue(now)) {
                        sendAck(now);
                    }
                    if (this.receiveWindow.nakDue(now)) {
                        sendLossReport(now);
                    }
                    scheduleFeedback();
                } catch (IOException failure) {
                    fail(failure);
                }
            }
        });
    }

    private void sendAck(long now) throws IOException {
        this.packetsSinceAck = 0;
        control(2, this.receiveWindow.recordAck(now), this.receiveWindow.ackFields());
    }

    private static boolean hasLifecycleLength(ByteBuffer payload) {
        return payload.remaining() == 0 || payload.remaining() == Integer.BYTES;
    }

    private void sendLifecycleControl(int type) throws IOException {
        control(type, 0, 0);
    }

    private void control(int type, int info, int... fields) throws IOException {
        ByteBuffer packet = ByteBuffer.allocate(16 + fields.length * 4);
        packet.putInt(0x80000000 | type << 16).putInt(info).putInt(timestamp()).putInt(this.peer);
        for (int field : fields) {
            packet.putInt(field);
        }
        this.transport.send(packet.flip(), this.bound, this.remoteAddress);
    }

    @Override
    protected void asyncWrite(NetChannel channel, SoSndContext queue) {
        var task = new UdtWriteTask(channel, queue, this);
        this.context.submitSoTask(task, this).onFinal(f -> {
            if (f.getCause() != null || f.isCancelled()) {
                var failure = new SoSndException("UDT write failed", f.getCause());
                queue.purge(failure);
                if (isOpen()) {
                    this.context.notifySndChannelException(this.channelId, true, failure);
                }
            }
            this.writing.set(false);
            write(channel, queue);
        });
    }

    synchronized int send(byte[] data, int messageFlags, boolean expires, long deadline) throws IOException {
        if (!isOpen()) {
            throw new SoCloseException("UDT channel closed during write");
        }

        int headers = this.remoteAddress.getAddress() instanceof Inet6Address ? 64 : 44;
        int capacity = this.packetSize - headers;
        long now = System.nanoTime();
        if (messageFlags == 0) {
            return this.sendWindow.send(data, capacity, now, this::sendPacket);
        }
        if (expires && now - deadline >= 0) {
            return this.sendWindow.expireMessage(data.length, capacity, now, (first, last) -> control(7, messageFlags & UdtMessage.MESSAGE_MASK, first, last));
        }

        return this.sendWindow.send(data, capacity, now, (sequence, bytes, offset, length) -> {
            int flags = messageFlags;
            if (offset == 0) {
                flags |= UdtMessage.FIRST;
            }
            if (offset + length == bytes.length) {
                flags |= UdtMessage.LAST;
            }
            return sendPacket(sequence, flags, bytes, offset, length);
        });
    }

    synchronized int writeDelayNanos() {
        return this.sendWindow == null ? 1 : this.sendWindow.delayNanos(System.nanoTime());
    }

    boolean isMessageMode() {
        return this.socketType == UdtHandshake.MESSAGE;
    }

    int nextMessageNumber() {
        int number = this.nextMessage++;
        if (this.nextMessage > UdtMessage.MESSAGE_MASK) {
            this.nextMessage = 1;
        }
        return number;
    }

    private boolean sendPacket(int sequence, byte[] data, int offset, int length) throws IOException {
        return sendPacket(sequence, 0, data, offset, length);
    }

    private boolean sendPacket(int sequence, int flags, byte[] data, int offset, int length) throws IOException {
        var packet = ByteBuffer.allocate(16 + length);
        packet.putInt(sequence).putInt(flags).putInt(timestamp()).putInt(this.peer).put(data, offset, length);
        return this.transport.send(packet.flip(), this.bound, this.remoteAddress) > 0;
    }

    @Override
    public synchronized void close() throws IOException {
        try {
            if (isOpen() && this.peer != 0 && !this.peerShutdown) {
                sendLifecycleControl(5);
            }
        } finally {
            super.close();
            if (this.receiveWindow != null) {
                this.receiveWindow.clear();
            }
            if (this.messageReceiver != null) {
                this.messageReceiver.clear();
            }
            if (this.expirationTask != null) {
                this.expirationTask.cancel(false);
            }
            if (this.receiveFeedback != null) {
                this.receiveFeedback.cancel(false);
            }

            try {
                if (this.client) {
                    this.transport.close();
                }
            } finally {
                UdtSendWindow window = this.sendWindow;
                this.sendWindow = null;
                if (window != null) {
                    window.closed();
                }
            }
        }
    }
}