package net.hasor.neta.channel.transport.udt.real;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Models an independent FIFO link in each direction, including serialization time. */
final class UdtShapedRelay implements AutoCloseable {
    private final int  bytesPerSecond;
    private final long oneWayDelay;

    private final DatagramSocket               socket     = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
    private final ScheduledThreadPoolExecutor  deliveries = new ScheduledThreadPoolExecutor(1);
    private final AtomicReference<IOException> error      = new AtomicReference<>();
    private final Thread                       receiver;
    private final Direction                    upstream   = new Direction();
    private final Direction                    downstream = new Direction();

    UdtShapedRelay(int serverPort, int bytesPerSecond, int oneWayDelayMs) throws IOException {
        this.bytesPerSecond = bytesPerSecond;
        this.oneWayDelay = TimeUnit.MILLISECONDS.toNanos(oneWayDelayMs);
        this.deliveries.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        this.receiver = new Thread(() -> forward(new InetSocketAddress("127.0.0.1", serverPort)), "UDT shaped UDP relay");
        this.receiver.start();
    }

    int port() {
        return this.socket.getLocalPort();
    }

    boolean recoveredBothDrops() {
        return this.upstream.retransmitted && this.downstream.retransmitted;
    }

    boolean replayedOlderAcksInBothDirections() {
        return this.upstream.replayedAck && this.downstream.replayedAck;
    }

    long uploadSteadyBytesPerSecond() {
        return this.upstream.steadyBytesPerSecond();
    }

    long downloadSteadyBytesPerSecond() {
        return this.downstream.steadyBytesPerSecond();
    }

    String progress() {
        return "client to server [" + this.upstream.progress() + "], server to client [" + this.downstream.progress() + "], scheduled frames=" + this.deliveries.getQueue().size();
    }

    private void forward(SocketAddress server) {
        SocketAddress client = null;
        byte[] bytes = new byte[65535];
        try {
            while (!this.socket.isClosed()) {
                var packet = new DatagramPacket(bytes, bytes.length);
                this.socket.receive(packet);
                boolean fromServer = server.equals(packet.getSocketAddress());
                if (!fromServer)
                    client = packet.getSocketAddress();
                var direction = fromServer ? this.downstream : this.upstream;
                int sequence = ByteBuffer.wrap(bytes).getInt();
                if (sequence >= 0) {
                    if (++direction.dataPackets == 40) {
                        direction.dropped = sequence;
                        continue;
                    }
                    if (sequence == direction.dropped)
                        direction.retransmitted = true;
                }
                SocketAddress destination = fromServer ? client : server;
                byte[] frame = Arrays.copyOf(bytes, packet.getLength());
                queue(direction, destination, frame);
                if (sequence == 0x80020000 && frame.length >= 32 && !direction.replayedAck) {
                    ByteBuffer ack = ByteBuffer.wrap(frame);
                    int cumulative = ack.getInt(16);
                    if (direction.oldAck == null) {
                        direction.oldAck = frame;
                        direction.oldCumulative = cumulative;
                    } else if (direction.oldCumulative != cumulative) {
                        queue(direction, destination, direction.oldAck);
                        queue(direction, destination, direction.oldAck);
                        direction.oldAck = null;
                        direction.replayedAck = true;
                    }
                }
            }
        } catch (IOException failure) {
            if (!this.socket.isClosed())
                this.error.compareAndSet(null, failure);
        }
    }

    private void queue(Direction direction, SocketAddress destination, byte[] bytes) throws IOException {
        if (this.deliveries.getQueue().size() >= 4096)
            throw new IOException("UDT test link queue exceeded its capacity");
        long now = System.nanoTime();
        long serialization = (bytes.length + 28) * 1_000_000_000L / this.bytesPerSecond;
        long waitForLink = Math.max(0, direction.transmitDone - now) + serialization;
        direction.transmitDone = now + waitForLink;
        this.deliveries.schedule(() -> {
            try {
                this.socket.send(new DatagramPacket(bytes, bytes.length, destination));
                direction.delivered(bytes);
            } catch (IOException failure) {
                if (!this.socket.isClosed())
                    this.error.compareAndSet(null, failure);
            }
        }, waitForLink + this.oneWayDelay, TimeUnit.NANOSECONDS);
    }

    @Override
    public void close() throws Exception {
        this.socket.close();
        this.receiver.join(2000);
        this.deliveries.shutdownNow();
        IOException failure = this.error.get();
        if (failure != null)
            throw failure;
    }

    private static final class Direction {
        private          long         transmitDone         = System.nanoTime();
        private volatile int          dataPackets;
        private          int          dropped              = -1;
        private volatile boolean      retransmitted;
        private volatile boolean      replayedAck;
        private          int          oldCumulative;
        private          byte[]       oldAck;
        private final    Set<Integer> delivered            = new HashSet<>();
        private volatile long         uniqueBytes;
        private volatile int          lastCumulativeAck    = -1;
        private volatile int          lastAdvertisedCredit = -1;
        private volatile long         middleAt;
        private volatile long         lateAt;

        private void delivered(byte[] packet) {
            ByteBuffer header = ByteBuffer.wrap(packet);
            int sequence = header.getInt();
            if (sequence == 0x80020000 && packet.length >= 20) {
                this.lastCumulativeAck = header.getInt(16);
                if (packet.length >= 32) {
                    this.lastAdvertisedCredit = header.getInt(28);
                }
            }
            if (sequence < 0 || !this.delivered.add(sequence)) {
                return;
            }
            this.uniqueBytes += packet.length - 16;
            if (this.middleAt == 0 && this.uniqueBytes >= 512 * 1024)
                this.middleAt = System.nanoTime();
            if (this.lateAt == 0 && this.uniqueBytes >= 1536 * 1024)
                this.lateAt = System.nanoTime();
        }

        private String progress() {
            return "received data packets=" + this.dataPackets + ", forwarded unique bytes=" + this.uniqueBytes + ", recovered drop=" + this.retransmitted + ", last forwarded ACK=" + this.lastCumulativeAck + ", advertised credit=" + this.lastAdvertisedCredit;
        }

        private long steadyBytesPerSecond() {
            long elapsed = this.lateAt - this.middleAt;
            return elapsed <= 0 ? 0 : (1024 * 1024L * 1_000_000_000L) / elapsed;
        }
    }
}
