package net.hasor.neta.channel.transport.udt.real;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/** Injects handshake loss or a data loss/reordering scenario on the UDP path. */
final class UdtLossRelay implements AutoCloseable {
    private final    DatagramSocket socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
    private final    Thread         thread;
    private volatile Throwable      failure;

    enum Mode {
        HANDSHAKE_LOSS,
        FINAL_HANDSHAKE_LOSS,
        DATA_LOSS_AND_REORDER,
        OBSERVE,
        LOST_REOPEN
    }

    private final    Mode                    mode;
    private final    CountDownLatch          zeroCredit         = new CountDownLatch(1);
    private final    CompletableFuture<Void> handshakeForwarded = new CompletableFuture<>();
    private final    CountDownLatch          reopened           = new CountDownLatch(1);
    private final    long                    forwardingDelayNanos;
    private volatile boolean                 arrivalRateAdvertised;
    private volatile boolean                 droppedHandshake;
    private volatile boolean                 retransmitted;
    private volatile boolean                 sentBeforeRetransmit;
    private volatile boolean                 reordered;
    private volatile boolean                 reopenDropped;

    UdtLossRelay(int serverPort, Mode mode, long forwardingDelayNanos) throws IOException {
        this.mode = mode;
        this.forwardingDelayNanos = forwardingDelayNanos;
        this.thread = new Thread(() -> forward(new InetSocketAddress("127.0.0.1", serverPort)), "udt-test-relay");
        this.thread.start();
    }

    int port() {
        return this.socket.getLocalPort();
    }

    boolean recovered() {
        return this.mode == Mode.HANDSHAKE_LOSS || this.mode == Mode.FINAL_HANDSHAKE_LOSS ? this.handshakeForwarded.isDone() : this.retransmitted && this.reordered;
    }

    boolean sentBeforeRetransmit() {
        return this.sentBeforeRetransmit;
    }

    boolean arrivalRateAdvertised() {
        return this.arrivalRateAdvertised;
    }

    boolean awaitZeroCredit() throws InterruptedException {
        return this.zeroCredit.await(8, TimeUnit.SECONDS);
    }

    boolean awaitReopened() throws InterruptedException {
        return this.reopened.await(8, TimeUnit.SECONDS);
    }

    void awaitHandshakeRetry(Process peer) throws Exception {
        Object first = CompletableFuture.anyOf(this.handshakeForwarded, peer.onExit()).get(8, TimeUnit.SECONDS);
        if (first instanceof Process exited) {
            if (this.droppedHandshake && exited.exitValue() == Udt4JavaPeer.CONNECT_CLOCK_STEP) {
                throw new ClockStep();
            }
            throw new AssertionError("UDT peer exited before handshake retry: " + exited.exitValue());
        }
    }

    static final class ClockStep extends IOException {
        ClockStep() {
            super("Native client clock advanced before its first retransmission");
        }
    }

    boolean reopenDropped() {
        return this.reopenDropped;
    }

    private void forward(SocketAddress server) {
        SocketAddress client = null;
        int lost = -1;
        byte[] held = null;
        byte[] buffer = new byte[65535];
        try {
            while (!this.socket.isClosed()) {
                var packet = new DatagramPacket(buffer, buffer.length);
                this.socket.receive(packet);
                boolean downstream = packet.getSocketAddress().equals(server);
                if (!downstream)
                    client = packet.getSocketAddress();
                ByteBuffer header = ByteBuffer.wrap(buffer, 0, packet.getLength());
                int sequence = header.getInt();
                if (!downstream && sequence == 0x80020000 && packet.getLength() == 40) {
                    if (header.getInt(32) > 0)
                        this.arrivalRateAdvertised = true;
                    if (header.getInt(28) == 0) {
                        this.zeroCredit.countDown();
                    } else if (this.zeroCredit.getCount() == 0) {
                        if (this.mode == Mode.LOST_REOPEN && !this.reopenDropped) {
                            this.reopenDropped = true;
                            continue;
                        }
                        this.reopened.countDown();
                    }
                }
                if (this.mode == Mode.OBSERVE || this.mode == Mode.LOST_REOPEN) {
                    packet.setSocketAddress(downstream ? client : server);
                    this.socket.send(packet);
                    continue;
                }
                if (this.forwardingDelayNanos > 0)
                    LockSupport.parkNanos(this.forwardingDelayNanos);
                if (this.mode == Mode.HANDSHAKE_LOSS || this.mode == Mode.FINAL_HANDSHAKE_LOSS) {
                    int type = this.mode == Mode.HANDSHAKE_LOSS ? 1 : -1;
                    boolean selected = downstream && sequence == Integer.MIN_VALUE && packet.getLength() == 64 && header.getInt(36) == type;
                    if (selected && !this.droppedHandshake) {
                        this.droppedHandshake = true;
                        continue;
                    }
                    packet.setSocketAddress(downstream ? client : server);
                    this.socket.send(packet);
                    if (selected)
                        this.handshakeForwarded.complete(null);
                    continue;
                }
                if (!downstream && sequence >= 0 && lost == -1) {
                    lost = sequence;
                    continue;
                }
                if (!downstream && sequence >= 0) {
                    if (sequence == lost) {
                        this.retransmitted = true;
                    } else if (!this.retransmitted) {
                        this.sentBeforeRetransmit = true;
                    }
                }
                if (downstream && sequence >= 0 && !this.reordered && held == null) {
                    held = Arrays.copyOf(buffer, packet.getLength());
                    continue;
                }
                packet.setSocketAddress(downstream ? client : server);
                this.socket.send(packet);
                if (downstream && sequence >= 0 && held != null) {
                    this.socket.send(new DatagramPacket(held, held.length, client));
                    this.reordered = true;
                    held = null;
                }
            }
        } catch (Throwable failure) {
            if (!this.socket.isClosed())
                this.failure = failure;
        }
    }

    public void close() throws InterruptedException {
        this.socket.close();
        this.thread.join(3000);
        if (this.failure != null)
            throw new AssertionError(this.failure);
    }
}
