package net.hasor.neta.channel.transport.udt.real;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Drops fragments of message 1 in one direction and optionally its first drop notification. */
final class UdtMessageLossRelay implements AutoCloseable {
    private final    DatagramSocket socket        = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
    private final    Thread         thread;
    private final    AtomicBoolean  lossEnabled   = new AtomicBoolean(true);
    private final    AtomicInteger  lostFragments = new AtomicInteger();
    private final    AtomicInteger  dropRequests  = new AtomicInteger();
    private volatile IOException    failure;

    UdtMessageLossRelay(int peerPort, boolean expiresAtNativePeer) throws IOException {
        this.thread = new Thread(() -> forward(new InetSocketAddress("127.0.0.1", peerPort), expiresAtNativePeer), "udt-message-loss");
        this.thread.start();
    }

    int port() {
        return this.socket.getLocalPort();
    }

    int lostFragments() {
        return this.lostFragments.get();
    }

    int dropRequests() {
        return this.dropRequests.get();
    }

    void stopDroppingFragments() {
        this.lossEnabled.set(false);
    }

    private void forward(SocketAddress peer, boolean expiresAtNativePeer) {
        SocketAddress neta = null;
        byte[] data = new byte[65535];
        try {
            while (!this.socket.isClosed()) {
                var packet = new DatagramPacket(data, data.length);
                this.socket.receive(packet);
                boolean fromPeer = peer.equals(packet.getSocketAddress());
                if (!fromPeer)
                    neta = packet.getSocketAddress();
                if (fromPeer == expiresAtNativePeer && packet.getLength() >= 16) {
                    var header = ByteBuffer.wrap(data, 0, packet.getLength());
                    int type = header.getInt();
                    int message = header.getInt() & 0x1fffffff;
                    if (message == 1) {
                        if (type >= 0 && this.lossEnabled.get()) {
                            this.lostFragments.incrementAndGet();
                            continue;
                        }
                        if (type == 0x80070000 && this.dropRequests.incrementAndGet() == 1 && !expiresAtNativePeer) {
                            continue;
                        }
                    }
                }
                packet.setSocketAddress(fromPeer ? neta : peer);
                this.socket.send(packet);
            }
        } catch (IOException e) {
            if (!this.socket.isClosed())
                this.failure = e;
        }
    }

    @Override
    public void close() throws Exception {
        this.socket.close();
        this.thread.join(2000);
        if (this.failure != null)
            throw this.failure;
    }
}
