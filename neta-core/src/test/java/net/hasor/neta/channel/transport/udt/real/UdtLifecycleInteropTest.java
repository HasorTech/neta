package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(55)
class UdtLifecycleInteropTest {
    @Test
    void nativePeerExchangesDataAfterLostKeepalivesThenClosesAfterOneNetaShutdown() throws Exception {
        try (var endpoint = new Endpoint(false, true)) {
            assertTrue(endpoint.keptAlive.await(5, TimeUnit.SECONDS));
            assertFalse(endpoint.channel.isClose());
            assertTrue(endpoint.droppedKeepAlives.get() > 0);
            endpoint.command('E');
            endpoint.channel.sendData(ByteBuf.wrap(new byte[] { 42 })).get(5, TimeUnit.SECONDS);
            assertEquals(84, endpoint.afterIdle.get(5, TimeUnit.SECONDS));
            endpoint.command('R');
            endpoint.channel.close().get(5, TimeUnit.SECONDS);
            assertTrue(endpoint.peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, endpoint.peer.exitValue());
            assertEquals(1, endpoint.netaShutdowns.get());
        }
    }

    @Test
    void receivedNativeShutdownClosesWithoutEcho() throws Exception {
        try (var endpoint = new Endpoint(false)) {
            endpoint.command(1);
            assertTrue(endpoint.nativeShutdown.await(5, TimeUnit.SECONDS));
            endpoint.closed.get(5, TimeUnit.SECONDS);
            assertTrue(endpoint.channel.isClose());
            assertEquals(0, endpoint.netaShutdowns.get());
        }
    }

    @Test
    void lostNativeShutdownExpiresEvenIfAnUnknownPacketReachesTheSocket() throws Exception {
        try (var endpoint = new Endpoint(true)) {
            endpoint.command(1);
            assertTrue(endpoint.nativeShutdown.await(5, TimeUnit.SECONDS));
            long start = System.nanoTime();
            TimeUnit.SECONDS.sleep(10);
            assertFalse(endpoint.channel.isClose());
            // Send a packet from the actual UDP peer socket with the negotiated destination ID.
            endpoint.relay.send(new DatagramPacket(ByteBuffer.allocate(16).putInt(0x80310000).putInt(0).putInt(0).putInt(endpoint.netaSocketId).array(), 16, endpoint.channel.getLocalAddr()));
            endpoint.closed.get(24, TimeUnit.SECONDS);
            assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) >= 28);
            assertTrue(endpoint.channel.isClose());
            assertEquals(0, endpoint.netaShutdowns.get());
        }
    }

    @Test
    void closingOneNativeClientLeavesNetaListenerUsable() throws Exception {
        var manager = new NetManager(new NetConfig());
        try {
            var accepted = new LinkedBlockingQueue<NetChannel>();
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ProtoHelper.standard().build(), new UdtSoConfig());
            listener.onAccept(link -> accepted.add((NetChannel) link));
            for (int n = 0; n < 2; n++) {
                Process peer = Udt4JavaPeer.start("lifecycle-client", Integer.toString(listener.getListenPort()));
                try {
                    NetChannel channel = accepted.poll(8, TimeUnit.SECONDS);
                    assertNotNull(channel);
                    var closed = new CompletableFuture<Void>();
                    channel.onClose(ignored -> closed.complete(null));
                    byte[] request = new byte[16384];
                    new Random(73).nextBytes(request);
                    channel.sendData(ByteBuf.wrap(request)).get(8, TimeUnit.SECONDS);
                    peer.getOutputStream().write(1);
                    peer.getOutputStream().flush();
                    closed.get(8, TimeUnit.SECONDS);
                    assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
                    assertEquals(0, peer.exitValue());
                    assertNull(manager.findChannel(channel.getChannelId()));
                    assertFalse(listener.isClose());
                } finally {
                    peer.destroyForcibly();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class Endpoint implements AutoCloseable {
        private final    NetManager                 manager           = new NetManager(new NetConfig());
        private final    DatagramSocket             relay             = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
        private final    CountDownLatch             nativeShutdown    = new CountDownLatch(1);
        private final    CountDownLatch             keptAlive         = new CountDownLatch(1);
        private final    AtomicInteger              droppedKeepAlives = new AtomicInteger();
        private final    CompletableFuture<Integer> afterIdle         = new CompletableFuture<>();
        private final    AtomicInteger              netaShutdowns     = new AtomicInteger();
        private final    CompletableFuture<Void>    closed            = new CompletableFuture<>();
        private final    CompletableFuture<Void>    relayDone         = new CompletableFuture<>();
        private final    Process                    peer;
        private final    Thread                     forwarder;
        private final    NetChannel                 channel;
        private volatile int                        netaSocketId;

        private Endpoint(boolean dropShutdown) throws Exception {
            this(dropShutdown, false);
        }

        private Endpoint(boolean dropShutdown, boolean dropKeepAlive) throws Exception {
            this.peer = Udt4JavaPeer.start("lifecycle-server", "0");
            int port = Integer.parseInt(this.peer.inputReader().readLine());
            var remote = new InetSocketAddress("127.0.0.1", port);
            this.forwarder = new Thread(() -> this.forward(remote, dropShutdown, dropKeepAlive), "udt-lifecycle-relay");
            this.forwarder.start();
            try {
                var data = new ByteArrayOutputStream();
                var response = new CompletableFuture<byte[]>();
                ProtoInitializer pipeline = ProtoHelper.standard().nextDecoder((ctx, src, dst) -> {
                    while (src.hasMore()) {
                        ByteBuf part = src.takeMessage();
                        try {
                            data.writeBytes(part.asByteArray());
                        } finally {
                            part.release();
                        }
                    }
                    if (data.size() == 32768)
                        response.complete(data.toByteArray());
                    if (data.size() == 32769)
                        this.afterIdle.complete(Byte.toUnsignedInt(data.toByteArray()[32768]));
                    return ProtoStatus.Next;
                }).build();
                this.channel = this.manager.connectAsync(new InetSocketAddress("127.0.0.1", this.relay.getLocalPort()), pipeline, new UdtSoConfig()).get(8, TimeUnit.SECONDS);
                this.channel.onClose(ignored -> this.closed.complete(null));
                byte[] request = new byte[16384];
                new Random(73).nextBytes(request);
                this.channel.sendData(ByteBuf.wrap(request)).get(8, TimeUnit.SECONDS);
                byte[] expected = new byte[32768];
                new Random(84).nextBytes(expected);
                assertArrayEquals(expected, response.get(8, TimeUnit.SECONDS));
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        private void command(int command) throws IOException {
            this.peer.getOutputStream().write(command);
            this.peer.getOutputStream().flush();
        }

        private void forward(InetSocketAddress remote, boolean dropShutdown, boolean dropKeepAlive) {
            InetSocketAddress neta = null;
            byte[] bytes = new byte[65535];
            try {
                while (!this.relay.isClosed()) {
                    var datagram = new DatagramPacket(bytes, bytes.length);
                    this.relay.receive(datagram);
                    boolean fromNative = remote.equals(datagram.getSocketAddress());
                    ByteBuffer packet = ByteBuffer.wrap(bytes, 0, datagram.getLength());
                    int type = packet.getInt(0);
                    if (!fromNative) {
                        neta = (InetSocketAddress) datagram.getSocketAddress();
                        if (type == Integer.MIN_VALUE)
                            this.netaSocketId = packet.getInt(40);
                    }
                    if (type == 0x80010000) {
                        if (dropKeepAlive && this.droppedKeepAlives.compareAndSet(0, 1))
                            continue;
                        this.keptAlive.countDown();
                    }
                    if (type == 0x80050000) {
                        if (fromNative) {
                            this.nativeShutdown.countDown();
                            if (dropShutdown)
                                continue;
                        } else {
                            this.netaShutdowns.incrementAndGet();
                        }
                    }
                    datagram.setSocketAddress(fromNative ? neta : remote);
                    this.relay.send(datagram);
                }
            } catch (IOException failure) {
                if (!this.relay.isClosed()) {
                    this.relayDone.completeExceptionally(failure);
                    return;
                }
            }
            this.relayDone.complete(null);
        }

        @Override
        public void close() throws Exception {
            this.relay.close();
            this.peer.destroyForcibly();
            this.manager.shutdown();
            this.forwarder.join(2000);
            this.relayDone.get(2, TimeUnit.SECONDS);
        }
    }
}
