package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class UdtRendezvousInteropTest {
    @Test
    void nativeSimultaneousOpen() throws Exception {
        exchange(false, false, false, null);
    }

    @Test
    void completesWhenInitialRendezvousPacketIsLost() throws Exception {
        exchange(true, false, false, null);
    }

    @Test
    void retransmitsFinalConfirmationWhenNativePeerRepeatsItsResponse() throws Exception {
        exchange(true, true, false, null);
    }

    @Test
    void ipv6SimultaneousOpen() throws Exception {
        exchange(false, false, true, null);
    }

    @Test
    void nativeRendezvousDeliversAcrossNetaReceiveSequenceWrap() throws Exception {
        var numbers = new NativeSequenceOffset();
        exchange(false, false, false, numbers);
        assertTrue(numbers.beforeWrap);
        assertTrue(numbers.afterWrap);
    }

    private void exchange(boolean dropInitial, boolean dropFinal, boolean ipv6, NativeSequenceOffset numbers) throws Exception {
        var manager = new NetManager(new NetConfig());
        try (var relay = new DatagramSocket(loopback(0, ipv6))) {
            Process peer = Udt4JavaPeer.start(ipv6 ? "rendezvous6" : "rendezvous", "0", Integer.toString(relay.getLocalPort()));
            try {
                int peerPort = Integer.parseInt(peer.inputReader().readLine());
                InetSocketAddress netaAddress;
                try (var reservation = new DatagramSocket(loopback(0, ipv6))) {
                    netaAddress = loopback(reservation.getLocalPort(), ipv6);
                }
                var dropped = new AtomicBoolean();
                var finalDropped = new AtomicBoolean();
                var finalRetried = new AtomicBoolean();
                var peerSequence = new CompletableFuture<Integer>();
                var localSequence = new CompletableFuture<Integer>();
                var forwarding = new CompletableFuture<Void>();
                Thread relayThread = new Thread(() -> forward(relay, netaAddress, loopback(peerPort, ipv6), dropInitial, dropFinal, dropped, finalDropped, finalRetried, localSequence, peerSequence, forwarding, numbers), "UDT rendezvous UDP relay");
                relayThread.start();
                try {
                    verifyExchange(manager, relay.getLocalPort(), peer, netaAddress);
                    assertNotEquals(localSequence.get(2, TimeUnit.SECONDS), peerSequence.get(2, TimeUnit.SECONDS));
                    assertEquals(dropInitial, dropped.get());
                    assertEquals(dropFinal, finalDropped.get());
                    assertEquals(dropFinal, finalRetried.get());
                } finally {
                    relay.close();
                    relayThread.join(2000);
                    forwarding.get(2, TimeUnit.SECONDS);
                }
            } finally {
                peer.destroyForcibly();
            }
        } finally {
            manager.shutdown();
        }
    }

    private void verifyExchange(NetManager manager, int relayPort, Process peer, InetSocketAddress netaAddress) throws Exception {
        var received = new ByteArrayOutputStream();
        var response = new CompletableFuture<byte[]>();
        ProtoInitializer pipeline = ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((context, src, dst) -> {
            while (src.hasMore()) {
                ByteBuf buf = src.takeMessage();
                try {
                    received.writeBytes(buf.asByteArray());
                } finally {
                    buf.release();
                }
            }
            if (received.size() >= 32768)
                response.complete(received.toByteArray());
            return ProtoStatus.Next;
        });
        var config = new UdtSoConfig();
        config.setRendezvousAddress(netaAddress);
        var session = manager.connectAsync(new InetSocketAddress(netaAddress.getAddress(), relayPort), pipeline, config).get(8, TimeUnit.SECONDS);
        assertEquals(netaAddress, session.getLocalAddr());
        byte[] request = new byte[16384];
        new Random(73).nextBytes(request);
        session.sendData(ByteBuf.wrap(request)).get(8, TimeUnit.SECONDS);
        byte[] expected = new byte[32768];
        new Random(84).nextBytes(expected);
        assertArrayEquals(expected, response.get(8, TimeUnit.SECONDS));
        peer.getOutputStream().write(1);
        peer.getOutputStream().flush();
        assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
        assertEquals(0, peer.exitValue());
    }

    private static void forward(DatagramSocket relay, InetSocketAddress neta, InetSocketAddress peer, boolean dropInitial, boolean dropFinal, AtomicBoolean dropped, AtomicBoolean finalDropped, AtomicBoolean finalRetried, CompletableFuture<Integer> netaSequence, CompletableFuture<Integer> peerSequence, CompletableFuture<Void> done, NativeSequenceOffset numbers) {
        byte[] data = new byte[65535];
        try {
            while (!relay.isClosed()) {
                var packet = new DatagramPacket(data, data.length);
                relay.receive(packet);
                boolean fromNeta = neta.equals(packet.getSocketAddress());
                var bytes = ByteBuffer.wrap(data, 0, packet.getLength());
                if (packet.getLength() == 64 && bytes.getInt(0) == Integer.MIN_VALUE) {
                    (fromNeta ? netaSequence : peerSequence).complete(bytes.getInt(24));
                    if (dropInitial && fromNeta && bytes.getInt(36) == 0 && dropped.compareAndSet(false, true)) {
                        continue;
                    }
                    if (dropFinal && fromNeta && bytes.getInt(36) == -2) {
                        if (finalDropped.compareAndSet(false, true))
                            continue;
                        finalRetried.set(true);
                    }
                } else if (dropFinal && fromNeta && !finalRetried.get()) {
                    // The native peer can use data as an implicit confirmation.
                    continue;
                }
                if (numbers != null)
                    numbers.translate(bytes, fromNeta);
                packet.setSocketAddress(fromNeta ? peer : neta);
                relay.send(packet);
            }
        } catch (IOException failure) {
            if (!relay.isClosed()) {
                done.completeExceptionally(failure);
                return;
            }
        }
        done.complete(null);
    }

    /** Translates only the native sender's number space, leaving the native socket untouched. */
    private static final class NativeSequenceOffset {
        private static final int     MASK = Integer.MAX_VALUE;
        private              int     shift;
        private              boolean initialized;
        private volatile     boolean beforeWrap;
        private volatile     boolean afterWrap;

        private void translate(ByteBuffer packet, boolean fromNeta) {
            int type = packet.getInt(0);
            if (!fromNeta && type == Integer.MIN_VALUE && packet.remaining() == 64) {
                if (!this.initialized) {
                    this.shift = (MASK - 4 - packet.getInt(24)) & MASK;
                    this.initialized = true;
                }
                packet.putInt(24, (packet.getInt(24) + this.shift) & MASK);
            } else if (this.initialized && !fromNeta && type >= 0) {
                int sequence = (type + this.shift) & MASK;
                packet.putInt(0, sequence);
                this.beforeWrap |= sequence == MASK;
                this.afterWrap |= sequence == 0;
            } else if (this.initialized && fromNeta && type == 0x80020000) {
                packet.putInt(16, (packet.getInt(16) - this.shift) & MASK);
            } else if (this.initialized && fromNeta && type == 0x80030000) {
                for (int i = 16; i + 4 <= packet.limit(); i += 4) {
                    int value = packet.getInt(i);
                    packet.putInt(i, (value & Integer.MIN_VALUE) | (((value & MASK) - this.shift) & MASK));
                }
            }
        }
    }

    private static InetSocketAddress loopback(int port, boolean ipv6) {
        return new InetSocketAddress(ipv6 ? "::1" : "127.0.0.1", port);
    }
}
