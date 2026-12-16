package net.hasor.neta.channel.transport.udt;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UdtHandshakeTest {
    @Test
    void rejectInvalidNegotiationBeforeAllocatingSession() {
        var packet = new UdtHandshake(0, 17, Integer.MAX_VALUE, 1400, 128, UdtHandshake.REQUEST, 0).encode(42, java.net.InetAddress.getLoopbackAddress());
        assertEquals(Integer.MAX_VALUE, UdtHandshake.decode(packet).initialSequence());
        assertEquals(64, packet.remaining());
        assertNull(UdtHandshake.decode(packet.duplicate().limit(44)));
        assertNull(UdtHandshake.decode(packet.duplicate().putInt(16, 5)));
        packet.putInt(16, 4).putInt(28, 44);
        assertNull(UdtHandshake.decode(packet));
        packet.putInt(28, 1400).putInt(32, 0);
        assertNull(UdtHandshake.decode(packet));
    }

    @Test
    void nativeListenerValidatesCookieBeforeAcceptingAndBindsItToSourcePort() throws Exception {
        var neta = new NetManager(new NetConfig());
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        try (var client = new DatagramSocket(loopback); var otherPort = new DatagramSocket(loopback)) {
            var listener = neta.bind(loopback, ProtoHelper.standard().build(), new UdtSoConfig());
            var accepted = new CompletableFuture<Void>();
            listener.onAccept(channel -> accepted.complete(null));
            client.setSoTimeout(2000);
            otherPort.setSoTimeout(300);

            var initial = new UdtHandshake(0, 27, 123, 1400, 128, UdtHandshake.REQUEST, 0);
            send(client, listener.getLocalAddr(), initial);
            var reply = new DatagramPacket(new byte[64], 64);
            client.receive(reply);
            var challenge = UdtHandshake.decode(ByteBuffer.wrap(reply.getData(), 0, reply.getLength()));
            assertNotNull(challenge);
            assertEquals(UdtHandshake.REQUEST, challenge.type());
            assertFalse(accepted.isDone());

            var conclusion = new UdtHandshake(0, 27, 123, 1400, 128, UdtHandshake.RESPONSE, challenge.cookie());
            send(otherPort, listener.getLocalAddr(), conclusion);
            assertThrows(SocketTimeoutException.class, () -> otherPort.receive(new DatagramPacket(new byte[64], 64)));
            assertFalse(accepted.isDone());

            var tampered = new UdtHandshake(0, 27, 124, 1400, 128, UdtHandshake.RESPONSE, challenge.cookie());
            send(client, listener.getLocalAddr(), tampered);
            send(client, listener.getLocalAddr(), conclusion);
            client.receive(reply);
            var response = UdtHandshake.decode(ByteBuffer.wrap(reply.getData(), 0, reply.getLength()));
            assertNotNull(response);
            assertEquals(UdtHandshake.RESPONSE, response.type());
            assertEquals(123, response.initialSequence());
            accepted.get(2, TimeUnit.SECONDS);
        } finally {
            neta.shutdown();
        }
    }

    @Test
    void regularListenerDoesNotAcceptRendezvous() throws Exception {
        var manager = new NetManager(new NetConfig());
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        try (var socket = new DatagramSocket(loopback)) {
            var listener = manager.bind(loopback, ProtoHelper.standard().build(), new UdtSoConfig());
            var accepted = new CompletableFuture<Void>();
            listener.onAccept(channel -> accepted.complete(null));
            socket.setSoTimeout(300);
            send(socket, listener.getLocalAddr(), new UdtHandshake(0, 27, 123, 1400, 128, UdtHandshake.RENDEZVOUS, 0));
            send(socket, listener.getLocalAddr(), new UdtHandshake(0, 27, 123, 1400, 128, UdtHandshake.CONFIRMATION, 0));
            assertThrows(SocketTimeoutException.class, () -> socket.receive(new DatagramPacket(new byte[64], 64)));
            assertFalse(accepted.isDone());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void rendezvousIgnoresConfirmationBeforePeerAndDifferentPeerIdentity() {
        var rendezvous = new UdtRendezvousHandshake(17, 100, 1400, 128);
        assertNull(rendezvous.receive(new UdtHandshake(17, 27, 200, 1400, 128, UdtHandshake.CONFIRMATION, 0), false));
        assertNull(rendezvous.peer());
        var response = rendezvous.receive(new UdtHandshake(0, 27, 200, 1400, 128, UdtHandshake.RENDEZVOUS, 0), false);
        assertEquals(27, response.destination());
        assertEquals(100, response.initialSequence());
        assertEquals(UdtHandshake.RESPONSE, response.type());
        assertNull(rendezvous.receive(new UdtHandshake(17, 99, 200, 1400, 128, UdtHandshake.RESPONSE, 0), false));
        assertFalse(rendezvous.isComplete());
        assertNull(rendezvous.receive(new UdtHandshake(17, 27, 200, 1400, 128, UdtHandshake.CONFIRMATION, 0), false));
        assertTrue(rendezvous.isComplete());
    }

    @Test
    void rendezvousRetriesUntilTheOtherEndpointBinds() throws Exception {
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        var left = UdtProvider.newConfig();
        var right = UdtProvider.newConfig();
        try (var a = new DatagramSocket(loopback); var b = new DatagramSocket(loopback)) {
            left.setRendezvousAddress((InetSocketAddress) a.getLocalSocketAddress());
            right.setRendezvousAddress((InetSocketAddress) b.getLocalSocketAddress());
        }

        try (var manager = new NetManager()) {
            var pipeline = ProtoHelper.standard().build();
            var first = manager.connectAsync(right.getRendezvousAddress(), pipeline, left);
            // Leave the peer port unbound for the initial request and its first retry.
            assertThrows(TimeoutException.class, () -> first.get(400, TimeUnit.MILLISECONDS));

            var second = manager.connectAsync(left.getRendezvousAddress(), pipeline, right);
            NetChannel a = first.get(5, TimeUnit.SECONDS);
            NetChannel b = second.get(5, TimeUnit.SECONDS);
            assertEquals(b.getLocalAddr(), a.getRemoteAddr());
            assertEquals(a.getLocalAddr(), b.getRemoteAddr());
        }
    }

    @Test
    void rendezvousRequiresPacketsFromTheConfiguredUdpPeer() throws Exception {
        var manager = new NetManager(new NetConfig());
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        try (var correct = new DatagramSocket(loopback); var wrong = new DatagramSocket(loopback)) {
            int localPort;
            try (var reservation = new DatagramSocket(loopback)) {
                localPort = reservation.getLocalPort();
            }
            var address = new InetSocketAddress(loopback.getAddress(), localPort);
            var config = new UdtSoConfig();
            config.setRendezvousAddress(address);
            correct.setSoTimeout(2000);
            var opening = manager.connectAsync(correct.getLocalSocketAddress(), ProtoHelper.standard().build(), config);
            var packet = new DatagramPacket(new byte[64], 64);
            correct.receive(packet);
            var initial = UdtHandshake.decode(ByteBuffer.wrap(packet.getData(), 0, packet.getLength()));
            assertNotNull(initial);
            assertEquals(UdtHandshake.RENDEZVOUS, initial.type());

            var peerResponse = new UdtHandshake(initial.socketId(), 27, 200, 1400, 128, UdtHandshake.RESPONSE, 0);
            send(wrong, address, peerResponse);
            correct.receive(packet);
            var retry = UdtHandshake.decode(ByteBuffer.wrap(packet.getData(), 0, packet.getLength()));
            assertNotNull(retry);
            assertEquals(UdtHandshake.RENDEZVOUS, retry.type());
            assertFalse(opening.isDone());

            send(correct, address, peerResponse);
            correct.receive(packet);
            var confirmation = UdtHandshake.decode(ByteBuffer.wrap(packet.getData(), 0, packet.getLength()));
            assertNotNull(confirmation);
            assertEquals(UdtHandshake.CONFIRMATION, confirmation.type());
            NetChannel channel = opening.get(2, TimeUnit.SECONDS);
            assertEquals(correct.getLocalSocketAddress(), channel.getRemoteAddr());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void oversizedNativeDataDoesNotConsumeAPacketNumber() throws Exception {
        var manager = new NetManager(new NetConfig());
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        try (var peer = new DatagramSocket(loopback)) {
            peer.setSoTimeout(2000);
            var listener = manager.bind(loopback, ProtoHelper.standard().build(), new UdtSoConfig());
            var accepted = new CompletableFuture<NetChannel>();
            listener.onAccept(channel -> accepted.complete((NetChannel) channel));
            send(peer, listener.getLocalAddr(), new UdtHandshake(0, 27, 123, 1400, 128, UdtHandshake.REQUEST, 0));
            var packet = new DatagramPacket(new byte[64], 64);
            peer.receive(packet);
            var challenge = UdtHandshake.decode(ByteBuffer.wrap(packet.getData(), 0, packet.getLength()));
            assertNotNull(challenge);
            send(peer, listener.getLocalAddr(), new UdtHandshake(0, 27, 123, 1400, 128, UdtHandshake.RESPONSE, challenge.cookie()));
            peer.receive(packet);
            var response = UdtHandshake.decode(ByteBuffer.wrap(packet.getData(), 0, packet.getLength()));
            assertNotNull(response);

            var large = ByteBuffer.allocate(16 + 1357).putInt(123).putInt(0).putInt(0).putInt(response.socketId()).array();
            peer.send(new DatagramPacket(large, large.length, listener.getLocalAddr()));
            var valid = ByteBuffer.allocate(17).putInt(123).putInt(0).putInt(0).putInt(response.socketId()).put((byte) 42).array();
            peer.send(new DatagramPacket(valid, valid.length, listener.getLocalAddr()));
            NetChannel channel = accepted.get(2, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (channel.getRcvBytes() == 0 && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertEquals(1, channel.getRcvBytes());
        } finally {
            manager.shutdown();
        }
    }

    private static void send(DatagramSocket socket, java.net.SocketAddress destination, UdtHandshake handshake) throws Exception {
        ByteBuffer bytes = handshake.encode(0, socket.getLocalAddress());
        socket.send(new DatagramPacket(bytes.array(), bytes.remaining(), destination));
    }

    @Test
    void silentPeerCannotCompleteConnection() throws Exception {
        var neta = new NetManager(new NetConfig());
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var config = new UdtSoConfig();
            config.setConnectTimeoutMs(300);
            var future = neta.connectAsync(socket.getLocalSocketAddress(), ProtoHelper.standard().build(), config);
            assertThrows(ExecutionException.class, () -> future.get(4, TimeUnit.SECONDS));
        } finally {
            neta.shutdown();
        }
    }
}
