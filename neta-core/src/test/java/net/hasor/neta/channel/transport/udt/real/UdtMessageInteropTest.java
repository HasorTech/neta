package net.hasor.neta.channel.transport.udt.real;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class UdtMessageInteropTest {
    private static final int LARGE_MESSAGE = 192 * 1024;

    @Test
    void netaMessageClientAndNativeListenerPreserveBoundaries() throws Exception {
        exchange(true, false);
    }

    @Test
    void nativeMessageClientAndNetaListenerPreserveBoundaries() throws Exception {
        exchange(false, false);
    }

    @Test
    void expiredNetaMessageRetriesItsDropNoticeAndLeavesConnectionUsable() throws Exception {
        expiryExchange(false);
    }

    @Test
    void nativeDropNoticeUnblocksLaterOrderedMessage() throws Exception {
        expiryExchange(true);
    }

    @Test
    void unorderedNativeMessagePassesAnEarlierGap() throws Exception {
        var manager = new NetManager(new NetConfig());
        var incoming = new LinkedBlockingQueue<Message>();
        var config = new UdtSoConfig();
        config.setMessageMode(true);
        var peer = Udt4JavaPeer.start("message-unordered", 0);
        try (var relay = new UdtMessageLossRelay(Integer.parseInt(peer.inputReader().readLine()), true)) {
            var channel = manager.connectAsync(loopback(relay.port()), pipeline(incoming), config).get(8, TimeUnit.SECONDS);
            channel.sendData(UdtMessage.of(ByteBuf.wrap(payload(23, 73)), true)).get(8, TimeUnit.SECONDS);

            Message second = incoming.poll(8, TimeUnit.SECONDS);
            assertNotNull(second);
            assertFalse(second.ordered);
            assertArrayEquals(payload(31, 84), second.body);
            assertTrue(relay.lostFragments() > 0);
            relay.stopDroppingFragments();

            Message first = incoming.poll(8, TimeUnit.SECONDS);
            assertNotNull(first);
            assertTrue(first.ordered);
            assertArrayEquals(payload(16384, 84), first.body);
            assertTrue(incoming.isEmpty());
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
        } finally {
            peer.destroyForcibly();
            manager.shutdown();
        }
    }

    private void expiryExchange(boolean expiresAtNativePeer) throws Exception {
        var manager = new NetManager(new NetConfig());
        var incoming = new LinkedBlockingQueue<Message>();
        var config = new UdtSoConfig();
        config.setMessageMode(true);
        var peer = Udt4JavaPeer.start(expiresAtNativePeer ? "message-expiry-peer" : "message-expiry-neta", 0);
        try (var relay = new UdtMessageLossRelay(Integer.parseInt(peer.inputReader().readLine()), expiresAtNativePeer)) {
            var channel = manager.connectAsync(loopback(relay.port()), pipeline(incoming), config).get(8, TimeUnit.SECONDS);
            if (!expiresAtNativePeer) {
                var expired = channel.sendData(UdtMessage.of(ByteBuf.wrap(payload(16384, 73)), true, 500));
                var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> expired.get(8, TimeUnit.SECONDS));
                assertInstanceOf(SoWriteTimeoutException.class, failure.getCause());
            }
            channel.sendData(UdtMessage.of(ByteBuf.wrap(payload(23, 73)), true)).get(8, TimeUnit.SECONDS);
            Message survivor = incoming.poll(8, TimeUnit.SECONDS);
            assertNotNull(survivor);
            assertArrayEquals(payload(31, 84), survivor.body);
            assertTrue(incoming.isEmpty());
            assertTrue(relay.lostFragments() > 0);
            assertTrue(relay.dropRequests() >= (expiresAtNativePeer ? 1 : 2));
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
        } finally {
            peer.destroyForcibly();
            manager.shutdown();
        }
    }

    @Test
    void nativeSimultaneousOpenWithMessageSockets() throws Exception {
        exchange(true, true);
    }

    private void exchange(boolean netaClient, boolean rendezvous) throws Exception {
        var manager = new NetManager(new NetConfig());
        var incoming = new LinkedBlockingQueue<Message>();
        var config = new UdtSoConfig();
        config.setMessageMode(true);
        ProtoInitializer pipeline = pipeline(incoming);

        Process peer = null;
        try {
            NetChannel channel;
            if (rendezvous) {
                int localPort;
                try (var reserved = new DatagramSocket(loopback(0))) {
                    localPort = reserved.getLocalPort();
                }
                config.setRendezvousAddress(loopback(localPort));
                peer = Udt4JavaPeer.start("message-rendezvous", "0", Integer.toString(localPort));
                channel = manager.connectAsync(loopback(Integer.parseInt(peer.inputReader().readLine())), pipeline, config).get(8, TimeUnit.SECONDS);
            } else if (netaClient) {
                peer = Udt4JavaPeer.start("message-server", 0);
                channel = manager.connectAsync(loopback(Integer.parseInt(peer.inputReader().readLine())), pipeline, config).get(8, TimeUnit.SECONDS);
            } else {
                var accepted = new CompletableFuture<NetChannel>();
                var listener = manager.bind(loopback(0), pipeline, config);
                listener.onAccept(link -> accepted.complete((NetChannel) link));
                peer = Udt4JavaPeer.start("message-client", listener.getListenPort());
                channel = accepted.get(8, TimeUnit.SECONDS);
            }
            channel.sendData(UdtMessage.of(ByteBuf.wrap(payload(LARGE_MESSAGE, 73)), true)).get(8, TimeUnit.SECONDS);
            channel.sendData(UdtMessage.of(ByteBuf.wrap(payload(23, 73)), false)).get(8, TimeUnit.SECONDS);
            Message first = incoming.poll(8, TimeUnit.SECONDS);
            Message second = incoming.poll(8, TimeUnit.SECONDS);
            assertNotNull(first);
            assertNotNull(second);
            assertNotEquals(first.ordered, second.ordered);
            assertArrayEquals(payload(first.ordered ? LARGE_MESSAGE : 31, 84), first.body);
            assertArrayEquals(payload(second.ordered ? LARGE_MESSAGE : 31, 84), second.body);
            assertTrue(incoming.isEmpty());
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
        } finally {
            if (peer != null)
                peer.destroyForcibly();
            manager.shutdown();
        }
    }

    private static ProtoInitializer pipeline(LinkedBlockingQueue<Message> incoming) {
        return build -> build.addLastDecoder("messages", new ProtoConfig(), (ProtoHandler<UdtMessage, Object>) (ctx, src, dst) -> {
            while (src.hasMore()) {
                UdtMessage message = src.takeMessage();
                try {
                    incoming.add(new Message(message.getByteBuf().asByteArray(), message.isOrdered()));
                } finally {
                    message.release();
                }
            }
            return ProtoStatus.Next;
        });
    }

    private static byte[] payload(int size, int seed) {
        byte[] result = new byte[size];
        new Random(seed).nextBytes(result);
        return result;
    }

    private static InetSocketAddress loopback(int port) {
        return new InetSocketAddress("127.0.0.1", port);
    }

    private record Message(byte[] body, boolean ordered) {
    }
}
