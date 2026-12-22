package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtChannel;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class Udt4InteropTest {
    @Test
    void netaConnectsToNativeListener() throws Exception {
        exchange(true, false, new UdtSoConfig(), false);
    }

    @Test
    void recoverNativeTrafficAfterLossAndReordering() throws Exception {
        exchange(true, true, new UdtSoConfig(), false);
    }

    @Test
    void nativeClientConnectsToNeta() throws Exception {
        exchange(false, false, new UdtSoConfig(), false);
    }

    @Test
    void nativeClientRetriesLostCookieChallenge() throws Exception {
        nativeHandshakeLoss(UdtLossRelay.Mode.HANDSHAKE_LOSS);
    }

    @Test
    void netaConnectsToIpv6Listener() throws Exception {
        exchange(true, false, new UdtSoConfig(), true);
    }

    @Test
    void ipv6ClientConnectsToNeta() throws Exception {
        exchange(false, false, new UdtSoConfig(), true);
    }

    @Test
    void netaRetriesLostNativeFinalHandshake() throws Exception {
        exchange(true, UdtLossRelay.Mode.FINAL_HANDSHAKE_LOSS, new UdtSoConfig(), false);
    }

    @Test
    void nativeClientRetriesLostNetaFinalHandshake() throws Exception {
        nativeHandshakeLoss(UdtLossRelay.Mode.FINAL_HANDSHAKE_LOSS);
    }

    static void exchange(boolean netaClient, boolean impair, UdtSoConfig config, boolean ipv6) throws Exception {
        UdtLossRelay.Mode impairment = null;
        if (impair) {
            impairment = netaClient ? UdtLossRelay.Mode.DATA_LOSS_AND_REORDER : UdtLossRelay.Mode.HANDSHAKE_LOSS;
        }
        exchange(netaClient, impairment, config, ipv6);
    }

    private static void nativeHandshakeLoss(UdtLossRelay.Mode impairment) throws Exception {
        // Only restart an invalid native clock sample. Each run drops the handshake again.
        for (int attempt = 1; ; attempt++) {
            try {
                exchange(false, impairment, new UdtSoConfig(), false);
                return;
            } catch (UdtLossRelay.ClockStep step) {
                if (attempt == 3) {
                    throw step;
                }
            }
        }
    }

    static void exchange(boolean netaClient, UdtLossRelay.Mode impairment, UdtSoConfig config, boolean ipv6) throws Exception {
        String host = ipv6 ? "::1" : "127.0.0.1";
        var neta = new NetManager(new NetConfig());
        var response = new CompletableFuture<byte[]>();
        var received = new ByteArrayOutputStream();
        ProtoInitializer initializer = ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((context, src, dst) -> {
            while (src.hasMore()) {
                ByteBuf buf = src.takeMessage();
                try {
                    byte[] part = new byte[buf.readableBytes()];
                    buf.readBytes(part);
                    received.writeBytes(part);
                    if (received.size() >= 32768)
                        response.complete(received.toByteArray());
                } finally {
                    buf.release();
                }
            }
            return ProtoStatus.Next;
        });
        Process peer = null;
        UdtLossRelay relay = null;
        var acceptCount = new AtomicInteger();
        try {
            NetChannel stream;
            if (netaClient) {
                peer = Udt4JavaPeer.start(ipv6 ? "server6" : "server", 0);
                int port = Integer.parseInt(peer.inputReader().readLine());
                if (impairment != null) {
                    long delay = impairment == UdtLossRelay.Mode.DATA_LOSS_AND_REORDER ? TimeUnit.MILLISECONDS.toNanos(2) : 0;
                    relay = new UdtLossRelay(port, impairment, delay);
                    port = relay.port();
                }
                stream = neta.connectAsync(new InetSocketAddress(host, port), initializer, config).get(8, TimeUnit.SECONDS);
            } else {
                var listen = neta.bind(new InetSocketAddress(host, 0), initializer, config);
                var accepted = new CompletableFuture<NetChannel>();
                listen.onAccept(channel -> {
                    acceptCount.incrementAndGet();
                    accepted.complete((NetChannel) channel);
                });
                int port = listen.getListenPort();
                if (impairment != null) {
                    relay = new UdtLossRelay(port, impairment, 0);
                    port = relay.port();
                }
                if (impairment == UdtLossRelay.Mode.HANDSHAKE_LOSS || impairment == UdtLossRelay.Mode.FINAL_HANDSHAKE_LOSS) {
                    peer = Udt4JavaPeer.start("loss-client", port);
                    relay.awaitHandshakeRetry(peer);
                } else {
                    peer = Udt4JavaPeer.start(ipv6 ? "client6" : "client", port);
                }
                stream = accepted.get(8, TimeUnit.SECONDS);
            }
            assertInstanceOf(UdtChannel.class, stream);
            if (netaClient && impairment == UdtLossRelay.Mode.FINAL_HANDSHAKE_LOSS) {
                relay.awaitHandshakeRetry(peer);
            }
            byte[] request = new byte[16384];
            new Random(73).nextBytes(request);
            stream.sendData(ByteBuf.wrap(request)).get(15, TimeUnit.SECONDS);
            byte[] expected = new byte[32768];
            new Random(84).nextBytes(expected);
            assertArrayEquals(expected, response.get(15, TimeUnit.SECONDS));
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
            if (relay != null) {
                assertTrue(relay.recovered());
                if (impairment == UdtLossRelay.Mode.DATA_LOSS_AND_REORDER) {
                    assertTrue(relay.sentBeforeRetransmit());
                    assertTrue(relay.arrivalRateAdvertised());
                }
            }
            if (!netaClient)
                assertEquals(1, acceptCount.get());
        } finally {
            if (peer != null)
                peer.destroyForcibly();
            if (relay != null)
                relay.close();
            neta.shutdown();
        }
    }
}
