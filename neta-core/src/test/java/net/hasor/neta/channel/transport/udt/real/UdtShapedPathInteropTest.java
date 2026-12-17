package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(60)
class UdtShapedPathInteropTest {
    private static final int PAYLOAD_SIZE = 384 * 1024;

    @Test
    void nativeServerExchangesAcrossShapedPath() throws Exception {
        exchange(true, false);
    }

    @Test
    void nativeClientExchangesAcrossShapedPath() throws Exception {
        exchange(false, false);
    }

    @Test
    void nativeServerAndNetaSendSimultaneouslyAcrossHigherRttLink() throws Exception {
        exchange(true, true);
    }

    private void exchange(boolean netaClient, boolean sendFirst) throws Exception {
        int size = sendFirst ? 2 * 1024 * 1024 : PAYLOAD_SIZE;
        var manager = new NetManager(new NetConfig());
        Process peer = null;
        UdtShapedRelay relay = null;
        try {
            var received = new ByteArrayOutputStream(size);
            var response = new CompletableFuture<byte[]>();
            ProtoInitializer pipeline = ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((context, src, dst) -> {
                while (src.hasMore()) {
                    ByteBuf part = src.takeMessage();
                    try {
                        received.writeBytes(part.asByteArray());
                    } finally {
                        part.release();
                    }
                }
                if (received.size() >= size)
                    response.complete(received.toByteArray());
                return ProtoStatus.Next;
            });

            NetChannel channel;
            var config = new UdtSoConfig();
            int bytesPerSecond = sendFirst ? 256_000 : 1_000_000;
            int oneWayDelayMs = sendFirst ? 90 : 30;
            if (netaClient) {
                peer = Udt4JavaPeer.start(sendFirst ? "shaped-duplex-server" : "shaped-server", 0);
                relay = new UdtShapedRelay(Integer.parseInt(peer.inputReader().readLine()), bytesPerSecond, oneWayDelayMs);
                channel = manager.connectAsync(loopback(relay.port()), pipeline, config).get(8, TimeUnit.SECONDS);
            } else {
                var opened = new CompletableFuture<NetChannel>();
                var listener = manager.bind(loopback(0), pipeline, config);
                listener.onAccept(accepted -> opened.complete((NetChannel) accepted));
                relay = new UdtShapedRelay(listener.getListenPort(), bytesPerSecond, oneWayDelayMs);
                peer = Udt4JavaPeer.start("shaped-client", relay.port());
                channel = opened.get(8, TimeUnit.SECONDS);
            }

            byte[] sent = new byte[size];
            new Random(73).nextBytes(sent);
            try {
                channel.sendData(ByteBuf.wrap(sent)).get(25, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                throw new AssertionError("Neta send did not complete: " + relay.progress(), timeout);
            }
            byte[] expected = new byte[size];
            new Random(84).nextBytes(expected);
            assertArrayEquals(expected, response.get(25, TimeUnit.SECONDS));
            assertTrue(relay.recoveredBothDrops());
            assertTrue(relay.replayedOlderAcksInBothDirections());
            if (sendFirst) {
                verifySteadyRate("Neta", relay.uploadSteadyBytesPerSecond(), bytesPerSecond);
                verifySteadyRate("native", relay.downloadSteadyBytesPerSecond(), bytesPerSecond);
            }
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
        } finally {
            try {
                if (relay != null)
                    relay.close();
            } finally {
                if (peer != null)
                    peer.destroyForcibly();
                manager.shutdown();
            }
        }
    }

    private static void verifySteadyRate(String side, long rate, int bandwidth) {
        System.out.println(side + " unique payload steady rate " + rate + " B/s over the middle 1 MiB");
        assertTrue(rate >= bandwidth / 4L && rate <= bandwidth * 11L / 10, side + " steady rate was " + rate + " B/s");
    }

    private static InetSocketAddress loopback(int port) {
        return new InetSocketAddress("127.0.0.1", port);
    }
}
