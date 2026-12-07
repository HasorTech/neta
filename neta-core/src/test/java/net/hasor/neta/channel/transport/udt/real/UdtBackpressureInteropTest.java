package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class UdtBackpressureInteropTest {
    @Test
    void nativePeerResumesAfterRealUdpAdvertisesNewCredit() throws Exception {
        exercise(false);
    }

    @Test
    void nativePeerResumesWhenFirstWindowUpdateIsLost() throws Exception {
        exercise(true);
    }

    private void exercise(boolean dropFirstReopen) throws Exception {
        int responseSize = 256 * 1024;
        Process peer = Udt4JavaPeer.start("server", "0", Integer.toString(responseSize));
        var manager = new NetManager(new NetConfig());
        var released = new AtomicBoolean();
        var firstQueue = new CompletableFuture<ProtoRcvQueue<ByteBuf>>();
        var response = new CompletableFuture<byte[]>();
        var received = new ByteArrayOutputStream();
        var input = new ProtoConfig();
        input.setRcvSlotSize(1);
        ProtoInitializer pipeline = ctx -> ctx.addLastDecoder("receive", input, (ProtoHandler<ByteBuf, Object>) (context, src, dst) -> {
            if (!released.get()) {
                firstQueue.complete(src);
                return ProtoStatus.Next;
            }
            record(src, received, responseSize, response);
            return ProtoStatus.Next;
        });

        try (var relay = new UdtLossRelay(Integer.parseInt(peer.inputReader().readLine()), dropFirstReopen ? UdtLossRelay.Mode.LOST_REOPEN : UdtLossRelay.Mode.OBSERVE, 0)) {
            var channel = manager.connectAsync(new InetSocketAddress("127.0.0.1", relay.port()), pipeline, new UdtSoConfig()).get(8, TimeUnit.SECONDS);
            byte[] request = new byte[16384];
            new Random(73).nextBytes(request);
            channel.sendData(ByteBuf.wrap(request)).get(8, TimeUnit.SECONDS);
            ProtoRcvQueue<ByteBuf> queue = firstQueue.get(8, TimeUnit.SECONDS);
            assertTrue(relay.awaitZeroCredit(), "native peer did not see zero credit");
            assertTrue(channel.isReadBackpressured());
            assertFalse(response.isDone());
            synchronized (channel) {
                released.set(true);
                record(queue, received, responseSize, response);
            }
            assertTrue(relay.awaitReopened(), "native peer did not see reopened credit");
            assertEquals(dropFirstReopen, relay.reopenDropped());
            byte[] expected = new byte[responseSize];
            new Random(84).nextBytes(expected);
            assertArrayEquals(expected, response.get(8, TimeUnit.SECONDS));
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
        } finally {
            peer.destroyForcibly();
            manager.shutdown();
        }
    }

    private static void record(ProtoRcvQueue<ByteBuf> src, ByteArrayOutputStream received, int size, CompletableFuture<byte[]> result) {
        while (src.hasMore()) {
            ByteBuf buf = src.takeMessage();
            try {
                received.writeBytes(buf.asByteArray());
            } finally {
                buf.release();
            }
        }
        if (received.size() >= size)
            result.complete(received.toByteArray());
    }
}
