package net.hasor.neta.channel.transport.udt.real;
import java.net.InetSocketAddress;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(65)
class UdtMessageBackpressureInteropTest {
    @Test
    void nativePeerResumesLargeMessagesAfterBufferedByteLimitAndLostWindowUpdate() throws Exception {
        var peer = Udt4JavaPeer.start("message-backpressure", "0");
        var manager = new NetManager(new NetConfig());
        var release = new AtomicBoolean();
        var firstQueue = new CompletableFuture<ProtoRcvQueue<UdtMessage>>();
        var received = new LinkedBlockingQueue<byte[]>();
        var input = new ProtoConfig();
        input.setRcvSlotSize(1);
        ProtoInitializer pipeline = ctx -> ctx.addLastDecoder("messages", input, (ProtoHandler<UdtMessage, Object>) (context, src, dst) -> {
            if (!release.get()) {
                firstQueue.complete(src);
                return ProtoStatus.Next;
            }
            consume(src, received);
            return ProtoStatus.Next;
        });
        try (var relay = new UdtLossRelay(Integer.parseInt(peer.inputReader().readLine()), UdtLossRelay.Mode.LOST_REOPEN, 0)) {
            var config = new UdtSoConfig();
            config.setMessageMode(true);
            var channel = manager.connectAsync(new InetSocketAddress("127.0.0.1", relay.port()), pipeline, config).get(8, TimeUnit.SECONDS);
            channel.sendData(UdtMessage.of(ByteBuf.wrap(payload(23, 73)), true)).get(8, TimeUnit.SECONDS);
            ProtoRcvQueue<UdtMessage> queue = firstQueue.get(8, TimeUnit.SECONDS);
            assertTrue(relay.awaitZeroCredit());
            assertTrue(channel.isReadBackpressured());
            assertTrue(received.isEmpty());
            synchronized (channel) {
                release.set(true);
                consume(queue, received);
            }
            assertTrue(relay.awaitReopened());
            assertTrue(relay.reopenDropped());
            for (int i = 0; i < 4; i++) {
                byte[] found = received.poll(16, TimeUnit.SECONDS);
                assertNotNull(found);
                assertArrayEquals(payload(i == 0 ? 192 * 1024 : 3 * 1024 * 1024, 84 + i), found);
            }
            assertTrue(received.isEmpty());
            peer.getOutputStream().write(1);
            peer.getOutputStream().flush();
            assertTrue(peer.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, peer.exitValue());
        } finally {
            peer.destroyForcibly();
            manager.shutdown();
        }
    }

    private static void consume(ProtoRcvQueue<UdtMessage> src, LinkedBlockingQueue<byte[]> received) {
        while (src.hasMore()) {
            UdtMessage message = src.takeMessage();
            try {
                received.add(message.getByteBuf().asByteArray());
            } finally {
                message.release();
            }
        }
    }

    private static byte[] payload(int length, int seed) {
        byte[] data = new byte[length];
        new Random(seed).nextBytes(data);
        return data;
    }
}
