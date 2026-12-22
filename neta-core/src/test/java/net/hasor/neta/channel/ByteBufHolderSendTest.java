package net.hasor.neta.channel;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufHolder;
import net.hasor.neta.channel.transport.quic.QuicDatagramMessage;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.sctp.SctpMessage;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
public class ByteBufHolderSendTest {
    @Test
    public void mixedBatchChargesOnlyReadablePayloadUntilRelease() throws Exception {
        NetManager manager = new NetManager();
        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> {
            }, VrtSoConfig.asServer());
            channel.setSendBackpressure(2, 10);
            WriteRetryTestHelper.onWorker(channel, () -> {
                synchronized (channel) {
                    ByteBuf first = ByteBuf.wrap(new byte[6]);
                    first.skipReadableBytes(2);
                    ByteBuf second = ByteBuf.wrap(new byte[3]);
                    ByteBuf third = ByteBuf.wrap(new byte[2]);
                    ByteBufHolder sctp = SctpMessage.of(null, first);
                    var send = channel.sendData(new Object[] { sctp, UdtMessage.of(second, true), QuicDatagramMessage.of(third), new byte[1] });
                    channel.sendData(ByteBuf.wrap(new byte[2]));
                    assertEquals(12, channel.getPendingSendBytes());
                    assertFalse(channel.isWritable());
                    var writable = channel.whenWritable();
                    assertFalse(writable.isDone());
                    SoSndData batch = channel.wContext.popData();
                    try {
                        assertSame(sctp, batch.transferTake());
                        first.skipReadableBytes(4);
                        assertEquals(12, channel.getPendingSendBytes());
                    } finally {
                        batch.completed();
                    }
                    assertTrue(send.isDone());
                    assertNull(send.getCause());
                    assertEquals(0, first.refCnt());
                    assertEquals(0, second.refCnt());
                    assertEquals(0, third.refCnt());
                    assertEquals(2, channel.getPendingSendBytes());
                    assertTrue(channel.isWritable());
                    channel.wContext.popData().completed();
                    return writable;
                }
            }).get(3, TimeUnit.SECONDS);
            assertEquals(0, channel.getPendingSendBytes());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void purgeReleasesLargeMessageAndHandlesEmptyFin() throws Exception {
        NetManager manager = new NetManager();
        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> {
            }, VrtSoConfig.asServer());
            channel.setSendBackpressure(1024);
            WriteRetryTestHelper.onWorker(channel, () -> {
                synchronized (channel) {
                    ByteBuf payload = ByteBuf.wrap(new byte[10 * 1024 * 1024]);
                    payload.retain();
                    try {
                        var send = channel.sendEncoded(new Object[] { QuicMessage.of(0, payload), QuicMessage.of(0, null, true) });
                        assertEquals(10 * 1024 * 1024, channel.getPendingSendBytes());
                        assertFalse(channel.isWritable());
                        SoCloseException failure = new SoCloseException("discard queued messages");
                        channel.wContext.purge(failure);
                        assertSame(failure, send.getCause());
                        assertEquals(1, payload.refCnt());
                        assertEquals(0, channel.getPendingSendBytes());
                        assertTrue(channel.isWritable());
                    } finally {
                        payload.release();
                    }
                }
                return null;
            });
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void closeDiscardsQueuedHolderAndFailsWritableWaiter() throws Exception {
        NetManager manager = new NetManager();
        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> {
            }, VrtSoConfig.asServer());
            channel.setSendBackpressure(4);
            ByteBuf payload = ByteBuf.wrap(new byte[4]);
            var waiter = WriteRetryTestHelper.onWorker(channel, () -> {
                synchronized (channel) {
                    channel.sendData(UdtMessage.of(payload, true));
                    assertFalse(channel.isWritable());
                    var writable = channel.whenWritable();
                    channel.closeNow();
                    return writable;
                }
            });
            channel.closeFuture.get(3, TimeUnit.SECONDS);
            assertInstanceOf(SoCloseException.class, waiter.getCause());
            assertEquals(0, channel.getPendingSendBytes());
            assertEquals(0, payload.refCnt());
        } finally {
            manager.shutdown();
        }
    }
}
