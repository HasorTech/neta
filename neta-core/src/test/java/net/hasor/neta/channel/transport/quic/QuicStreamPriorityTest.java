/*
 * Copyright 2008-2009 the original author or authors.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicStreamPriorityTest {
    @Test
    void selectsHighPriorityThenRotatesEqualStreamsAndSkipsBlockedHighStream() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig config = new QuicSoConfig().setTpInitialFrameMaxData(0).setTpInitialMaxStreamDataBidiRemote(0);
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = new byte[8];
            response.payload = new byte[0];
            handshake.processClientInitialResponse(response);
            QuicChannelAsync transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, ignored -> {
            }, null, handshake);
            QuicChannel connection = new QuicChannel(transport);
            context.initChannel(connection, true);
            try {
                QuicStreamChannel low = transport.newStreamChannel(0).get(3, TimeUnit.SECONDS);
                QuicStreamChannel high = transport.newStreamChannel(4).get(3, TimeUnit.SECONDS);
                assertEquals(3, low.getPriority());
                assertThrows(IllegalArgumentException.class, () -> high.setPriority(-1));
                assertThrows(IllegalArgumentException.class, () -> high.setPriority(8));
                transport.dispatchReceivedFrames(1, QuicFlowControl.buildMaxDataFrame(1000));
                transport.dispatchReceivedFrames(2, QuicFlowControl.buildMaxStreamDataFrame(0, 100));
                transport.dispatchReceivedFrames(3, QuicFlowControl.buildMaxStreamDataFrame(4, 100));
                transport.registerStreamWriter(0, 7);
                transport.registerStreamWriter(4, 0);
                assertFalse(transport.streamHasPriorityTurn(0));
                assertTrue(transport.streamHasPriorityTurn(4));
                high.setPriority(7);
                assertTrue(transport.streamHasPriorityTurn(0));
                assertEquals(1, transport.sendStreamBytes(low, 0, new byte[1], 0, 1, false));
                assertTrue(transport.streamHasPriorityTurn(4));
                high.setPriority(0);
                assertEquals(100, transport.sendStreamBytes(high, 4, new byte[100], 0, 100, false));
                assertTrue(transport.streamHasPriorityTurn(0));
                transport.unregisterStreamWriter(4);
                assertTrue(transport.streamHasPriorityTurn(0));
                transport.registerDatagramPriority(0);
                assertFalse(transport.streamHasPriorityTurn(0), "higher-priority DATAGRAM should get the next send turn");
                assertTrue(transport.datagramHasPriorityTurn(0));
                transport.clearDatagramPriority();
                assertTrue(transport.streamHasPriorityTurn(0));
                transport.registerStreamWriter(4, 0);
                transport.dispatchReceivedFrames(4, QuicFlowControl.buildMaxStreamDataFrame(4, 101));
                assertFalse(transport.datagramHasPriorityTurn(3));
                assertEquals(1, transport.sendStreamBytes(high, 4, new byte[1], 0, 1, false));
                assertTrue(transport.datagramHasPriorityTurn(3), "flow-blocked stream should not block DATAGRAM");
            } finally {
                connection.closeNow();
            }
        } finally {
            context.shutdown();
        }
    }
}
