/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.connection;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.AbstractSoTest;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** Neta 明文 QUIC 回环，验证异常关闭和正常关闭的连接生命周期。 */
public class QuicRFCFrameTest extends AbstractSoTest {
    @Test
    public void testCloseWithErrorCode() throws Throwable {
        try (NetManager neta = new NetManager(globalConf())) {
            QuicSoConfig config = quicConfig();
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            var client = (QuicChannel) neta.connectAsync(listener.getLocalAddr(), ctx -> {
            }, config).get(5, TimeUnit.SECONDS);

            assertSame(client, client.closeWithError(0x01, "test error").get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testServerReceivesConnectionClose() throws Throwable {
        try (NetManager neta = new NetManager(globalConf())) {
            QuicSoConfig config = quicConfig();
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            var client = (QuicChannel) neta.connectAsync(listener.getLocalAddr(), ctx -> {
            }, config).get(5, TimeUnit.SECONDS);

            waitFor(() -> findServerChannel(neta, listener) != null, 3000);
            var server = findServerChannel(neta, listener);
            assertNotNull(server);

            client.closeGracefully().get(5, TimeUnit.SECONDS);
            waitFor(server::isClose, 3000);
            assertTrue(server.isClose());
            assertTrue(client.isClose());
            var failure = assertThrows(ExecutionException.class, () -> client.ping(500).get(2, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
        }
    }
}
