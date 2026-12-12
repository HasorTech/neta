/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.ssl.*;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIf("openSslUnavailable")
class OpenSslFallbackTest {
    static boolean openSslUnavailable() {
        return NativeLibraryResources.openSsl().versionString() == null;
    }

    @ParameterizedTest
    @ValueSource(strings = { SslProtocol.TLS_v1_2, SslProtocol.TLS_v1_3, SslProtocol.DTLS_v1_2 })
    void autoNegotiatesThroughJsseWhenOpenSslIsUnavailable(String protocol) throws Exception {
        boolean datagram = StringUtils.equals(SslProtocol.DTLS_v1_2, protocol);
        var transport = datagram ? UdpProvider.newConfig() : TcpProvider.newConfig();
        if (transport instanceof UdpSoConfig udp) {
            udp.setRcvPacketSize(2048);
        }
        ProtoInitializer initializer = ctx -> ctx.addLast("ssl", new SslDuplex(SoSslUtils.sslConfig(protocol)));
        var client = new CompletableFuture<SslContext>();
        var server = new CompletableFuture<SslContext>();
        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getData() instanceof SslHandshakeEvent, SubscribeMode.SYNC, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                if (event.isComplete()) {
                    (event.context().isClient() ? client : server).complete(event.context());
                }
            });

            var listener = neta.bind(OpenSslPipelineTest.listenAddress(datagram), initializer, transport);
            neta.connectSync(listener.getLocalAddr(), initializer, transport);
            var clientContext = assertInstanceOf(JdkSslContext.class, client.get(5, TimeUnit.SECONDS));
            assertEquals(protocol, clientContext.getProtocol());
            assertEquals(protocol, assertInstanceOf(JdkSslContext.class, server.get(5, TimeUnit.SECONDS)).getProtocol());
            assertThrows(UnsupportedOperationException.class, clientContext::updateKeys);
            assertTrue(clientContext.isReady());
        }
    }
}
