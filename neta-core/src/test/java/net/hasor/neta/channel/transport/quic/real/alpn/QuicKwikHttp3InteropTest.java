/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.real.alpn;
import java.net.InetSocketAddress;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikHttp3Peer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class QuicKwikHttp3InteropTest {
    @ParameterizedTest
    @CsvSource({ "v1,true", "v2,true", "v1,false", "v2,false" })
    void http3ServerReceivesEarlyHeadersAndFallsBackOnTicketReuse(String version, boolean compatible) throws Exception {
        QuicSoConfig config = new QuicSoConfig().setQuicVersion(version.equals("v1") ? QuicVersion.V1 : QuicVersion.V2);
        config.setSslConfig(QuicTlsTestSupport.serverConfig());
        config.getSslConfig().setAppProtocol(new String[] { "h3" });
        config.setStreamMode(net.hasor.neta.channel.transport.quic.QuicChannelMode.CHANNEL);
        var accepted = new java.util.concurrent.atomic.AtomicInteger();
        var requests = new java.util.concurrent.atomic.AtomicInteger();
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var settings = new java.util.concurrent.atomic.AtomicReference<>(java.util.Map.of(1L, 1L));
        config.setTicketPolicy(QuicTlsTestSupport.withEarlyDataState(() -> new byte[] { settings.get().get(1L).byteValue() }));
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (!(ctx.getChannel() instanceof QuicChannel ch)) {
                    return;
                }
                var request = new java.io.ByteArrayOutputStream();
                ch.subscribe(event -> event.isInbound() && event.isSuccess(), net.hasor.neta.channel.SubscribeMode.ASYNC, event -> {
                    if (!(event.getData() instanceof net.hasor.neta.channel.transport.quic.QuicMessage msg)) {
                        return;
                    }
                    try {
                        if (msg.streamId() != 0) {
                            return;
                        }
                        assertEquals(compatible && requests.get() == 1, msg.is0RTT());
                        if (msg.content() != null) {
                            request.writeBytes(msg.content().asByteArray());
                        }
                        if (msg.isFin()) {
                            byte[] wire = request.toByteArray();
                            assertEquals(1, wire[0]); // HEADERS
                            int length = wire[1] & 255;
                            int dataFrame = length + 2;
                            assertEquals(0, wire[dataFrame]); // DATA
                            int bodyLength = wire[dataFrame + 1] & 255;
                            assertTrue(bodyLength > 0);
                            assertEquals(dataFrame + 2 + bodyLength, wire.length);
                            requests.incrementAndGet();
                            // Static QPACK :status 200, followed by DATA echoing the header block and request body.
                            var response = new java.io.ByteArrayOutputStream();
                            response.writeBytes(new byte[] { 1, 3, 0, 0, (byte) 0xd9, 0, (byte) (1 + length + bodyLength), (byte) length });
                            response.write(wire, 2, length);
                            response.write(wire, dataFrame + 2, bodyLength);
                            ch.sendData(net.hasor.neta.channel.transport.quic.QuicMessage.of(0, ByteBuf.wrap(response.toByteArray()), true));
                        }
                    } catch (Throwable e) {
                        failure.set(e);
                    } finally {
                        msg.release();
                    }
                });
            }, config);
            KwikEndpoints.onConnection(listener, ch -> {
                long capacity = settings.get().get(1L);
                // Control stream type, SETTINGS frame, QPACK capacity.
                ch.sendData(net.hasor.neta.channel.transport.quic.QuicMessage.of(ch.allocateUniStreamId(), ByteBuf.wrap(new byte[] { 0, 4, 2, 1, (byte) capacity })));
                if (accepted.incrementAndGet() == 1 && !compatible) {
                    settings.set(java.util.Map.of(1L, 0L));
                }
            });
            var wireVersion = version.equals("v1") ? QuicConnection.QuicVersion.V1 : QuicConnection.QuicVersion.V2;
            KwikHttp3Peer.exchange(listener.getListenPort(), wireVersion, QuicTlsTestSupport.certificate()[0], compatible, true, path -> assertNull(failure.get()));
            assertEquals(3, requests.get());
            assertEquals(3, accepted.get());
        } finally {
            manager.shutdown();
        }
    }
}
