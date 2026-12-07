/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds;
import net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterReader;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicLocalUdpCapacityTest {
    @Test
    void effectiveCapacityUsesBothUdpSettingsAndSnapshotsThem() {
        QuicSoConfig config = new QuicSoConfig();
        config.setRcvPacketSize(1400);
        config.setSoRcvBuf(1300);
        QuicProvider.EndpointSettings settings = new QuicProvider.EndpointSettings(config);
        config.setRcvPacketSize(65535);
        config.setSoRcvBuf(null);
        assertEquals(1300, settings.maxUdpPayloadSize);
        assertEquals(65527, new QuicProvider.EndpointSettings(config).maxUdpPayloadSize);
    }

    @Test
    void rejectsInsufficientEncryptedCapacityAtBothPublicEntrypoints() throws Exception {
        NetManager manager = new NetManager();
        try {
            QuicSoConfig server = new QuicSoConfig();
            server.setSslConfig(QuicTlsTestSupport.serverConfig());
            server.setRcvPacketSize(1199);
            IllegalArgumentException bind = assertThrows(IllegalArgumentException.class, () -> manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
            }, server));
            assertTrue(bind.getMessage().contains("1200"));
            QuicSoConfig client = new QuicSoConfig();
            client.setSslConfig(QuicTlsTestSupport.clientConfig());
            client.setSoRcvBuf(1199);
            ExecutionException connect = assertThrows(ExecutionException.class, () -> manager.connectAsync(new InetSocketAddress("127.0.0.1", 9), context -> {
            }, client).get(2, TimeUnit.SECONDS));
            assertInstanceOf(IllegalArgumentException.class, connect.getCause());
            assertTrue(connect.getCause().getMessage().contains("1200"));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void privatePlaintextListenerRetainsItsExistingBufferConfiguration() throws Exception {
        NetManager manager = new NetManager();
        try {
            QuicSoConfig config = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
            config.setRcvPacketSize(1199);
            assertNotNull(manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
            }, config));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void encryptedTransportParametersKeepTheirConstructionTimeCapacity() throws Exception {
        QuicSoConfig clientConfig = new QuicSoConfig();
        clientConfig.setRcvPacketSize(1200);
        QuicSoConfig serverConfig = new QuicSoConfig();
        serverConfig.setRcvPacketSize(1400);
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), clientConfig, null, true);
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), serverConfig, null);
        clientConfig.setRcvPacketSize(65535);
        serverConfig.setRcvPacketSize(65535);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertEquals(1200, maxUdpParameter(server.getPeerTransportParams(), false));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertEquals(1400, maxUdpParameter(client.getPeerTransportParams(), true));
    }

    private long maxUdpParameter(byte[] encoded, boolean fromServer) {
        QuicTransportParameterReader reader = new QuicTransportParameterReader(encoded, fromServer);
        while (reader.hasNext()) {
            reader.next();
            if (reader.getType() == QuicTransportParameterIds.PARAM_MAX_UDP_PAYLOAD_SIZE) {
                return reader.getIntegerValue();
            }
        }
        return 65527;
    }
}
