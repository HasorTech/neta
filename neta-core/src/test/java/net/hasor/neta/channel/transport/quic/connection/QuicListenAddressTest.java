/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.connection;
import java.io.IOException;
import java.net.BindException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicListenAddressTest {
    @Test
    public void listenerRequiresExplicitTicketPolicy() throws Exception {
        var manager = new NetManager();
        try {
            var config = new QuicSoConfig();
            assertNull(config.getTicketPolicy());
            assertThrows(NullPointerException.class, () -> config.setTicketPolicy(null));
            IOException failure = assertThrows(IOException.class, () -> manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config));
            assertTrue(failure.getMessage().contains("ticketPolicy"));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void plaintextReportsActualEphemeralPort() throws Exception {
        check(false);
    }

    @Test
    public void encryptedReportsActualEphemeralPort() throws Exception {
        check(true);
    }

    @ParameterizedTest
    @DisabledIfSystemProperty(named = "neta.test.udp.native", matches = "true")
    @CsvSource({ "V1,0.0.0.0", "V2,0.0.0.0", "V1,::", "V2,::" })
    void encryptedListenerRejectsWildcardWithoutNativePacketInfo(String version, String host) throws Exception {
        var settings = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT).setQuicVersion("V1".equals(version) ? QuicVersion.V1 : QuicVersion.V2);
        settings.setSslConfig(QuicTlsTestSupport.serverConfig());
        var manager = new NetManager();
        try {
            var failure = assertThrows(IOException.class, () -> manager.bind(new InetSocketAddress(host, 0), ctx -> {
            }, settings));
            assertTrue(failure.getMessage().contains("explicit local IP address"), failure::toString);
        } finally {
            manager.shutdown();
        }
    }

    private void check(boolean encrypted) throws Exception {
        NetManager manager = new NetManager();
        try {
            QuicSoConfig config = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
            if (encrypted) {
                config.setSslConfig(new SslCertConfig());
            }
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
            }, config);
            assertTrue(listener.getListenPort() > 0, "bound port must not remain zero");
            InetSocketAddress address = (InetSocketAddress) listener.getLocalAddr();
            assertEquals(listener.getListenPort(), address.getPort());
            try (DatagramSocket competitor = new DatagramSocket(null)) {
                competitor.setReuseAddress(false);
                assertThrows(BindException.class, () -> competitor.bind(address));
            }
        } finally {
            manager.shutdown();
        }
    }
}
