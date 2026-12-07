/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.connection;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import com.sun.management.UnixOperatingSystemMXBean;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class QuicProviderLifecycleTest {
    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void failedConstructionReleasesOwnedDescriptors(boolean server, boolean afterWrap) throws Exception {
        var bean = ManagementFactory.getOperatingSystemMXBean();
        assumeTrue(bean instanceof UnixOperatingSystemMXBean);
        var descriptors = (UnixOperatingSystemMXBean) bean;
        SoContextService context = WriteRetryTestHelper.createContextService();
        try {
            QuicSoConfig config = new QuicSoConfig() {
                @Override
                public SslCertConfig getSslConfig() {
                    throw new IllegalArgumentException("SSL configuration unavailable");
                }
            };
            if (!afterWrap) {
                config.setRcvPacketSize(-1);
            }
            QuicProvider provider = new QuicProvider(null);
            InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
            org.junit.jupiter.api.function.Executable create = () -> {
                if (server) {
                    provider.createServerChannel(1, context, address, config);
                } else {
                    provider.createClientChannel(1, context, address, config);
                }
            };
            var initial = assertThrows(IllegalArgumentException.class, create);
            assertEquals(afterWrap ? "SSL configuration unavailable" : "Receive packet size must be positive", initial.getMessage());
            long before = descriptors.getOpenFileDescriptorCount();
            for (int i = 0; i < 20; i++) {
                assertThrows(IllegalArgumentException.class, create);
            }
            long increase = descriptors.getOpenFileDescriptorCount() - before;
            assertTrue(increase <= 1, "file descriptor increase: " + increase);
        } finally {
            context.shutdown();
        }
    }
}
