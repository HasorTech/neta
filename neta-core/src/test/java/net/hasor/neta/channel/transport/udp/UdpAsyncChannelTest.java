/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.udp;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UdpAsyncChannelTest {
    @Test
    public void closingLogicalPeerPreservesSharedSocketAndOtherPeers() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel socket = DatagramChannel.open()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            UdpAsyncChannel first = new UdpAsyncChannel(1L, socket, context, new InetSocketAddress("127.0.0.1", 12345), new UdpSoConfig());
            UdpAsyncChannel second = new UdpAsyncChannel(2L, socket, context, new InetSocketAddress("127.0.0.1", 12346), new UdpSoConfig());
            first.close();

            assertFalse(first.isOpen());
            assertTrue(second.isOpen());
            assertTrue(socket.isOpen());
            first.close();

            assertTrue(second.isOpen());
            assertTrue(socket.isOpen());
        } finally {
            context.shutdown();
        }
    }
}
