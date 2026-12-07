/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.udp;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class UdpSndWriteRetryTest {
    @Test
    public void retryDefaults() {
        UdpSoConfig config = new UdpSoConfig();
        assertEquals(0, config.getSndWriteRetryCount());
        assertEquals(50, config.getSndWriteRetryIntervalMs());
    }

    @Test
    public void retrySettingsPreservePacketSize() {
        UdpSoConfig config = new UdpSoConfig();
        config.setRcvPacketSize(1024);
        config.setSndWriteRetryCount(3);
        config.setSndWriteRetryIntervalMs(100);
        assertEquals(3, config.getSndWriteRetryCount());
        assertEquals(100, config.getSndWriteRetryIntervalMs());
        assertEquals(1024, config.getRcvPacketSize());
    }
}
