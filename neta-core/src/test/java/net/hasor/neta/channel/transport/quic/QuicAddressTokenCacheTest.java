/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicAddressTokenCacheTest {
    private final AtomicLong            clock  = new AtomicLong();
    private final QuicAddressTokenCache cache  = new QuicAddressTokenCache(clock::get);
    private final SslCertConfig         config = new SslCertConfig();
    private final InetSocketAddress     server = new InetSocketAddress("127.0.0.1", 443);
    private final int                   v1     = QuicVersion.V1.getVersion();

    @Test
    void scopesTokenAndDoesNotRestoreItOnFrameRetransmission() {
        byte[] frame = { 7, 1, 42, 0 };
        cache.remember(config, "example.test", server, v1, frame, 2, 1);
        frame[2] = 0;
        assertEquals(0, cache.take(new SslCertConfig(), "example.test", server, v1).length);
        assertEquals(0, cache.take(config, "changed.test", server, v1).length);
        assertEquals(0, cache.take(config, "example.test", new InetSocketAddress("127.0.0.1", 444), v1).length);
        assertEquals(0, cache.take(config, "example.test", server, QuicVersion.V2.getVersion()).length);
        assertArrayEquals(new byte[] { 42 }, cache.take(config, "example.test", server, v1));
        frame[2] = 42;
        cache.remember(config, "example.test", server, v1, frame, 2, 1);
        assertEquals(0, cache.take(config, "example.test", server, v1).length);
    }

    @Test
    void boundsTokenLengthLifetimeAndEntryCount() {
        cache.remember(config, null, server, v1, new byte[513], 0, 513);
        assertEquals(0, cache.take(config, null, server, v1).length);
        for (int i = 0; i <= 256; i++) {
            cache.remember(config, null, new InetSocketAddress("127.0.0.1", 443 + i), v1, new byte[] { 11 }, 0, 1);
        }
        assertEquals(0, cache.take(config, null, server, v1).length);
        assertArrayEquals(new byte[] { 11 }, cache.take(config, null, new InetSocketAddress("127.0.0.1", 699), v1));
        clock.addAndGet(TimeUnit.MINUTES.toNanos(10));
        assertEquals(0, cache.take(config, null, new InetSocketAddress("127.0.0.1", 444), v1).length);
    }
}
