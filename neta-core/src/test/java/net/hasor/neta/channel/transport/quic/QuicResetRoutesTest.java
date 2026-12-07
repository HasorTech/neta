/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicResetRoutesTest {
    @Test
    void repeatedRouteRemovalPreservesAnotherLiveOwner() {
        QuicResetRoutes<Object> routes = new QuicResetRoutes<>();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 4433);
        byte[] token = new byte[16];
        Arrays.fill(token, (byte) 7);
        byte[] datagram = new byte[21];
        System.arraycopy(token, 0, datagram, datagram.length - token.length, token.length);
        Object first = new Object();
        Object second = new Object();
        routes.register(address, token, first);
        routes.register(address, token, second);
        assertNull(routes.lookup(address, datagram));
        routes.remove(address, token, first);
        assertSame(second, routes.lookup(address, datagram));
        routes.remove(address, token, first);
        assertSame(second, routes.lookup(address, datagram));
        routes.remove(address, token, second);
        assertNull(routes.lookup(address, datagram));
        assertDoesNotThrow(() -> routes.remove(address, token, second));
        routes.close();
        assertDoesNotThrow(() -> routes.remove(address, token, second));
    }
}
