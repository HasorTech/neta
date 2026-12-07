/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.StandardSocketOptions;
import java.nio.channels.AsynchronousServerSocketChannel;
import java.nio.channels.AsynchronousSocketChannel;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class TcpNoDelayTest {
    @Test
    void unsetPreservesTheSocketAndExplicitValuesReachTheNativeOption() throws Exception {
        TcpSoConfig config = new TcpSoConfig();
        assertNull(config.getSoNoDelay());
        try (AsynchronousSocketChannel channel = AsynchronousSocketChannel.open()) {
            // Neta不覆盖普通TCP使用者已有的默认或显式配置。
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            TcpSoConfigUtils.configSocket(config, channel);
            assertTrue(channel.getOption(StandardSocketOptions.TCP_NODELAY));
            config.setSoNoDelay(false);
            TcpSoConfigUtils.configSocket(config, channel);
            assertFalse(channel.getOption(StandardSocketOptions.TCP_NODELAY));
            config.setSoNoDelay(true);
            TcpSoConfigUtils.configSocket(config, channel);
            assertTrue(channel.getOption(StandardSocketOptions.TCP_NODELAY));
        }
    }

    @Test
    void listeningSocketDoesNotReceiveAConnectedSocketOnlyOption() throws Exception {
        // TCP_NODELAY只应用于出站和已接受连接，不传给监听socket。
        TcpSoConfig config = new TcpSoConfig();
        config.setSoNoDelay(true);
        try (AsynchronousServerSocketChannel channel = AsynchronousServerSocketChannel.open()) {
            assertDoesNotThrow(() -> TcpSoConfigUtils.configListen(config, channel));
        }
    }
}
