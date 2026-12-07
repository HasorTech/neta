/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.IOException;
import java.net.SocketOption;
import java.net.StandardSocketOptions;
import java.nio.channels.NetworkChannel;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;

/**
 * Helper utility that applies settings from {@link TcpSoConfig} to
 * {@link java.nio.channels.AsynchronousSocketChannel} and
 * {@link java.nio.channels.AsynchronousServerSocketChannel}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see TcpSoConfig
 */
final class TcpSoConfigUtils {
    private static final Logger                logger       = Logger.getLogger(TcpSoConfigUtils.class);
    private static final SocketOption<Integer> SO_SNDBUF    = StandardSocketOptions.SO_SNDBUF;
    private static final SocketOption<Integer> SO_RCVBUF    = StandardSocketOptions.SO_RCVBUF;
    private static final SocketOption<Boolean> SO_REUSEADDR = StandardSocketOptions.SO_REUSEADDR;
    private static final SocketOption<Boolean> TCP_NODELAY  = StandardSocketOptions.TCP_NODELAY;
    private static final SocketOption<Boolean> SO_KEEPALIVE = StandardSocketOptions.SO_KEEPALIVE;

    private TcpSoConfigUtils() {
    }

    private static void configRcvSnd(TcpSoConfig config, NetworkChannel channel) throws IOException {
        Integer soRcvBuf = config.getSoRcvBuf();
        Integer soSndBuf = config.getSoSndBuf();
        if (soRcvBuf != null) {
            try {
                channel.setOption(SO_RCVBUF, soRcvBuf);
            } catch (UnsupportedOperationException e) {
                logger.warn("the platform does not support SO_RCVBUF");
            }
        }

        if (soSndBuf != null) {
            try {
                channel.setOption(SO_SNDBUF, soSndBuf);
            } catch (UnsupportedOperationException e) {
                logger.warn("the platform does not support SO_SNDBUF");
            }
        }
    }

    /**
     * Apply TCP configuration to a listening channel.
     * @param config the TCP configuration
     * @param channel the network channel
     * @throws IOException if an I/O error occurs while applying the configuration
     */
    public static void configListen(TcpSoConfig config, NetworkChannel channel) throws IOException {
        configRcvSnd(config, channel);

        channel.setOption(SO_REUSEADDR, true);
    }

    /**
     * Apply TCP configuration to a connected socket channel.
     * @param config the TCP configuration
     * @param channel the network channel
     * @throws IOException if an I/O error occurs while applying the configuration
     */
    public static void configSocket(TcpSoConfig config, NetworkChannel channel) throws IOException {
        configRcvSnd(config, channel);

        if (config.getSoNoDelay() != null) {
            channel.setOption(TCP_NODELAY, config.getSoNoDelay());
        }

        if (Boolean.TRUE.equals(config.getSoKeepAlive())) {
            channel.setOption(SO_KEEPALIVE, true);
            if (config.getSoKeepIdleSec() != null) {
                setKeepAliveOption(channel, "TCP_KEEPIDLE", config.getSoKeepIdleSec());
            }
            if (config.getSoKeepIntervalSec() != null) {
                setKeepAliveOption(channel, "TCP_KEEPINTERVAL", config.getSoKeepIntervalSec());
            }
            if (config.getSoKeepCount() != null) {
                setKeepAliveOption(channel, "TCP_KEEPCOUNT", config.getSoKeepCount());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void setKeepAliveOption(NetworkChannel channel, String name, Integer value) throws IOException {
        for (SocketOption<?> option : channel.supportedOptions()) {
            if (StringUtils.equalsIgnoreCase(option.name(), name) && option.type() == Integer.class) {
                channel.setOption((SocketOption<Integer>) option, value);
                return;
            }
        }
    }
}
