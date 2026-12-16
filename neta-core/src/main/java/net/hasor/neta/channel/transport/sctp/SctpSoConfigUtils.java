/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.io.IOException;
import com.sun.nio.sctp.SctpChannel;
import com.sun.nio.sctp.SctpServerChannel;
import com.sun.nio.sctp.SctpSocketOption;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import static com.sun.nio.sctp.SctpStandardSocketOptions.SO_RCVBUF;
import static com.sun.nio.sctp.SctpStandardSocketOptions.SO_SNDBUF;

/**
 * Helper utilities for SCTP configuration.
 * <p>Responsible for detecting the SCTP socket options supported by the current platform and for
 * applying the usable settings from {@link SctpSoConfig} to the underlying channels.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SctpSoConfig
 */
final class SctpSoConfigUtils {
    private static final Logger logger = Logger.getLogger(SctpSoConfigUtils.class);

    private SctpSoConfigUtils() {
    }

    private static <T> void setOption(SctpServerChannel channel, SctpSocketOption<T> option, T value) throws IOException {
        if (value == null) {
            return;
        }
        try {
            channel.setOption(option, value);
        } catch (UnsupportedOperationException e) {
            logger.warn("the platform does not support " + option.name());
        }
    }

    private static <T> void setOption(SctpChannel channel, SctpSocketOption<T> option, T value) throws IOException {
        if (value == null) {
            return;
        }
        try {
            channel.setOption(option, value);
        } catch (UnsupportedOperationException e) {
            logger.warn("the platform does not support " + option.name());
        }
    }

    // Keep-alive options are provider-specific. Look them up on the socket being configured.
    private static <T> void setOptional(SctpChannel channel, String name, T value) throws IOException {
        if (value == null) {
            return;
        }

        for (SctpSocketOption<?> option : channel.supportedOptions()) {
            if (StringUtils.equalsIgnoreCase(name, option.name()) && option.type().isInstance(value)) {
                @SuppressWarnings("unchecked") SctpSocketOption<T> supported = (SctpSocketOption<T>) option;
                setOption(channel, supported, value);
                return;
            }
        }
    }

    /**
     * Apply SCTP-related configuration to a listening channel.
     * <p>The listen phase applies the common send and receive buffer settings.
     * @param config the SCTP configuration
     * @param channel the SCTP server channel
     * @throws IOException if an I/O error occurs while applying the configuration
     */
    public static void configListen(SctpSoConfig config, SctpServerChannel channel) throws IOException {
        setOption(channel, SO_RCVBUF, config.getSoRcvBuf());
        setOption(channel, SO_SNDBUF, config.getSoSndBuf());
    }

    /**
     * Apply configuration to a connected or accepted SCTP socket.
     * @param config the SCTP configuration
     * @param channel the SCTP channel
     * @throws IOException if an I/O error occurs while applying the configuration
     */
    public static void configSocket(SctpSoConfig config, SctpChannel channel) throws IOException {
        setOption(channel, SO_RCVBUF, config.getSoRcvBuf());
        setOption(channel, SO_SNDBUF, config.getSoSndBuf());

        Boolean keepAlive = config.getSoKeepAlive();
        setOptional(channel, "SO_KEEPALIVE", keepAlive);
        if (Boolean.TRUE.equals(keepAlive)) {
            setOptional(channel, "TCP_KEEPIDLE", config.getSoKeepIdleSec());
            setOptional(channel, "TCP_KEEPINTERVAL", config.getSoKeepIntervalSec());
            setOptional(channel, "TCP_KEEPCOUNT", config.getSoKeepCount());
        }
    }

    /**
     * Cap the receive swap buffer at the socket receive buffer size when configured.
     * @param config the SCTP configuration
     * @return the receive buffer size for a single packet
     */
    public static int getRcvPacketSize(SctpSoConfig config) {
        Integer socketSize = config.getSoRcvBuf();
        int swapSize = config.getSwapRcvBuf();
        return socketSize == null ? swapSize : Math.min(socketSize, swapSize);
    }

    /**
     * Return the initial size of the send swap buffer.
     * @param config the SCTP configuration
     * @return the send swap buffer size
     */
    public static int getSndPacketSize(SctpSoConfig config) {
        return Math.max(1, config.getSwapSndBuf());
    }
}
