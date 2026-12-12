/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.SocketAddress;
import java.net.SocketOption;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udp.UdpSoConfigUtils;
import net.hasor.neta.channel.transport.udp.UdpTransport;
import net.hasor.neta.codec.ssl.SslCertConfig;

/**
 * QUIC transport provider for creating server and client channels on top of UDP DatagramChannel.
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicProvider implements AsyncChannelProvider {
    public static final String NAME = "QUIC";

    /** Create a QUIC channel configuration with the transport defaults. */
    public static QuicSoConfig newConfig() {
        return new QuicSoConfig();
    }

    /**
     * Creates a QUIC provider.
     * @param neta the owning NetManager
     */
    public QuicProvider(NetManager neta) {
    }

    /**
     * Creates a QUIC server channel backed by a new DatagramChannel.
     */
    @Override
    public AsyncServerChannel createServerChannel(long channelId, SoContext context, SocketAddress listenAddr, SoConfig soConfig) throws IOException {
        QuicSoConfig config = (QuicSoConfig) soConfig;
        return openEndpoint(socket -> {
            return new QuicAsyncServerChannel(channelId, socket, context, listenAddr, config);
        });
    }

    /**
     * Creates a QUIC client channel backed by a new DatagramChannel.
     */
    @Override
    public AsyncChannel createClientChannel(long channelId, SoContext context, SocketAddress remoteAddr, SoConfig soConfig) throws IOException {
        QuicSoConfig config = (QuicSoConfig) soConfig;
        return openEndpoint(socket -> {
            return new QuicAsyncClientChannel(channelId, socket, context, remoteAddr, config);
        });
    }

    @FunctionalInterface
    private interface EndpointFactory<T> {
        T create(DatagramChannel socket) throws IOException;
    }

    private static <T> T openEndpoint(EndpointFactory<T> factory) throws IOException {
        DatagramChannel socket = DatagramChannel.open();
        try {
            return factory.create(socket);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                socket.close();
            } catch (IOException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    /** Socket-level properties used to interpret every packet for the life of an endpoint. */
    static final class EndpointSettings {
        final QuicEarlyData earlyData;
        final SslCertConfig sslConfig;
        final int           cidLength;
        final int           maxUdpPayloadSize;

        EndpointSettings(QuicSoConfig config) {
            this.earlyData = config.getEarlyData();
            this.sslConfig = config.getSslConfig();
            this.cidLength = config.getConnectionIdLength();
            int receiveCapacity = UdpSoConfigUtils.getRcvPacketSize(config);
            if (this.sslConfig != null && receiveCapacity < 1200) {
                throw new IllegalArgumentException("QUIC UDP receive capacity must be at least 1200 bytes");
            }
            this.maxUdpPayloadSize = Math.min(receiveCapacity, 65527);
        }
    }

    static EndpointSettings configureDatagramChannel(UdpTransport transport, QuicSoConfig config) throws IOException {
        try {
            EndpointSettings settings = new EndpointSettings(config);
            DatagramChannel channel = transport.getChannel();
            if (settings.sslConfig != null) {
                // RFC 9000 §14. JDK 17 does not expose this option on every platform.
                for (SocketOption<?> option : channel.supportedOptions()) {
                    if ("IP_DONTFRAGMENT".equals(option.name()) && option.type() == Boolean.class) {
                        enableOption(channel, option);
                        break;
                    }
                }
            }
            return settings;
        } catch (IOException | RuntimeException | Error e) {
            try {
                transport.close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    private static <T> void enableOption(DatagramChannel channel, SocketOption<T> option) throws IOException {
        channel.setOption(option, option.type().cast(Boolean.TRUE));
    }

    static boolean preventsIpFragmentation(DatagramChannel channel) {
        for (SocketOption<?> option : channel.supportedOptions()) {
            if ("IP_DONTFRAGMENT".equals(option.name()) && option.type() == Boolean.class) {
                try {
                    return Boolean.TRUE.equals(channel.getOption(option));
                } catch (IOException | UnsupportedOperationException unavailable) {
                    return false;
                }
            }
        }
        return false;
    }

    /**
     * Shuts down the provider.
     * <p>The current implementation has no additional resources to release.
     */
    @Override
    public void shutdown() {
    }
}
