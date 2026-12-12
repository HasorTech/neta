/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.generic.InvalidIntegerEncodingException;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.tls.QuicTransportParametersExtension;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikTransportParametersInteropTest {
    private enum Scenario {
        RECEIVE_BUFFER,
        IDLE_LIMIT,
        OPAQUE
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    void unknownTransportParameterValuesRemainOpaque(boolean netaServer, QuicVersion version) throws Exception {
        var config = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        verifyPeerParameters(netaServer, version, config, Scenario.OPAQUE, parameters -> assertTrue(parameters.getInitialMaxData() > 0));
    }

    private static final class OpaqueOffer {
        private final CompletableFuture<byte[]> encoded = new CompletableFuture<>();

        tech.kwik.agent15.extension.Extension encode(QuicTransportParametersExtension transport) {
            var ordinary = transport.getBytes();
            var source = ByteBuffer.wrap(ordinary);
            source.position(4);
            var reversed = new ArrayDeque<byte[]>();
            boolean widened = false;
            try {
                while (source.hasRemaining()) {
                    int start = source.position();
                    long id = VariableLengthInteger.parseLong(source);
                    int size = Math.toIntExact(VariableLengthInteger.parseLong(source));
                    if (id == 4) {
                        long limit = VariableLengthInteger.parseLong(source);
                        reversed.addFirst(ByteBuffer.allocate(14).putShort((short) 0x4004).putInt(0x80000008).putLong(0xc000000000000000L | limit).array());
                        widened = true;
                    } else {
                        source.position(source.position() + size);
                        reversed.addFirst(Arrays.copyOfRange(ordinary, start, source.position()));
                    }
                }
            } catch (InvalidIntegerEncodingException invalid) {
                throw new IllegalArgumentException(invalid);
            }
            if (!widened)
                throw new IllegalArgumentException("Kwik omitted initial_max_data");
            // 27 (empty), 58 (ff00), 2^32+4 (empty), and 2^62-1 (ff).
            var payload = new ByteArrayOutputStream();
            payload.writeBytes(HexFormat.of().parseHex("1b003a02ff00c00000010000000400ffffffffffffffff01ff"));
            reversed.forEach(payload::writeBytes);
            var extension = KwikTransportPeer.wireExtension(transport.getType(), payload.toByteArray());
            encoded.complete(extension.getBytes());
            return extension;
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,V1,1200,0,1200", "true,V1,1200,0,1200", "false,V2,1200,0,1200", "true,V2,1200,0,1200", "false,V1,1400,1300,1300", "true,V1,1400,1300,1300", "false,V2,1400,1300,1300", "true,V2,1400,1300,1300", "false,V1,65535,0,65527", "true,V1,65535,0,65527", "false,V2,65535,0,65527", "true,V2,65535,0,65527" })
    void advertisesActualReceiveBufferCapacity(boolean netaServer, QuicVersion version, int packetSize, int socketSize, int expected) throws Exception {
        var config = KwikEndpoints.config(version, netaServer);
        config.setRcvPacketSize(packetSize);
        if (socketSize != 0) {
            config.setSoRcvBuf(socketSize);
        }
        verifyPeerParameters(netaServer, version, config, Scenario.RECEIVE_BUFFER, parameters -> assertEquals(expected, parameters.getMaxUdpPayloadSize()));
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    void maximumIdleTimeoutSurvivesHandshake(boolean netaServer, QuicVersion version) throws Exception {
        long maximum = (1L << 62) - 1;
        var config = KwikEndpoints.config(version, netaServer).setTpMaxIdleTimeout(maximum).setStreamMode(QuicChannelMode.STREAM);
        verifyPeerParameters(netaServer, version, config, Scenario.IDLE_LIMIT, parameters -> assertEquals(maximum, parameters.getMaxIdleTimeout()));
    }

    private void verifyPeerParameters(boolean netaServer, QuicVersion version, QuicSoConfig config, Scenario scenario, Consumer<TransportParameters> verify) throws Exception {
        boolean exchange = scenario != Scenario.RECEIVE_BUFFER;
        var opaque = new OpaqueOffer();
        var echo = new CompletableFuture<String>();
        ProtoInitializer initializer = context -> {
            if (exchange && context.getChannel() instanceof QuicStreamChannel stream) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder(new LineBasedFrameHandler());
                context.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (netaServer) {
                        stream.sendData(event.getData() + "\n");
                    } else {
                        echo.complete((String) event.getData());
                    }
                });
            }
        };
        var connected = new CompletableFuture<QuicChannel>();
        boolean observeKwik = scenario == Scenario.OPAQUE;
        var sender = netaServer == observeKwik ? Role.Client : Role.Server;
        var trace = new TransportParameterTrace(version, sender, observeKwik);
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, config);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    if (!exchange) {
                        config.setRcvPacketSize(65535);
                        config.setSoRcvBuf(null);
                    }
                    var builder = KwikEndpoints.client(listener.getListenPort(), version).logger(trace);
                    client = builder.build();
                    if (scenario == Scenario.OPAQUE) {
                        KwikTransportPeer.configureClientHelloExtensions(client, extensions -> extensions.replaceAll(extension -> extension instanceof QuicTransportParametersExtension transport ? opaque.encode(transport) : extension));
                    } else if (scenario == Scenario.IDLE_LIMIT) {
                        KwikTransportPeer.configureClientTransportParameters(client, version, parameters -> parameters.setMaxIdleTimeout(0));
                    }
                    client.connect();
                    channel = connected.get(8, TimeUnit.SECONDS);
                } else {
                    server = switch (scenario) {
                        case OPAQUE -> KwikTransportPeer.openWithTransportEncoding(socket, version, opaque::encode, trace);
                        case IDLE_LIMIT -> KwikTransportPeer.open(socket, version, parameters -> parameters.setMaxIdleTimeout(0), trace);
                        case RECEIVE_BUFFER -> KwikEndpoints.server(socket, version, trace);
                    };
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                        @Override
                        public void acceptPeerInitiatedStream(QuicStream stream) {
                            try {
                                byte[] request = stream.getInputStream().readNBytes("idle-limit\n".length());
                                stream.getOutputStream().write(request);
                                stream.getOutputStream().flush();
                            } catch (IOException failure) {
                                echo.completeExceptionally(failure);
                            }
                        }
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), initializer, config).get(8, TimeUnit.SECONDS);
                }
                verify.accept(trace.awaitParameters(5));
                if (scenario == Scenario.OPAQUE) {
                    assertArrayEquals(opaque.encoded.get(3, TimeUnit.SECONDS), trace.encoded.get(3, TimeUnit.SECONDS));
                }
                if (exchange) {
                    if (netaServer) {
                        var stream = client.createStream(true);
                        byte[] request = "idle-limit\n".getBytes(US_ASCII);
                        stream.getOutputStream().write(request);
                        stream.getOutputStream().flush();
                        assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                    } else {
                        var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                        stream.sendData("idle-limit\n").get(3, TimeUnit.SECONDS);
                        assertEquals("idle-limit", echo.get(5, TimeUnit.SECONDS));
                    }
                }
                channel.ping(3000).get(4, TimeUnit.SECONDS);
            } finally {
                if (client != null) {
                    client.close();
                }
                if (server != null) {
                    server.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }
}
