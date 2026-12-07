/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikPingInteropTest {
    @ParameterizedTest
    @CsvSource({ "false,V1,false", "true,V1,false", "false,V2,false", "true,V2,false", "false,V1,true", "true,V1,true", "false,V2,true", "true,V2,true" })
    void holdsPingResponsesWhileCheckingBudgetAndCleanup(boolean netaServer, QuicVersion version, boolean close) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer);
        var connected = new CompletableFuture<QuicChannel>();
        var manager = new NetManager();
        try (var socket = new ResponseGate()) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    }, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(destination -> socket).build();
                    client.connect();
                    channel = connected.get(5, TimeUnit.SECONDS);
                } else {
                    server = KwikEndpoints.server(socket, version);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                }
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                socket.hold = true;
                var pending = new ArrayList<Future<Long>>();
                for (int index = 0; index < 256; index++) {
                    var ping = channel.ping(0);
                    assertFalse(ping.isDone(), "peer still withholds ACKs");
                    pending.add(ping);
                }
                socket.withheld.get(4, TimeUnit.SECONDS);
                if (close) {
                    channel.closeNow();
                    for (var ping : pending) {
                        assertThrows(ExecutionException.class, () -> ping.get(3, TimeUnit.SECONDS));
                    }
                    assertTrue(channel.isClose());
                } else {
                    for (int index = 0; index < 104; index++) {
                        var rejected = channel.ping(0);
                        assertTrue(rejected.isDone());
                        var error = assertThrows(ExecutionException.class, () -> rejected.get(1, TimeUnit.SECONDS));
                        assertTrue(error.getCause().getMessage().contains("pending PING budget exhausted"));
                    }
                    assertTrue(pending.remove(pending.size() - 1).cancel(false));
                    var replacement = channel.ping(0);
                    assertFalse(replacement.isDone(), "cancelling a PING must return its budget slot");
                    pending.add(replacement);
                    pending.forEach(ping -> ping.cancel(false));
                    socket.release();
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                }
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

    private static final class ResponseGate extends DatagramSocket {
        private final List<DatagramPacket>    responses = new ArrayList<>();
        private final CompletableFuture<Void> withheld  = new CompletableFuture<>();
        volatile      boolean                 hold;

        ResponseGate() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public synchronized void send(DatagramPacket packet) throws IOException {
            if (hold) {
                int start = packet.getOffset();
                byte[] payload = java.util.Arrays.copyOfRange(packet.getData(), start, start + packet.getLength());
                responses.add(new DatagramPacket(payload, payload.length, packet.getSocketAddress()));
                withheld.complete(null);
            } else {
                super.send(packet);
            }
        }

        synchronized void release() throws IOException {
            hold = false;
            for (var packet : responses) {
                super.send(packet);
            }
            responses.clear();
        }
    }
}
