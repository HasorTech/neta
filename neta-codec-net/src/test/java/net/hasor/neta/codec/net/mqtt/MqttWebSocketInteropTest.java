/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

/** OASIS MQTT §6. Use the JDK peer to control message boundaries independently of Neta. */
class MqttWebSocketInteropTest {
    @Test
    void splitConnectAndCoalescedPings() throws Exception {
        try (NetManager server = new NetManager()) {
            var peer = new Peer();
            var socket = HttpClient.newHttpClient().newWebSocketBuilder().subprotocols("other", "mqtt").buildAsync(listen(server), peer).get(5, TimeUnit.SECONDS);
            try {
                assertEquals("mqtt", socket.getSubprotocol());
                // CONNECT starts in one message and ends in a fragmented second message.
                // Its last frame also carries two PINGREQ packets.
                peer.send(socket, "10", true);
                peer.send(socket, "", true);
                peer.send(socket, "0d00044d51545404", false);
                // A WebSocket control frame may interrupt a fragmented data message.
                socket.sendPing(ByteBuffer.wrap(new byte[] { 42 })).get(5, TimeUnit.SECONDS);
                assertEquals((byte) 42, peer.pong.poll(5, TimeUnit.SECONDS));
                peer.send(socket, "02001e000161c000c000", true);
                peer.expect("20020000d000d000");

                peer.send(socket, "e000", true);
                socket.sendClose(1000, "").get(5, TimeUnit.SECONDS);
                assertEquals(1000, peer.closed.poll(5, TimeUnit.SECONDS));
            } finally {
                socket.abort();
            }
        }
    }

    @Test
    void textClosesBinaryTransport() throws Exception {
        try (NetManager server = new NetManager()) {
            var peer = new Peer();
            var socket = HttpClient.newHttpClient().newWebSocketBuilder().subprotocols("mqtt").buildAsync(listen(server), peer).get(5, TimeUnit.SECONDS);
            try {
                socket.sendText("not binary", true).get(5, TimeUnit.SECONDS);
                assertEquals(1003, peer.closed.poll(5, TimeUnit.SECONDS));
            } finally {
                socket.abort();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "/mqtt, ''", "/mqtt, MQTT", "/mqtt, mqtt-other", "/wrong-path, mqtt" })
    void rejectWrongPathOrSubprotocol(String path, String protocol) throws Exception {
        try (NetManager server = new NetManager()) {
            var builder = HttpClient.newHttpClient().newWebSocketBuilder();
            if (!protocol.isEmpty()) {
                builder.subprotocols(protocol);
            }
            var response = builder.buildAsync(listen(server).resolve(path), new Peer());
            var failure = assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS));
            var rejected = assertInstanceOf(WebSocketHandshakeException.class, failure.getCause());
            assertEquals(403, rejected.getResponse().statusCode());
        }
    }

    private static URI listen(NetManager server) throws Exception {
        var listener = server.bind(new InetSocketAddress("127.0.0.1", 0), MqttWebSocketTest.broker(), TcpProvider.newConfig());
        return URI.create("ws://127.0.0.1:" + listener.getListenPort() + "/mqtt");
    }

    private static final class Peer implements WebSocket.Listener {
        private final LinkedBlockingQueue<Integer> closed = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<Byte>    pong   = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<Byte>    bytes  = new LinkedBlockingQueue<>();

        @Override
        public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer data, boolean last) {
            while (data.hasRemaining()) {
                this.bytes.add(data.get());
            }
            socket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPong(WebSocket socket, ByteBuffer data) {
            this.pong.add(data.get());
            socket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket socket, int status, String reason) {
            this.closed.add(status);
            return null;
        }

        private void send(WebSocket socket, String hex, boolean last) throws Exception {
            socket.sendBinary(ByteBuffer.wrap(HexFormat.of().parseHex(hex)), last).get(5, TimeUnit.SECONDS);
        }

        private void expect(String hex) throws Exception {
            for (byte value : HexFormat.of().parseHex(hex)) {
                assertEquals(value, this.bytes.poll(5, TimeUnit.SECONDS));
            }
        }
    }
}
